import type { RetentionArchiveSource } from './retentionArchiveOnly'
import { isMissingColumnError, pgExecutorForDatabase } from './pgD1Adapter'

// D1-M3 + Card #631 PR-1 (C-2/C-7): per-dataset hot-window drain specs & ops gate overlay.
// retentionArchiveOnly.ts keeps gated datasets archive-only (no deleteTable) for the 15-minute
// archive-only job; the hot-window drain overlays these specs ONLY when the OPS row in
// data_retention_dataset_gates is status='active' AND action='archive_delete' AND both
// hot_retention_days AND hot_window_unit match the code spec. Every other combination stays blocked.

export const LEARNING_DRAIN_POLICY_ID = 'learning_lineage_v1' as const
export const PAPER_PROCESS_DRAIN_POLICY_ID = 'paper_process_hot_v1' as const
export const OPS_FUNNEL_DRAIN_POLICY_ID = 'ops_funnel_hot_v1' as const
export const MARKET_SHORT_DRAIN_POLICY_ID = 'market_short_hot_v1' as const
export const OPS_MAINTENANCE_POLICY_ID = 'ops_maintenance_v1' as const

export const GATED_DRAIN_POLICY_IDS = [
  LEARNING_DRAIN_POLICY_ID,
  PAPER_PROCESS_DRAIN_POLICY_ID,
  OPS_FUNNEL_DRAIN_POLICY_ID,
  MARKET_SHORT_DRAIN_POLICY_ID,
] as const

export type HotWindowUnit = 'days' | 'sessions'

export type LearningDrainSpec = {
  dataset: string
  /** Underlying D1 table name when different from dataset id (e.g. W-2 split dataset). */
  table?: string
  dateColumn: string
  hotRetentionDays: number
  hotWindowUnit?: HotWindowUnit
  eligibilitySql: string
  // Natural identity of a row: the cold reader lets a hot row with the same key win.
  identityKeys: readonly (readonly string[])[]
  // Set while a prerequisite outside this module is missing; the gate alone cannot enable it.
  codeBlockedReason?: string
  // Two-stage candidate page: the oldest date first, then this date's rows in the order of a UNIQUE
  // index (dateColumn, ...these columns), so a chunk reads ~limit index entries, not the whole day.
  candidateDayOrder?: readonly string[]
  // Optional index pin (design.md §0.4: paper has no sqlite_stat1).
  indexHint?: string
  // Raise the released-date floor marker with every committed delete (learningReleasedDateFloor.ts);
  // such a source drains only when a job names it in datasets= (retentionHotWindowDrain.ts).
  releasedDateFloor?: boolean
}

export type DatasetDrainSpec = LearningDrainSpec

// NEW-Q14 plan B (Wei 10/28): live paper writers keep these sources hot forever.
// s12_intraday_structure_v1 is the writer default label (s12StructureSnapshots.ts:81/165).
export const S12_STRUCTURE_LIVE_SOURCES = ['s12_intraday_structure', 's12_holding_defense', 's12_intraday_structure_v1'] as const

// P-2 (Wei W-5): non-ledger paper_execution_events whitelist. Ledger types (paper_order,
// paper_position_update, snapshot_audit, corporate_opening_basis, corporate_share_conversion,
// paper_broker_reconciliation, live_execution_shadow) and any new unknown type are retained forever.
export const PAPER_NON_LEDGER_EVENT_DELETE_WHITELIST = [
  'pending_buy',
  'debate',
  'finlab_preview',
  'finlab_execution_preview',
  'finlab_l5_market_data',
  'intraday_technical_decision',
  'intraday_technical_snapshot',
  's12_intraday_structure',
] as const

// Unary + keeps the planner off idx_dataset_snapshots_access_date (a MULTI-INDEX OR that sorts the
// whole tier backlog every round) and on the partial index of learning migration 0068, whose WHERE is
// this text without the table prefix (test-enforced).
const DATASET_SNAPSHOT_ELIGIBILITY = `dataset_snapshots.status IN ('ready','failed','expired') AND (
  (+dataset_snapshots.access_tier='report' AND dataset_snapshots.primary_store='r2'
    AND dataset_snapshots.kind LIKE '%!_run!_report' ESCAPE '!')
  OR (+dataset_snapshots.access_tier='serving' AND dataset_snapshots.primary_store='d1'
    AND dataset_snapshots.kind LIKE '%!_hot!_window' ESCAPE '!'))`

const M2_BLOCK = 'm2_write_contract_and_long_lookback_readers_required'

export const LEARNING_DRAIN_SPECS: Readonly<Record<string, LearningDrainSpec>> = {
  dataset_snapshots: {
    dataset: 'dataset_snapshots', dateColumn: 'business_date', hotRetentionDays: 120, hotWindowUnit: 'days',
    // d1_audit_json_archive / d1_cold_archive pointers and compute snapshots are live indexes.
    eligibilitySql: DATASET_SNAPSHOT_ELIGIBILITY,
    identityKeys: [['snapshot_id']],
  },
  s12_replay_trade_outcomes: {
    dataset: 's12_replay_trade_outcomes', dateColumn: 'trade_date', hotRetentionDays: 120, hotWindowUnit: 'days',
    eligibilitySql: '1=1',
    identityKeys: [['id'], ['symbol', 'trade_date', 'setup_id'], ['symbol', 'signal_date', 'setup_id']],
    // Python readers (allocator_ev_fusion_artifact_builder.py, routers/optuna.py, opb prior) read only
    // the hot table; deleting would silently shrink their samples. Lift after Wei picks cold merge or retirement.
    codeBlockedReason: 's12_python_readers_cold_merge_required',
  },
  s12_structure_snapshots: {
    dataset: 's12_structure_snapshots', dateColumn: 'trade_date', hotRetentionDays: 120, hotWindowUnit: 'days',
    // Same text (without the table prefix) as the partial index WHERE of learning migration 0068, so
    // live rows that stay hot forever are never re-read by the drain.
    eligibilitySql: `s12_structure_snapshots.source NOT IN (${S12_STRUCTURE_LIVE_SOURCES.map(s => `'${s}'`).join(',')})`,
    identityKeys: [['id'], ['trade_date', 'symbol', 'source']],
  },
  // L-3a (Wei 2026-12-03): 45-day hot window without a cold read. Readers and writers stop at the
  // released-date floor (learningReleasedDateFloor.ts, learning 0079), so lifetime recomputes never
  // touch dates below it. UNIQUE(date, symbol, strategy_id, strategy_version) orders each day.
  strategy_decision_log: {
    dataset: 'strategy_decision_log', dateColumn: 'date', hotRetentionDays: 45, hotWindowUnit: 'days',
    eligibilitySql: '1=1',
    identityKeys: [['decision_id'], ['date', 'symbol', 'strategy_id', 'strategy_version']],
    candidateDayOrder: ['symbol', 'strategy_id', 'strategy_version'],
    releasedDateFloor: true,
  },
  strategy_label_matrix_v4: {
    dataset: 'strategy_label_matrix_v4', dateColumn: 'signal_date', hotRetentionDays: 45, hotWindowUnit: 'days',
    eligibilitySql: '1=1',
    identityKeys: [['signal_date', 'symbol', 'producer_run_id', 'strategy_id', 'strategy_version']],
    codeBlockedReason: M2_BLOCK,
  },
  // Card #631 PR-1 L-5: 127 calendar days (120d reader floor + 7d buffer) + released-date floor.
  price_horizon_labels_v2: {
    dataset: 'price_horizon_labels_v2', dateColumn: 'price_date', hotRetentionDays: 127, hotWindowUnit: 'days',
    eligibilitySql: '1=1',
    identityKeys: [['stock_id', 'price_date', 'horizon_days']],
    candidateDayOrder: ['stock_id', 'horizon_days'],
    releasedDateFloor: true,
  },
  // Card #631 PR-1 L-6: 90 trading sessions (all readers <= 60 sessions).
  pit_factor_shadow_daily_v1: {
    dataset: 'pit_factor_shadow_daily_v1', dateColumn: 'signal_date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['signal_date', 'symbol']],
    candidateDayOrder: ['symbol'],
  },
  // Card #631 PR-1 LH (Wei 12/04): 120 calendar days.
  persona_opinions: {
    dataset: 'persona_opinions', dateColumn: 'date', hotRetentionDays: 120, hotWindowUnit: 'days',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'symbol']],
    candidateDayOrder: ['symbol'],
  },
  strategy_candidate_contexts: {
    dataset: 'strategy_candidate_contexts', dateColumn: 'date', hotRetentionDays: 120, hotWindowUnit: 'days',
    eligibilitySql: 'NOT EXISTS (SELECT 1 FROM strategy_decision_log d WHERE d.context_id = strategy_candidate_contexts.context_id)',
    identityKeys: [['context_id'], ['date', 'symbol', 'context_hash']],
    candidateDayOrder: ['symbol', 'context_hash'],
  },
  meta_shadow_decisions: {
    dataset: 'meta_shadow_decisions', dateColumn: 'business_date', hotRetentionDays: 120, hotWindowUnit: 'days',
    // Pending rows (counterfactual_reward IS NULL) stay hot; settled rows roll up into meta_shadow_cold_stats_v1.
    eligibilitySql: 'meta_shadow_decisions.counterfactual_reward IS NOT NULL',
    identityKeys: [['decision_id']],
    indexHint: 'idx_meta_shadow_decisions_settled_date',
  },
}

export const PAPER_PROCESS_DRAIN_SPECS: Readonly<Record<string, DatasetDrainSpec>> = {
  // Child-first FK order: pending_buy_filter_audit -> pending_buy_items -> pending_buy_runs.
  pending_buy_filter_audit: {
    dataset: 'pending_buy_filter_audit', dateColumn: 'trade_date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['id']],
    indexHint: 'idx_pending_buy_filter_audit_trade_date',
  },
  pending_buy_items: {
    dataset: 'pending_buy_items', dateColumn: 'created_at', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    // retentionSourceAtCutoff specializes eligibilitySql with parent pending_buy_runs.trade_date < cutoffDate.
    eligibilitySql: '1=1',
    identityKeys: [['id'], ['run_id', 'symbol']],
    indexHint: 'idx_pending_buy_items_created_at',
  },
  pending_buy_runs: {
    dataset: 'pending_buy_runs', dateColumn: 'trade_date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    // Never delete a parent run while any child row remains (prevents unarchived FK CASCADE).
    eligibilitySql: `NOT EXISTS (SELECT 1 FROM pending_buy_items i WHERE i.run_id = pending_buy_runs.id)
      AND NOT EXISTS (SELECT 1 FROM pending_buy_filter_audit a WHERE a.run_id = pending_buy_runs.id)`,
    identityKeys: [['id']],
    indexHint: 'idx_pending_buy_runs_trade_date',
  },
  paper_execution_events: {
    dataset: 'paper_execution_events', dateColumn: 'trade_date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: `paper_execution_events.event_type IN (${PAPER_NON_LEDGER_EVENT_DELETE_WHITELIST.map(t => `'${t}'`).join(',')})`,
    identityKeys: [['id']],
    indexHint: 'idx_paper_execution_events_date',
  },
  paper_decision_attribution: {
    dataset: 'paper_decision_attribution', dateColumn: 'trade_date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['id']],
    indexHint: 'idx_paper_decision_attribution_trade_date',
  },
  exit_shadow_log: {
    dataset: 'exit_shadow_log', dateColumn: 'date', hotRetentionDays: 180, hotWindowUnit: 'sessions',
    // Q-4: exclude any symbol held with shares > 0 across ALL accounts in paper_positions.
    eligibilitySql: 'NOT EXISTS (SELECT 1 FROM paper_positions p WHERE p.symbol = exit_shadow_log.symbol AND p.shares > 0)',
    identityKeys: [['id']],
    indexHint: 'idx_exit_shadow_date',
  },
}

export const OPS_FUNNEL_DRAIN_SPECS: Readonly<Record<string, DatasetDrainSpec>> = {
  screener_funnel_items: {
    dataset: 'screener_funnel_items', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    // O-1: never delete final_selection / scoring items; screener_funnel_runs is never deleted.
    // Matches partial index idx_screener_funnel_items_drain_eligible WHERE predicate verbatim.
    eligibilitySql: `stage NOT IN ('final_selection','scoring')`,
    identityKeys: [['id']],
    indexHint: 'idx_screener_funnel_items_drain_eligible',
  },
}

export const MARKET_SHORT_DRAIN_SPECS: Readonly<Record<string, DatasetDrainSpec>> = {
  canonical_broker_rank_daily: {
    dataset: 'canonical_broker_rank_daily', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'market_segment', 'rank_side', 'stock_id', 'source']],
    indexHint: 'idx_canonical_broker_rank_date',
    releasedDateFloor: true,
  },
  stock_theme_features: {
    dataset: 'stock_theme_features', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'symbol', 'concept']],
    candidateDayOrder: ['symbol', 'concept'],
    releasedDateFloor: true,
  },
  theme_signals: {
    dataset: 'theme_signals', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'concept', 'source']],
    candidateDayOrder: ['concept', 'source'],
    releasedDateFloor: true,
  },
  sector_flow: {
    dataset: 'sector_flow', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'sector', 'classification']],
    candidateDayOrder: ['sector', 'classification'],
    releasedDateFloor: true,
  },
  // Wei W-1: include sector_flow_stocks in MK-6a (90 sessions).
  sector_flow_stocks: {
    dataset: 'sector_flow_stocks', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['id']],
    indexHint: 'idx_sfs_date_class',
    releasedDateFloor: true,
  },
  // Wei W-2: non-business-indicator regime context rows keep 90 sessions.
  canonical_regime_context_daily: {
    dataset: 'canonical_regime_context_daily', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: `canonical_regime_context_daily.dataset <> 'tw_business_indicators'`,
    identityKeys: [['date', 'dataset', 'field', 'category', 'source']],
    candidateDayOrder: ['dataset', 'field', 'category', 'source'],
    releasedDateFloor: true,
  },
  // Wei W-2: monthly tw_business_indicators keeps 250 sessions (~12 months > 6-month UI lookback).
  canonical_regime_context_tw_business_indicators: {
    dataset: 'canonical_regime_context_tw_business_indicators',
    table: 'canonical_regime_context_daily',
    dateColumn: 'date', hotRetentionDays: 250, hotWindowUnit: 'sessions',
    eligibilitySql: `canonical_regime_context_daily.dataset = 'tw_business_indicators'`,
    identityKeys: [['date', 'dataset', 'field', 'category', 'source']],
    candidateDayOrder: ['dataset', 'field', 'category', 'source'],
    releasedDateFloor: true,
  },
  canonical_institutional_amount_daily: {
    dataset: 'canonical_institutional_amount_daily', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'market_segment', 'investor', 'source']],
    candidateDayOrder: ['market_segment', 'investor', 'source'],
    releasedDateFloor: true,
  },
  canonical_futures_daily: {
    dataset: 'canonical_futures_daily', dateColumn: 'date', hotRetentionDays: 90, hotWindowUnit: 'sessions',
    eligibilitySql: '1=1',
    identityKeys: [['date', 'symbol', 'contract_month', 'session', 'source']],
    candidateDayOrder: ['symbol', 'contract_month', 'session', 'source'],
    releasedDateFloor: true,
  },
}

export const POLICY_DRAIN_SPECS: Readonly<Record<string, Readonly<Record<string, DatasetDrainSpec>>>> = {
  [LEARNING_DRAIN_POLICY_ID]: LEARNING_DRAIN_SPECS,
  [PAPER_PROCESS_DRAIN_POLICY_ID]: PAPER_PROCESS_DRAIN_SPECS,
  [OPS_FUNNEL_DRAIN_POLICY_ID]: OPS_FUNNEL_DRAIN_SPECS,
  [MARKET_SHORT_DRAIN_POLICY_ID]: MARKET_SHORT_DRAIN_SPECS,
}

// Cold-readable datasets of learning_lineage_v1 (predictions drains through tableSource).
export const LEARNING_COLD_IDENTITY: Readonly<Record<string, { dateColumn: string; identityKeys: readonly (readonly string[])[] }>> = {
  predictions: { dateColumn: 'prediction_date', identityKeys: [['id']] },
  ...Object.fromEntries(Object.values(LEARNING_DRAIN_SPECS).map(spec =>
    [spec.dataset, { dateColumn: spec.dateColumn, identityKeys: spec.identityKeys }])),
}

export type LearningDrainGate = {
  dataset_id: string
  hot_retention_days: number
  hot_window_unit?: HotWindowUnit
  action: string
  status: string
}

export async function loadPolicyDrainGates(opsDb: D1Database, policyId: string): Promise<Map<string, LearningDrainGate>> {
  const pg = pgExecutorForDatabase(opsDb)
  if (pg) {
    // PG mode: use information_schema.tables (never sqlite_master!).
    const tblRes = await pg.query<{ name: string }>(
      RETENTION_LEARNING_DRAIN_GATES_PG_SQL.checkDrainGatesTableExists.pgSql,
      ['data_retention_dataset_gates'],
    )
    if (!tblRes.rows[0]) return new Map()
    try {
      const res = await pg.query<LearningDrainGate>(
        RETENTION_LEARNING_DRAIN_GATES_PG_SQL.loadPolicyDrainGatesWithUnit.pgSql,
        [policyId],
      )
      return new Map(res.rows.map((row) => [row.dataset_id, row]))
    } catch (error) {
      if (isMissingColumnError(error)) {
        const res = await pg.query<LearningDrainGate>(
          RETENTION_LEARNING_DRAIN_GATES_PG_SQL.loadPolicyDrainGatesLegacyShape.pgSql,
          [policyId],
        )
        return new Map(res.rows.map((row) => [row.dataset_id, { ...row, hot_window_unit: 'days' }]))
      }
      throw error
    }
  }
  // Migration 0025 may not be applied yet: then every gated dataset stays blocked.
  const table = await opsDb.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name=?")
    .bind('data_retention_dataset_gates').first<{ name: string }>()
  if (!table) return new Map()
  try {
    const rows = await opsDb.prepare(`SELECT dataset_id, hot_retention_days, hot_window_unit, action, status
        FROM data_retention_dataset_gates WHERE policy_id=?`)
      .bind(policyId).all<LearningDrainGate>()
    return new Map((rows.results ?? []).map(row => [row.dataset_id, row]))
  } catch (error) {
    // Backward compatibility before ops migration 0031 adds hot_window_unit: existing rows default to 'days'.
    if (/no such column.*hot_window_unit/i.test(error instanceof Error ? error.message : String(error))) {
      const rows = await opsDb.prepare(`SELECT dataset_id, hot_retention_days, action, status
          FROM data_retention_dataset_gates WHERE policy_id=?`)
        .bind(policyId).all<LearningDrainGate>()
      return new Map((rows.results ?? []).map(row => [row.dataset_id, { ...row, hot_window_unit: 'days' }]))
    }
    throw error
  }
}

export async function loadLearningDrainGates(opsDb: D1Database): Promise<Map<string, LearningDrainGate>> {
  return loadPolicyDrainGates(opsDb, LEARNING_DRAIN_POLICY_ID)
}

/** Check whether an O-4 ops_maintenance_v1 gate row is explicitly active with expected window & unit. */
export async function isOpsMaintenanceGateActive(
  opsDb: D1Database,
  datasetId: 'scheduler_execution_tickets_v1' | 'data_retention_run_items_noop',
  expectedDays: number,
  expectedUnit: HotWindowUnit = 'days',
): Promise<boolean> {
  try {
    const gates = await loadPolicyDrainGates(opsDb, OPS_MAINTENANCE_POLICY_ID)
    const gate = gates.get(datasetId)
    return Boolean(
      gate
      && gate.status === 'active'
      && gate.action === 'archive_delete'
      && Number(gate.hot_retention_days) === expectedDays
      && (gate.hot_window_unit ?? 'days') === expectedUnit,
    )
  } catch {
    return false
  }
}

/** Hot window a dataset is governed by: its spec, else the policy window. */
export function policyDatasetHotWindow(
  policyId: string,
  datasetId: string,
  policyHotDays: number,
): { days: number; unit: HotWindowUnit } {
  const spec = POLICY_DRAIN_SPECS[policyId]?.[datasetId]
  return {
    days: spec?.hotRetentionDays ?? policyHotDays,
    unit: spec?.hotWindowUnit ?? 'days',
  }
}

/** Hot window a Learning dataset is governed by: its M3 spec, else the policy window. */
export function learningDatasetHotDays(datasetId: string, policyHotDays: number): number {
  return LEARNING_DRAIN_SPECS[datasetId]?.hotRetentionDays ?? policyHotDays
}

export type ResolvedDrainSource = {
  source: RetentionArchiveSource
  hotRetentionDays: number | null
  hotWindowUnit?: HotWindowUnit
  blockedReason: string | null
}

/** Overlay an active gate onto an archive-only source for any gated policy; every other combination stays blocked. */
export function resolvePolicyDrainSource(
  policyId: string,
  configured: RetentionArchiveSource,
  gates: ReadonlyMap<string, LearningDrainGate>,
): ResolvedDrainSource {
  const spec = POLICY_DRAIN_SPECS[policyId]?.[configured.datasetId]
  // A dataset with a spec always goes through gate + unit + code block + eligibility, even if its
  // archive source ever gains a deleteTable; only spec-less sources (predictions, market narrow) keep their own config.
  if (!spec) {
    if (configured.deleteTable && configured.deleteKeyColumn)
      return { source: configured, hotRetentionDays: null, hotWindowUnit: 'days', blockedReason: null }
    return { source: configured, hotRetentionDays: null, hotWindowUnit: 'days', blockedReason: 'no_drain_spec' }
  }
  const expectedUnit: HotWindowUnit = spec.hotWindowUnit ?? 'days'
  const gate = gates.get(configured.datasetId)
  if (!gate || gate.status !== 'active' || gate.action !== 'archive_delete')
    return { source: configured, hotRetentionDays: null, hotWindowUnit: expectedUnit,
      blockedReason: `gate_${gate ? `${gate.status}_${gate.action}` : 'missing'}` }
  if (Number(gate.hot_retention_days) !== spec.hotRetentionDays)
    return { source: configured, hotRetentionDays: null, hotWindowUnit: expectedUnit,
      blockedReason: `gate_hot_window_mismatch_${gate.hot_retention_days}_vs_${spec.hotRetentionDays}` }
  const gateUnit: HotWindowUnit = gate.hot_window_unit ?? 'days'
  if (gateUnit !== expectedUnit)
    return { source: configured, hotRetentionDays: null, hotWindowUnit: expectedUnit,
      blockedReason: `gate_hot_unit_mismatch_${gateUnit}_vs_${expectedUnit}` }
  if (spec.codeBlockedReason)
    return { source: configured, hotRetentionDays: null, hotWindowUnit: expectedUnit, blockedReason: spec.codeBlockedReason }
  const tableName = spec.table ?? spec.dataset
  // The overlay replaces the source eligibility, so the archive source must not carry one of its own.
  if (configured.fromSql !== tableName || configured.dateExpression !== `${tableName}.${spec.dateColumn}`
    || configured.eligibilitySql !== '1=1' || configured.scanEligibilitySql !== undefined)
    return { source: configured, hotRetentionDays: null, hotWindowUnit: expectedUnit, blockedReason: 'archive_source_shape_changed' }
  return {
    source: {
      ...configured,
      eligibilitySql: spec.eligibilitySql,
      scanEligibilitySql: undefined,
      deleteTable: tableName,
      deleteKeyColumn: 'rowid',
      ...(spec.candidateDayOrder ? { candidateDayOrder: spec.candidateDayOrder } : {}),
      ...(spec.indexHint ? { indexHint: spec.indexHint } : {}),
      ...(spec.releasedDateFloor ? { releasedDateFloor: true } : {}),
    },
    hotRetentionDays: spec.hotRetentionDays,
    hotWindowUnit: expectedUnit,
    blockedReason: null,
  }
}

/** Backward-compatible Learning wrapper. */
export function resolveLearningDrainSource(
  configured: RetentionArchiveSource,
  gates: ReadonlyMap<string, LearningDrainGate>,
): ResolvedDrainSource {
  return resolvePolicyDrainSource(LEARNING_DRAIN_POLICY_ID, configured, gates)
}

// Card #956 (P3 ops 956-b3) + Card #798 PR-B: PG-native drain gate SQL (D1 untouched).
export const RETENTION_LEARNING_DRAIN_GATES_PG_SQL = {
  checkDrainGatesTableExists: {
    statementKey: 'system_meta:read:510645b466179d87',
    pgSql: `SELECT table_name AS name
  FROM information_schema.tables
 WHERE table_schema = 'ops'
   AND table_type = 'BASE TABLE'
   AND table_name = $1`,
  },
  loadPolicyDrainGatesWithUnit: {
    statementKey: 'ops:read:a2f73814e81e086b',
    pgSql: `SELECT dataset_id, hot_retention_days, hot_window_unit, action, status
  FROM ops.data_retention_dataset_gates
 WHERE policy_id = $1`,
  },
  loadPolicyDrainGatesLegacyShape: {
    statementKey: 'ops:read:ef76d5f6d9572de7',
    pgSql: `SELECT dataset_id, hot_retention_days, action, status
  FROM ops.data_retention_dataset_gates
 WHERE policy_id = $1`,
  },
} as const
