import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import {
  activeDataDomains,
  DATA_DOMAINS,
  assertOwnershipEntries,
  assertSingleDomainOwnership,
  databaseForDataDomain,
  dataDomainForTable,
  dataDomainProjectionContractReady,
  databaseForTable,
  LEGACY_CONTROL_PLANE_TABLES,
  dataDomainRoutingContractReady,
  invalidActiveDataDomains,
  MULTI_D1_PROJECTION_CONTRACT_GATES,
  MULTI_D1_PROJECTION_CONTRACT_READY,
  MULTI_D1_ROUTING_CONTRACT_GATES,
  POST_CUTOVER_NATIVE_TABLES,
  shadowDatabaseForDataDomain,
  MULTI_D1_STRICT_ROUTING_READY,
  resolveDataDomainRoute,
  tableOwnershipMetadata,
  tablesForDataDomain,
  tablesForDataDomainRouteReady,
  tablesForDataDomainShadowBackfill,
  type TableOwnershipMetadata,
} from './dataDomainRegistry'

const tableNamesFromSql = (file: string): string[] => (
  [...fs.readFileSync(file, 'utf8').matchAll(/^CREATE TABLE(?: IF NOT EXISTS)?\s+["`[]?([A-Za-z0-9_]+)/gmi)]
    .map((match) => match[1].toLowerCase())
)

const productionSnapshot = path.join('bootstrap', 'schema.production.snapshot.sql')
const migrationTransientTables = new Set([
  'active8_oof_date_eligibility_v3',
  'chip_data_new',
  'd1_migrations',
  'data_domain_control_revisions',
  'debate_ab_log',
  'debate_memory',
  'model_artifact_registry_new',
  'model_artifact_registry_oof_release_new',
  'pending_buy_debate_turns',
  'sector_flow_new',
])
const domainMigrationTransientTables = new Set([
  'run_artifacts_retention_v2',
  'strategy_route_calibration_head_nav_migration',
  // Todo kanban tables (ops/0024): todoBoardRoutes uses the OPS_DB binding directly, not domain
  // routing. Registering them in dataDomainRegistry.ts changes the native bundle; wait for the next re-pin.
  'todo_cards',
  'todo_card_events',
  // D1-M3 per-dataset drain gates (ops/0025): read through databaseForDataDomain(env,'ops') by the
  // hot-window drain only. Registering it in dataDomainRegistry.ts changes the native bundle; next re-pin.
  'data_retention_dataset_gates',
  // Chain stage state (ops/0027, observability P2): written through env.OPS_DB directly for the same
  // reason (dataDomainRegistry.ts is a native bundle input); register at the next re-pin.
  'ops_chain_stage_state_v1',
  'ops_chain_stage_transitions_v1',
  // MK-3 lineage runs (market/0016): written only by the FinLab materializer (controller/Modal); no
  // Worker path routes it. Register in dataDomainRegistry.ts (market, full_scalar) at the next re-pin.
  'canonical_lineage_runs',
  // Card #631 PR-1 (paper/0015, core/0010, learning/0081): accessed directly via databaseForDataDomain
  // so dataDomainRegistry.ts (a native bundle input) stays reuse; register at the next re-pin.
  'paper_retention_releases_v1',
  'core_retention_releases_v1',
  'meta_shadow_cold_stats_v1',
  // Card #221 (learning/0084): accessed directly via databaseForDataDomain(env, 'learning')
  // so dataDomainRegistry.ts (a native bundle input) stays reuse; register at the next re-pin.
  'signal_strength_bucket_daily_v1',
  // Card #668 (ops/0033): accessed via databaseForDataDomain(env, 'ops') in adminWriteRoutes.ts;
  // dataDomainRegistry.ts is a native bundle input, so register at the next re-pin.
  'artifact_expected_digests_v1',
  // Card #672 (ops/0034): read/written via databaseForDataDomain(env,'ops') so dataDomainRegistry.ts
  // stays reuse; register at the next re-pin.
  'canonical_adjusted_rebase_repairs_v1',
  // Card #788 (S1-4, ops/0036): learning dual-write outbox accessed via databaseForDataDomain(env,'ops')
  // so dataDomainRegistry.ts (a native bundle input) stays untouched; register at the next re-pin.
  'pg_mirror_outbox_v1',
  'pg_mirror_outbox_parts_v1',
  // Card #755 PR-B: retired debate tables unregistered before PR-C (#756) drops them.
  'debate_ab_log',
  'debate_memory',
  // Card #964 (W1, execution/0010): execution-DB distributed lease read/written by controller
  // DomainD1Client(EXECUTION) and Worker liveIntakeHeartbeat via databaseForDataDomain(env,'execution')
  // so dataDomainRegistry.ts (a native bundle input) stays reuse; register at the next re-pin.
  'live_intake_lease_v1',
])
const productionSqlFiles = [
  'schema.sql',
  productionSnapshot,
  ...fs.readdirSync('.')
    .filter((name) => /^migration.*\.sql$/i.test(name))
    .map((name) => path.join('.', name)),
  ...fs.readdirSync('migrations')
    .filter((name) => name.endsWith('.sql'))
    .map((name) => path.join('migrations', name)),
]
const domainSqlFiles = DATA_DOMAINS.flatMap((domain) => [
  path.join('domain-schemas', `${domain}.sql`),
  ...fs.readdirSync(path.join('domain-migrations', domain))
    .filter((name) => name.endsWith('.sql'))
    .map((name) => path.join('domain-migrations', domain, name)),
])
const productionCreatedTables = [...new Set(productionSqlFiles.flatMap(tableNamesFromSql))]
const productionTableNames = productionCreatedTables.filter((table) => !migrationTransientTables.has(table))
assert.deepEqual(
  productionCreatedTables.filter((table) => !tableOwnershipMetadata(table)).sort(),
  [...migrationTransientTables].sort(),
  'every migration-created table must be explicitly owned or explicitly transient',
)
assert.equal(productionTableNames.length, 243, 'production schema table count changed; ownership review is required')
assert.equal(dataDomainForTable('pit_factor_shadow_daily_v1'), 'learning', 'PIT factor shadow has one Learning owner')
assert.equal(dataDomainForTable('pit_residual_funnel_enrichment_runs_v1'), 'ops', 'PIT residual funnel receipts have one Ops owner')
assert.equal(dataDomainForTable('canonical_revenue_observations_v2'), 'market', 'append-only revenue revisions require one Market owner')
assert.equal(dataDomainForTable('paper_order_sizing_v1'), 'paper', 'paper_order_sizing_v1 has one Paper owner')
for (const liveTable of [
  'live_submission_control_v1',
  'live_account_observations_v1',
  'live_daily_snapshots_v1',
  'live_cash_flows_v1',
  'live_intake_orders_v1',
  'live_intake_alert_state_v1',
]) {
  assert.deepEqual(tableOwnershipMetadata(liveTable), {
    table: liveTable,
    domain: 'execution',
    disposition: 'full_scalar',
    route_ready: false,
    shadow_ready: false,
  }, `${liveTable} must stay execution-owned with route_ready=false before execution 0005-0009`)
}
const tableNames = [...new Set([
  ...productionTableNames,
  ...domainSqlFiles.flatMap(tableNamesFromSql)
    .filter((table) => !migrationTransientTables.has(table) && !domainMigrationTransientTables.has(table)),
])]
assertSingleDomainOwnership(tableNames)
for (const table of ['paired_nav_orphan_archives_v1', 'paired_nav_cold_objects_v1', 'paired_nav_cold_views_v1', 'paired_nav_hot_releases_v1', 'paired_nav_frozen_parts_v1', 'paired_nav_frozen_manifests_v1', 'paired_nav_daily_journal_v1',
  'paired_nav_lifecycle_closures_v1', 'paired_nav_unobserved_pairs_v1', 'paired_nav_nominations_v1', 'paired_nav_assessment_reservations_v1',
  'paired_nav_review_records_v1', 'paired_nav_review_parts_v1']) {
  assert.deepEqual(tableOwnershipMetadata(table), { table, domain: 'learning', disposition: 'full_scalar',
    route_ready: true, shadow_ready: false }, 'NAV has one Learning owner and no legacy shadow-backfill owner')
  assert(tablesForDataDomainRouteReady('learning').includes(table), `${table} must route to active Learning`)
  assert(!tablesForDataDomainShadowBackfill('learning').includes(table), `${table} has no legacy backfill authority`)
}

for (const table of new Set(tableNames)) {
  const owner = dataDomainForTable(table)
  if (!owner) throw new Error(`missing owner for ${table}`)
  if (!tablesForDataDomain(owner).includes(table)) {
    throw new Error(`registry reverse lookup mismatch for ${table}`)
  }
}

if (dataDomainForTable('unknown_future_table') !== null) {
  throw new Error('unknown tables must fail closed instead of silently defaulting to core')
}
assert.equal(dataDomainForTable('paper_unregistered_future_table'), null, 'paper prefix must not bypass explicit ownership')
assert.throws(
  () => assertSingleDomainOwnership([...tableNames, 'unknown_future_table']),
  /unowned_data_domain_tables:unknown_future_table/,
)

const duplicateOwnership: TableOwnershipMetadata[] = [
  { table: 'duplicate_table', domain: 'core', disposition: 'full_scalar', route_ready: false, shadow_ready: false },
  { table: 'duplicate_table', domain: 'ops', disposition: 'active_window', route_ready: false, shadow_ready: false },
]
assert.throws(() => assertOwnershipEntries(duplicateOwnership), /duplicate_data_domain_ownership:duplicate_table:core\|ops/)

assert.equal(tableOwnershipMetadata('strategy_candidate_contexts')?.route_ready, true,
  'strategy candidate contexts must be materialized in the active Learning owner')
assert.equal(tableOwnershipMetadata('strategy_candidate_contexts')?.shadow_ready, false,
  'active-owner context materialization must not re-enter the inactive-only shadow backfill drain')
for (const table of ['meta_reward_ledger', 'meta_shadow_decisions']) {
  assert.equal(tableOwnershipMetadata(table)?.route_ready, true, `${table} must route to Learning D1`)
  assert.equal(tableOwnershipMetadata(table)?.shadow_ready, false,
    `${table} is active-owner materialization and must not re-enter inactive-only shadow backfill`)
}
for (const [table, domain] of [
  ['expected_return_candidate_forward_evaluations', 'learning'],
  ['expected_return_candidate_preoutcome_evaluations', 'learning'],
  ['pit_residual_funnel_enrichment_runs_v1', 'ops'],
  ['ga_optimizer_shadow_candidates_v1', 'learning'],
  ['ga_optimizer_shadow_daily_evidence_v1', 'learning'],
  ['ga_optimizer_shadow_runs_v1', 'learning'],
] as const) {
  assert.equal(tableOwnershipMetadata(table)?.route_ready, true,
    `${table} must route to its active ${domain} owner`)
  assert.equal(tableOwnershipMetadata(table)?.shadow_ready, false,
    `${table} was created after cutover and has no legacy backfill authority`)
  assert.equal(tablesForDataDomainShadowBackfill(domain).includes(table), false,
    `${table} must not re-enter the retired legacy shadow-backfill inventory`)
}

for (const [domain, tables] of Object.entries(POST_CUTOVER_NATIVE_TABLES) as Array<[
  Parameters<typeof tablesForDataDomainShadowBackfill>[0],
  ReadonlySet<string>,
]>) {
  for (const table of tables) {
    assert.equal(tableOwnershipMetadata(table)?.route_ready, true,
      `${domain}.${table} must remain routed to its active domain owner`)
    assert.equal(tableOwnershipMetadata(table)?.shadow_ready, false,
      `${domain}.${table} is post-cutover native and must never require legacy backfill evidence`)
    assert.equal(tablesForDataDomainShadowBackfill(domain).includes(table), false,
      `${domain}.${table} must not enter the retired legacy backfill inventory`)
  }
}

assert.deepEqual(
  Object.fromEntries(DATA_DOMAINS.map((domain) => [domain, tablesForDataDomainShadowBackfill(domain).length])),
  { core: 11, market: 42, learning: 74, ops: 37, execution: 4, paper: 17, research: 31 },
  'legacy shadow-backfill inventory changed; every post-cutover table requires explicit native ownership',
)

const unresolvedProductionTables = productionTableNames.filter((table) => (
  tableOwnershipMetadata(table)?.route_ready === false
  && tableOwnershipMetadata(table)?.disposition !== 'legacy_only'
  && !LEGACY_CONTROL_PLANE_TABLES.has(table)
))
assert.equal(tableOwnershipMetadata('stock_tags')?.disposition, 'legacy_only',
  'FinLab taxonomy cutover must keep the retired stock_tags table explicitly legacy-only')
assert.equal(tableOwnershipMetadata('stock_tags')?.route_ready, false,
  'retired stock_tags must not route new writes to Market D1')
assert.equal(tableOwnershipMetadata('stock_tags')?.shadow_ready, false,
  'retired stock_tags must not re-enter the legacy shadow-backfill inventory')
assert.deepEqual(
  unresolvedProductionTables,
  [],
  'all seven production domains must have completed owner routing closure',
)
const marketRouteReadyTables = productionTableNames.filter((table) => (
  dataDomainForTable(table) === 'market'
  && tableOwnershipMetadata(table)?.disposition !== 'legacy_only'
))
assert(marketRouteReadyTables.length >= 42, 'Market route-ready production ownership unexpectedly incomplete')
for (const table of marketRouteReadyTables) {
  const metadata = tableOwnershipMetadata(table)
  assert(metadata, `missing metadata for Market production table ${table}`)
  assert.equal(metadata.route_ready, true, `${table} must route to Market D1 after formal runtime closure`)
  assert.equal(
    tablesForDataDomainShadowBackfill('market').includes(table),
    metadata.shadow_ready,
    `${table} shadow registry mismatch`,
  )
}
for (const domain of DATA_DOMAINS) {
  const targetFiles = [
    path.join('domain-schemas', `${domain}.sql`),
    ...fs.readdirSync(path.join('domain-migrations', domain))
      .filter((name) => name.endsWith('.sql'))
      .map((name) => path.join('domain-migrations', domain, name)),
  ]
  const targetTables = new Set(targetFiles.flatMap(tableNamesFromSql))
  for (const table of tablesForDataDomainRouteReady(domain)) {
    assert(targetTables.has(table), `${domain}.${table} route_ready without target schema`)
  }
  for (const table of tablesForDataDomainShadowBackfill(domain)) {
    assert(targetTables.has(table), `${domain}.${table} shadow_ready without target schema`)
  }
}

const legacy = { kind: 'legacy' } as unknown as D1Database
const opsControlTables = [
  'maintenance_task_leases',
  'data_domain_cutovers',
  'data_domain_writer_epochs',
  'data_domain_table_writer_epochs',
  'data_domain_backfill_cursors',
  'data_domain_parity_checks',
]
assert(opsControlTables.every((table) => tablesForDataDomain('ops').includes(table)))
assert(opsControlTables.every((table) => !tablesForDataDomainShadowBackfill('ops').includes(table)))
const opsRuntimeTables = [
  'pipeline_runs',
  'canonical_run_heads',
  'run_artifacts',
  'artifact_cleanup_cursors',
  'artifact_cleanup_dlq',
  'compute_profile_events',
  'compute_efficiency_reports',
  'cost_events',
]
assert(opsRuntimeTables.every((table) => tablesForDataDomainShadowBackfill('ops').includes(table)))
assert(!tablesForDataDomainShadowBackfill('learning').includes('entry_model_replay_reports'))
const domainNativeLearningTables = [
  'price_horizon_labels_v2',
  'price_horizon_label_rejections_v2',
  'canonical_selection_outcomes_v1',
  'strategy_evidence_metrics_v1',
  'expected_return_owner_state_v2',
  'state_space_v2_runs',
  'state_space_v2_observations',
  'state_space_v2_evaluations',
  'pit_factor_shadow_daily_v1',
]
assert(domainNativeLearningTables.every((table) => tablesForDataDomain('learning').includes(table)))
assert(domainNativeLearningTables.every((table) => tablesForDataDomainRouteReady('learning').includes(table)))
assert(domainNativeLearningTables.every((table) => !tablesForDataDomainShadowBackfill('learning').includes(table)))
assert(!tablesForDataDomainShadowBackfill('market').includes('canonical_revenue_observations_v2'))
assert(tablesForDataDomain('market').includes('market_regime_state_history_v1'))
assert(tablesForDataDomainRouteReady('market').includes('market_regime_state_history_v1'))
assert(!tablesForDataDomainShadowBackfill('market').includes('market_regime_state_history_v1'))
assert.equal(dataDomainForTable('evidence_session_eligibility_v1'), null, 'read-only views must not enter the physical table registry')
assert.equal(dataDomainForTable('strategy_evidence_observations_v1'), null, 'read-only views must not enter the physical table registry')
assert(tablesForDataDomain('ops').includes('price_horizon_projection_status_v2'))
assert(tablesForDataDomainRouteReady('ops').includes('price_horizon_projection_status_v2'))
assert(!tablesForDataDomainShadowBackfill('ops').includes('price_horizon_projection_status_v2'))

const assertParentBeforeChild = (domain: Parameters<typeof tablesForDataDomainShadowBackfill>[0], parent: string, child: string) => {
  const tables = tablesForDataDomainShadowBackfill(domain)
  assert(tables.indexOf(parent) >= 0, `missing parent ${parent}`)
  assert(tables.indexOf(child) >= 0, `missing child ${child}`)
  assert(tables.indexOf(parent) < tables.indexOf(child), `${parent} must precede ${child}`)
}
assertParentBeforeChild('ops', 'data_retention_policies', 'data_retention_runs')
assertParentBeforeChild('ops', 'data_retention_runs', 'data_retention_run_items')
assertParentBeforeChild('ops', 's12_structure_batch_runs', 's12_structure_batch_shards')
assertParentBeforeChild('ops', 'screener_funnel_runs', 'screener_funnel_items')
assertParentBeforeChild('execution', 'broker_execution_intents', 'broker_execution_legs')
assertParentBeforeChild('execution', 'broker_execution_legs', 'broker_execution_events')
assertParentBeforeChild('learning', 'active8_oof_cohorts', 'active8_oof_predictions')
assertParentBeforeChild('learning', 'allocator_ev_snapshot_runs', 'allocator_ev_feature_snapshot_staging')
assertParentBeforeChild('learning', 'model_artifact_registry', 'expected_return_artifact_payloads')
assertParentBeforeChild('learning', 'model_artifact_registry', 'model_champion_history')
assertParentBeforeChild('learning', 'expected_return_artifact_payloads', 'model_champion_pointers')
assertParentBeforeChild('learning', 'model_champion_history', 'model_champion_pointers')
assertParentBeforeChild('learning', 'strategy_marginal_edge_runs_v4', 'strategy_marginal_edge_dates_v4')
assertParentBeforeChild('learning', 'strategy_route_calibration_runs_v1', 'strategy_route_calibration_head_v1')

const schemaSql = fs.readFileSync('schema.sql', 'utf8')
for (const match of schemaSql.matchAll(/CREATE TABLE IF NOT EXISTS\s+([A-Za-z0-9_]+)\s*\(([\s\S]*?)\n\);/g)) {
  const child = match[1].toLowerCase()
  const childDomain = dataDomainForTable(child)
  if (!childDomain) continue
  const ownedTables = tablesForDataDomainShadowBackfill(childDomain)
  if (!ownedTables.includes(child)) continue
  for (const reference of match[2].matchAll(/REFERENCES\s+([A-Za-z0-9_]+)/gi)) {
    const parent = reference[1].toLowerCase()
    if (dataDomainForTable(parent) === childDomain && ownedTables.includes(parent)) {
      assertParentBeforeChild(childDomain, parent, child)
    }
  }
}

const market = { kind: 'market' } as unknown as D1Database
const shadowEnv = { DB: legacy, MARKET_DB: market }
assert.equal(databaseForDataDomain(shadowEnv, 'market'), legacy)
assert.equal(shadowDatabaseForDataDomain(shadowEnv, 'market'), market)
assert(activeDataDomains({ MULTI_D1_ACTIVE_DOMAINS: ' market,ops ' }).has('ops'))
assert.deepEqual(invalidActiveDataDomains({ MULTI_D1_ACTIVE_DOMAINS: ' market,unknown,ops,bad ' }), ['unknown', 'bad'])
assert.equal(
  databaseForDataDomain({ ...shadowEnv, MULTI_D1_ACTIVE_DOMAINS: 'market' }, 'market'),
  market,
)
const learning = { kind: 'learning' } as unknown as D1Database
const learningActiveEnv = {
  DB: legacy,
  LEARNING_DB: learning,
  MULTI_D1_ACTIVE_DOMAINS: 'learning',
}
assert.equal(databaseForDataDomain(learningActiveEnv, 'learning'), learning)
assert.equal(databaseForTable(learningActiveEnv, 'paired_nav_unobserved_pairs_v1'), learning)
assert.equal(databaseForDataDomain(learningActiveEnv, 'market'), legacy)
const paperDb = { kind: 'paper' } as unknown as D1Database
const paperActiveEnv = {
  DB: legacy,
  PAPER_DB: paperDb,
  MULTI_D1_ACTIVE_DOMAINS: 'paper',
}
assert.equal(databaseForTable(paperActiveEnv, 'paper_orders'), paperDb)
assert.equal(databaseForTable(paperActiveEnv, 'pending_buy_runs'), paperDb)
assert.equal(databaseForTable(paperActiveEnv, 'exit_shadow_log'), paperDb)
assert.equal(dataDomainRoutingContractReady('execution'), true)
assert.equal(dataDomainProjectionContractReady('execution'), true)
assert.equal(dataDomainRoutingContractReady('paper'), true)
assert.equal(dataDomainProjectionContractReady('paper'), true)
assert.equal(dataDomainRoutingContractReady('core'), true)
assert.equal(dataDomainProjectionContractReady('core'), true)
assert.equal(dataDomainRoutingContractReady('market'), true)
assert.equal(dataDomainProjectionContractReady('market'), true)
assert.equal(tableOwnershipMetadata('stock_analysis_reports')?.route_ready, true)
assert(LEGACY_CONTROL_PLANE_TABLES.has('data_domain_cutovers'))
const legacyControlDb = {} as D1Database
assert.equal(databaseForTable({ DB: legacyControlDb }, 'data_domain_cutovers'), legacyControlDb)
assert(!tablesForDataDomainShadowBackfill('ops').includes('data_domain_cutovers'))

assert.equal(MULTI_D1_STRICT_ROUTING_READY, false)
assert.equal(MULTI_D1_PROJECTION_CONTRACT_READY, false)
assert.equal(MULTI_D1_ROUTING_CONTRACT_GATES.direct_legacy_db_paths_closed, true)
assert.equal(MULTI_D1_ROUTING_CONTRACT_GATES.writer_quiescence_shared_epoch_cas, false)
assert.equal(MULTI_D1_PROJECTION_CONTRACT_GATES.typed_outbox_producers_wired, false)
assert.throws(
  () => databaseForDataDomain({ ...shadowEnv, MULTI_D1_STRICT: 'true' }, 'market'),
  /multi_d1_strict_active_domains_missing/,
)
assert.equal(resolveDataDomainRoute({
  domain: 'market', activeDomains: new Set(['market']), strictRequested: true, routingReady: true,
}), 'domain')
assert.equal(resolveDataDomainRoute({
  domain: 'learning', activeDomains: new Set(['market']), strictRequested: true, routingReady: true,
}), 'legacy')
assert.throws(() => resolveDataDomainRoute({
  domain: 'market', activeDomains: new Set(), strictRequested: true, routingReady: true,
}), /multi_d1_strict_active_domains_missing/)
assert.throws(() => resolveDataDomainRoute({
  domain: 'market', activeDomains: new Set(['market']), invalidDomains: ['unknown'], strictRequested: false, routingReady: true,
}), /multi_d1_active_domain_invalid:unknown/)
