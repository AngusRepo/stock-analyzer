import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { tablesForDataDomainRouteReady } from './dataDomainRegistry'

const wrangler = fs.readFileSync('wrangler.toml', 'utf8')
const expected: Record<string, string> = {
  DB: 'migrations',
  MARKET_DB: 'domain-migrations/market',
  LEARNING_DB: 'domain-migrations/learning',
  OPS_DB: 'domain-migrations/ops',
  CORE_DB: 'domain-migrations/core',
  EXECUTION_DB: 'domain-migrations/execution',
  PAPER_DB: 'domain-migrations/paper',
  RESEARCH_DB: 'domain-migrations/research',
}

for (const [binding, migrationsDir] of Object.entries(expected)) {
  const block = wrangler.match(new RegExp(`\\[\\[d1_databases\\]\\][\\s\\S]*?binding = "${binding}"[\\s\\S]*?(?=\\n\\[\\[|$)`))?.[0]
  assert(block, `missing D1 binding ${binding}`)
  assert.match(block, new RegExp(`migrations_dir = "${migrationsDir.replaceAll('/', '\\/')}"`))
}

const execution = fs.readFileSync('domain-migrations/execution/0001_execution_baseline.sql', 'utf8')
const paper = fs.readFileSync('domain-migrations/paper/0001_paper_baseline.sql', 'utf8')
const learningBaseline = fs.readFileSync('domain-migrations/learning/0001_learning_baseline.sql', 'utf8')
const executionCutoverProbe = fs.readFileSync('domain-migrations/execution/0002_data_domain_cutover_probe_canary.sql', 'utf8')
const learningCutoverProbe = fs.readFileSync('domain-migrations/learning/0013_data_domain_cutover_probe_canary.sql', 'utf8')
const paperCutoverProbe = fs.readFileSync('domain-migrations/paper/0002_data_domain_cutover_probe_canary.sql', 'utf8')
const coreCutoverProbe = fs.readFileSync('domain-migrations/core/0003_data_domain_cutover_probe_canary.sql', 'utf8')
const coreMarketRiskV2 = fs.readFileSync('domain-migrations/core/0004_market_risk_extended_columns.sql', 'utf8')
const coreStocksLifecycle = fs.readFileSync('domain-migrations/core/0005_stocks_lifecycle_columns.sql', 'utf8')
const coreDailyRecommendationIndustry = fs.readFileSync('domain-migrations/core/0006_daily_recommendations_industry.sql', 'utf8')
const marketCutoverProbe = fs.readFileSync('domain-migrations/market/0003_data_domain_cutover_probe_canary.sql', 'utf8')
const marketLegacySchemaAlignment = fs.readFileSync('domain-migrations/market/0004_legacy_schema_alignment.sql', 'utf8')
const researchCutoverProbe = fs.readFileSync('domain-migrations/research/0003_data_domain_cutover_probe_canary.sql', 'utf8')
const learningIncremental = fs.readFileSync('domain-migrations/learning/0002_learning_policy_evidence.sql', 'utf8')
const learningForwardExtension = fs.readFileSync('domain-migrations/learning/0003_learning_active8_forward_extension.sql', 'utf8')
const learningGaShadow = fs.readFileSync('domain-migrations/learning/0037_ga_optimizer_prospective_shadow_v1.sql', 'utf8')
const opsIncremental = fs.readFileSync('domain-migrations/ops/0002_ops_retention_s12_pit.sql', 'utf8')
for (const table of [
  'strategy_production_policy_history_v1',
  'expected_return_shadow_evaluation_packets',
  'adaptive_meta_policy_decisions',
  'active8_oof_freshness_sla',
  'strategy_adaptive_policy_history_v2',
]) assert.match(learningIncremental, new RegExp(`CREATE TABLE IF NOT EXISTS ${table}`))
assert.match(learningForwardExtension, /CREATE TABLE IF NOT EXISTS active8_oof_forward_extension_coverage/)
for (const table of [
  'ga_optimizer_shadow_candidates_v1',
  'ga_optimizer_shadow_daily_evidence_v1',
  'ga_optimizer_shadow_runs_v1',
]) assert.match(learningGaShadow, new RegExp(`CREATE TABLE IF NOT EXISTS ${table}`))
assert.match(learningGaShadow, /production_effect INTEGER NOT NULL DEFAULT 0 CHECK\(production_effect=0\)/)
assert.match(learningGaShadow, /UNIQUE\(shadow_id, snapshot_business_date\)/)
for (const domain of ['core', 'market', 'ops', 'execution', 'paper', 'research']) {
  const schema = fs.readFileSync(`domain-schemas/${domain}.sql`, 'utf8')
  for (const table of [
    'ga_optimizer_shadow_candidates_v1',
    'ga_optimizer_shadow_daily_evidence_v1',
    'ga_optimizer_shadow_runs_v1',
  ]) assert.doesNotMatch(schema, new RegExp(`CREATE TABLE IF NOT EXISTS ${table}`))
}
for (const table of [
  'data_retention_cursors',
  'data_retention_run_items',
  's12_structure_batch_runs',
  's12_structure_batch_shards',
  'sector_flow_pit_rebuild_runs_v1',
]) assert.match(opsIncremental, new RegExp(`CREATE TABLE IF NOT EXISTS ${table}`))

assert.match(
  learningBaseline,
  /CREATE TABLE IF NOT EXISTS strategy_decision_log[\s\S]*created_at[\s\S]*context_id[\s\S]*evidence_artifact_id[\s\S]*evaluable[\s\S]*evaluation_contract_version/,
)

assert.equal((execution.match(/CREATE TABLE IF NOT EXISTS broker_/g) ?? []).length, 3)
assert.equal((paper.match(/CREATE TABLE IF NOT EXISTS paper_/g) ?? []).length, 11)
assert.match(paper, /CREATE TABLE IF NOT EXISTS paper_execution_events/)
assert.match(paper, /CREATE TABLE IF NOT EXISTS paper_daily_snapshots/)

assert.match(executionCutoverProbe, /CREATE TABLE IF NOT EXISTS data_domain_cutover_probe_canary/)
assert.match(executionCutoverProbe, /CHECK\(domain = 'execution'\)/)
assert.match(paperCutoverProbe, /CREATE TABLE IF NOT EXISTS data_domain_cutover_probe_canary/)
assert.match(learningCutoverProbe, /CREATE TABLE IF NOT EXISTS data_domain_cutover_probe_canary/)
assert.match(learningCutoverProbe, /CHECK\(domain = 'learning'\)/)
assert.match(paperCutoverProbe, /CHECK\(domain = 'paper'\)/)
assert.match(coreDailyRecommendationIndustry, /ALTER TABLE daily_recommendations ADD COLUMN industry TEXT/)
assert.match(marketLegacySchemaAlignment, /ALTER TABLE financials ADD COLUMN operating_income REAL/)
assert.match(marketLegacySchemaAlignment, /ALTER TABLE stock_prices ADD COLUMN avg_price REAL/)
assert.match(marketLegacySchemaAlignment, /ALTER TABLE sector_flow ADD COLUMN taxonomy_snapshot_id TEXT/)
assert.match(marketLegacySchemaAlignment, /available_date TEXT NOT NULL/)
assert.match(marketLegacySchemaAlignment, /lineage_json TEXT NOT NULL/)
assert.match(marketLegacySchemaAlignment, /as_of_date TEXT NOT NULL/)

for (const column of [
  'source',
  'pinned',
  'listed_date',
  'delisted_date',
  'delist_reason',
]) {
  assert.match(coreStocksLifecycle, new RegExp(`ALTER TABLE stocks ADD COLUMN ${column}`))
}

for (const column of [
  'adl_value',
  'adl_trend',
  'margin_maintenance_rate',
  'bull_alignment_count',
  'bull_alignment_pct',
]) {
  assert.match(coreMarketRiskV2, new RegExp(`ALTER TABLE market_risk ADD COLUMN ${column}`))
}

for (const [domain, migration] of [
  ['core', coreCutoverProbe],
  ['market', marketCutoverProbe],
  ['research', researchCutoverProbe],
] as const) {
  assert.match(migration, /CREATE TABLE IF NOT EXISTS data_domain_cutover_probe_canary/)
  assert.match(migration, new RegExp(`CHECK\\(domain = '${domain}'\\)`))
}
// Storage health (storageReadiness.inspectDomain) marks a split domain ready only when every
// route-ready registry table exists. Applying the domain migrations in order must therefore
// create all of them; a registry entry without a migration would block storage producers.
for (const domain of ['execution', 'paper'] as const) {
  const dir = path.join('domain-migrations', domain)
  const db = new DatabaseSync(':memory:')
  for (const file of fs.readdirSync(dir).filter((name) => name.endsWith('.sql')).sort()) {
    db.exec(fs.readFileSync(path.join(dir, file), 'utf8'))
  }
  const present = new Set(
    db.prepare("SELECT name FROM sqlite_schema WHERE type='table'").all()
      .map((row) => String((row as { name: string }).name)),
  )
  const missing = tablesForDataDomainRouteReady(domain).filter((table) => !present.has(table))
  assert.deepEqual(missing, [], `${domain}: route-ready registry tables not created by domain-migrations/${domain}`)
}
// learning predictions: a database built from domain-migrations/learning and one built from
// domain-schemas/learning.sql have the same columns in the same order as prod, where signal_raw
// (written and read by Worker and controller) is the last column (learning 0080).
{
  const predictionColumns = (db: DatabaseSync) =>
    db.prepare("SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info('predictions')").all()
      .map((row) => ({ ...row }))
  const migrated = new DatabaseSync(':memory:')
  const dir = path.join('domain-migrations', 'learning')
  for (const file of fs.readdirSync(dir).filter((name) => name.endsWith('.sql')).sort()) {
    migrated.exec(fs.readFileSync(path.join(dir, file), 'utf8'))
  }
  const declared = new DatabaseSync(':memory:')
  declared.exec(fs.readFileSync('domain-schemas/learning.sql', 'utf8'))
  const columns = predictionColumns(migrated)
  assert.deepEqual(columns, predictionColumns(declared))
  assert.deepEqual(columns.at(-1), { name: 'signal_raw', type: 'TEXT', notnull: 0, dflt_value: null, pk: 0 })
  assert.equal(columns.at(-2)?.name, 'created_at')
}
console.log('domain migration layout contract passed')
