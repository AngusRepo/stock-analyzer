import { createHash } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'
import { captureWorkerDeployGuard, assertWorkerDeployGuardUnchanged, runD1Read, createD1RetryBudget } from './worker_deploy_preflight.mjs'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const workerDir = join(root, 'worker')
const manifestPath = join(root, 'infra', 'gcp-scheduler-jobs.json')
const wranglerCli = join(workerDir, 'node_modules', 'wrangler', 'bin', 'wrangler.js')

function run(command, args, options = {}) {
  // Controller D1 identity and Worker deployment OAuth have separate scopes.
  // Keep the database token confined to D1 subprocesses.
  const environment = { ...process.env }
  delete environment.STOCKVISION_D1_API_TOKEN
  if (args.includes('d1') && args.includes('execute') && process.env.STOCKVISION_D1_API_TOKEN) {
    environment.CLOUDFLARE_API_TOKEN = process.env.STOCKVISION_D1_API_TOKEN
  }
  const result = spawnSync(command, args, {
    cwd: options.cwd ?? root,
    encoding: 'utf8',
    shell: options.shell ?? false,
    stdio: options.capture ? ['ignore', 'pipe', 'pipe'] : 'inherit',
    env: environment,
    timeout: options.timeoutMs,
  })
  if (result.error) throw result.error
  if (result.status !== 0) {
    const detail = options.capture ? `${result.stdout ?? ''}${result.stderr ?? ''}`.trim() : ''
    throw new Error(`${command} exited ${result.status}${detail ? `: ${detail}` : ''}`)
  }
  return options.capture ? String(result.stdout).trim() : ''
}

const productionBranch = String(process.env.PRODUCTION_BRANCH ?? '').trim()
if (!productionBranch) throw new Error('PRODUCTION_BRANCH is required')

const sourceSha = run('git', ['rev-parse', 'HEAD'], { capture: true })
const sourceBranch = run('git', ['branch', '--show-current'], { capture: true })
if (!sourceBranch || sourceBranch !== productionBranch) {
  throw new Error(`source branch ${sourceBranch || '<detached>'} does not match PRODUCTION_BRANCH=${productionBranch}`)
}

const canonicalProductionBranch = String(process.env.CANONICAL_PRODUCTION_BRANCH ?? 'main').trim()
const allowNonMainProductionDeploy = process.env.ALLOW_NON_MAIN_PRODUCTION_DEPLOY === '1'
const canonicalRemoteRef = `refs/remotes/origin/${canonicalProductionBranch}`
const canonicalSourceSha = run('git', ['rev-parse', canonicalRemoteRef], { capture: true })
if (productionBranch === canonicalProductionBranch) {
  if (sourceSha !== canonicalSourceSha) {
    throw new Error(`canonical production deploy requires HEAD=${canonicalRemoteRef} (${canonicalSourceSha}), got ${sourceSha}`)
  }
} else {
  if (!allowNonMainProductionDeploy) {
    throw new Error(`non-canonical production branch ${productionBranch} is blocked; merge to ${canonicalProductionBranch} first`)
  }
  run('git', ['merge-base', '--is-ancestor', canonicalRemoteRef, sourceSha])
}

const dirty = run('git', ['status', '--porcelain', '--untracked-files=all', '--', 'worker', 'infra/gcp-scheduler-jobs.json', 'scripts/deploy_worker_with_provenance.mjs', 'scripts/worker_deploy_preflight.mjs'], { capture: true })
if (dirty) throw new Error(`Worker deployment inputs are dirty:\n${dirty}`)
if (!existsSync(manifestPath)) throw new Error(`missing scheduler manifest: ${manifestPath}`)
if (!existsSync(wranglerCli)) throw new Error('locked Worker Wrangler is missing; run npm ci in worker')

const schedulerSha256 = createHash('sha256').update(readFileSync(manifestPath)).digest('hex')
const guardOptions = { run, sourceSha, canonicalProductionBranch, productionBranch }
const productionGuard = await captureWorkerDeployGuard(guardOptions)
const d1RetryBudget = createD1RetryBudget()

// Code admission depends on the domain-native ticket authority. Remote D1
// migrations remain explicit, so deploy must fail closed until Ops 0011 has
// already been applied and read back.
runD1Read(run, process.execPath, [
  wranglerCli,
  'd1',
  'execute',
  'stockvision-ops-db',
  '--remote',
  '--command',
  'SELECT ticket_id FROM scheduler_execution_tickets_v1 LIMIT 0;',
], { cwd: workerDir }, { budget: d1RetryBudget })
// Reviewed retention code requires explicit schema application before code admission.
for (const [database, query] of [
  ['stockvision-core-db','SELECT date,schema_version,status,known_score,upper_score,json,checksum FROM market_risk_quality_v1 LIMIT 0;'],
  ['stockvision-market-db','SELECT run_date,state_checksum,state_json,computed_at,recorded_at FROM market_regime_state_revisions_v1 LIMIT 0;'],
  ['stockvision-market-db','SELECT pool_definition FROM screener_momentum_snapshots LIMIT 0;'],
  ['stockvision-paper-db','SELECT account_id,trade_date,peak_nav,last_nav,halted,updated_at FROM paper_intraday_nav_risk_v1 LIMIT 0;'],
  ['stockvision-ops-db', 'SELECT artifact_id,owner_id,lease_until,next_attempt_at,status FROM artifact_deletion_claims_v1 LIMIT 0;'],
  ['stockvision-learning-db', 'SELECT artifact_id,source_checksum,projection_checksum FROM s12_replay_cold_batches_v1 LIMIT 0; SELECT id,row_checksum,producer_checksum FROM s12_replay_cold_identities_v1 LIMIT 0; SELECT signal_date,outcome_known_date,cost_bps FROM s12_replay_cold_rewards_v1 JOIN s12_replay_cold_batches_v1 USING(artifact_id) LIMIT 0;'],
]) {
  runD1Read(run, process.execPath, [wranglerCli, 'd1', 'execute', database, '--remote', '--command', query], { cwd: workerDir }, { budget: d1RetryBudget })
}
// The bounded allocator reference owner must never scan all inactive history.
// A namesake nonpartial index is not an equivalent migration.
const allocatorIndexState = JSON.parse(runD1Read(run, process.execPath, [
  wranglerCli, 'd1', 'execute', 'stockvision-ops-db', '--remote', '--json', '--command',
  "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_allocator_forecast_active_refs_v1';",
], { cwd: workerDir, capture: true }, { budget: d1RetryBudget }))
const allocatorIndexSql = String(allocatorIndexState?.[0]?.results?.[0]?.sql ?? '').replace(/\s/g, '').toLowerCase()
if (!Array.isArray(allocatorIndexState) || allocatorIndexState.length !== 1
  || allocatorIndexState[0]?.success !== true || allocatorIndexState[0]?.results?.length !== 1
  || !allocatorIndexSql.includes('onartifact_hard_references(owner_id,artifact_id)')
  || !allocatorIndexSql.endsWith("whereowner_type='allocator_ev_forecast_run'andactive=1")) {
  throw new Error('allocator forecast Ops0021 partial index missing or incompatible')
}
// Slow schema gates must not let another session's release be overwritten.
await assertWorkerDeployGuardUnchanged(productionGuard, guardOptions)
run(process.execPath, [
  wranglerCli, 'deploy', '--strict',
  '--tag', sourceSha,
  '--message', `source=${sourceSha},scheduler=${schedulerSha256}`,
], { cwd: workerDir })

// ============================================================================
// Card #955 Item B (955-tool active CI/CD) — Additive PG-Native SQL Constants
// ============================================================================

export const DEPLOY_PREFLIGHT_OPS_TICKETS_PG_SQL =
  'SELECT ticket_id FROM ops.scheduler_execution_tickets_v1 ORDER BY ticket_id ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_CORE_MARKET_RISK_QUALITY_PG_SQL =
  'SELECT date, schema_version, status, known_score, upper_score, json, checksum FROM core.market_risk_quality_v1 ORDER BY date ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_MARKET_REGIME_REVISIONS_PG_SQL =
  'SELECT run_date, state_checksum, state_json, computed_at, recorded_at FROM market.market_regime_state_revisions_v1 ORDER BY run_date ASC, state_checksum ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_MARKET_MOMENTUM_POOL_DEF_PG_SQL =
  'SELECT pool_definition FROM market.screener_momentum_snapshots ORDER BY date ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_PAPER_INTRADAY_NAV_RISK_PG_SQL =
  'SELECT account_id, trade_date, peak_nav, last_nav, halted, updated_at FROM paper.paper_intraday_nav_risk_v1 ORDER BY account_id ASC, trade_date ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_OPS_ARTIFACT_DELETION_CLAIMS_PG_SQL =
  'SELECT artifact_id, owner_id, lease_until, next_attempt_at, status FROM ops.artifact_deletion_claims_v1 ORDER BY artifact_id ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_LEARNING_S12_COLD_BATCHES_PG_SQL =
  'SELECT artifact_id, source_checksum, projection_checksum FROM learning.s12_replay_cold_batches_v1 ORDER BY artifact_id ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_LEARNING_S12_COLD_IDENTITIES_PG_SQL =
  'SELECT id, row_checksum, producer_checksum FROM learning.s12_replay_cold_identities_v1 ORDER BY id ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_LEARNING_S12_COLD_REWARDS_PG_SQL =
  'SELECT r.signal_date, r.outcome_known_date, b.cost_bps FROM learning.s12_replay_cold_rewards_v1 r JOIN learning.s12_replay_cold_batches_v1 b USING (artifact_id) ORDER BY r.artifact_id ASC, r.signal_date ASC, r.outcome_known_date ASC, r.engine_signature ASC LIMIT 0'

export const DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL = `
SELECT pg_catalog.pg_get_indexdef(i.indexrelid) AS sql
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = tc.relnamespace
 WHERE n.nspname = 'ops'
   AND tc.relname = 'artifact_hard_references'
   AND ic.relname = 'idx_allocator_forecast_active_refs_v1'
   AND i.indisvalid
`.trim()

export function isValidAllocatorForecastIndexPgDef(indexdef) {
  const normalized = String(indexdef ?? '').replace(/\s+/g, ' ').trim().toLowerCase()
  // Exact tail, like the D1 check: an extra predicate or `active = 10` is a different partial index.
  return normalized.startsWith('create index idx_allocator_forecast_active_refs_v1 on ops.artifact_hard_references ')
    && normalized.endsWith(
      "(owner_id, artifact_id) where ((owner_type = 'allocator_ev_forecast_run'::text) and (active = 1))",
    )
}
