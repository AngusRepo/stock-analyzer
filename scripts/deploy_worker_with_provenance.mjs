import { createHash } from 'node:crypto'
import { existsSync, readFileSync, realpathSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { spawnSync } from 'node:child_process'
import {
  captureWorkerDeployGuard,
  assertWorkerDeployGuardUnchanged,
  runD1Read,
  createD1RetryBudget,
  resolvePgCutoverDomains,
  runPgPreflightQuery,
} from './worker_deploy_preflight.mjs'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const workerDir = join(root, 'worker')
const manifestPath = join(root, 'infra', 'gcp-scheduler-jobs.json')
const retiredDomainsPath = join(root, 'scripts', 'd1', 'retired_domains.json')
const wranglerCli = join(workerDir, 'node_modules', 'wrangler', 'bin', 'wrangler.js')

// ============================================================================
// Card #955 Item B & Card #74 P2 (PR #985 SA #2) — PG-Native Preflight SQL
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

export const DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS = Object.freeze([
  'artifact_delete_identity_frozen_v1',
  'artifact_delete_claim_no_delete_v1',
  'artifact_delete_claim_no_replace_v1',
  'artifact_delete_new_reference_v1',
  'artifact_delete_reactivate_reference_v1',
])

export const DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS_PG_SQL = `
SELECT t.tgname
  FROM pg_catalog.pg_trigger t
  JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'ops'
   AND NOT t.tgisinternal
   AND t.tgenabled <> 'D'
   AND t.tgname IN (
     'artifact_delete_identity_frozen_v1',
     'artifact_delete_claim_no_delete_v1',
     'artifact_delete_claim_no_replace_v1',
     'artifact_delete_new_reference_v1',
     'artifact_delete_reactivate_reference_v1'
   )
 ORDER BY t.tgname ASC
`.trim()

export const DEPLOY_PREFLIGHT_CORE_STOCKS_TRIGGER_PG_SQL = `
SELECT t.tgname
  FROM pg_catalog.pg_trigger t
  JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'core'
   AND c.relname = 'stocks'
   AND NOT t.tgisinternal
   AND t.tgenabled <> 'D'
   AND t.tgname = 'stocks_listing_capture_conflict'
 ORDER BY t.tgname ASC
`.trim()

export function buildDomainInvalidIndexesPgSql(domain) {
  if (!/^[a-z_]+$/.test(domain)) {
    throw new Error(`invalid PG schema name for invalid-index check: ${domain}`)
  }
  return `
SELECT n.nspname || '.' || ic.relname
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = ic.relnamespace
 WHERE n.nspname = '${domain}'
   AND NOT i.indisvalid
 ORDER BY ic.relname ASC
`.trim()
}

export function isValidAllocatorForecastIndexPgDef(indexdef) {
  const normalized = String(indexdef ?? '').replace(/\s+/g, ' ').trim().toLowerCase()
  // Exact tail, like the D1 check: an extra predicate or `active = 10` is a different partial index.
  return normalized.startsWith('create index idx_allocator_forecast_active_refs_v1 on ops.artifact_hard_references ')
    && normalized.endsWith(
      "(owner_id, artifact_id) where ((owner_type = 'allocator_ev_forecast_run'::text) and (active = 1))",
    )
}

export const PG_DOMAIN_TABLE_PROBES = Object.freeze({
  ops: Object.freeze([
    DEPLOY_PREFLIGHT_OPS_TICKETS_PG_SQL,
    DEPLOY_PREFLIGHT_OPS_ARTIFACT_DELETION_CLAIMS_PG_SQL,
  ]),
  core: Object.freeze([
    DEPLOY_PREFLIGHT_CORE_MARKET_RISK_QUALITY_PG_SQL,
  ]),
  market: Object.freeze([
    DEPLOY_PREFLIGHT_MARKET_REGIME_REVISIONS_PG_SQL,
    DEPLOY_PREFLIGHT_MARKET_MOMENTUM_POOL_DEF_PG_SQL,
  ]),
  paper: Object.freeze([
    DEPLOY_PREFLIGHT_PAPER_INTRADAY_NAV_RISK_PG_SQL,
  ]),
  learning: Object.freeze([
    DEPLOY_PREFLIGHT_LEARNING_S12_COLD_BATCHES_PG_SQL,
    DEPLOY_PREFLIGHT_LEARNING_S12_COLD_IDENTITIES_PG_SQL,
    DEPLOY_PREFLIGHT_LEARNING_S12_COLD_REWARDS_PG_SQL,
  ]),
})

const D1_RETENTION_PROBES = Object.freeze([
  ['core', 'stockvision-core-db', 'SELECT date,schema_version,status,known_score,upper_score,json,checksum FROM market_risk_quality_v1 LIMIT 0;'],
  ['market', 'stockvision-market-db', 'SELECT run_date,state_checksum,state_json,computed_at,recorded_at FROM market_regime_state_revisions_v1 LIMIT 0;'],
  ['market', 'stockvision-market-db', 'SELECT pool_definition FROM screener_momentum_snapshots LIMIT 0;'],
  ['paper', 'stockvision-paper-db', 'SELECT account_id,trade_date,peak_nav,last_nav,halted,updated_at FROM paper_intraday_nav_risk_v1 LIMIT 0;'],
  ['ops', 'stockvision-ops-db', 'SELECT artifact_id,owner_id,lease_until,next_attempt_at,status FROM artifact_deletion_claims_v1 LIMIT 0;'],
  ['learning', 'stockvision-learning-db', 'SELECT artifact_id,source_checksum,projection_checksum FROM s12_replay_cold_batches_v1 LIMIT 0; SELECT id,row_checksum,producer_checksum FROM s12_replay_cold_identities_v1 LIMIT 0; SELECT signal_date,outcome_known_date,cost_bps FROM s12_replay_cold_rewards_v1 JOIN s12_replay_cold_batches_v1 USING(artifact_id) LIMIT 0;'],
])

export function verifyPgDomainPreflight(domain, { runPgQuery }) {
  const tableProbes = PG_DOMAIN_TABLE_PROBES[domain] ?? []
  for (const sql of tableProbes) {
    runPgQuery(sql)
  }

  // Every PG-cutover domain must have zero invalid indexes (`pg_index.indisvalid = false`).
  const invalidRaw = String(runPgQuery(buildDomainInvalidIndexesPgSql(domain)) ?? '').trim()
  if (invalidRaw) {
    const invalidList = invalidRaw.split(/\r?\n/).map(s => s.trim()).filter(Boolean)
    if (invalidList.length > 0) {
      throw new Error(`PG preflight failed for domain ${domain}: invalid index(es) present: ${invalidList.join(', ')}`)
    }
  }

  if (domain === 'ops') {
    const idxOut = String(runPgQuery(DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL) ?? '').trim()
    const idxLines = idxOut.split(/\r?\n/).map(s => s.trim()).filter(Boolean)
    if (idxLines.length !== 1 || !isValidAllocatorForecastIndexPgDef(idxLines[0])) {
      throw new Error('PG preflight failed for domain ops: allocator forecast Ops0021 partial index missing, invalid, or incompatible')
    }
    const trgOut = String(runPgQuery(DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS_PG_SQL) ?? '').trim()
    const foundTriggers = new Set(trgOut.split(/\r?\n/).map(s => s.trim()).filter(Boolean))
    const missingTriggers = DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS.filter(t => !foundTriggers.has(t))
    if (missingTriggers.length > 0) {
      throw new Error(`PG preflight failed for domain ops: required active trigger(s) missing: ${missingTriggers.join(', ')}`)
    }
  }

  if (domain === 'core') {
    const trgOut = String(runPgQuery(DEPLOY_PREFLIGHT_CORE_STOCKS_TRIGGER_PG_SQL) ?? '').trim()
    const found = trgOut.split(/\r?\n/).map(s => s.trim()).filter(Boolean)
    if (!found.includes('stocks_listing_capture_conflict')) {
      throw new Error('PG preflight failed for domain core: required active trigger stocks_listing_capture_conflict missing')
    }
  }
}

export function runWorkerSchemaPreflight({
  run,
  pgDomains = new Set(),
  d1RetryBudget = createD1RetryBudget(),
  cwd = workerDir,
  wrangler = wranglerCli,
  runPgQuery = (sql) => runPgPreflightQuery(run, sql, { cwd }),
} = {}) {
  // Code admission depends on the domain-native ticket authority. Remote D1
  // migrations remain explicit, so deploy must fail closed until Ops 0011 has
  // already been applied and read back (or PG ops when cut over to pg_native).
  if (!pgDomains.has('ops')) {
    runD1Read(run, process.execPath, [
      wrangler,
      'd1',
      'execute',
      'stockvision-ops-db',
      '--remote',
      '--command',
      'SELECT ticket_id FROM scheduler_execution_tickets_v1 LIMIT 0;',
    ], { cwd }, { budget: d1RetryBudget })
  }

  // Reviewed retention code requires explicit schema application before code admission.
  for (const [domain, database, query] of D1_RETENTION_PROBES) {
    if (pgDomains.has(domain)) continue
    runD1Read(run, process.execPath, [wrangler, 'd1', 'execute', database, '--remote', '--command', query], { cwd }, { budget: d1RetryBudget })
  }

  // The bounded allocator reference owner must never scan all inactive history.
  // A namesake nonpartial index is not an equivalent migration.
  if (!pgDomains.has('ops')) {
    const allocatorIndexState = JSON.parse(runD1Read(run, process.execPath, [
      wrangler, 'd1', 'execute', 'stockvision-ops-db', '--remote', '--json', '--command',
      "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_allocator_forecast_active_refs_v1';",
    ], { cwd, capture: true }, { budget: d1RetryBudget }))
    const allocatorIndexSql = String(allocatorIndexState?.[0]?.results?.[0]?.sql ?? '').replace(/\s/g, '').toLowerCase()
    if (!Array.isArray(allocatorIndexState) || allocatorIndexState.length !== 1
      || allocatorIndexState[0]?.success !== true || allocatorIndexState[0]?.results?.length !== 1
      || !allocatorIndexSql.includes('onartifact_hard_references(owner_id,artifact_id)')
      || !allocatorIndexSql.endsWith("whereowner_type='allocator_ev_forecast_run'andactive=1")) {
      throw new Error('allocator forecast Ops0021 partial index missing or incompatible')
    }
  }

  // PR #985 SA #2 / Card #74 P2: domains cut over to PG verify tables, indexes (`indisvalid`),
  // partial-index definitions, and active triggers directly against PostgreSQL (fail-closed).
  for (const domain of ['ops', 'core', 'market', 'paper', 'learning']) {
    if (pgDomains.has(domain)) {
      verifyPgDomainPreflight(domain, { runPgQuery })
    }
  }
}

function run(command, args, options = {}) {
  // Controller D1 identity and Worker deployment OAuth have separate scopes.
  // Keep the database token confined to D1 subprocesses.
  const environment = { ...(options.env ?? process.env) }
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

async function main() {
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

  const dirty = run('git', ['status', '--porcelain', '--untracked-files=all', '--', 'worker', 'infra/gcp-scheduler-jobs.json', 'scripts/deploy_worker_with_provenance.mjs', 'scripts/worker_deploy_preflight.mjs', 'scripts/d1/retired_domains.json'], { capture: true })
  if (dirty) throw new Error(`Worker deployment inputs are dirty:\n${dirty}`)
  if (!existsSync(manifestPath)) throw new Error(`missing scheduler manifest: ${manifestPath}`)
  if (!existsSync(wranglerCli)) throw new Error('locked Worker Wrangler is missing; run npm ci in worker')

  const schedulerSha256 = createHash('sha256').update(readFileSync(manifestPath)).digest('hex')
  const guardOptions = { run, sourceSha, canonicalProductionBranch, productionBranch }
  const productionGuard = await captureWorkerDeployGuard(guardOptions)
  const pgDomains = resolvePgCutoverDomains({ retiredDomainsPath })

  runWorkerSchemaPreflight({ run, pgDomains })

  // Slow schema gates must not let another session's release be overwritten.
  await assertWorkerDeployGuardUnchanged(productionGuard, guardOptions)
  run(process.execPath, [
    wranglerCli, 'deploy', '--strict',
    '--tag', sourceSha,
    '--message', `source=${sourceSha},scheduler=${schedulerSha256}`,
  ], { cwd: workerDir })
}

// realpath: started through a symlinked checkout, argv[1] differs from import.meta.url and nothing would run.
if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  await main()
}
