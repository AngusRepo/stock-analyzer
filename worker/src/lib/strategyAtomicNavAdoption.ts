/** Original NAV authority -> original registry AND daily policy, one D1 batch.
 *
 * PG-native concurrency contract, Card #954 F4a: before executing
 * `buildNavPointerCompareAndSwapGuardPgSql` in this caller's READ COMMITTED tx,
 * acquire `PAIRED_NAV_PROMOTION_GUARD_LOCK_TIMEOUT_PG_SQL`,
 * `PAIRED_NAV_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL`, and
 * `PAIRED_NAV_PROMOTION_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL` (from
 * `pairedNavPromotionContext.ts`) so concurrent `learning:active8_bundle_promotion`
 * swaps cannot commit between guard evaluation and adoption commit.
 */
import type { Bindings } from '../types'
import type { StrategySpecRegistryRow } from './strategyLearning'
import { registryRowToStrategySpec } from './strategyLearning'
import { verifyNavPolicyPromotionEvidence, originalNavComparisonContext, navJournalFrontierGuard } from './pairedNavPromotionEvidence'
import { verifyNavCurrentContext, navPointerCompareAndSwapGuard, type NavCurrentConfigReader } from './pairedNavPromotionContext'
import { learningChampionPromotionLocks, withDomainTransaction } from './pgDomainTransaction'
import { readCurrentCanonicalAtomicPolicy } from './atomicStrategySource'
import { readNavRouteDependency } from './navRouteDependency'
import { paperExecutionNow } from './paperExecutionScope'
import { STRATEGY_PRODUCTION_FIREWALL_POLICY_ID } from './strategyProductionContributionFirewall'
import { captureStrategyWeightSource, replayStrategyWeightSource, STRATEGY_PRODUCTION_WEIGHT_KERNEL } from './strategyProductionWeightReplay'
import { prepareStrategyProductionPolicyWrite, verifyStrategyProductionPolicyRecord,
  sha256StrategyProductionPolicyPayload, type StrategyProductionPolicyHistoryRow } from './strategyProductionPolicyStore'
import { ATOMIC_NAV_RECEIPT_SCHEMA, atomicNavCanonical, atomicNavDigest, readAtomicNavPublication, atomicNavSupersessionPath } from './strategyAtomicNavReceipt'

type Row = Record<string, any>
const registrySql = `SELECT * FROM strategy_spec_registry WHERE status<>'retired' ORDER BY strategy_id,version`
const latestPolicySql = `SELECT * FROM strategy_production_policy_history_v1
  WHERE policy_id=? AND status='active' AND knowledge_cutoff_date<=?
  ORDER BY knowledge_cutoff_date DESC,created_at DESC,checksum DESC LIMIT 1`
const specsFor = (rows: StrategySpecRegistryRow[]) => rows.map(registryRowToStrategySpec)
  .sort((a, b) => a.id.localeCompare(b.id))
const sortedSpecs = (specs: any[]) => [...specs].sort((a, b) => a.id.localeCompare(b.id))
const same = (a: any, b: any) => atomicNavCanonical(a) === atomicNavCanonical(b)
const fail = (reason: string): never => { throw new Error('strategy_atomic_nav_' + reason) }
const registryRows = async (db: D1Database) => (await db.prepare(registrySql).all<StrategySpecRegistryRow>()).results ?? []
const receiptRow = (db: D1Database, checksum: string) => db.prepare(
  'SELECT * FROM strategy_atomic_nav_adoptions_v1 WHERE artifact_checksum=?').bind(checksum).first<Row>()

function rowGuard(db: D1Database, table: string, row: Row) {
  const keys = Object.keys(row)
  return db.prepare(`SELECT CASE WHEN EXISTS(SELECT 1 FROM ${table}
    WHERE ${keys.map(key => `${key} IS ?`).join(' AND ')})
    THEN 1 ELSE json('strategy_atomic_nav_source_changed') END`).bind(...keys.map(key => row[key]))
}

async function publication(db: D1Database, payload: Row, recovered: boolean) {
  const row = await receiptRow(db, payload.artifact_checksum)
  if (!row) fail('receipt_missing')
  const { receipt, policy } = await readAtomicNavPublication(db, row!)
  if (receipt.artifact_id !== payload.artifact_id) fail('receipt_identity_changed')
  const current = specsFor(await registryRows(db))
  const currentChecksum = await atomicNavDigest(current)
  const supersession = await atomicNavSupersessionPath(db, receipt.after_registry_checksum, currentChecksum)
  if (await atomicNavDigest(specsFor(await registryRows(db))) !== currentChecksum) fail('registry_changed_during_recovery')
  return { complete: true, status: 'completed', completion_scope: 'publication', owner: 'atomic_strategy',
    artifact_id: row!.artifact_id, artifact_checksum: row!.artifact_checksum,
    pointer_committed: true, serving_readers_verified: true, recovered_existing_commit: recovered,
    publication_receipt_checksum: row!.receipt_checksum, source: 'original_registry_and_policy_reader',
    publication_state: supersession.length ? 'superseded' : 'current',
    current_registry_checksum: currentChecksum, supersession_receipt_checksums: supersession,
    policy: { checksum: policy.checksum, knowledge_cutoff_date: policy.state.knowledge_cutoff_date,
      created_at: policy.created_at, weights: policy.state.strategy_weights },
    // The original serving reader uses created_at < next decision date. This
    // publication receipt does NOT assert that a screener has already run it.
    serving_activation_verified: false }
}

export async function adoptNavAtomicStrategy(db: D1Database, env: Bindings, request: Row,
  readCurrent: NavCurrentConfigReader, now = new Date()) {
  const observationClockOrigin = paperExecutionNow()
  const payload = structuredClone(request)
  if (!payload || typeof payload.artifact_id !== 'string' || !/^[a-f0-9]{64}$/.test(payload.artifact_checksum)) fail('identity_invalid')
  if (await receiptRow(db, payload.artifact_checksum)) return publication(db, payload, true)
  const { proof, gate, policyDefinition } = await verifyNavPolicyPromotionEvidence(db, env,
    { owner: 'atomic_strategy', payload },
    new Date(now.getTime() + Math.max(0, paperExecutionNow() - observationClockOrigin)))
  if (policyDefinition.weight_policy_version !== STRATEGY_PRODUCTION_WEIGHT_KERNEL
    || await atomicNavDigest(policyDefinition) !== payload.artifact_checksum
    || payload.artifact_id !== `atomic_strategy:${payload.artifact_checksum}`) fail('executable_policy_mismatch')
  const frozen = originalNavComparisonContext(proof)
  const currentSource = await readCurrentCanonicalAtomicPolicy(env, proof.asOfDate, now)
  if (!same(currentSource.policyContext.identity, frozen.configuration.atomic_policy_identity)
    || currentSource.policyContext.policy_checksum !== frozen.baseline_checksum) fail('current_recipe_changed')
  const routeDependency = await readNavRouteDependency(db, currentSource.source.inputs.options.promotedRouteCalibration)
  if (!routeDependency.matches) fail('route_changed')
  const rows = await registryRows(db)
  const specs = specsFor(rows)
  if (!specs.length || new Set(specs.map(spec => spec.id)).size !== specs.length
    || !same(specs, sortedSpecs(currentSource.policyContext.identity.specs))) fail('current_registry_changed')
  const prior = await db.prepare(latestPolicySql).bind(STRATEGY_PRODUCTION_FIREWALL_POLICY_ID, proof.asOfDate)
    .first<StrategyProductionPolicyHistoryRow>()
  if (!prior || !Number.isFinite(Date.parse(prior.created_at)) || Date.parse(prior.created_at) > now.getTime()) fail('current_policy_missing_or_future')
  const previous = await verifyStrategyProductionPolicyRecord(prior!, specs.map(spec => spec.id))
  if (previous.state.policy_id !== STRATEGY_PRODUCTION_FIREWALL_POLICY_ID) fail('legacy_policy_not_adoptable')
  const source = 'evidence_owner' in previous.state.evidence ? previous.state.evidence.evidence_owner?.weight_source : undefined
  if (!source || !same(sortedSpecs([...source.inputs.strategies]), specs)) fail('current_weight_source_changed')
  const replacement = policyDefinition.replacement
  if (!same(policyDefinition.candidate, specs.find(spec => spec.id === replacement.candidateId))
    || !same(policyDefinition.incumbent, specs.find(spec => spec.id === replacement.incumbentId))) fail('definition_registry_changed')
  const replay = await replayStrategyWeightSource(source!, replacement)
  const state = replay.state
  state.evidence.evidence_owner!.weight_source = await captureStrategyWeightSource(replay.inputs, state)
  state.canonical_payload = JSON.stringify({ ...JSON.parse(state.canonical_payload), evidence_owner: state.evidence.evidence_owner })
  const prepared = await prepareStrategyProductionPolicyWrite(db, state)
  const context = await verifyNavCurrentContext(db, proof, readCurrent, env)
  const after = sortedSpecs([...replay.inputs.strategies])
  const receipt = { schema_version: ATOMIC_NAV_RECEIPT_SCHEMA, artifact_id: payload.artifact_id,
    artifact_checksum: payload.artifact_checksum, policy_definition: policyDefinition, gate,
    before_registry_checksum: await atomicNavDigest(specs), after_registry_checksum: await atomicNavDigest(after),
    previous_policy_checksum: previous.checksum, policy_checksum: prepared.checksum,
    knowledge_cutoff_date: state.knowledge_cutoff_date,
    canonical_source_checksum: currentSource.source.source_checksum }
  const receiptJson = JSON.stringify(receipt)
  const statements = [navPointerCompareAndSwapGuard(db, proof, context, null), navJournalFrontierGuard(db, proof),
    ...routeDependency.statements,
    db.prepare(`SELECT CASE WHEN (SELECT COUNT(*) FROM strategy_spec_registry WHERE status<>'retired')=?
      THEN 1 ELSE json('strategy_atomic_nav_registry_count_changed') END`).bind(rows.length),
    ...rows.map(row => rowGuard(db, 'strategy_spec_registry', row)),
    rowGuard(db, 'strategy_production_policy_history_v1', prior!),
    db.prepare(`SELECT CASE WHEN (${latestPolicySql.replace('SELECT *', 'SELECT checksum')})=?
      THEN 1 ELSE json('strategy_atomic_nav_latest_policy_changed') END`)
      .bind(STRATEGY_PRODUCTION_FIREWALL_POLICY_ID, proof.asOfDate, previous.checksum),
    db.prepare(`UPDATE strategy_spec_registry SET status='active',promotion_status='production',updated_at=CURRENT_TIMESTAMP
      WHERE strategy_id=? AND version=? AND status='candidate' AND promotion_status='candidate' AND owner_type='strategy'`)
      .bind(replacement.candidateId, replacement.candidateVersion),
    db.prepare(`UPDATE strategy_spec_registry SET status='candidate',promotion_status='candidate',updated_at=CURRENT_TIMESTAMP
      WHERE strategy_id=? AND version=? AND status='active' AND promotion_status='production' AND owner_type='strategy'`)
      .bind(replacement.incumbentId, replacement.incumbentVersion),
    db.prepare(`SELECT CASE WHEN EXISTS(SELECT 1 FROM strategy_spec_registry WHERE strategy_id=? AND version=? AND status='active' AND promotion_status='production')
      AND EXISTS(SELECT 1 FROM strategy_spec_registry WHERE strategy_id=? AND version=? AND status='candidate' AND promotion_status='candidate')
      AND (SELECT COUNT(*) FROM strategy_spec_registry WHERE status='active')=?
      THEN 1 ELSE json('strategy_atomic_nav_roles_not_committed') END`)
      .bind(replacement.candidateId, replacement.candidateVersion, replacement.incumbentId, replacement.incumbentVersion,
        specs.filter(spec => spec.status === 'active').length),
    ...prepared.statements,
    db.prepare(`SELECT CASE WHEN (${latestPolicySql.replace('SELECT *', 'SELECT checksum')})=?
      THEN 1 ELSE json('strategy_atomic_nav_new_policy_not_current') END`)
      .bind(STRATEGY_PRODUCTION_FIREWALL_POLICY_ID, proof.asOfDate, prepared.checksum),
    db.prepare(`INSERT INTO strategy_atomic_nav_adoptions_v1
      (artifact_checksum,artifact_id,decision_checksum,policy_checksum,knowledge_cutoff_date,receipt_json,receipt_checksum)
      VALUES(?,?,?,?,?,?,?)`).bind(payload.artifact_checksum, payload.artifact_id, proof.decisionChecksum,
        prepared.checksum, state.knowledge_cutoff_date, receiptJson, await sha256StrategyProductionPolicyPayload(receiptJson)),
  ]
  const lastSource = await readCurrentCanonicalAtomicPolicy(env, proof.asOfDate, now)
  if (lastSource.source.source_checksum !== currentSource.source.source_checksum) fail('source_changed_before_commit')
  await verifyNavCurrentContext(db, proof, readCurrent, env)
  await withDomainTransaction(
    db,
    'learning',
    learningChampionPromotionLocks(['atomic_strategy', 'l4_alpha_ev'], { includeNavAdoption: true }),
    async () => {
      const result = await db.batch(statements)
      if (result.length !== statements.length || result.some(row => !row.success)) fail('publication_incomplete')
      await prepared.verifyCommitted()
    },
  )
  return publication(db, payload, false)
}

// Card #954 (P1 learning Phase 1 Batch 1): PG-native SQL constants (unwired; D1 SQL above unchanged)
// Phase 2 wiring notes:
// - Concurrency (SPEC 12/25 + CR r2 F6): execute STRATEGY_ATOMIC_NAV_LOCK_TIMEOUT_PG_SQL followed by
//   STRATEGY_ATOMIC_NAV_LOCK_PG_SQL (`learning:nav_adoption`, 64-bit hashtextextended) as the
//   standalone first lock of the READ COMMITTED transaction before all registry/route/policy guards
//   and writes. Shared with strategyRouteNavAdoption.ts and strategyRouteCalibration.ts because
//   strategy adoption checks route head while route adoption checks strategy_spec_registry.
// - Future batches: ANY future writer modifying `strategy_spec_registry`,
//   `strategy_route_calibration_head_v1` or `strategy_production_policy_history_v1` (e.g.
//   `worker/src/lib/strategyProductionPolicyStore.ts:579`; adoption guards its latest row) MUST acquire this exact same `learning:nav_adoption` lock
//   (preceded by `SET LOCAL lock_timeout = '5s'`) as the first statement of its transaction.
// - Guard abort errors: PG raises `invalid input syntax for type integer: "<reason>"`; match via
//   `.includes('<reason>')`.
export const STRATEGY_ATOMIC_NAV_LOCK_TIMEOUT_PG_SQL = `SET LOCAL lock_timeout = '5s'`

export const STRATEGY_ATOMIC_NAV_LOCK_PG_SQL = `
  SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))
`

export const STRATEGY_ATOMIC_NAV_ROW_GUARD_COLUMN_TYPES = {
  strategy_spec_registry: {
    strategy_id: 'TEXT',
    version: 'TEXT',
    name: 'TEXT',
    status: 'TEXT',
    owner: 'TEXT',
    alpha_bucket: 'TEXT',
    family_id: 'TEXT',
    variant_id: 'TEXT',
    owner_type: 'TEXT',
    promotion_status: 'TEXT',
    supported_regimes_json: 'TEXT',
    thesis: 'TEXT',
    thresholds_json: 'TEXT',
    candidate_policy_json: 'TEXT',
    risk_notes_json: 'TEXT',
    source_refs_json: 'TEXT',
    created_by: 'TEXT',
    created_at: 'TEXT',
    updated_at: 'TEXT',
  },
  strategy_production_policy_history_v1: {
    policy_id: 'TEXT',
    knowledge_cutoff_date: 'TEXT',
    version: 'BIGINT',
    status: 'TEXT',
    strategy_weights_json: 'TEXT',
    quarantined_strategy_ids_json: 'TEXT',
    candidate_ready_strategy_ids_json: 'TEXT',
    base_weight_source: 'TEXT',
    base_weight_run_id: 'TEXT',
    evidence_json: 'TEXT',
    canonical_payload: 'TEXT',
    checksum: 'TEXT',
    created_at: 'TEXT',
  },
} as const

export type StrategyAtomicNavGuardTable = keyof typeof STRATEGY_ATOMIC_NAV_ROW_GUARD_COLUMN_TYPES

export function buildStrategyAtomicNavRowGuardPgSql(
  table: StrategyAtomicNavGuardTable,
  keys: readonly string[],
): string {
  const columnTypes = STRATEGY_ATOMIC_NAV_ROW_GUARD_COLUMN_TYPES[table] as Record<string, string> | undefined
  if (!columnTypes || !keys.length || keys.some((k) => !Object.hasOwn(columnTypes, k))) {
    throw new Error('strategy_atomic_nav_invalid_row_guard_spec')
  }
  const predicates = keys
    .map((key, idx) => `${key} IS NOT DISTINCT FROM $${idx + 1}::${columnTypes[key]}`)
    .join(' AND ')
  return `SELECT CASE WHEN EXISTS(SELECT 1 FROM learning.${table} WHERE ${predicates}) THEN 1 ELSE CAST(('strategy_atomic_nav_source_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END`
}

export const STRATEGY_ATOMIC_NAV_GUARD_LATEST_POLICY_PG_SQL = `
  SELECT CASE WHEN (
    SELECT checksum
      FROM learning.strategy_production_policy_history_v1
     WHERE policy_id = $1::TEXT
       AND status = 'active'
       AND knowledge_cutoff_date <= $2::TEXT
     ORDER BY knowledge_cutoff_date DESC, created_at DESC, checksum DESC
     LIMIT 1
  ) = $3::TEXT
    THEN 1 ELSE CAST(('strategy_atomic_nav_latest_policy_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const STRATEGY_ATOMIC_NAV_GUARD_NEW_POLICY_CURRENT_PG_SQL = `
  SELECT CASE WHEN (
    SELECT checksum
      FROM learning.strategy_production_policy_history_v1
     WHERE policy_id = $1::TEXT
       AND status = 'active'
       AND knowledge_cutoff_date <= $2::TEXT
     ORDER BY knowledge_cutoff_date DESC, created_at DESC, checksum DESC
     LIMIT 1
  ) = $3::TEXT
    THEN 1 ELSE CAST(('strategy_atomic_nav_new_policy_not_current' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const STRATEGY_ATOMIC_NAV_ACTIVE_REGISTRY_PG_SQL = `
  SELECT strategy_id, version, name, status, owner, alpha_bucket, family_id, variant_id,
         owner_type, promotion_status, supported_regimes_json, thesis, thresholds_json,
         candidate_policy_json, risk_notes_json, source_refs_json, created_by, created_at, updated_at
    FROM learning.strategy_spec_registry
   WHERE status <> 'retired'
   ORDER BY strategy_id ASC, version ASC
`

export const STRATEGY_ATOMIC_NAV_LATEST_POLICY_PG_SQL = `
  SELECT policy_id, knowledge_cutoff_date, version, status, strategy_weights_json,
         quarantined_strategy_ids_json, candidate_ready_strategy_ids_json,
         base_weight_source, base_weight_run_id, evidence_json, canonical_payload,
         checksum, created_at
    FROM learning.strategy_production_policy_history_v1
   WHERE policy_id = $1
     AND status = 'active'
     AND knowledge_cutoff_date <= $2
   ORDER BY knowledge_cutoff_date DESC, created_at DESC, checksum DESC
   LIMIT 1
`

export const STRATEGY_ATOMIC_NAV_RECEIPT_BY_CHECKSUM_PG_SQL = `
  SELECT artifact_checksum, artifact_id, decision_checksum, policy_checksum,
         knowledge_cutoff_date, receipt_json, receipt_checksum, created_at
    FROM learning.strategy_atomic_nav_adoptions_v1
   WHERE artifact_checksum = $1
`

export const STRATEGY_ATOMIC_NAV_GUARD_REGISTRY_COUNT_PG_SQL = `
  SELECT CASE WHEN (SELECT COUNT(*) FROM learning.strategy_spec_registry WHERE status <> 'retired') = $1::BIGINT
    THEN 1 ELSE CAST(('strategy_atomic_nav_registry_count_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const STRATEGY_ATOMIC_NAV_PROMOTE_CANDIDATE_PG_SQL = `
  UPDATE learning.strategy_spec_registry
     SET status = 'active',
         promotion_status = 'production',
         updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   WHERE strategy_id = $1
     AND version = $2
     AND status = 'candidate'
     AND promotion_status = 'candidate'
     AND owner_type = 'strategy'
`

export const STRATEGY_ATOMIC_NAV_DEMOTE_INCUMBENT_PG_SQL = `
  UPDATE learning.strategy_spec_registry
     SET status = 'candidate',
         promotion_status = 'candidate',
         updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   WHERE strategy_id = $1
     AND version = $2
     AND status = 'active'
     AND promotion_status = 'production'
     AND owner_type = 'strategy'
`

export const STRATEGY_ATOMIC_NAV_GUARD_ROLES_COMMITTED_PG_SQL = `
  SELECT CASE WHEN EXISTS(
    SELECT 1 FROM learning.strategy_spec_registry
     WHERE strategy_id = $1::TEXT AND version = $2::TEXT AND status = 'active' AND promotion_status = 'production'
  ) AND EXISTS(
    SELECT 1 FROM learning.strategy_spec_registry
     WHERE strategy_id = $3::TEXT AND version = $4::TEXT AND status = 'candidate' AND promotion_status = 'candidate'
  ) AND (SELECT COUNT(*) FROM learning.strategy_spec_registry WHERE status = 'active') = $5::BIGINT
  THEN 1 ELSE CAST(('strategy_atomic_nav_roles_not_committed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const STRATEGY_ATOMIC_NAV_INSERT_ADOPTION_PG_SQL = `
  INSERT INTO learning.strategy_atomic_nav_adoptions_v1
    (artifact_checksum, artifact_id, decision_checksum, policy_checksum,
     knowledge_cutoff_date, receipt_json, receipt_checksum)
  VALUES ($1, $2, $3, $4, $5, $6, $7)
`

// ── Card #954 (P1 learning Batch 954-ng-2): Unified Champion Promotion Lock Order (additive; D1 unchanged) ──
//
// Card #954 closure Item 2: supersedes PR #905's `learning:nav_adoption`-only lock + PR #930's `FOR SHARE`-only
// guard header for `adoptNavAtomicStrategy` (owner `atomic_strategy`).
//
// Unified READ COMMITTED transaction lock order (SPEC §4 ascending `learning:*` keys; aligned byte-for-byte
// with `pairedNavPromotionContext.ts` and PR #951 r2 `expectedReturnServingRegistry.ts`):
//   1. STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL (`learning:active8_bundle_promotion`)
//   3. STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_OWNER_PG_SQL (`learning:model_champion_pointer:<model_name>`) for each key in
//      `STRATEGY_ATOMIC_NAV_UNIFIED_OWNER_LOCK_KEYS` = `['atomic_strategy', 'l4_alpha_ev']`
//   4. STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_NAV_ADOPTION_PG_SQL (`learning:nav_adoption`)
//   5. STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_JOURNAL_PG_SQL (`learning:paired_nav_daily_journal:<pair_id>` ascending)
//   6. Standalone FOR SHARE row locks:
//      - STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL
//      - STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL (`atomic_strategy`, `l4_alpha_ev`)
//      - PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL
//   7. Target-table FOR UPDATE row locks (`strategy_spec_registry` ascending PK) -> guards -> writes

export const STRATEGY_ATOMIC_NAV_UNIFIED_OWNER_LOCK_KEYS = [
  'atomic_strategy',
  'l4_alpha_ev',
] as const

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_OWNER_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_NAV_ADOPTION_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_JOURNAL_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL = `
SELECT singleton_id
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
   FOR SHARE
`.trim()

export const STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL = `
SELECT model_name
  FROM learning.model_champion_pointers
 WHERE model_name IN ('atomic_strategy', 'l4_alpha_ev')
 ORDER BY model_name ASC
   FOR SHARE
`.trim()

export const STRATEGY_ATOMIC_NAV_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL = `
SELECT strategy_id, version
  FROM learning.strategy_spec_registry
 WHERE status <> 'retired'
 ORDER BY strategy_id ASC, version ASC
   FOR UPDATE
`.trim()
