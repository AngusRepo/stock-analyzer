/** Current-serving comparison checks. No new statistical threshold or config owner. */
import { originalNavComparisonContext, type VerifiedNavPromotion } from './pairedNavPromotionEvidence'
import { readCommittedNavBaseline, type NavBaselineFence } from './active8NavBaseline'
import type { Bindings } from '../types'

type RecordValue = Record<string, any>
export type NavCurrentConfigReader = () => Promise<{ tradingConfig: RecordValue; riskConfig: RecordValue }>
const canonical = (v: any): any => Array.isArray(v) ? v.map(canonical) : v && typeof v === 'object'
  ? Object.fromEntries(Object.keys(v).sort().map(k => [k, canonical(v[k])])) : v
const same = (a: any, b: any) => JSON.stringify(canonical(a)) === JSON.stringify(canonical(b))
const committedBaselines = new WeakMap<object, { db: D1Database; fence: NavBaselineFence }>()

export function comparableConfig(value: RecordValue, owner: string) {
  const out = structuredClone(value)
  if (owner === 'allocator_ev_fusion') {
    // Fusion's declared comparator is the exact frozen L4 CANDIDATE. L4 may be
    // activated immediately before Fusion in this batch; verify its exact D1
    // identity below, not equality with the former incumbent L4 projection.
    for (const object of [out, out.ensemble_v2]) {
      if (!object) continue
      for (const key of ['l4AlphaEv', 'l4_alpha_ev', 'alphaEvResolver']) delete object[key]
    }
  }
  return out
}

export async function verifyNavCurrentContext(db: D1Database, proof: VerifiedNavPromotion,
  readCurrent: NavCurrentConfigReader, env?: Bindings): Promise<{ formal: RecordValue; dependencyArtifactId: string | null }> {
  if (typeof readCurrent !== 'function') throw new Error('nav_promotion_current_config_reader_missing')
  const frozen = originalNavComparisonContext(proof)
  const current = await readCurrent()
  if (!current?.tradingConfig || !current.riskConfig
    || !same(comparableConfig(frozen.configuration.trading_config, proof.owner), comparableConfig(current.tradingConfig, proof.owner))
    || !same(frozen.configuration.risk_config, current.riskConfig)) {
    throw new Error('nav_promotion_current_configuration_changed')
  }
  const formal = frozen.configuration.formal_baseline_identity
  await verifyNavFormalBaseline(db, formal, env)
  let dependencyArtifactId: string | null = null
  if (proof.owner === 'allocator_ev_fusion') {
    const dependency = await db.prepare(`
      SELECT p.champion_artifact_id FROM model_champion_pointers p
      JOIN model_artifact_registry r ON r.artifact_id=p.champion_artifact_id
      JOIN expected_return_artifact_payloads x ON x.artifact_id=p.champion_artifact_id
      WHERE p.model_name='l4_alpha_ev' AND r.model_name=p.model_name AND r.state='production'
        AND r.checksum=? AND x.source_artifact_checksum=r.checksum AND x.serving_mode='alpha'
    `).bind(frozen.baseline_checksum).first<RecordValue>()
    if (!dependency) throw new Error('nav_promotion_exact_l4_dependency_changed')
    dependencyArtifactId = dependency.champion_artifact_id
  }
  return { formal, dependencyArtifactId }
}

/** Same live ML identity check for initial adoption and committed projection recovery. */
export async function verifyNavFormalBaseline(db: D1Database, formal: RecordValue, env?: Bindings): Promise<void> {
  committedBaselines.delete(formal)
  const currentFormal = await db.prepare(`
    SELECT p.*,a.validation_decision
      FROM active8_ensemble_pointer_v1 p JOIN active8_ensemble_artifacts_v1 a ON a.artifact_id=p.artifact_id
     WHERE p.singleton_id=1 AND a.cohort_id=p.cohort_id AND a.payload_checksum=p.payload_checksum
       AND a.base_artifact_set_checksum=p.base_artifact_set_checksum
       AND a.state='production' AND a.production_effect=1
  `).first<RecordValue>()
  if (!currentFormal || ['artifact_id','cohort_id','payload_checksum','base_artifact_set_checksum'].some(k => currentFormal[k] !== formal[k])) {
    throw new Error('nav_promotion_current_ml_baseline_changed')
  }
  const receipt = JSON.parse(currentFormal.promotion_evidence_json ?? '{}')
  if (receipt && Object.hasOwn(receipt, 'nav_validation')) {
    const fence = await readCommittedNavBaseline(db, env, formal)
    committedBaselines.set(formal, { db, fence })
  } else if (currentFormal.validation_decision !== 'PASS') {
    throw new Error('nav_promotion_current_ml_baseline_changed')
  }
}

export function navPointerCompareAndSwapGuard(db: D1Database, proof: VerifiedNavPromotion,
  context: { formal: RecordValue; dependencyArtifactId: string | null }, previousArtifactId: string | null): D1PreparedStatement {
  const f = context.formal
  const committed = committedBaselines.get(f)
  if (committed && committed.db !== db) throw new Error('nav_promotion_baseline_database_changed')
  // Executed inside the SAME D1 batch as all writes. JSON error aborts/rolls back
  // the batch on a changed ML/incumbent/L4 pointer, rather than silently doing 0 writes.
  return db.prepare(`SELECT CASE WHEN
    ${committed ? `(${committed.fence.sql})` : `EXISTS(SELECT 1 FROM active8_ensemble_pointer_v1 p JOIN active8_ensemble_artifacts_v1 a ON a.artifact_id=p.artifact_id
      WHERE p.singleton_id=1 AND p.artifact_id=? AND p.cohort_id=? AND p.payload_checksum=? AND p.base_artifact_set_checksum=?
        AND a.cohort_id=p.cohort_id AND a.payload_checksum=p.payload_checksum AND a.base_artifact_set_checksum=p.base_artifact_set_checksum
        AND a.validation_decision='PASS' AND a.state='production' AND a.production_effect=1)`}
    AND (SELECT champion_artifact_id FROM model_champion_pointers WHERE model_name=?) IS ?
    AND (? IS NULL OR EXISTS(SELECT 1 FROM model_champion_pointers p
      JOIN model_artifact_registry r ON r.artifact_id=p.champion_artifact_id
      JOIN expected_return_artifact_payloads x ON x.artifact_id=p.champion_artifact_id
      WHERE p.model_name='l4_alpha_ev' AND p.champion_artifact_id=?
        AND r.model_name=p.model_name AND r.state='production' AND r.checksum=?
        AND x.source_artifact_checksum=r.checksum AND x.serving_mode='alpha'))
    THEN 1 ELSE json('nav_promotion_serving_context_changed') END AS nav_context_stable`)
    .bind(...(committed ? committed.fence.params : [f.artifact_id, f.cohort_id, f.payload_checksum, f.base_artifact_set_checksum]),
      proof.owner, previousArtifactId, context.dependencyArtifactId, context.dependencyArtifactId,
      originalNavComparisonContext(proof).baseline_checksum)
}

// ── Card #954 (P1 learning Batch 2): PG-native SQL & guard row locks (additive; D1 unchanged) ──
//
// F4a (SPEC concurrency rule #3): `buildNavPointerCompareAndSwapGuardPgSql` reads
// `learning.active8_ensemble_pointer_v1` (singleton_id=1) AND `learning.model_champion_pointers`
// (own owner + `l4_alpha_ev`). Because `model_artifact_registry.py`'s `active8_bundle_promotion`
// takes a different advisory lock (`learning:active8_bundle_promotion`), ALL 3 callers of this
// guard — `worker/src/lib/opbNavPublication.ts` (954 Batch 1),
// `worker/src/lib/strategyAtomicNavAdoption.ts` (954 Batch 1), and
// `worker/src/lib/strategyRouteNavAdoption.ts` (954 Batch 1) — MUST execute, in this exact order
// inside the READ COMMITTED transaction BEFORE `buildNavPointerCompareAndSwapGuardPgSql`:
//   1. PAIRED_NAV_PROMOTION_GUARD_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. PAIRED_NAV_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL (locks active8 pointer FOR SHARE)
//   3. PAIRED_NAV_PROMOTION_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL (locks owner + l4_alpha_ev
//      rows in ascending `model_name` order FOR SHARE)
//   4. buildNavPointerCompareAndSwapGuardPgSql(...)
export const PAIRED_NAV_PROMOTION_GUARD_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAIRED_NAV_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL = `
SELECT singleton_id
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
   FOR SHARE
`.trim()

export const PAIRED_NAV_PROMOTION_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL = `
SELECT model_name
  FROM learning.model_champion_pointers
 WHERE model_name IN ($1, 'l4_alpha_ev')
 ORDER BY model_name ASC
   FOR SHARE
`.trim()

export const PAIRED_NAV_PROMOTION_L4_DEPENDENCY_PG_SQL = `
SELECT p.champion_artifact_id
  FROM learning.model_champion_pointers p
  JOIN learning.model_artifact_registry r ON r.artifact_id = p.champion_artifact_id
  JOIN learning.expected_return_artifact_payloads x ON x.artifact_id = p.champion_artifact_id
 WHERE p.model_name = 'l4_alpha_ev'
   AND r.model_name = p.model_name
   AND r.state = 'production'
   AND r.checksum = $1
   AND x.source_artifact_checksum = r.checksum
   AND x.serving_mode = 'alpha'
`.trim()

export const PAIRED_NAV_PROMOTION_FORMAL_BASELINE_PG_SQL = `
SELECT p.singleton_id, p.artifact_id, p.cohort_id, p.payload_checksum,
       p.base_artifact_set_checksum, p.promoted_at, p.promotion_reason,
       p.promotion_evidence_json, a.validation_decision
  FROM learning.active8_ensemble_pointer_v1 p
  JOIN learning.active8_ensemble_artifacts_v1 a ON a.artifact_id = p.artifact_id
 WHERE p.singleton_id = 1
   AND a.cohort_id = p.cohort_id
   AND a.payload_checksum = p.payload_checksum
   AND a.base_artifact_set_checksum = p.base_artifact_set_checksum
   AND a.state = 'production'
   AND a.production_effect = 1
`.trim()

export function buildNavPointerCompareAndSwapGuardPgSql(
  committedFence?: { pgSql: string; paramCount: number },
): string {
  const offset = committedFence ? committedFence.paramCount : 4
  const baselineClause = committedFence
    ? `(${committedFence.pgSql})`
    : `EXISTS (SELECT 1 FROM learning.active8_ensemble_pointer_v1 p JOIN learning.active8_ensemble_artifacts_v1 a ON a.artifact_id = p.artifact_id
      WHERE p.singleton_id = 1 AND p.artifact_id = $1 AND p.cohort_id = $2 AND p.payload_checksum = $3 AND p.base_artifact_set_checksum = $4
        AND a.cohort_id = p.cohort_id AND a.payload_checksum = p.payload_checksum AND a.base_artifact_set_checksum = p.base_artifact_set_checksum
        AND a.validation_decision = 'PASS' AND a.state = 'production' AND a.production_effect = 1)`
  const pOwner = `$${offset + 1}`
  const pPrev = `$${offset + 2}`
  const pDepNull = `$${offset + 3}`
  const pDepId = `$${offset + 4}`
  const pBaseChecksum = `$${offset + 5}`
  return `SELECT CASE WHEN
    ${baselineClause}
    AND (SELECT champion_artifact_id FROM learning.model_champion_pointers WHERE model_name = ${pOwner}) IS NOT DISTINCT FROM ${pPrev}::text
    AND (${pDepNull}::text IS NULL OR EXISTS (SELECT 1 FROM learning.model_champion_pointers p
      JOIN learning.model_artifact_registry r ON r.artifact_id = p.champion_artifact_id
      JOIN learning.expected_return_artifact_payloads x ON x.artifact_id = p.champion_artifact_id
      WHERE p.model_name = 'l4_alpha_ev' AND p.champion_artifact_id = ${pDepId}
        AND r.model_name = p.model_name AND r.state = 'production' AND r.checksum = ${pBaseChecksum}
        AND x.source_artifact_checksum = r.checksum AND x.serving_mode = 'alpha'))
    THEN 1 ELSE CAST(('nav_promotion_serving_context_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END AS nav_context_stable`
}

// ── Card #954 (P1 learning Batch 954-ng-2): Unified Champion Promotion Lock Order SSOT (additive; D1 unchanged) ──
//
// Card #954 closure Item 2 (supersedes PR #930's `FOR SHARE`-only header, which deadlocked under live PG16
// in PR #951 CR F2 because control-table writes fire `data_domain_control_revisions` triggers).
//
// Why `FOR SHARE` alone deadlocks:
//   Tx1 holds `FOR SHARE` on `learning.active8_ensemble_pointer_v1` / `learning.model_champion_pointers` and
//   updates `learning.model_artifact_registry` (or `model_champion_history`), whose AFTER trigger locks the
//   shared row in `learning.data_domain_control_revisions`. Concurrently, Tx2 updates `model_artifact_registry`
//   (locking `data_domain_control_revisions`) and then tries to upsert `model_champion_pointers` or
//   `active8_ensemble_pointer_v1`, waiting on Tx1's `FOR SHARE` lock -> `DeadlockDetected` (40P01).
//
// Single global ascending `learning:*` lock order across ALL 7 champion / NAV promotion callers:
//   Callers:
//     1. worker/src/lib/expectedReturnServingRegistry.ts (`expected_return_serving`: l4_alpha_ev / allocator_ev_fusion)
//     2. worker/src/lib/opbNavPublication.ts (`opb_nav_publication`: opb_arm_prior)
//     3. worker/src/lib/opbNavRetirement.ts (`opb_nav_retirement`: opb_arm_prior)
//     4. worker/src/lib/strategyAtomicNavAdoption.ts (`strategy_atomic_nav_adoption`: atomic_strategy)
//     5. worker/src/lib/strategyRouteNavAdoption.ts (`strategy_route_nav_adoption`: l15_route)
//     6. ml-controller/services/model_artifact_registry.py (`active8_bundle_promotion` & `model_single_promotion`)
//     7. ml-controller/services/active8_nav_adoption.py (guards inside `active8_bundle_promotion`)
//
// Exact single-transaction lock acquisition order (READ COMMITTED, SPEC §4 ascending `learning:*` keys):
//   1. CHAMPION_PROMOTION_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. CHAMPION_PROMOTION_LOCK_ACTIVE8_BUNDLE_PG_SQL (`learning:active8_bundle_promotion`)
//   3. CHAMPION_PROMOTION_LOCK_OWNER_PG_SQL (`learning:model_champion_pointer:<model_name>`) in ascending order
//      from `unifiedChampionPromotionOwnerLockKeys(caller, owner, extraOwners)`
//   4. CHAMPION_PROMOTION_LOCK_NAV_ADOPTION_PG_SQL (`learning:nav_adoption`) — ONLY for strategy/route NAV
//      callers (`strategy_atomic_nav_adoption`, `strategy_route_nav_adoption`)
//   5. CHAMPION_PROMOTION_LOCK_JOURNAL_PG_SQL (`learning:paired_nav_daily_journal:<pair_id>`) in ascending order
//      for every guarded `pair_id`
//   6. Standalone `FOR SHARE` row locks in fixed table & ascending PK order:
//      a. CHAMPION_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL (`active8_ensemble_pointer_v1`)
//      b. buildChampionPromotionLockPointersForSharePgSql(owners.length) (`model_champion_pointers` ORDER BY model_name ASC)
//      c. CHAMPION_PROMOTION_LOCK_JOURNAL_FOR_SHARE_PG_SQL (`paired_nav_daily_journal_v1` ORDER BY pair_id ASC, session_date ASC)
//   7. Caller-specific target-table `FOR UPDATE` row locks (ascending PK)
//   8. Re-read previous pointer / baseline state after locks
//   9. CAS guards (`navJournalFrontierGuard`, `buildNavPointerCompareAndSwapGuardPgSql`, caller guards)
//  10. Commit writes
//
// Merge note with PR #930 (`954-b2`): PR #930 defines `PAIRED_NAV_PROMOTION_*` and
// `buildNavPointerCompareAndSwapGuardPgSql`; the `CHAMPION_PROMOTION_*` symbols below are distinct for
// zero merge conflict and supersede the `FOR SHARE`-only header sequence.

export type ChampionPromotionCaller =
  | 'expected_return_serving'
  | 'opb_nav_publication'
  | 'opb_nav_retirement'
  | 'strategy_atomic_nav_adoption'
  | 'strategy_route_nav_adoption'
  | 'active8_bundle_promotion'
  | 'model_single_promotion'

export interface UnifiedChampionLockStep {
  step: string
  sql: string
  params: string[]
}

export const CHAMPION_PROMOTION_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const CHAMPION_PROMOTION_LOCK_ACTIVE8_BUNDLE_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"

export const CHAMPION_PROMOTION_LOCK_OWNER_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"

export const CHAMPION_PROMOTION_LOCK_NAV_ADOPTION_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"

export const CHAMPION_PROMOTION_LOCK_JOURNAL_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"

export const CHAMPION_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL = `
SELECT singleton_id
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
   FOR SHARE
`.trim()

export function buildChampionPromotionLockPointersForSharePgSql(ownerCount: number): string {
  if (!Number.isInteger(ownerCount) || ownerCount < 1) {
    throw new Error('champion_promotion_pointer_lock_count_invalid')
  }
  const placeholders = Array.from({ length: ownerCount }, (_, idx) => `$${idx + 1}`).join(', ')
  return `
SELECT model_name
  FROM learning.model_champion_pointers
 WHERE model_name IN (${placeholders})
 ORDER BY model_name ASC
   FOR SHARE
`.trim()
}

export const CHAMPION_PROMOTION_LOCK_JOURNAL_FOR_SHARE_PG_SQL = `
SELECT pair_id, session_date
  FROM learning.paired_nav_daily_journal_v1
 WHERE pair_id = $1
 ORDER BY pair_id ASC, session_date ASC
   FOR SHARE
`.trim()

export function unifiedChampionPromotionOwnerLockKeys(
  caller: ChampionPromotionCaller,
  owner: string,
  extraOwners: readonly string[] = [],
): string[] {
  const keys = new Set<string>()
  if (owner) keys.add(owner)
  for (const extra of extraOwners) {
    if (extra) keys.add(extra)
  }
  if (
    caller === 'expected_return_serving'
    || caller === 'strategy_atomic_nav_adoption'
    || caller === 'strategy_route_nav_adoption'
  ) {
    keys.add('l4_alpha_ev')
  } else if (caller === 'opb_nav_publication' || caller === 'opb_nav_retirement') {
    keys.add('allocator_ev_fusion')
    keys.add('l4_alpha_ev')
    keys.add('opb_arm_prior')
  }
  return [...keys].sort()
}

export function buildUnifiedChampionPromotionLockPlan(input: {
  caller: ChampionPromotionCaller
  owner: string
  extraOwners?: readonly string[]
  journalPairIds?: readonly string[]
}): UnifiedChampionLockStep[] {
  const owners = unifiedChampionPromotionOwnerLockKeys(input.caller, input.owner, input.extraOwners ?? [])
  const pairIds = [...new Set((input.journalPairIds ?? []).filter(Boolean))].sort()
  const steps: UnifiedChampionLockStep[] = [
    { step: 'lock_timeout', sql: CHAMPION_PROMOTION_LOCK_TIMEOUT_PG_SQL, params: [] },
    { step: 'advisory_active8_bundle', sql: CHAMPION_PROMOTION_LOCK_ACTIVE8_BUNDLE_PG_SQL, params: [] },
  ]
  for (const modelName of owners) {
    steps.push({
      step: `advisory_model_champion_pointer:${modelName}`,
      sql: CHAMPION_PROMOTION_LOCK_OWNER_PG_SQL,
      params: [modelName],
    })
  }
  if (input.caller === 'strategy_atomic_nav_adoption' || input.caller === 'strategy_route_nav_adoption') {
    steps.push({
      step: 'advisory_nav_adoption',
      sql: CHAMPION_PROMOTION_LOCK_NAV_ADOPTION_PG_SQL,
      params: [],
    })
  }
  for (const pairId of pairIds) {
    steps.push({
      step: `advisory_paired_nav_journal:${pairId}`,
      sql: CHAMPION_PROMOTION_LOCK_JOURNAL_PG_SQL,
      params: [pairId],
    })
  }
  steps.push({
    step: 'for_share_active8_pointer',
    sql: CHAMPION_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    params: [],
  })
  if (owners.length > 0) {
    steps.push({
      step: 'for_share_champion_pointers',
      sql: buildChampionPromotionLockPointersForSharePgSql(owners.length),
      params: owners,
    })
  }
  for (const pairId of pairIds) {
    steps.push({
      step: `for_share_paired_nav_journal:${pairId}`,
      sql: CHAMPION_PROMOTION_LOCK_JOURNAL_FOR_SHARE_PG_SQL,
      params: [pairId],
    })
  }
  return steps
}
