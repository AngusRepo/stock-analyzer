import { readPairedNavSnapshotRaw } from './pairedNavSnapshotRead'
/** OPB NAV-authorized D1 adoption. No offline efficacy veto or fabricated flags.
 * Reuses original model registry/pointer/history and the shared NAV verifier.
 * Publication is NOT yet the separate live allocator control activation.
 *
 * PG-native concurrency contract (Card #954 F4a): Before executing
 * `buildNavPointerCompareAndSwapGuardPgSql` in this caller's READ COMMITTED tx,
 * acquire `PAIRED_NAV_PROMOTION_GUARD_LOCK_TIMEOUT_PG_SQL`,
 * `PAIRED_NAV_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL`, and
 * `PAIRED_NAV_PROMOTION_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL` (from
 * `pairedNavPromotionContext.ts`) so concurrent `learning:active8_bundle_promotion`
 * swaps cannot commit between guard evaluation and adoption commit.
 */
import { verifyNavPromotionEvidence, originalNavComparisonContext, navJournalFrontierGuard } from './pairedNavPromotionEvidence'
import { verifyNavCurrentContext, verifyNavFormalBaseline, navPointerCompareAndSwapGuard, type NavCurrentConfigReader } from './pairedNavPromotionContext'
import { learningChampionPromotionLocks, withDomainTransaction } from './pgDomainTransaction'
import { invalidateConfigCache, setTradingConfig, validateTradingConfig } from './tradingConfig'
import { preserveStrategyGovernanceFromRaw } from './strategyGovernanceConfig'
import { hydrateExpectedReturnConfigFromPointers } from './expectedReturnServingRegistry'
import { resolveExpectedReturnServingState } from './expectedReturnServingState'
import { loadExpectedReturnForwardGuard } from './expectedReturnForwardGuard'
import { L4_ALPHA_EV_CONTRACT, ALLOCATOR_EV_FUSION_CONTRACT } from './evidenceContracts'
import servingSource from '../../../ml-controller/services/opb_nav_serving_source.json'

type RecordValue = Record<string, any>
const OWNER = 'opb_arm_prior'
const SCHEMA = 'opb-nav-pointer-adoption-v1'
const canonical = (v: any): any => Array.isArray(v) ? v.map(canonical) : v && typeof v === 'object'
  ? Object.fromEntries(Object.keys(v).sort().map(k => [k, canonical(v[k])])) : v
const same = (a: any, b: any) => JSON.stringify(canonical(a)) === JSON.stringify(canonical(b))
const hash = async (raw: string) => Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',
  new TextEncoder().encode(raw))), b => b.toString(16).padStart(2, '0')).join('')
const fail = (reason: string): never => { throw new Error(`opb_nav_${reason}`) }

// Capture BOTH possible serving owners and the original guard, not just the
// selected pointer. Activating a previously absent Fusion also changes context.
const EV_FENCE = servingSource.ev_fence_sql

export type OpbNavIdentity = { artifactId: string; artifactChecksum: string }
export type OpbNavCommitReceipt = {
  artifact_id: string; artifact_checksum: string; model_version: string;
  payload_checksum: string; previous_version: string | null; evidence: RecordValue;
}

/** The same current-source reader serves unpublished and published lifecycle.
 * A changed comparator is usable only after its current source is validated.
 */
export async function readOpbComparisonSource(db: D1Database, readCurrent: NavCurrentConfigReader,
  purpose: 'candidate' | 'retirement' = 'candidate') {
  const current = await readCurrent()
  if (![current?.tradingConfig, current?.riskConfig].every(value => value && typeof value === 'object'
    && !Array.isArray(value) && Object.keys(value).length)) fail('comparison_current_config_missing')
  if (validateTradingConfig(current.tradingConfig as any).length) fail('comparison_current_config_invalid')
  const formal = await db.prepare(`SELECT artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum
    FROM active8_ensemble_pointer_v1 WHERE singleton_id=1`).first<RecordValue>()
  if (!formal) fail('comparison_current_ml_missing')
  const fence = await db.prepare(EV_FENCE).first<{ token: string }>()
  if (!fence?.token) fail('serving_fence_missing')
  const hydrated = await hydrateExpectedReturnConfigFromPointers(db, current.tradingConfig)
  if (Object.values(hydrated.projections).some(p => p.blockers.includes('serving_registry_schema_missing')
    || !p.valid && (p.pointer_present || p.owner_state === 'learned_champion'))
    || !same(hydrated.config, current.tradingConfig)) fail('comparison_ev_source_invalid')
  const guard = await loadExpectedReturnForwardGuard(db)
  const state = resolveExpectedReturnServingState(hydrated.config,
    { pointerProjections: hydrated.projections, forwardGuard: guard })
  const owner = state.expected_return_owner
  if (!owner && purpose === 'retirement') {
    const projections = Object.values(hydrated.projections)
    const safe = (p: typeof projections[number]) => p.owner_state === 'safe_abstention'
      && p.valid && p.serving_mode === 'abstention_baseline' && !p.pointer_present
      && !p.artifact && !p.blockers.length
    // Withdrawal is not candidate admission: an explicit healthy abstention
    // can retire stale OPB authority, but cannot invent EV or promote anything.
    // Require at least one explicit state; total disappearance is not evidence.
    if (projections.some(safe) && projections.every(p => safe(p)
      || p.owner_state === 'no_champion' && !p.pointer_present && !p.artifact
        && p.blockers.length === 1 && p.blockers[0] === 'champion_pointer_missing')) {
      return { current, formal, evIdentity: [], fence: fence.token }
    }
  }
  if (!owner || !hydrated.projections[owner].valid) fail('comparison_ev_source_unavailable')
  const ev = hydrated.projections[owner].artifact!
  const contract = owner === 'l4_alpha_ev' ? L4_ALPHA_EV_CONTRACT : ALLOCATOR_EV_FUSION_CONTRACT
  const evIdentity = [{ expected_return_owner: owner, expected_return_model_version: ev.model_version,
    expected_return_trained_until: ev.trained_until, expected_return_contract_version: contract.artifactContractVersion,
    expected_return_semantic: contract.expectedReturnSemantic }]
  return { current, formal, evIdentity, fence: fence.token }
}

async function prior(db: D1Database, identity: OpbNavIdentity, gate: RecordValue) {
  if (!identity.artifactId || !/^[0-9a-f]{64}$/.test(identity.artifactChecksum)) fail('identity_invalid')
  const row = await db.prepare('SELECT * FROM model_artifact_registry WHERE artifact_id=? AND checksum=?')
    .bind(identity.artifactId, identity.artifactChecksum).first<RecordValue>()
  const raw = gate.candidate_payload_json
  if (!row || row.model_name !== OWNER || row.candidate_type !== 'opb_arm_prior_refresh'
    || typeof raw !== 'string' || await hash(raw) !== identity.artifactChecksum) fail('source_identity_invalid')
  const artifact = JSON.parse(raw)
  if (artifact.schema_version !== 'opb-arm-prior-artifact-v3' || artifact.artifact_id !== identity.artifactId
    || artifact.model_version !== row.version || identity.artifactId !== `${OWNER}:${row.version}`
    || artifact.trained_until !== row.source_run_date || gate.source_run_date !== row.source_run_date
    || row.training_run_id !== `opb_arm_prior_refresh:${row.source_run_date}:${artifact.expected_return_owner}`
    || !same(JSON.parse(row.offline_evidence_json ?? 'null'), artifact)) fail('source_metadata_invalid')
  return { row, artifact }
}
export { prior as verifyOpbPriorSource }

export async function readOpbNavCommitReceipt(db: D1Database, identity: OpbNavIdentity): Promise<OpbNavCommitReceipt | null> {
  const pointer = await db.prepare('SELECT * FROM model_champion_pointers WHERE model_name=?')
    .bind(OWNER).first<RecordValue>()
  if (!pointer || pointer.champion_artifact_id !== identity.artifactId) return null
  const evidence = JSON.parse(pointer.promotion_evidence_json ?? 'null')
  if (!evidence || evidence.schema_version !== SCHEMA || evidence.owner !== OWNER
    || evidence.artifact_id !== identity.artifactId || evidence.artifact_checksum !== identity.artifactChecksum
    || evidence.gate?.decision !== 'PASS' || evidence.gate.nav_validation?.decision !== 'PASS'
    || evidence.decision_checksum !== evidence.gate.evaluation_evidence_checksum
    || evidence.decision_checksum !== evidence.gate.nav_validation.decision_checksum) fail('commit_receipt_invalid')
  const { row, artifact } = await prior(db, identity, evidence.gate)
  const history = (await db.prepare('SELECT * FROM model_champion_history WHERE model_name=? AND retired_at IS NULL')
    .bind(OWNER).all<RecordValue>()).results ?? []
  if (row.state !== 'production' || pointer.champion_version !== artifact.model_version
    || pointer.promotion_reason !== SCHEMA || history.length !== 1
    || history[0].artifact_id !== identity.artifactId || history[0].version !== artifact.model_version
    || history[0].event_id !== `opb-nav:${identity.artifactChecksum}:${evidence.decision_checksum}`
    || history[0].evidence_grade !== 'exact' || history[0].source !== 'model_champion_history'
    || history[0].evidence_json !== pointer.promotion_evidence_json) fail('commit_readback_mismatch')
  return { artifact_id: identity.artifactId, artifact_checksum: identity.artifactChecksum,
    model_version: artifact.model_version, previous_version: pointer.rollback_version ?? null,
    payload_checksum: await hash(pointer.promotion_evidence_json), evidence }
}

/** Observe an UNPUBLISHED comparison using original proof and current owners.
 * A verified context change waits for the next frozen comparison, not a retry
 * of the old PASS. Missing/corrupt/racing sources still throw. No writes.
 * Existing publications deliberately bypass this path and must recover through
 * their original live projection/control checks; this is not a failure bypass.
 */
export async function inspectOpbNavComparison(db: D1Database, input: OpbNavIdentity & {
  gate: RecordValue; currentConfigReader: NavCurrentConfigReader; navBindings?: import('../types').Bindings;
}, now = new Date()): Promise<RecordValue | null> {
  if (await readOpbNavCommitReceipt(db, input)) return null
  const candidate = await prior(db, input, input.gate)
  if (['archived', 'rejected', 'production'].includes(candidate.row.state)) fail('candidate_not_adoptable')
  const proof = await verifyNavPromotionEvidence(db, { owner: OWNER, artifactId: input.artifactId,
    artifactChecksum: input.artifactChecksum, gate: input.gate }, now)
  const frozen = originalNavComparisonContext(proof)
  const keys = ['artifact_id', 'cohort_id', 'payload_checksum', 'base_artifact_set_checksum']
  const readSource = () => readOpbComparisonSource(db, input.currentConfigReader)
  const observed = await readSource()
  const changed = [
    ...(!same(observed.current.tradingConfig, frozen.configuration.trading_config) ? ['trading_config'] : []),
    ...(!same(observed.current.riskConfig, frozen.configuration.risk_config) ? ['risk_config'] : []),
    ...(keys.some(key => observed.formal[key] !== frozen.configuration.formal_baseline_identity[key]) ? ['formal_ml'] : []),
    ...(!same(observed.evIdentity, frozen.configuration.opb_serving_ev_identity) ? ['serving_ev'] : []),
  ]
  if (!changed.length) return null // Original publisher retains all commit-time checks.
  // Verify CURRENT ML first; a broken pointer is not a legitimate new baseline.
  await verifyNavFormalBaseline(db, observed.formal, input.navBindings)
  const repeated = await readSource()
  await verifyNavFormalBaseline(db, repeated.formal, input.navBindings)
  if (!same(observed, repeated) || !same(candidate, await prior(db, input, input.gate))
    || await readOpbNavCommitReceipt(db, input)) fail('comparison_source_changed_during_read')
  const body = { schema_version: 'opb-nav-comparison-observation-v1', owner: OWNER,
    artifact_id: input.artifactId, artifact_checksum: input.artifactChecksum, as_of_date: proof.asOfDate,
    decision_checksum: proof.decisionChecksum, frozen_configuration_checksum: input.gate.nav_validation.configuration_checksum,
    current_context_checksum: await hash(JSON.stringify(canonical(observed))), changed_fields: changed,
    state: 'baseline_changed', reason: 'awaiting_next_frozen_comparison',
    source: 'original_nav_proof_and_current_ml_ev_config', read_only: true,
    promotion_allowed: false, nav_maturity_credit: 0 }
  return { ...body, observation_checksum: await hash(JSON.stringify(canonical(body))) }
}

export async function commitOpbNavChampion(db: D1Database, input: OpbNavIdentity & {
  gate: RecordValue; currentConfigReader: NavCurrentConfigReader; navBindings?: import('../types').Bindings;
}, now = new Date()): Promise<OpbNavCommitReceipt> {
  // Recover ONLY an exact already committed receipt, not a new economic review.
  const existing = await readOpbNavCommitReceipt(db, input)
  if (existing) return existing
  const { row, artifact } = await prior(db, input, input.gate)
  if (['archived', 'rejected', 'production'].includes(row.state)) fail('candidate_not_adoptable')
  const proof = await verifyNavPromotionEvidence(db, { owner: OWNER, artifactId: input.artifactId,
    artifactChecksum: input.artifactChecksum, gate: input.gate }, now)
  const frozen = originalNavComparisonContext(proof)
  const current = await input.currentConfigReader()
  const context = await verifyNavCurrentContext(db, proof, async () => current, input.navBindings)
  const fence = await db.prepare(EV_FENCE).first<{ token: string }>()
  if (!fence?.token) fail('serving_fence_missing')
  const hydrated = await hydrateExpectedReturnConfigFromPointers(db, current.tradingConfig)
  const guard = await loadExpectedReturnForwardGuard(db)
  const state = resolveExpectedReturnServingState(hydrated.config, {
    pointerProjections: hydrated.projections, forwardGuard: guard })
  const owner = state.expected_return_owner
  if (!owner || owner !== artifact.expected_return_owner) fail('serving_owner_changed')
  const serving = hydrated.projections[owner]
  const contract = owner === 'l4_alpha_ev' ? L4_ALPHA_EV_CONTRACT : ALLOCATOR_EV_FUSION_CONTRACT
  const expected = [{ expected_return_owner: owner, expected_return_model_version: serving.artifact?.model_version,
    expected_return_trained_until: serving.artifact?.trained_until,
    expected_return_contract_version: contract.artifactContractVersion,
    expected_return_semantic: contract.expectedReturnSemantic }]
  if (!same(frozen.configuration.opb_serving_ev_identity, expected)
    || artifact.source_expected_return_contract_version !== contract.artifactContractVersion
    || artifact.source_expected_return_semantic !== contract.expectedReturnSemantic) fail('serving_ev_identity_changed')
  const previous = await db.prepare('SELECT * FROM model_champion_pointers WHERE model_name=?')
    .bind(OWNER).first<RecordValue>()
  const evidence = JSON.stringify({ schema_version: SCHEMA, owner: OWNER,
    artifact_id: input.artifactId, artifact_checksum: input.artifactChecksum,
    decision_checksum: proof.decisionChecksum, gate: input.gate,
    baseline_checksum: frozen.baseline_checksum, configuration: frozen.configuration,
    serving_ev_identity: expected, serving_fence: fence.token })
  const statements = [
    navJournalFrontierGuard(db, proof),
    navPointerCompareAndSwapGuard(db, proof, context, previous?.champion_artifact_id ?? null),
    db.prepare(`SELECT CASE WHEN (${EV_FENCE})=? THEN 1 ELSE json('opb_nav_ev_context_changed') END`)
      .bind(fence.token),
    db.prepare(`SELECT CASE WHEN EXISTS(SELECT 1 FROM model_artifact_registry
      WHERE artifact_id=? AND checksum=? AND state=? AND version=? AND model_name=?
        AND candidate_type=? AND source_run_date=? AND training_run_id=?
        AND offline_evidence_json=? AND live_evidence_json=?)
      THEN 1 ELSE json('opb_nav_candidate_changed') END`).bind(input.artifactId, input.artifactChecksum,
        row.state, row.version, OWNER, row.candidate_type, row.source_run_date, row.training_run_id,
        row.offline_evidence_json, row.live_evidence_json),
    db.prepare(`UPDATE model_artifact_registry SET state='archived',promotion_decision='replaced_by_opb_nav_champion',
      updated_at=CURRENT_TIMESTAMP WHERE model_name=? AND state='production' AND artifact_id!=?`).bind(OWNER, input.artifactId),
    db.prepare(`UPDATE model_artifact_registry SET state='production',live_gate_status='promoted',
      promotion_decision=?,approval_state='not_required',updated_at=CURRENT_TIMESTAMP WHERE artifact_id=?`)
      .bind(SCHEMA, input.artifactId),
    db.prepare(`INSERT INTO model_champion_pointers(model_name,champion_version,champion_artifact_id,
      rollback_version,rollback_artifact_id,promotion_reason,promotion_evidence_json)
      VALUES(?,?,?,?,?,?,?) ON CONFLICT(model_name) DO UPDATE SET
      champion_version=excluded.champion_version,champion_artifact_id=excluded.champion_artifact_id,
      rollback_version=excluded.rollback_version,rollback_artifact_id=excluded.rollback_artifact_id,
      promotion_reason=excluded.promotion_reason,promotion_evidence_json=excluded.promotion_evidence_json,
      promoted_at=CURRENT_TIMESTAMP,updated_at=CURRENT_TIMESTAMP`).bind(OWNER, row.version, input.artifactId,
        previous?.champion_version ?? null, previous?.champion_artifact_id ?? null, SCHEMA, evidence),
    db.prepare('UPDATE model_champion_history SET retired_at=CURRENT_TIMESTAMP WHERE model_name=? AND retired_at IS NULL').bind(OWNER),
    db.prepare(`INSERT INTO model_champion_history(event_id,model_name,version,artifact_id,effective_at,
      source,evidence_grade,evidence_json) VALUES(?,?,?,?,CURRENT_TIMESTAMP,'model_champion_history','exact',?)`)
      .bind(`opb-nav:${input.artifactChecksum}:${proof.decisionChecksum}`, OWNER, row.version, input.artifactId, evidence),
  ]
  const receipt = await withDomainTransaction(
    db,
    'learning',
    learningChampionPromotionLocks(['allocator_ev_fusion', 'l4_alpha_ev', OWNER]),
    async () => {
      const result = await db.batch(statements)
      if (result.length !== statements.length || result.some(r => r.success !== true)) fail('commit_batch_incomplete')
      const readback = await readOpbNavCommitReceipt(db, input)
      if (!readback || readback.payload_checksum !== await hash(evidence)) fail('commit_readback_mismatch')
      return readback
    },
  )
  return receipt
}

function withoutOpbControl(config: RecordValue) {
  const out = structuredClone(config)
  for (const root of [out.alphaFramework, out.alpha_framework]) {
    if (!root?.allocation) continue
    delete root.allocation.opbArmPrior
    delete root.allocation.opb_arm_prior
    delete root.allocation.controller
  }
  return out
}

function opbPrior(config: RecordValue) {
  const allocation = (config.alphaFramework ?? config.alpha_framework)?.allocation ?? {}
  return Object.hasOwn(allocation, 'opbArmPrior') ? allocation.opbArmPrior : allocation.opb_arm_prior ?? null
}

function opbController(config: RecordValue) {
  return (config.alphaFramework ?? config.alpha_framework)?.allocation?.controller
}

/** Reconcile the original immutable receipt, never synthesize offline/control PASS.
 * D1 is authoritative; KV is a recoverable projection, not an atomic second store.
 */
export async function projectOpbNavChampion(db: D1Database, kv: KVNamespace,
  receipt: OpbNavCommitReceipt, readCurrent: NavCurrentConfigReader, env?: import('../types').Bindings) {
  const identity = { artifactId: receipt.artifact_id, artifactChecksum: receipt.artifact_checksum }
  const artifact = JSON.parse(receipt.evidence.gate.candidate_payload_json)
  const frozen = receipt.evidence.configuration
  const assertCurrent = async () => {
    const actual = await readOpbNavCommitReceipt(db, identity)
    if (!actual || actual.payload_checksum !== receipt.payload_checksum) fail('projection_pointer_changed')
    await verifyNavFormalBaseline(db, frozen.formal_baseline_identity, env)
    const fence = await db.prepare(EV_FENCE).first<{ token: string }>()
    if (!fence || fence.token !== receipt.evidence.serving_fence) fail('projection_ev_changed')
    const current = await readCurrent()
    if (!same(current.riskConfig, frozen.risk_config)
      || !same(withoutOpbControl(current.tradingConfig), withoutOpbControl(frozen.trading_config))
      || ![opbController(frozen.trading_config), 'OnlinePortfolioBandit'].includes(opbController(current.tradingConfig))
      || ![opbPrior(frozen.trading_config), artifact].some(value => same(value, opbPrior(current.tradingConfig)))) {
      fail('projection_configuration_changed')
    }
    return current
  }
  const current = await assertCurrent()
  const config = structuredClone(current.tradingConfig)
  config.alphaFramework.allocation.opbArmPrior = artifact
  // The original NAV candidate runs the OPB controller, not merely a stored
  // prior. Adopt exactly that tested intervention; all other knobs stay fixed.
  config.alphaFramework.allocation.controller = 'OnlinePortfolioBandit'
  delete config.alphaFramework.allocation.opb_arm_prior
  const errors = validateTradingConfig(config as any)
  if (errors.length) fail(`projection_config_invalid:${errors.join(',')}`)
  const previousRaw = await kv.get('trading:config', 'json')
  const rawTarget = preserveStrategyGovernanceFromRaw(previousRaw, config)
  const verifyCurrent = async () => {
    await assertCurrent()
    if (!same(await kv.get('trading:config', 'json'), rawTarget)) fail('control_config_changed')
  }
  if (same(previousRaw, rawTarget)) {
    await verifyCurrent()
    return { snapshot: null, config, verifyCurrent } // Exact recovery is read-only, not another config version.
  }
  const snapshot = await setTradingConfig(kv, rawTarget as any, {
    source: SCHEMA, push_id: `${receipt.artifact_checksum}:${receipt.evidence.decision_checksum}`,
  }, async () => {
    await assertCurrent()
    if (!same(await kv.get('trading:config', 'json'), previousRaw)) fail('projection_config_raced')
  })
  invalidateConfigCache()
  // A dropped write, lost ACK or changed serving baseline is not closure.
  if (!same(await kv.get('trading:config', 'json'), rawTarget)) fail('projection_readback_mismatch')
  await assertCurrent()
  return { snapshot, config, verifyCurrent }
}

/** Read the original formal allocation seal, not a new efficacy gate or queue.
 * Publication may finish before the next allocation; an existing failed run
 * must never be replaced by an older success or labelled normal waiting.
 */
export async function readOpbNavControlExecution(db: D1Database, receipt: OpbNavCommitReceipt,
  config: RecordValue, now = new Date()) {
  const history = await db.prepare('SELECT effective_at FROM model_champion_history WHERE model_name=? AND retired_at IS NULL')
    .bind(OWNER).first<RecordValue>()
  const rawTime = history?.effective_at
  const published = typeof rawTime === 'string' && /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(rawTime)
    ? rawTime.replace(' ', 'T') + 'Z' : rawTime
  const timestamp = (value: any) => typeof value === 'string' && /(?:Z|[+-]\d{2}:\d{2})$/.test(value)
    ? Date.parse(value) : NaN
  const publishedAt = timestamp(published)
  if (!Number.isFinite(publishedAt) || publishedAt > now.getTime()) fail('control_publication_clock_invalid')
  const publishedDay = new Date(publishedAt + 8 * 3600000).toISOString().slice(0, 10)
  const base = { publication_receipt_checksum: receipt.payload_checksum,
    artifact_id: receipt.artifact_id, artifact_checksum: receipt.artifact_checksum,
    published_at: published, can_write_order: false }
  let cursorTime: string | null = null, cursorId = ''
  for (;;) {
    const rows = (await db.prepare(`SELECT * FROM paired_nav_frozen_manifests_v1
      WHERE snapshot_kind='allocation_context' AND prospective=1
        AND julianday(frozen_at)>=julianday(?) AND julianday(frozen_at)<=julianday(?)
        AND (? IS NULL OR julianday(frozen_at)<julianday(?)
          OR (julianday(frozen_at)=julianday(?) AND snapshot_id<?))
      ORDER BY julianday(frozen_at) DESC,snapshot_id DESC LIMIT 32`)
      .bind(published, now.toISOString(), cursorTime, cursorTime, cursorTime, cursorId)
      .all<RecordValue>()).results ?? []
    if (!rows.length) break
    for (const manifest of rows) {
      if (!Number.isInteger(manifest.part_count) || manifest.part_count < 1) fail('control_parts_invalid')
      const raw = await readPairedNavSnapshotRaw(db, manifest, true)
      const payload = JSON.parse(raw), parent = payload.content
      const frozenAt = timestamp(manifest.frozen_at)
      if (!parent || payload.schema_version !== 'paired-nav-journal-v1'
        || payload.signal_date !== manifest.signal_date || payload.source_run_id !== manifest.source_run_id
        || payload.snapshot_kind !== 'allocation_context' || !Number.isFinite(frozenAt)
        || frozenAt > now.getTime()) fail('control_snapshot_identity_invalid')
      if (parent.upstream_allocation_context_snapshot_id) continue // Not a second formal run.
      const source = parent.inputs?.nav_control_context
      if (!source) {
        // A same-day allocation already in flight may predate publication.
        // A new config / later daily run without this source is a real gap.
        if (opbPrior(parent.trading_config ?? {})?.artifact_id === receipt.artifact_id
          || manifest.signal_date > publishedDay) fail('control_source_missing_after_publication')
        continue
      }
      const observedAt = timestamp(source.observed_at)
      if (!Number.isFinite(observedAt) || observedAt > frozenAt) fail('control_observation_clock_invalid')
      if (observedAt < publishedAt) continue // Original in-flight allocation, not a backfilled grant.
      const record = source.record
      if (!record || typeof record.promotion_evidence_json !== 'string'
        || await hash(record.promotion_evidence_json) !== receipt.payload_checksum
        || record.champion_artifact_id !== receipt.artifact_id || record.checksum !== receipt.artifact_checksum
        || !same(parent.trading_config, config) || !same(source.trading_config, config)
        || !same(parent.risk_config, receipt.evidence.configuration.risk_config)
        || !same(source.risk_config, parent.risk_config)
        || !same(parent.inputs?.ranking_config, config.ranking ?? {})
        || !same(parent.inputs?.ensemble_v2_cfg, config.ensemble_v2 ?? {})
        || !same(parent.formal_baseline_identity, receipt.evidence.configuration.formal_baseline_identity))
        fail('control_source_changed')
      const capture = parent.capture ?? {}, actual = parent.opb_control_execution ?? {}
      const packet = capture.opb_packet ?? {}, prior = packet.prior_artifact ?? {}, contract = capture.allocation_contract ?? {}
      const disabled = config.ranking?.enabled === false && parent.inputs?.ranking_config?.enabled === false
        && capture.status === 'allocation_disabled_by_frozen_config'
      const empty = Array.isArray(capture.allocation_candidates) && capture.allocation_candidates.length === 0
      const executed = packet.status === 'ok' && contract.controller_effective === 'OnlinePortfolioBandit'
        && contract.opb_production_control_allowed === true && prior.production_control_ready === true
        && prior.candidate_checksum === receipt.artifact_checksum && prior.publication_receipt_checksum === receipt.payload_checksum
      const expectedStatus = disabled || empty ? 'not_applicable' : executed ? 'completed' : 'failed'
      if (actual.artifact_id !== receipt.artifact_id || actual.artifact_checksum !== receipt.artifact_checksum
        || actual.publication_receipt_checksum !== receipt.payload_checksum || actual.can_write_order !== false
        || actual.status !== expectedStatus || actual.control_executed !== (expectedStatus === 'completed')
        || expectedStatus === 'not_applicable' && actual.reason !== 'no_enabled_eligible_allocation'
        || expectedStatus === 'failed' && actual.reason !== 'paired_nav_opb_control_execution_incomplete')
        fail('control_execution_receipt_invalid')
      return { ...base, ...actual, snapshot_id: manifest.snapshot_id, payload_checksum: manifest.payload_checksum,
        signal_date: manifest.signal_date, frozen_at: manifest.frozen_at }
    }
    const last = rows[rows.length - 1]
    cursorTime = last.frozen_at; cursorId = last.snapshot_id
  }
  return { ...base, status: 'awaiting_next_allocation', control_executed: false,
    reason: 'publication_precedes_next_allocation', snapshot_id: null, payload_checksum: null }
}

// Card #954 (P1 learning Phase 1 Batch 1): PG-native SQL constants (unwired; D1 SQL above unchanged)
// Phase 2 wiring notes:
// - Concurrency (SPEC 12/25 + CR r2 F6): execute OPB_NAV_LOCK_TIMEOUT_PG_SQL followed by
//   OPB_NAV_OWNER_LOCK_PG_SQL (`learning:model_champion_pointer:<model_name>`, 64-bit
//   hashtextextended) as the standalone first lock of the READ COMMITTED transaction before any
//   guard/write. Shared across opbNavPublication.ts, opbNavRetirement.ts, and
//   ml-controller/services/model_artifact_registry.py so OPB NAV publish/retire and manual
//   promotion/hotfix on the same `model_name` mutually serialize.
// - Future batches: ANY future writer modifying `model_champion_pointers` (e.g.
//   `worker/src/lib/expectedReturnServingRegistry.ts:512`) MUST acquire this exact same
//   `learning:model_champion_pointer:<model_name>` lock (preceded by `SET LOCAL lock_timeout = '5s'`)
//   as the first statement of its transaction.
// - Guard abort errors: PG raises `invalid input syntax for type integer: "<reason>"` instead of
//   D1's `malformed JSON`; match guard aborts via `.includes('<reason>')`.
export const OPB_NAV_LOCK_TIMEOUT_PG_SQL = `SET LOCAL lock_timeout = '5s'`

export const OPB_NAV_OWNER_LOCK_PG_SQL = `
  SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))
`

export const OPB_NAV_PUB_LOCK_CANDIDATE_PG_SQL = `
  SELECT artifact_id
    FROM learning.model_artifact_registry
   WHERE artifact_id = $1::TEXT
     FOR UPDATE
`

export const OPB_NAV_SERVING_EV_FENCE_PG_SQL = `
  SELECT '['
    || '[' || COALESCE((
         SELECT string_agg(
           '[' || COALESCE(to_json(p.model_name)::text, 'null')
           || ',' || COALESCE(to_json(p.champion_version)::text, 'null')
           || ',' || COALESCE(to_json(p.champion_artifact_id)::text, 'null')
           || ',' || COALESCE(to_json(r.state)::text, 'null')
           || ',' || COALESCE(to_json(r.checksum)::text, 'null')
           || ',' || COALESCE(to_json(r.version)::text, 'null')
           || ',' || COALESCE(to_json(x.artifact_json)::text, 'null')
           || ',' || COALESCE(to_json(x.payload_checksum)::text, 'null')
           || ',' || COALESCE(to_json(x.source_artifact_checksum)::text, 'null')
           || ',' || COALESCE(to_json(s.owner_state)::text, 'null')
           || ',' || COALESCE(to_json(s.champion_artifact_id)::text, 'null') || ']',
           ',' ORDER BY p.model_name ASC
         )
           FROM learning.model_champion_pointers p
           LEFT JOIN learning.model_artifact_registry r ON r.artifact_id = p.champion_artifact_id
           LEFT JOIN learning.expected_return_artifact_payloads x ON x.artifact_id = p.champion_artifact_id
           LEFT JOIN learning.expected_return_owner_state_v2 s ON s.owner = p.model_name
          WHERE p.model_name IN ('l4_alpha_ev', 'allocator_ev_fusion')
       ), '') || ']'
    || ','
    || '[' || COALESCE((
         SELECT string_agg(
           '[' || COALESCE(to_json(model_name)::text, 'null')
           || ',' || COALESCE(to_json(artifact_id)::text, 'null')
           || ',' || COALESCE(to_json(model_fingerprint)::text, 'null')
           || ',' || COALESCE(to_json(model_version)::text, 'null')
           || ',' || COALESCE(to_json(state)::text, 'null') || ']',
           ',' ORDER BY model_name ASC
         )
           FROM learning.expected_return_forward_guard_state
          WHERE model_name = 'allocator_ev_fusion'
       ), '') || ']'
    || ']' AS token
`

export const OPB_NAV_PUB_GUARD_EV_CONTEXT_PG_SQL = `
  SELECT CASE WHEN (${OPB_NAV_SERVING_EV_FENCE_PG_SQL}) = $1::TEXT
    THEN 1 ELSE CAST(('opb_nav_ev_context_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const OPB_NAV_PUB_FORMAL_BASELINE_PG_SQL = `
  SELECT artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum
    FROM learning.active8_ensemble_pointer_v1
   WHERE singleton_id = 1
`

export const OPB_NAV_PUB_PRIOR_BY_ID_CHECKSUM_PG_SQL = `
  SELECT artifact_id, model_name, version, candidate_type, state, artifact_path, metadata_path,
         training_run_id, training_manifest_path, trained_from_snapshot, evaluation_baseline_version,
         final_compared_to, feature_policy_version, checksum, source_run_date, is_monthly,
         offline_gate_status, offline_gate_decision, offline_gate_failed_gates, offline_evidence_json,
         live_gate_status, live_evidence_json, promotion_decision, approval_state, created_at, updated_at
    FROM learning.model_artifact_registry
   WHERE artifact_id = $1
     AND checksum = $2
`

export const OPB_NAV_PUB_POINTER_BY_MODEL_PG_SQL = `
  SELECT model_name, champion_version, champion_artifact_id, rollback_version, rollback_artifact_id,
         promoted_at, promotion_reason, promotion_evidence_json, updated_at
    FROM learning.model_champion_pointers
   WHERE model_name = $1
`

export const OPB_NAV_PUB_OPEN_HISTORY_PG_SQL = `
  SELECT event_id, model_name, version, artifact_id, effective_at, retired_at,
         source, evidence_grade, evidence_json, created_at
    FROM learning.model_champion_history
   WHERE model_name = $1
     AND retired_at IS NULL
`

export const OPB_NAV_PUB_GUARD_CANDIDATE_PG_SQL = `
  SELECT CASE WHEN EXISTS(
    SELECT 1 FROM learning.model_artifact_registry
     WHERE artifact_id = $1::TEXT
       AND checksum = $2::TEXT
       AND state = $3::TEXT
       AND version = $4::TEXT
       AND model_name = $5::TEXT
       AND candidate_type = $6::TEXT
       AND source_run_date = $7::TEXT
       AND training_run_id = $8::TEXT
       AND offline_evidence_json = $9::TEXT
       AND live_evidence_json = $10::TEXT
  ) THEN 1 ELSE CAST(('opb_nav_candidate_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`

export const OPB_NAV_PUB_ARCHIVE_PRIOR_PRODUCTION_PG_SQL = `
  UPDATE learning.model_artifact_registry
     SET state = 'archived',
         promotion_decision = 'replaced_by_opb_nav_champion',
         updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   WHERE model_name = $1
     AND state = 'production'
     AND artifact_id <> $2
`

export const OPB_NAV_PUB_PROMOTE_ARTIFACT_PG_SQL = `
  UPDATE learning.model_artifact_registry
     SET state = 'production',
         live_gate_status = 'promoted',
         promotion_decision = $1,
         approval_state = 'not_required',
         updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   WHERE artifact_id = $2
`

export const OPB_NAV_PUB_UPSERT_POINTER_PG_SQL = `
  INSERT INTO learning.model_champion_pointers
    (model_name, champion_version, champion_artifact_id, rollback_version, rollback_artifact_id,
     promotion_reason, promotion_evidence_json)
  VALUES ($1, $2, $3, $4, $5, $6, $7)
  ON CONFLICT (model_name) DO UPDATE SET
    champion_version = EXCLUDED.champion_version,
    champion_artifact_id = EXCLUDED.champion_artifact_id,
    rollback_version = EXCLUDED.rollback_version,
    rollback_artifact_id = EXCLUDED.rollback_artifact_id,
    promotion_reason = EXCLUDED.promotion_reason,
    promotion_evidence_json = EXCLUDED.promotion_evidence_json,
    promoted_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
    updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
`

export const OPB_NAV_PUB_RETIRE_OPEN_HISTORY_PG_SQL = `
  UPDATE learning.model_champion_history
     SET retired_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   WHERE model_name = $1
     AND retired_at IS NULL
`

export const OPB_NAV_PUB_INSERT_HISTORY_PG_SQL = `
  INSERT INTO learning.model_champion_history
    (event_id, model_name, version, artifact_id, effective_at, source, evidence_grade, evidence_json)
  VALUES (
    $1, $2, $3, $4,
    to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
    'model_champion_history', 'exact', $5
  )
`

export const OPB_NAV_PUB_OPEN_HISTORY_EFFECTIVE_AT_PG_SQL = `
  SELECT effective_at
    FROM learning.model_champion_history
   WHERE model_name = $1
     AND retired_at IS NULL
`

export const OPB_NAV_PUB_CONTROL_MANIFEST_PAGE_PG_SQL = `
  SELECT snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum,
         part_count, prospective, snapshot_kind, parent_snapshot_id
    FROM learning.paired_nav_frozen_manifests_v1
   WHERE snapshot_kind = 'allocation_context'
     AND prospective = 1
     AND sv_compat.julianday(frozen_at) >= sv_compat.julianday($1::TEXT)
     AND sv_compat.julianday(frozen_at) <= sv_compat.julianday($2::TEXT)
     AND (
       $3::TEXT IS NULL
       OR sv_compat.julianday(frozen_at) < sv_compat.julianday($4::TEXT)
       OR (sv_compat.julianday(frozen_at) = sv_compat.julianday($5::TEXT) AND snapshot_id < $6::TEXT)
     )
   ORDER BY sv_compat.julianday(frozen_at) DESC NULLS LAST, snapshot_id DESC
   LIMIT 32
`

// ── Card #954 (P1 learning Batch 954-ng-2): Unified Champion Promotion Lock Order (additive; D1 unchanged) ──
//
// Card #954 closure Item 2: supersedes PR #905's single-owner advisory lock + PR #930's `FOR SHARE`-only
// guard header, which deadlocked under live PG16 against concurrent `l4_alpha_ev` / `allocator_ev_fusion` /
// `active8_bundle_promotion` writes via shared `learning.data_domain_control_revisions` triggers.
//
// Unified READ COMMITTED transaction lock order (aligned byte-for-byte with `pairedNavPromotionContext.ts`
// and PR #951 r2 `expectedReturnServingRegistry.ts`):
//   1. OPB_NAV_PUB_UNIFIED_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. OPB_NAV_PUB_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL (`learning:active8_bundle_promotion`)
//   3. OPB_NAV_PUB_UNIFIED_LOCK_OWNER_PG_SQL (`learning:model_champion_pointer:<model_name>`) for each key in
//      `OPB_NAV_PUB_UNIFIED_OWNER_LOCK_KEYS` = `['allocator_ev_fusion', 'l4_alpha_ev', 'opb_arm_prior']`
//      (covers own owner + `l4_alpha_ev` for `navPointerCompareAndSwapGuard` + `allocator_ev_fusion` for `EV_FENCE`)
//   4. OPB_NAV_PUB_UNIFIED_LOCK_JOURNAL_PG_SQL (`learning:paired_nav_daily_journal:<pair_id>` ascending)
//   5. Standalone FOR SHARE row locks:
//      - OPB_NAV_PUB_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL
//      - OPB_NAV_PUB_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL (`allocator_ev_fusion`, `l4_alpha_ev`, `opb_arm_prior`)
//      - PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL
//   6. Target-table FOR UPDATE row locks (`model_artifact_registry` candidate + prior production, `model_champion_history`)
//   7. Re-read previous `opb_arm_prior` pointer -> CAS guards -> 5 commit writes

export const OPB_NAV_PUB_UNIFIED_OWNER_LOCK_KEYS = [
  'allocator_ev_fusion',
  'l4_alpha_ev',
  'opb_arm_prior',
] as const

export const OPB_NAV_PUB_UNIFIED_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const OPB_NAV_PUB_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"

export const OPB_NAV_PUB_UNIFIED_LOCK_OWNER_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"

export const OPB_NAV_PUB_UNIFIED_LOCK_JOURNAL_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"

export const OPB_NAV_PUB_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL = `
SELECT singleton_id
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
   FOR SHARE
`.trim()

export const OPB_NAV_PUB_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL = `
SELECT model_name
  FROM learning.model_champion_pointers
 WHERE model_name IN ('allocator_ev_fusion', 'l4_alpha_ev', 'opb_arm_prior')
 ORDER BY model_name ASC
   FOR SHARE
`.trim()

export const OPB_NAV_PUB_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL = `
SELECT artifact_id
  FROM learning.model_artifact_registry
 WHERE model_name = $1
   AND (state = 'production' OR artifact_id = $2)
 ORDER BY artifact_id ASC
   FOR UPDATE
`.trim()

export const OPB_NAV_PUB_UNIFIED_ROW_LOCK_HISTORY_PG_SQL = `
SELECT event_id
  FROM learning.model_champion_history
 WHERE model_name = $1
   AND retired_at IS NULL
 ORDER BY event_id ASC
   FOR UPDATE
`.trim()
