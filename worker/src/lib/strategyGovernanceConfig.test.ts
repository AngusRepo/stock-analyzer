import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { adminConfigCoreRoutes } from '../routes/adminConfigCoreRoutes'
import { adminConfigLifecycleRoutes } from '../routes/adminConfigLifecycleRoutes'
import { adminConfigWorkflowRoutes } from '../routes/adminConfigWorkflowRoutes'
import { adminOptunaRoutes } from '../routes/adminOptunaRoutes'
import type { Bindings } from '../types'
import { L4_ALPHA_EV_CONTRACT } from './evidenceContracts'
import { PRODUCTION_OVERRIDE_HEADER } from './parameterCandidateRegistry'
import {
  projectOpbNavChampion,
  readOpbNavCommitReceipt,
  readOpbNavControlExecution,
} from './opbNavPublication'
import { reconcileOpbNavPublication } from './opbNavRetirement'
import {
  STRATEGY_GOVERNANCE_ALLOWED_KEYS,
  STRATEGY_GOVERNANCE_CONFIG_KEY,
  STRATEGY_GOVERNANCE_FIELD_BOUNDS,
  computeStrategyGovernanceChecksum,
  extractStrategyGovernanceThresholds,
  preserveStrategyGovernanceBlock,
  preserveStrategyGovernanceFromRaw,
  readStrategyGovernanceConfig,
  validateStrategyGovernanceConfig,
  type StrategyGovernanceConfig,
} from './strategyGovernanceConfig'
import {
  DEFAULT_TRADING_CONFIG,
  buildChampionTradingConfig,
  getTradingConfig,
  invalidateConfigCache,
  setChallenger,
  setTradingConfig,
  writeSandbox,
} from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'

const APPROVED_GOVERNANCE: StrategyGovernanceConfig = Object.freeze({
  minEvaluableDecisions: 30,
  minRewardSamples: 30,
  minMatureDates: 10,
  minActiveStrategies: 6,
  maxMonthlyRosterChanges: 4,
})

const STALE_GOVERNANCE: StrategyGovernanceConfig = Object.freeze({
  minEvaluableDecisions: 12,
  minRewardSamples: 12,
  minMatureDates: 5,
  minActiveStrategies: 2,
  maxMonthlyRosterChanges: 1,
})

const SERVICE_TOKEN = 'test-phase0-service-token'

class FakeKV {
  store = new Map<string, string>()
  puts: string[] = []

  async get(key: string, mode?: string) {
    const raw = this.store.get(key)
    if (raw == null) return null
    return mode === 'json' ? JSON.parse(raw) : raw
  }

  async put(key: string, value: string) {
    this.puts.push(key)
    this.store.set(key, value)
  }

  async delete(key: string) {
    this.store.delete(key)
  }

  async list(options?: { prefix?: string; limit?: number }) {
    const prefix = options?.prefix ?? ''
    const keys = [...this.store.keys()]
      .filter((key) => key.startsWith(prefix))
      .slice(0, options?.limit ?? 1000)
      .map((name) => ({ name }))
    return { keys, list_complete: true }
  }
}

function createSqliteD1(t: { after: (fn: () => void) => void }, tables: string[]) {
  const sql = new DatabaseSync(':memory:')
  t.after(() => sql.close())
  const schema = readFileSync('domain-schemas/learning.sql', 'utf8')
  for (const table of tables) {
    const ddl = schema.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))?.[0]
    assert(ddl, `missing learning.sql DDL for table ${table}`)
    sql.exec(ddl)
  }
  const db = {
    prepare(query: string) {
      const stmt = sql.prepare(query)
      let params: any[] = []
      return {
        bind(...values: any[]) {
          params = values
          return this
        },
        execute() {
          return stmt.run(...params)
        },
        async run() {
          stmt.run(...params)
          return { success: true, results: [], meta: {} }
        },
        async first() {
          return stmt.get(...params) ?? null
        },
        async all() {
          return { results: stmt.all(...params) }
        },
      }
    },
    async batch(statements: any[]) {
      sql.exec('BEGIN')
      try {
        const results = statements.map((statement) => {
          statement.execute()
          return { success: true, results: [], meta: {} }
        })
        sql.exec('COMMIT')
        return results
      } catch (error) {
        sql.exec('ROLLBACK')
        throw error
      }
    },
  } as unknown as D1Database
  return { sql, db }
}

function makeBaseTradingConfig() {
  return withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)) as Record<string, any>
}

function makeEnv(kv: FakeKV, db: D1Database): Bindings {
  return {
    KV: kv,
    DB: db,
    LEARNING_DB: db,
    STOCKVISION_AUTH_TOKEN: SERVICE_TOKEN,
  } as unknown as Bindings
}

function authHeaders(extra: Record<string, string> = {}) {
  return {
    Authorization: `Bearer ${SERVICE_TOKEN}`,
    'Content-Type': 'application/json',
    ...extra,
  }
}

function sha256Hex(raw: string): string {
  return createHash('sha256').update(raw).digest('hex')
}

function canonical(value: any): any {
  if (Array.isArray(value)) return value.map(canonical)
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key])]))
  }
  return value
}

// ─── 1. Unit tests for strategyGovernanceConfig.ts ──────────────────────────

test('validateStrategyGovernanceConfig accepts Wei approved 30/30/10/6/4 and boundary values', async () => {
  const validated = validateStrategyGovernanceConfig({ ...APPROVED_GOVERNANCE })
  assert.deepEqual(validated, APPROVED_GOVERNANCE)
  assert.deepEqual(extractStrategyGovernanceThresholds(validated), {
    min_evaluable_decisions: 30,
    min_reward_samples: 30,
    min_mature_dates: 10,
  })

  const minValid = validateStrategyGovernanceConfig({
    minEvaluableDecisions: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minEvaluableDecisions.min,
    minRewardSamples: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minRewardSamples.min,
    minMatureDates: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minMatureDates.min,
    minActiveStrategies: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minActiveStrategies.min,
    maxMonthlyRosterChanges: STRATEGY_GOVERNANCE_FIELD_BOUNDS.maxMonthlyRosterChanges.min,
  })
  assert.equal(minValid.minActiveStrategies, 1)

  const maxValid = validateStrategyGovernanceConfig({
    minEvaluableDecisions: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minEvaluableDecisions.max,
    minRewardSamples: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minRewardSamples.max,
    minMatureDates: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minMatureDates.max,
    minActiveStrategies: STRATEGY_GOVERNANCE_FIELD_BOUNDS.minActiveStrategies.max,
    maxMonthlyRosterChanges: STRATEGY_GOVERNANCE_FIELD_BOUNDS.maxMonthlyRosterChanges.max,
  })
  assert.equal(maxValid.maxMonthlyRosterChanges, 26)

  const digestA = await computeStrategyGovernanceChecksum(APPROVED_GOVERNANCE)
  const digestB = await computeStrategyGovernanceChecksum({
    maxMonthlyRosterChanges: 4,
    minActiveStrategies: 6,
    minMatureDates: 10,
    minRewardSamples: 30,
    minEvaluableDecisions: 30,
  })
  assert.match(digestA, /^[0-9a-f]{64}$/)
  assert.equal(digestA, digestB)
})

test('readStrategyGovernanceConfig fails closed on missing, malformed, extra-key, or out-of-range KV (zero fallback defaults)', async () => {
  const kv = new FakeKV()

  // Missing trading:config
  await assert.rejects(
    readStrategyGovernanceConfig(kv as unknown as KVNamespace),
    /^Error: strategy_governance_config_missing$/,
  )

  // trading:config present without strategyGovernance
  await kv.put('trading:config', JSON.stringify(makeBaseTradingConfig()))
  await assert.rejects(
    readStrategyGovernanceConfig(kv as unknown as KVNamespace),
    /^Error: strategy_governance_config_missing$/,
  )

  // strategyGovernance: null
  await kv.put('trading:config', JSON.stringify({ ...makeBaseTradingConfig(), strategyGovernance: null }))
  await assert.rejects(
    readStrategyGovernanceConfig(kv as unknown as KVNamespace),
    /^Error: strategy_governance_config_missing$/,
  )

  // Non-object strategyGovernance
  for (const invalidBlock of [[], '30', 30, true]) {
    await kv.put('trading:config', JSON.stringify({ ...makeBaseTradingConfig(), strategyGovernance: invalidBlock }))
    await assert.rejects(
      readStrategyGovernanceConfig(kv as unknown as KVNamespace),
      /^Error: strategy_governance_config_invalid:strategyGovernance$/,
    )
  }

  // Unknown extra key
  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: { ...APPROVED_GOVERNANCE, cooldownWeightMode: 'zero' },
  }))
  await assert.rejects(
    readStrategyGovernanceConfig(kv as unknown as KVNamespace),
    /^Error: strategy_governance_config_invalid:cooldownWeightMode$/,
  )

  // Missing each required field & invalid type / out-of-range
  for (const field of STRATEGY_GOVERNANCE_ALLOWED_KEYS) {
    const missing = { ...APPROVED_GOVERNANCE } as Record<string, unknown>
    delete missing[field]
    await kv.put('trading:config', JSON.stringify({ ...makeBaseTradingConfig(), strategyGovernance: missing }))
    await assert.rejects(
      readStrategyGovernanceConfig(kv as unknown as KVNamespace),
      new RegExp(`^Error: strategy_governance_config_invalid:${field}$`),
    )

    const bounds = STRATEGY_GOVERNANCE_FIELD_BOUNDS[field]
    for (const badVal of [0, -1, bounds.min - 1, bounds.max + 1, 1.5, '6', null, true]) {
      await kv.put('trading:config', JSON.stringify({
        ...makeBaseTradingConfig(),
        strategyGovernance: { ...APPROVED_GOVERNANCE, [field]: badVal },
      }))
      await assert.rejects(
        readStrategyGovernanceConfig(kv as unknown as KVNamespace),
        new RegExp(`^Error: strategy_governance_config_invalid:${field}$`),
      )
    }
  }

  // Valid readback
  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  assert.deepEqual(
    await readStrategyGovernanceConfig(kv as unknown as KVNamespace),
    APPROVED_GOVERNANCE,
  )
})

test('preserveStrategyGovernanceBlock strictly mirrors live raw KV (preserves, replaces stale, strips when absent, no-op when both absent)', async () => {
  const kv = new FakeKV()
  const cleanCandidate = { a: 1 }

  // 1) Live raw absent (no trading:config) + clean input -> same reference (Phase 0 no-op)
  assert.equal(await preserveStrategyGovernanceBlock(kv as unknown as KVNamespace, cleanCandidate), cleanCandidate)
  assert.equal(Object.prototype.hasOwnProperty.call(cleanCandidate, STRATEGY_GOVERNANCE_CONFIG_KEY), false)

  // 2) Live raw absent (no trading:config) + input carries strategyGovernance -> stripped onto shallow copy without mutating input
  const callerInjected = { a: 1, strategyGovernance: STALE_GOVERNANCE }
  const strippedNoKey = await preserveStrategyGovernanceBlock(kv as unknown as KVNamespace, callerInjected)
  assert.notEqual(strippedNoKey, callerInjected)
  assert.equal(Object.prototype.hasOwnProperty.call(strippedNoKey, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
  assert.deepEqual(strippedNoKey, { a: 1 })
  assert.deepEqual(callerInjected.strategyGovernance, STALE_GOVERNANCE, 'input object must not be mutated')

  // 3) Present trading:config without strategyGovernance + clean input -> same reference
  await kv.put('trading:config', JSON.stringify(makeBaseTradingConfig()))
  assert.equal(await preserveStrategyGovernanceBlock(kv as unknown as KVNamespace, cleanCandidate), cleanCandidate)
  assert.equal(Object.prototype.hasOwnProperty.call(cleanCandidate, STRATEGY_GOVERNANCE_CONFIG_KEY), false)

  // 4) Present trading:config without strategyGovernance + input carries strategyGovernance -> stripped without mutating input
  const strippedEmptyRaw = await preserveStrategyGovernanceBlock(kv as unknown as KVNamespace, callerInjected)
  assert.notEqual(strippedEmptyRaw, callerInjected)
  assert.equal(Object.prototype.hasOwnProperty.call(strippedEmptyRaw, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
  assert.deepEqual(callerInjected.strategyGovernance, STALE_GOVERNANCE, 'input object must not be mutated')

  // 5) Present trading:config with strategyGovernance -> shallow copy with cloned live block, replaces stale without mutating input
  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const staleCandidate = { a: 1, strategyGovernance: STALE_GOVERNANCE }
  const preserved = await preserveStrategyGovernanceBlock(kv as unknown as KVNamespace, staleCandidate)
  assert.notEqual(preserved, staleCandidate)
  assert.deepEqual(preserved.strategyGovernance, APPROVED_GOVERNANCE)
  assert.deepEqual(staleCandidate.strategyGovernance, STALE_GOVERNANCE, 'input object must not be mutated')

  // 6) Pure helper preserveStrategyGovernanceFromRaw mirrors all cases
  const rawWithGov = { strategyGovernance: { ...APPROVED_GOVERNANCE } }
  const pureReplaced = preserveStrategyGovernanceFromRaw(rawWithGov, staleCandidate)
  assert.notEqual(pureReplaced, staleCandidate)
  assert.deepEqual(pureReplaced.strategyGovernance, APPROVED_GOVERNANCE)
  assert.notEqual(pureReplaced.strategyGovernance, rawWithGov.strategyGovernance, 'must deep-clone live raw block')
  assert.deepEqual(staleCandidate.strategyGovernance, STALE_GOVERNANCE)

  for (const absentRaw of [null, undefined, 'not-an-object', [], {}, { strategyGovernance: undefined }]) {
    assert.equal(preserveStrategyGovernanceFromRaw(absentRaw, cleanCandidate), cleanCandidate)
    const stripped = preserveStrategyGovernanceFromRaw(absentRaw, callerInjected)
    assert.notEqual(stripped, callerInjected)
    assert.equal(Object.prototype.hasOwnProperty.call(stripped, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
    assert.deepEqual(callerInjected.strategyGovernance, STALE_GOVERNANCE)
  }
})

async function assertIsolateCacheCleanAndRawPreserved(
  kv: FakeKV,
  expectedGovernance: StrategyGovernanceConfig,
  label: string,
) {
  const raw = await kv.get('trading:config', 'json') as Record<string, any>
  assert.deepEqual(raw.strategyGovernance, expectedGovernance, `${label}: raw KV must preserve strategyGovernance`)
  // B1: non-bypassed getTradingConfig(kv) immediately after write must never leak strategyGovernance from isolate cache
  const cachedConfig = await getTradingConfig(kv as unknown as KVNamespace) as Record<string, any>
  assert.equal(
    Object.prototype.hasOwnProperty.call(cachedConfig, STRATEGY_GOVERNANCE_CONFIG_KEY),
    false,
    `${label}: un-bypassed getTradingConfig(kv) must not leak strategyGovernance from isolate cache`,
  )
}

// ─── 2. Contract tests for Paths 1–8 (Admin Routes) ─────────────────────────

test('Path 1: POST /api/admin/optuna-push preserves strategyGovernance on both prod and sandbox writes', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const { db } = createSqliteD1(t, [
    'parameter_candidate_registry',
    'parameter_candidate_events',
  ])
  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const env = makeEnv(kv, db)

  // Sandbox push
  const sbRes = await adminOptunaRoutes.request('/api/admin/optuna-push', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({
      source: 'rrg',
      params: { leadingBonus: 0.12, improvingBonus: 0.06, weakeningBonus: -0.04, laggingPenalty: -0.09 },
      meta: { run_id: 'optuna-sb-1' },
    }),
  }, env)
  assert.equal(sbRes.status, 200)
  const sbBody = await sbRes.json() as any
  assert.equal(sbBody.target, 'sandbox')
  const sbEntry = await kv.get(sbBody.sandbox_id, 'json') as any
  assert.deepEqual(sbEntry.config.strategyGovernance, APPROVED_GOVERNANCE)

  // Prod push (?prod=1 + X-Confirm-Prod: true)
  const prodRes = await adminOptunaRoutes.request('/api/admin/optuna-push?prod=1', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Prod': 'true' }),
    body: JSON.stringify({
      source: 'rrg',
      params: { leadingBonus: 0.15, improvingBonus: 0.05, weakeningBonus: -0.05, laggingPenalty: -0.1 },
      meta: { run_id: 'optuna-prod-1' },
    }),
  }, env)
  assert.equal(prodRes.status, 200)
  const prodStored = await kv.get('trading:config', 'json') as any
  assert.equal(prodStored.rrg.leadingBonus, 0.15)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 1 optuna-push prod')
})

test('Path 2: PUT /api/admin/config rejects strategyGovernance in body (400) and preserves live raw block otherwise', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const { db } = createSqliteD1(t, ['parameter_candidate_events'])
  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const env = makeEnv(kv, db)

  // Body containing strategyGovernance -> 400 config_put_cannot_write_owned_blocks
  const rejectRes = await adminConfigCoreRoutes.request('/api/admin/config', {
    method: 'PUT',
    headers: authHeaders({ [PRODUCTION_OVERRIDE_HEADER]: 'true' }),
    body: JSON.stringify({
      override_reason: 'attempt to overwrite governance',
      strategyGovernance: STALE_GOVERNANCE,
    }),
  }, env)
  assert.equal(rejectRes.status, 400)
  const rejectBody = await rejectRes.json() as any
  assert.equal(rejectBody.error, 'config_put_cannot_write_owned_blocks')
  assert.deepEqual(rejectBody.fields, ['strategyGovernance'])
  assert.deepEqual((await kv.get('trading:config', 'json') as any).strategyGovernance, APPROVED_GOVERNANCE)

  // Normal PUT without strategyGovernance -> 200 and preserves strategyGovernance verbatim
  const okRes = await adminConfigCoreRoutes.request('/api/admin/config', {
    method: 'PUT',
    headers: authHeaders({ [PRODUCTION_OVERRIDE_HEADER]: 'true' }),
    body: JSON.stringify({
      override_reason: 'phase0 preserve contract test',
      rrg: { leadingBonus: 0.18 },
    }),
  }, env)
  assert.equal(okRes.status, 200)
  const stored = await kv.get('trading:config', 'json') as any
  assert.equal(stored.rrg.leadingBonus, 0.18)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 2 PUT /api/admin/config')
})

test('Path 3: POST /api/admin/config/expected-return/promote preserves strategyGovernance and passes readback', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const { sql, db } = createSqliteD1(t, [
    'model_artifact_registry',
    'model_champion_pointers',
    'model_champion_history',
    'expected_return_artifact_payloads',
    'expected_return_owner_state_v2',
    'expected_return_forward_guard_state',
  ])

  const artifact = {
    expected_return_owner: 'l4_alpha_ev',
    model_version: 'v-phase0-test',
    trained_until: '2026-12-08',
    output_is_net_of_costs: true,
    artifact_contract_version: L4_ALPHA_EV_CONTRACT.artifactContractVersion,
    feature_semantic_version: L4_ALPHA_EV_CONTRACT.featureSemanticVersion,
    label_schema_version: L4_ALPHA_EV_CONTRACT.labelSchemaVersion,
    promotion_state: 'production_approved',
    validation_packet: { decision: 'PASS' },
  }
  const artifactJson = JSON.stringify(artifact)
  const payloadChecksum = sha256Hex(artifactJson)
  const sourceChecksum = 'a'.repeat(64)
  const artifactPath = `gs://test-bucket/ev/${sourceChecksum}.json`
  const artifactId = `l4_alpha_ev:${artifact.model_version}:${sourceChecksum}`
  const evidenceJson = JSON.stringify({
    schema_version: 'expected-return-pointer-promotion-v1',
    owner: 'l4_alpha_ev',
    artifact_checksum: sourceChecksum,
    artifact_path: artifactPath,
    payload_checksum: payloadChecksum,
  })

  sql.prepare(
    `INSERT INTO model_artifact_registry (artifact_id, model_name, version, candidate_type, state, checksum, artifact_path)
     VALUES (?, 'l4_alpha_ev', ?, 'l4_alpha_ev_refresh', 'production', ?, ?)`,
  ).run(artifactId, artifact.model_version, sourceChecksum, artifactPath)
  sql.prepare(
    `INSERT INTO model_champion_pointers (model_name, champion_version, champion_artifact_id, promotion_evidence_json)
     VALUES ('l4_alpha_ev', ?, ?, ?)`,
  ).run(artifact.model_version, artifactId, evidenceJson)
  sql.prepare(
    `INSERT INTO model_champion_history (event_id, model_name, version, artifact_id, effective_at, source, evidence_grade, evidence_json)
     VALUES ('ev-phase0-1', 'l4_alpha_ev', ?, ?, '2026-12-08T00:00:00Z', 'model_champion_history', 'exact', ?)`,
  ).run(artifact.model_version, artifactId, evidenceJson)
  sql.prepare(
    `INSERT INTO expected_return_artifact_payloads
       (artifact_id, model_name, model_version, serving_mode, artifact_json, payload_checksum, source_artifact_checksum, source_artifact_path)
     VALUES (?, 'l4_alpha_ev', ?, 'alpha', ?, ?, ?, ?)`,
  ).run(artifactId, artifact.model_version, artifactJson, payloadChecksum, sourceChecksum, artifactPath)
  sql.prepare(
    `INSERT INTO expected_return_owner_state_v2 (owner, owner_state, champion_artifact_id, reason_code, contract_manifest_version)
     VALUES ('l4_alpha_ev', 'learned_champion', ?, 'fixture', 'fixture')`,
  ).run(artifactId)
  sql.prepare(
    `INSERT INTO expected_return_owner_state_v2 (owner, owner_state, champion_artifact_id, reason_code, contract_manifest_version)
     VALUES ('allocator_ev_fusion', 'safe_abstention', NULL, 'fixture', 'fixture')`,
  ).run()

  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const env = makeEnv(kv, db)

  const res = await adminConfigCoreRoutes.request('/api/admin/config/expected-return/promote', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({
      l4_alpha_ev: {
        artifact_id: artifactId,
        artifact: { model_version: artifact.model_version },
        artifact_checksum: sourceChecksum,
        artifact_path: artifactPath,
      },
    }),
  }, env)
  assert.equal(res.status, 200)
  const body = await res.json() as any
  assert.equal(body.outcomes.l4_alpha_ev.promoted, true)
  assert.equal(body.outcomes.l4_alpha_ev.config_projection_error, null, JSON.stringify(body))

  const stored = await kv.get('trading:config', 'json') as any
  assert.equal(stored.ensemble_v2.l4AlphaEv.model_version, artifact.model_version)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 3 expected-return/promote')
})

test('Path 4 & 5: push-defaults and repair-critical-defaults both preserve strategyGovernance', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const { db } = createSqliteD1(t, ['parameter_candidate_events'])
  const env = makeEnv(kv, db)

  // Path 4: push-defaults
  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const pushRes = await adminConfigCoreRoutes.request('/api/admin/config/push-defaults', {
    method: 'POST',
    headers: authHeaders({ [PRODUCTION_OVERRIDE_HEADER]: 'true' }),
    body: JSON.stringify({ override_reason: 'phase0 push-defaults check' }),
  }, env)
  assert.equal(pushRes.status, 200)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 4 push-defaults')

  // Path 5: repair-critical-defaults (drifted dailyBuyLimit -> needsRepair=true)
  invalidateConfigCache()
  const drifted = makeBaseTradingConfig()
  drifted.position.dailyBuyLimit = 200_000
  drifted.position.manualDailyLimit = 200_000
  await kv.put('trading:config', JSON.stringify({
    ...drifted,
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const repairRes = await adminConfigCoreRoutes.request('/api/admin/config/repair-critical-defaults', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Trading-Config': 'true' }),
    body: JSON.stringify({ dry_run: false }),
  }, env)
  assert.equal(repairRes.status, 200)
  const repairBody = await repairRes.json() as any
  assert.equal(repairBody.mode, 'persisted')
  const repairedStored = await kv.get('trading:config', 'json') as any
  assert.equal(repairedStored.position.dailyBuyLimit, 800_000)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 5 repair-critical-defaults')
})

test('Path 6 & 7: config/promote and config/restore preserve live strategyGovernance even from pre-seed or stale payloads', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const { db } = createSqliteD1(t, [
    'parameter_candidate_registry',
    'parameter_candidate_events',
  ])
  const env = makeEnv(kv, db)

  // Create a pre-seed snapshot BEFORE strategyGovernance exists in KV
  const preSeedConfig = makeBaseTradingConfig()
  preSeedConfig.rrg.leadingBonus = 0.09
  const preSeedSnap = await setTradingConfig(kv as unknown as KVNamespace, preSeedConfig as any, { source: 'pre_seed' })
  assert(preSeedSnap.snapshotId)

  // Now seed live KV with APPROVED_GOVERNANCE + different rrg value
  invalidateConfigCache()
  const liveConfig = makeBaseTradingConfig()
  liveConfig.rrg.leadingBonus = 0.14
  await kv.put('trading:config', JSON.stringify({
    ...liveConfig,
    strategyGovernance: APPROVED_GOVERNANCE,
  }))

  // Write a sandbox carrying STALE_GOVERNANCE and updated rrg
  const sandboxConfig = makeBaseTradingConfig()
  sandboxConfig.rrg.leadingBonus = 0.21
  const sandboxId = await writeSandbox(kv as unknown as KVNamespace, 'rrg', {
    ...sandboxConfig,
    strategyGovernance: STALE_GOVERNANCE,
  } as any)

  // Path 6: POST /api/admin/config/promote
  const promoteRes = await adminConfigWorkflowRoutes.request('/api/admin/config/promote', {
    method: 'POST',
    headers: authHeaders({
      'X-Confirm-Prod': 'true',
      [PRODUCTION_OVERRIDE_HEADER]: 'true',
    }),
    body: JSON.stringify({
      sandbox_id: sandboxId,
      dry_run: false,
      reason: 'phase0 promote preserve check',
    }),
  }, env)
  assert.equal(promoteRes.status, 200)
  const afterPromote = await kv.get('trading:config', 'json') as any
  assert.equal(afterPromote.rrg.leadingBonus, 0.21)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 6 config/promote')

  // Path 7: POST /api/admin/config/restore (restoring pre-seed snapshot without strategyGovernance)
  const restoreRes = await adminConfigWorkflowRoutes.request('/api/admin/config/restore', {
    method: 'POST',
    headers: authHeaders({ 'X-Confirm-Restore': 'true' }),
    body: JSON.stringify({
      snapshot_id: preSeedSnap.snapshotId,
      dry_run: false,
      reason: 'phase0 restore preserve check',
    }),
  }, env)
  assert.equal(restoreRes.status, 200)
  const restoreBody = await restoreRes.json() as any
  assert.equal(restoreBody.mode, 'restored')
  const afterRestore = await kv.get('trading:config', 'json') as any
  assert.equal(afterRestore.rrg.leadingBonus, 0.09)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 7 config/restore')
  const restoreSnap = await kv.get(restoreBody.new_snapshot_id, 'json') as any
  assert.equal(restoreSnap.meta.source, 'restore')
  assert.equal(restoreSnap.meta.push_id, preSeedSnap.snapshotId)
})

test('Path 8: POST /api/admin/config/challenger/promote_to_prod preserves live strategyGovernance', async (t) => {
  invalidateConfigCache()
  const kv = new FakeKV()
  const { db } = createSqliteD1(t, [
    'parameter_candidate_registry',
    'parameter_candidate_events',
    'config_lifecycle_events',
  ])
  const env = makeEnv(kv, db)

  await kv.put('trading:config', JSON.stringify({
    ...makeBaseTradingConfig(),
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  const challengerConfig = makeBaseTradingConfig()
  challengerConfig.rrg.leadingBonus = 0.22
  await setChallenger(kv as unknown as KVNamespace, challengerConfig as any, {
    source: 'manual',
    note: 'phase0 challenger test',
  })

  const res = await adminConfigLifecycleRoutes.request('/api/admin/config/challenger/promote_to_prod', {
    method: 'POST',
    headers: authHeaders({
      'X-Confirm-Prod': 'true',
      [PRODUCTION_OVERRIDE_HEADER]: 'true',
    }),
    body: JSON.stringify({ override_reason: 'phase0 challenger promote check' }),
  }, env)
  assert.equal(res.status, 200)
  const stored = await kv.get('trading:config', 'json') as any
  assert.equal(stored.rrg.leadingBonus, 0.22)
  await assertIsolateCacheCleanAndRawPreserved(kv, APPROVED_GOVERNANCE, 'Path 8 challenger/promote_to_prod')
})

// ─── 3. Contract tests for Paths 9 & 10 (Claude C1 — OPB Publication & Retirement) ──

function createOpbFixture(t: { after: (fn: () => void) => void }) {
  invalidateConfigCache()
  const { sql, db } = createSqliteD1(t, [
    'model_artifact_registry',
    'model_champion_pointers',
    'model_champion_history',
    'expected_return_artifact_payloads',
    'expected_return_owner_state_v2',
    'expected_return_forward_guard_state',
    'active8_ensemble_pointer_v1',
    'active8_ensemble_artifacts_v1',
    'paired_nav_frozen_manifests_v1',
    'paired_nav_frozen_parts_v1',
  ])

  const evArtifact = {
    expected_return_owner: 'l4_alpha_ev',
    model_version: 'l4-ev-opb-phase0',
    trained_until: '2026-12-07',
    output_is_net_of_costs: true,
    artifact_contract_version: L4_ALPHA_EV_CONTRACT.artifactContractVersion,
    feature_semantic_version: L4_ALPHA_EV_CONTRACT.featureSemanticVersion,
    label_schema_version: L4_ALPHA_EV_CONTRACT.labelSchemaVersion,
    promotion_state: 'production_approved',
    validation_packet: { decision: 'PASS' },
  }
  const evRaw = JSON.stringify(evArtifact)
  const evChecksum = sha256Hex(evRaw)
  const evId = `l4_alpha_ev:${evArtifact.model_version}:${evChecksum}`

  sql.prepare(
    `INSERT INTO model_artifact_registry (artifact_id, model_name, version, candidate_type, state, checksum)
     VALUES (?, 'l4_alpha_ev', ?, 'l4_alpha_ev_refresh', 'production', ?)`,
  ).run(evId, evArtifact.model_version, evChecksum)
  sql.prepare(
    `INSERT INTO model_champion_pointers (model_name, champion_version, champion_artifact_id)
     VALUES ('l4_alpha_ev', ?, ?)`,
  ).run(evArtifact.model_version, evId)
  sql.prepare(
    `INSERT INTO expected_return_artifact_payloads
       (artifact_id, model_name, model_version, serving_mode, artifact_json, payload_checksum, source_artifact_checksum)
     VALUES (?, 'l4_alpha_ev', ?, 'alpha', ?, ?, ?)`,
  ).run(evId, evArtifact.model_version, evRaw, evChecksum, evChecksum)
  sql.prepare(
    `INSERT INTO expected_return_owner_state_v2 (owner, owner_state, champion_artifact_id, reason_code, contract_manifest_version)
     VALUES ('l4_alpha_ev', 'learned_champion', ?, 'fixture', 'fixture')`,
  ).run(evId)
  sql.prepare(
    `INSERT INTO expected_return_owner_state_v2 (owner, owner_state, champion_artifact_id, reason_code, contract_manifest_version)
     VALUES ('allocator_ev_fusion', 'safe_abstention', NULL, 'fixture', 'fixture')`,
  ).run()

  const formal = {
    artifact_id: 'active8:phase0-test',
    cohort_id: 'cohort-phase0',
    payload_checksum: '1'.repeat(64),
    base_artifact_set_checksum: '2'.repeat(64),
  }
  sql.prepare(
    `INSERT INTO active8_ensemble_artifacts_v1
       (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, payload_json,
        payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, archive_uri, state, production_effect)
     VALUES (?, ?, ?, '2026-12-07', 'active8-oof-ensemble-serving-artifact-v1', '{}', ?, ?, 'PASS', '{}', 'fixture://local', 'production', 1)`,
  ).run(formal.artifact_id, formal.cohort_id, formal.cohort_id, formal.payload_checksum, formal.base_artifact_set_checksum)
  sql.prepare(
    `INSERT INTO active8_ensemble_pointer_v1
       (singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum, promotion_reason)
     VALUES (1, ?, ?, ?, ?, 'phase0 fixture')`,
  ).run(formal.artifact_id, formal.cohort_id, formal.payload_checksum, formal.base_artifact_set_checksum)

  const preOpbMergedConfig = makeBaseTradingConfig()
  preOpbMergedConfig.alphaFramework.allocation.controller = 'StaticWeight'
  preOpbMergedConfig.ensemble_v2 = {
    ...preOpbMergedConfig.ensemble_v2,
    l4AlphaEv: evArtifact,
    l4_alpha_ev: evArtifact,
  }
  const riskConfig = { maxSingleNamePct: 0.15 }

  const opbModelVersion = 'opb-v3-phase0'
  const opbArtifactId = `opb_arm_prior:${opbModelVersion}`
  const opbArtifact = {
    schema_version: 'opb-arm-prior-artifact-v3',
    artifact_id: opbArtifactId,
    model_version: opbModelVersion,
    expected_return_owner: 'l4_alpha_ev',
    trained_until: '2026-12-07',
    source_expected_return_contract_version: L4_ALPHA_EV_CONTRACT.artifactContractVersion,
    source_expected_return_semantic: L4_ALPHA_EV_CONTRACT.expectedReturnSemantic,
    arms: [{ id: 'base', prior_mean: 0.0 }],
  }
  const opbArtifactRaw = JSON.stringify(opbArtifact)
  const opbArtifactChecksum = sha256Hex(opbArtifactRaw)
  const decisionChecksum = '3'.repeat(64)

  const servingSource = JSON.parse(
    readFileSync('../ml-controller/services/opb_nav_serving_source.json', 'utf8'),
  )
  const fenceRow = sql.prepare(servingSource.ev_fence_sql).get() as { token: string }
  assert(fenceRow?.token, 'ev fence token must resolve')

  const gate = {
    decision: 'PASS',
    source_run_date: '2026-12-07',
    candidate_payload_json: opbArtifactRaw,
    evaluation_evidence_checksum: decisionChecksum,
    nav_validation: {
      decision: 'PASS',
      decision_checksum: decisionChecksum,
    },
  }
  const evidenceObj = {
    schema_version: 'opb-nav-pointer-adoption-v1',
    owner: 'opb_arm_prior',
    artifact_id: opbArtifactId,
    artifact_checksum: opbArtifactChecksum,
    decision_checksum: decisionChecksum,
    gate,
    baseline_checksum: '4'.repeat(64),
    configuration: {
      trading_config: preOpbMergedConfig,
      risk_config: riskConfig,
      formal_baseline_identity: formal,
      opb_serving_ev_identity: [{
        expected_return_owner: 'l4_alpha_ev',
        expected_return_model_version: evArtifact.model_version,
        expected_return_trained_until: evArtifact.trained_until,
        expected_return_contract_version: L4_ALPHA_EV_CONTRACT.artifactContractVersion,
        expected_return_semantic: L4_ALPHA_EV_CONTRACT.expectedReturnSemantic,
      }],
    },
    serving_ev_identity: [{
      expected_return_owner: 'l4_alpha_ev',
      expected_return_model_version: evArtifact.model_version,
      expected_return_trained_until: evArtifact.trained_until,
      expected_return_contract_version: L4_ALPHA_EV_CONTRACT.artifactContractVersion,
      expected_return_semantic: L4_ALPHA_EV_CONTRACT.expectedReturnSemantic,
    }],
    serving_fence: fenceRow.token,
  }
  const evidenceJson = JSON.stringify(evidenceObj)
  const receiptPayloadChecksum = sha256Hex(evidenceJson)
  const publishedAt = '2026-12-08 01:00:00'

  sql.prepare(
    `INSERT INTO model_artifact_registry
       (artifact_id, model_name, version, candidate_type, state, checksum, source_run_date, training_run_id, offline_evidence_json, live_evidence_json)
     VALUES (?, 'opb_arm_prior', ?, 'opb_arm_prior_refresh', 'production', ?, '2026-12-07', ?, ?, '{}')`,
  ).run(
    opbArtifactId,
    opbModelVersion,
    opbArtifactChecksum,
    'opb_arm_prior_refresh:2026-12-07:l4_alpha_ev',
    opbArtifactRaw,
  )
  sql.prepare(
    `INSERT INTO model_champion_pointers
       (model_name, champion_version, champion_artifact_id, promotion_reason, promotion_evidence_json)
     VALUES ('opb_arm_prior', ?, ?, 'opb-nav-pointer-adoption-v1', ?)`,
  ).run(opbModelVersion, opbArtifactId, evidenceJson)
  sql.prepare(
    `INSERT INTO model_champion_history
       (event_id, model_name, version, artifact_id, effective_at, retired_at, source, evidence_grade, evidence_json)
     VALUES (?, 'opb_arm_prior', ?, ?, ?, NULL, 'model_champion_history', 'exact', ?)`,
  ).run(
    `opb-nav:${opbArtifactChecksum}:${decisionChecksum}`,
    opbModelVersion,
    opbArtifactId,
    publishedAt,
    evidenceJson,
  )

  // Post-publication merged trading_config (NO strategyGovernance — matches Worker getTradingConfig!)
  const projectedMergedConfig = structuredClone(preOpbMergedConfig)
  projectedMergedConfig.alphaFramework.allocation.opbArmPrior = opbArtifact
  projectedMergedConfig.alphaFramework.allocation.controller = 'OnlinePortfolioBandit'
  delete projectedMergedConfig.alphaFramework.allocation.opb_arm_prior

  // Insert a sealed prospective allocation_context manifest whose parent.trading_config is Worker-merged (no strategyGovernance)
  const signalDate = '2026-12-08'
  const sourceRunId = 'alloc-phase0-1'
  const frozenAt = '2026-12-08T02:00:00.000Z'
  const observedAt = '2026-12-08T01:30:00.000Z'
  const allocPayload = {
    schema_version: 'paired-nav-journal-v1',
    signal_date: signalDate,
    source_run_id: sourceRunId,
    snapshot_kind: 'allocation_context',
    content: {
      trading_config: projectedMergedConfig,
      risk_config: riskConfig,
      formal_baseline_identity: formal,
      inputs: {
        ranking_config: projectedMergedConfig.ranking ?? {},
        ensemble_v2_cfg: projectedMergedConfig.ensemble_v2 ?? {},
        nav_control_context: {
          observed_at: observedAt,
          trading_config: projectedMergedConfig,
          risk_config: riskConfig,
          record: {
            promotion_evidence_json: evidenceJson,
            champion_artifact_id: opbArtifactId,
            checksum: opbArtifactChecksum,
          },
        },
      },
      capture: {
        allocation_candidates: [{ symbol: '2330' }],
        allocation_contract: {
          controller_effective: 'OnlinePortfolioBandit',
          opb_production_control_allowed: true,
        },
        opb_packet: {
          status: 'ok',
          prior_artifact: {
            production_control_ready: true,
            candidate_checksum: opbArtifactChecksum,
            publication_receipt_checksum: receiptPayloadChecksum,
          },
        },
      },
      opb_control_execution: {
        artifact_id: opbArtifactId,
        artifact_checksum: opbArtifactChecksum,
        publication_receipt_checksum: receiptPayloadChecksum,
        can_write_order: false,
        status: 'completed',
        control_executed: true,
      },
    },
  }
  const allocRaw = JSON.stringify(allocPayload)
  const allocChecksum = sha256Hex(allocRaw)
  const allocSnapshotId = sha256Hex(JSON.stringify(['allocation_context', signalDate, sourceRunId]))

  sql.prepare(
    `INSERT INTO paired_nav_frozen_manifests_v1
       (snapshot_id, snapshot_kind, signal_date, source_run_id, prospective, frozen_at, part_count, payload_checksum)
     VALUES (?, 'allocation_context', ?, ?, 1, ?, 1, ?)`,
  ).run(allocSnapshotId, signalDate, sourceRunId, frozenAt, allocChecksum)
  sql.prepare(
    `INSERT INTO paired_nav_frozen_parts_v1 (snapshot_id, part_no, payload_text)
     VALUES (?, 0, ?)`,
  ).run(allocSnapshotId, allocRaw)

  const kv = new FakeKV()
  kv.store.set('trading:config', JSON.stringify({
    ...preOpbMergedConfig,
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  kv.store.set('trading:risk_config', JSON.stringify(riskConfig))

  return {
    sql,
    db,
    kv,
    env: makeEnv(kv, db),
    identity: { artifactId: opbArtifactId, artifactChecksum: opbArtifactChecksum },
    preOpbMergedConfig,
    projectedMergedConfig,
    riskConfig,
    now: new Date('2026-12-08T03:00:00.000Z'),
  }
}

test('Path 9 (Claude C1): OPB publication preserves strategyGovernance, passes control_activation_verified, and idempotent rerun returns snapshot=null', async (t) => {
  const f = createOpbFixture(t)
  const OriginalDate = globalThis.Date
  const fixedNow = f.now
  globalThis.Date = class extends OriginalDate {
    constructor(value?: any) {
      super(value === undefined ? fixedNow.toISOString() : value)
    }
    static now() {
      return fixedNow.getTime()
    }
  } as DateConstructor
  t.after(() => { globalThis.Date = OriginalDate })

  const { getTradingConfig } = await import('./tradingConfig')
  const { hydrateExpectedReturnConfigFromPointers } = await import('./expectedReturnServingRegistry')
  const readCurrent = async () => ({
    tradingConfig: (await hydrateExpectedReturnConfigFromPointers(
      f.db,
      await getTradingConfig(f.kv as unknown as KVNamespace, { bypassCache: true }),
    )).config,
    riskConfig: await f.kv.get('trading:risk_config', 'json') as Record<string, any>,
  })

  const receipt = await readOpbNavCommitReceipt(f.db, f.identity)
  assert(receipt, 'committed OPB receipt must load')

  // 1) First projection writes OPB control to KV while preserving strategyGovernance, and keeps returned config merged (no strategyGovernance)
  const first = await projectOpbNavChampion(f.db, f.kv as unknown as KVNamespace, receipt, readCurrent, f.env)
  assert(first.snapshot !== null, 'first projection must write snapshot')
  assert.equal('strategyGovernance' in first.config, false, 'returned merged config must stay untouched without strategyGovernance')
  const rawAfterFirst = await f.kv.get('trading:config', 'json') as any
  assert.equal(rawAfterFirst.alphaFramework.allocation.controller, 'OnlinePortfolioBandit')
  await assertIsolateCacheCleanAndRawPreserved(f.kv, APPROVED_GOVERNANCE, 'Path 9 OPB publication first write')

  // 2) Control execution check against merged first.config succeeds (never throws control_source_changed)
  const control = await readOpbNavControlExecution(f.db, receipt, first.config, f.now)
  assert.equal(control.status, 'completed')
  assert.equal(control.control_executed, true)
  await first.verifyCurrent()

  // 3) Idempotent rerun with strategyGovernance already in KV returns snapshot === null with zero KV writes
  const putsBeforeIdempotent = f.kv.puts.length
  const second = await projectOpbNavChampion(f.db, f.kv as unknown as KVNamespace, receipt, readCurrent, f.env)
  assert.equal(second.snapshot, null, 'idempotent rerun must return snapshot === null')
  assert.equal(f.kv.puts.length, putsBeforeIdempotent, 'idempotent rerun must perform zero KV writes')
  assert.equal('strategyGovernance' in second.config, false)

  // 4) End-to-end HTTP POST /api/admin/config/opb/promote passes control_activation_verified === true & snapshot === null
  const httpRes = await adminConfigCoreRoutes.request('/api/admin/config/opb/promote', {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({
      artifact_id: f.identity.artifactId,
      artifact_checksum: f.identity.artifactChecksum,
      prospective_validation: { decision: 'HOLD' },
    }),
  }, f.env)
  assert.equal(httpRes.status, 200)
  const httpBody = await httpRes.json() as any
  assert.equal(httpBody.success, true, JSON.stringify(httpBody))
  assert.equal(httpBody.config_projection_verified, true)
  assert.equal(httpBody.control_activation_verified, true)
  assert.equal(httpBody.snapshot, null)
  assert.deepEqual((await f.kv.get('trading:config', 'json') as any).strategyGovernance, APPROVED_GOVERNANCE)
})

test('Path 10 (Claude C1): OPB retirement preserves strategyGovernance and passes verify(target) and KV readbacks', async (t) => {
  const f = createOpbFixture(t)
  const { getTradingConfig } = await import('./tradingConfig')
  const { hydrateExpectedReturnConfigFromPointers } = await import('./expectedReturnServingRegistry')
  const readCurrent = async () => ({
    tradingConfig: (await hydrateExpectedReturnConfigFromPointers(
      f.db,
      await getTradingConfig(f.kv as unknown as KVNamespace, { bypassCache: true }),
    )).config,
    riskConfig: await f.kv.get('trading:risk_config', 'json') as Record<string, any>,
  })

  // Start from already-projected OPB KV that ALSO carries strategyGovernance
  await f.kv.put('trading:config', JSON.stringify({
    ...f.projectedMergedConfig,
    strategyGovernance: APPROVED_GOVERNANCE,
  }))
  // Change risk_config to trigger retirement of OPB authority
  await f.kv.put('trading:risk_config', JSON.stringify({ maxSingleNamePct: 0.20 }))

  const retired = await reconcileOpbNavPublication(
    f.db,
    f.kv as unknown as KVNamespace,
    f.identity,
    { decision: 'HOLD' },
    readCurrent,
    f.env,
    f.now,
  )
  assert(retired, 'retirement must execute when risk_config changes')
  assert.equal(retired.status, 'retired')
  assert.equal(retired.retired, true)
  assert.equal(retired.config_projection_verified, true)
  assert.equal(
    retired.retirement.restored_config_checksum,
    sha256Hex(JSON.stringify(canonical(f.preOpbMergedConfig))),
    'restored_config_checksum must remain over Worker-merged target without strategyGovernance',
  )

  const rawAfterRetire = await f.kv.get('trading:config', 'json') as any
  assert.equal(
    rawAfterRetire.alphaFramework.allocation.controller,
    f.preOpbMergedConfig.alphaFramework.allocation.controller,
  )
  assert.equal(rawAfterRetire.alphaFramework.allocation.opbArmPrior, undefined)
  await assertIsolateCacheCleanAndRawPreserved(f.kv, APPROVED_GOVERNANCE, 'Path 10 OPB retirement')
})

// ─── 4. Card #551 (12/25 SA): mergeConfig invariance & manifest/CLI parity ──

test('board#551: trading:config with vs without strategyGovernance produces 100% identical merged config across buildChampionTradingConfig, getTradingConfig, and GET /api/admin/config?fresh=1', async (t) => {
  const { db } = createSqliteD1(t, [
    'model_artifact_registry',
    'model_champion_pointers',
    'model_champion_history',
    'expected_return_artifact_payloads',
    'expected_return_owner_state_v2',
    'expected_return_forward_guard_state',
  ])

  const rawWithout: Record<string, any> = {
    ...makeBaseTradingConfig(),
    regimePolicy: {
      l1VetoConfirmSessions: 1,
    },
    mlTraining: {
      priceLookbackSessions: 1280,
    },
  }
  const rawWith: Record<string, any> = {
    ...structuredClone(rawWithout),
    strategyGovernance: { ...APPROVED_GOVERNANCE },
  }

  // 1) Pure mergeConfig via buildChampionTradingConfig (including optional l4Distribution block)
  const rawWithL4WithoutGov: Record<string, any> = {
    ...structuredClone(rawWithout),
    l4Distribution: {
      operating_mode: 'single_b_tabpack_v1',
      opb: { enabled: true, market_proxy: '0050' },
    },
  }
  const rawWithL4AndGov: Record<string, any> = {
    ...structuredClone(rawWithL4WithoutGov),
    strategyGovernance: { ...APPROVED_GOVERNANCE },
  }
  const mergedWithout = buildChampionTradingConfig(rawWithL4WithoutGov) as Record<string, any>
  const mergedWith = buildChampionTradingConfig(rawWithL4AndGov) as Record<string, any>
  assert.equal(Object.prototype.hasOwnProperty.call(mergedWithout, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
  assert.equal(Object.prototype.hasOwnProperty.call(mergedWith, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
  assert.deepEqual(mergedWith, mergedWithout)
  const canonicalWithout = JSON.stringify(canonical(mergedWithout))
  const canonicalWith = JSON.stringify(canonical(mergedWith))
  assert.equal(canonicalWith, canonicalWithout)
  assert.equal(sha256Hex(canonicalWith), sha256Hex(canonicalWithout))

  // 2) Live KV read path via getTradingConfig(kv, { bypassCache: true })
  const kvWithout = new FakeKV()
  const kvWith = new FakeKV()
  await kvWithout.put('trading:config', JSON.stringify(rawWithout))
  await kvWith.put('trading:config', JSON.stringify(rawWith))
  invalidateConfigCache()
  const kvMergedWithout = await getTradingConfig(kvWithout as unknown as KVNamespace, { bypassCache: true }) as Record<string, any>
  invalidateConfigCache()
  const kvMergedWith = await getTradingConfig(kvWith as unknown as KVNamespace, { bypassCache: true }) as Record<string, any>
  assert.equal(Object.prototype.hasOwnProperty.call(kvMergedWithout, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
  assert.equal(Object.prototype.hasOwnProperty.call(kvMergedWith, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
  assert.deepEqual(kvMergedWith, kvMergedWithout)
  assert.equal(JSON.stringify(canonical(kvMergedWith)), JSON.stringify(canonical(kvMergedWithout)))

  // 3) Exact HTTP route called by active8_nav_adoption._read_execution_configuration -> GET /api/admin/config?fresh=1
  const resWithout = await adminConfigCoreRoutes.request('/api/admin/config?fresh=1', {
    method: 'GET',
    headers: authHeaders(),
  }, makeEnv(kvWithout, db))
  const resWith = await adminConfigCoreRoutes.request('/api/admin/config?fresh=1', {
    method: 'GET',
    headers: authHeaders(),
  }, makeEnv(kvWith, db))
  assert.equal(resWithout.status, 200)
  assert.equal(resWith.status, 200)
  const bodyWithoutText = await resWithout.text()
  const bodyWithText = await resWith.text()
  assert.equal(bodyWithText, bodyWithoutText, 'GET /api/admin/config?fresh=1 response bytes must be identical')
  const bodyWithJson = JSON.parse(bodyWithText) as Record<string, any>
  assert.equal(Object.prototype.hasOwnProperty.call(bodyWithJson, STRATEGY_GOVERNANCE_CONFIG_KEY), false)
})

test('board#551: config/kv/manifest.json and tools/seed_strategy_governance_kv.py match strategyGovernanceConfig.ts bounds', () => {
  const manifest = JSON.parse(
    readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'),
  )
  const fields = manifest.keys['trading:config'].fields as Record<string, any>
  for (const key of STRATEGY_GOVERNANCE_ALLOWED_KEYS) {
    const manifestKey = `${STRATEGY_GOVERNANCE_CONFIG_KEY}.${key}`
    const entry = fields[manifestKey]
    const bounds = STRATEGY_GOVERNANCE_FIELD_BOUNDS[key]
    assert.ok(entry, `${manifestKey} missing from config/kv/manifest.json`)
    assert.equal(entry.owner, 'trading:config')
    assert.equal(entry.type, 'integer')
    assert.equal(entry.range, `[${bounds.min}, ${bounds.max}]`)
    assert.equal(entry.optional, false)
    assert.equal(entry.no_default, true)
    assert.equal(entry.optuna, false)
    assert.equal('default' in entry, false, `${manifestKey} must not declare a default`)
    assert.equal('value' in entry, false, `${manifestKey} must not store a live KV value`)
    assert.match(String(entry.written_by ?? ''), /tools\/seed_strategy_governance_kv\.py/)
  }

  const repo = fileURLToPath(new URL('../../../', import.meta.url))
  const python = process.env.NAV_TEST_PYTHON || 'python3'
  const pyOut = execFileSync(
    python,
    [
      '-c',
      'import json, sys; sys.path.insert(0, "tools"); '
      + 'from seed_strategy_governance_kv import load_field_bounds; '
      + 'bounds = load_field_bounds(); '
      + 'print(json.dumps({k: {"min": v[0], "max": v[1]} for k, v in bounds.items()}))',
    ],
    { cwd: repo, encoding: 'utf8' },
  )
  const parsed = JSON.parse(pyOut)
  assert.deepEqual(Object.keys(parsed), [...STRATEGY_GOVERNANCE_ALLOWED_KEYS])
  assert.deepEqual(parsed, STRATEGY_GOVERNANCE_FIELD_BOUNDS)
})
