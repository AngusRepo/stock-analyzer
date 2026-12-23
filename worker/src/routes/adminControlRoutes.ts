import { Hono } from 'hono'
import {
  ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS,
  active8OofColabContinuationDelay,
  active8OofContinuationDelay,
} from '../lib/active8OofContinuationPolicy'
import {
  evaluateColabContinuationBudget,
  extractAuthorizedAtFromPayload,
  formatColabPreAuthReminderMessage,
  formatColabPreAuthTimeoutMessage,
  hasExclusiveColabSignal,
  isActive8OofColabFailClosedError,
  isColabProducerSelection,
  latestAuthorizedAtWithNow,
  parseTicketProducerMetadata,
  reconcileActive8OofProducers,
  type Active8OofProducer,
} from '../lib/active8OofProducerPolicy'
import { operatorAlertDelivered, sendOperatorAlertBestEffort } from '../lib/operatorAlert'
import type { Bindings, Variables } from '../types'
import { hasServiceToken, requireAdminOrServiceToken } from '../lib/auth'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { resolveReportDeliveryChannel } from '../lib/reportDeliveryChannel'
import { optionalLegacyDatabase } from '../lib/legacyDatabase'
import { writeSystemLog } from '../lib/notify'
import { resolveFinLabDispatchFence, finLabCallbackSummary, finLabCompositionBlockerSuffix, finLabStartMarkerKey } from '../lib/finLabDispatchFence'
import { classifyFinLabLateLaneNotReady, finLabLatePublicationFields, finLabLateRetryCutoffPassed, finLabLateRetryCutoffTw } from '../lib/finlabSourceContract'
import { writeEvidenceArtifact } from '../lib/artifactLifecycle'
import type { EvidenceArtifactWriteInput } from '../lib/evidenceArtifactContract'
import { normalizeSingleD1BatchStatement } from '../lib/d1BatchStatement'
import {
  handleStrategyMiningCallback,
  handleStrategyMiningD1Gateway,
} from '../lib/strategyMiningGateway'
import {
  LegacyEvidenceResolveError,
} from '../lib/legacyEvidenceResolver'
import { resolveScreenerEvidence } from '../lib/screenerEvidenceResolver'
import { isTransientD1Reset, withD1ReadRetry } from '../lib/d1TransientRetry'
import {
  acceptPipelineExecutionCallback,
  deferPremarketResumeFailure,
  isPipelineStageCanonicalState,
  markPipelineStageFenced,
  queuePostPipelineStage,
  queuePostVerifyStage,
} from '../lib/pipelineStageLease'
import {
  STRATEGY_AFFINITY_CHALLENGER_VERSION,
  STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION,
} from '../lib/multiStrategyPleRouter'
import { SELECTION_REFERENCE_CONTRACT_VERSION } from '../lib/selectionReferenceEvidence'
import { STRATEGY_ROUTE_RECOVERY_PACKET_SCHEMA } from '../lib/strategyRouteRecoveryPacket'
import { captureNativePaperSourceContext } from '../lib/nativePaperSourceContext'

export const adminControlRoutes = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// Read/compute only. POST carries the exact pinned run; never resolve "latest".
adminControlRoutes.post('/api/internal/evidence-artifacts/atomic-population', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const input = await c.req.json().catch(() => null)
  if (!input || typeof input !== 'object' || Array.isArray(input)
    || !['decisionDeadline,producerRunId,signalDate', 'continuations,decisionDeadline,producerRunId,signalDate'].includes(Object.keys(input).sort().join(','))
    || [input.signalDate, input.producerRunId, input.decisionDeadline].some(value => typeof value !== 'string')) {
    return c.json({ error: 'atomic_source_request_identity_invalid' }, 400)
  }
  const { replayCanonicalAtomicPopulation, validAtomicContinuations } = await import('../lib/atomicStrategySource')
  if (Object.hasOwn(input, 'continuations') && !validAtomicContinuations(input.continuations)) {
    return c.json({ error: 'atomic_source_continuations_invalid' }, 400)
  }
  return c.json(await replayCanonicalAtomicPopulation(c.env, input))
})

const REPORT_ARTIFACT_TASKS = new Set([
  'screener',
  'pipeline',
  'finlab-v4-backfill',
  'backtest',
  'weekly-optuna',
  'optuna-per-regime',
  'optuna-queue',
  'pbo',
  'monte-carlo',
  'alpha-quality',
  'weekly-audit',
  'lifecycle',
  'monthly-optuna',
  'parameter-candidate-validation',
  'monthly-strategy-mining',
  'ga-shadow-daily',
  'external-evidence',
])

function requireServiceToken(c: any) {
  const token = c.req.header('Authorization')?.replace('Bearer ', '')
  if (!hasServiceToken(token, c.env.STOCKVISION_AUTH_TOKEN, c.env.STOCKVISION_AUTH_TOKEN_PREVIOUS)) {
    return c.json({ error: 'Unauthorized' }, 401)
  }
  return null
}

function normalizeD1BatchStatement(raw: any, index: number) {
  const sql = normalizeSingleD1BatchStatement(raw?.sql, index)
  const params = Array.isArray(raw?.params) ? raw.params : []
  return { sql, params }
}

adminControlRoutes.post('/api/internal/d1/batch', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError

  const body = await c.req.json().catch(() => null) as any
  const rawStatements = Array.isArray(body?.statements) ? body.statements : []
  const maxStatements = Math.min(Number(body?.max_statements ?? 500) || 500, 500)
  if (!rawStatements.length) return c.json({ error: 'statements must be a non-empty array' }, 400)
  if (rawStatements.length > maxStatements) {
    return c.json({ error: `too many statements: ${rawStatements.length} > ${maxStatements}` }, 400)
  }

  let statements: Array<{ sql: string; params: any[] }>
  try {
    statements = rawStatements.map((s: any, index: number) => normalizeD1BatchStatement(s, index))
  } catch (e: any) {
    return c.json({ error: e?.message ?? 'invalid statement' }, 400)
  }

  // Legacy raw batch (controller module-level d1_client); domain traffic uses
  // the domain routes. Fails closed once the legacy binding is removed.
  const legacyDb = optionalLegacyDatabase(c.env)
  if (!legacyDb) return c.json({ error: 'legacy_db_binding_retired:internal_d1_batch' }, 410)
  const prepared = statements.map((s) => legacyDb.prepare(s.sql).bind(...s.params))
  const t0 = Date.now()
  const results = await legacyDb.batch(prepared)
  const changesTotal = results.reduce((sum: number, result: any) => {
    const meta = result?.meta ?? {}
    return sum + Number(meta.changes ?? meta.rows_written ?? 0)
  }, 0)

  return c.json({
    ok: true,
    total: statements.length,
    success_count: results.length,
    error_count: 0,
    changes_total: changesTotal,
    duration_ms: Date.now() - t0,
    mode: 'worker_d1_batch',
  })
})

adminControlRoutes.post('/api/internal/strategy-mining/d1', handleStrategyMiningD1Gateway)
adminControlRoutes.post('/api/internal/strategy-mining/callback', handleStrategyMiningCallback)

adminControlRoutes.post('/api/internal/l4-distribution/plan', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  const { storeL4PortfolioPlan } = await import('../lib/l4PortfolioPlan')
  return c.json(await storeL4PortfolioPlan(c.env, await c.req.json()))
})

adminControlRoutes.post('/api/internal/l4-distribution/account', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  const body = await c.req.json<{ signal_date: string }>()
  const { captureL4AccountContext } = await import('../lib/l4AccountContext')
  return c.json(await captureL4AccountContext(c.env, body.signal_date))
})

adminControlRoutes.post('/api/internal/premarket/infra-halt-rebuild', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  const body = await c.req.json<{ caller?: string; triggered_by?: string; reason?: string; trade_date?: string }>().catch(() => null)
  const caller = String(body?.caller ?? body?.triggered_by ?? c.req.header('X-Admin-Actor') ?? '').trim()
  const reason = String(body?.reason ?? '').trim()
  const { PremarketRebuildError, premarketRebuildErrorPayload, rebuildPremarketAfterInfraHalt } = await import('../lib/premarketInfraHaltRebuild')
  try {
    const result = await rebuildPremarketAfterInfraHalt(c.env, {
      caller,
      reason,
      ...(body?.trade_date ? { tradeDate: String(body.trade_date) } : {}),
    })
    return c.json(result)
  } catch (error) {
    if (error instanceof PremarketRebuildError) {
      return c.json(premarketRebuildErrorPayload(error), error.status as 400 | 409 | 500 | 503)
    }
    throw error
  }
})

adminControlRoutes.post('/api/internal/paper-native/context', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  return c.json(await captureNativePaperSourceContext(c.env))
})

export function parseScreenerArtifactInput(body: any): EvidenceArtifactWriteInput {
  if (!body || typeof body !== 'object') throw new Error('JSON object body is required')
  const schemaByDomain = new Map<string, Set<string>>([
    ['screener_funnel', new Set([
      'screener-funnel-evidence-v2',
      'screener-funnel-evidence-v3',
      'screener-funnel-evidence-index-v1',
    ])],
    ['screener_funnel_chunk', new Set(['screener-funnel-evidence-chunk-v1'])],
    ['strategy_redundancy_oof', new Set(['strategy-redundancy-oof-evidence-v1'])],
    ["strategy_route_recovery", new Set(["strategy-route-recovery-packet-v1"])],
    // v3 = start-labelled bars (current node-runner); v2 = end-labelled bars an older controller image may still
    // write during a release or rollback. Readers bind the schema they expect, so accepting both is safe.
    ['s12_research_minute_bars', new Set(['s12-research-minute-bars-v2', 's12-research-minute-bars-v3'])],
    ['s12_structure_batch', new Set(['s12-structure-batch-summary-v1'])],
  ])
  const allowedSchemas = schemaByDomain.get(body.domain)
  if (!allowedSchemas) throw new Error('artifact domain is not allowed')
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(body.businessDate ?? ''))) {
    throw new Error('businessDate must use YYYY-MM-DD')
  }
  if (typeof body.producerRunId !== 'string' || !body.producerRunId.trim() || body.producerRunId.length > 200) {
    throw new Error('producerRunId is required and must be <= 200 characters')
  }
  const retentionByDomain = new Map<string, Set<string>>([
    ['screener_funnel', new Set(['canonical_model_evidence', 'failed_debug'])],
    ['screener_funnel_chunk', new Set(['canonical_model_evidence', 'failed_debug'])],
    ['strategy_redundancy_oof', new Set(['canonical_model_evidence'])],
    ["strategy_route_recovery", new Set(["canonical_model_evidence"])],
    ['s12_research_minute_bars', new Set(['raw_market_unreferenced'])],
    ['s12_structure_batch', new Set(['canonical_model_evidence', 'paper_shadow', 'failed_debug'])],
  ])
  if (!retentionByDomain.get(body.domain)?.has(body.retentionClass)) {
    throw new Error('invalid artifact retentionClass for domain')
  }
  if (!allowedSchemas.has(body.schemaVersion)) throw new Error('invalid screener schemaVersion')
  if (!body.payload || typeof body.payload !== 'object' || Array.isArray(body.payload)) {
    throw new Error('payload must be an object')
  }
  const rowCount = Number(body.rowCount)
  const isScreenerLogicalIndex = body.domain === 'screener_funnel'
    && body.schemaVersion === 'screener-funnel-evidence-index-v1'
  if (!Number.isSafeInteger(rowCount) || rowCount < 0 || (!isScreenerLogicalIndex && rowCount > 5000)) {
    throw new Error('rowCount must be an integer between 0 and 5000')
  }
  if (body.metadata != null && (typeof body.metadata !== 'object' || Array.isArray(body.metadata))) {
    throw new Error('metadata must be an object')
  }
  if (body.domain === 'strategy_redundancy_oof') {
    const payload = body.payload
    if (
      payload.schema_version !== 'strategy-similarity-evidence-v1'
      || !['computed', 'blocked'].includes(String(payload.status ?? ''))
      || payload.source !== 'modal_python'
      || payload.evidence_only !== true
      || payload.production_selector !== false
      || payload.production_decision_path !== false
      || payload.method !== 'networkx_connected_components_oof_residual_correlation'
      || payload.input_scope !== 'mature_oof_residual_returns_with_same_day_overlap_diagnostic'
      || !Number.isInteger(Number(payload.strategy_count))
      || Number(payload.strategy_count) < 1
      || Number(payload.eligible_oof_pair_count) !== rowCount
      || !payload.strategy_cluster_id
      || typeof payload.strategy_cluster_id !== 'object'
      || Array.isArray(payload.strategy_cluster_id)
      || !payload.pairwise_oof_evidence
      || typeof payload.pairwise_oof_evidence !== 'object'
      || Array.isArray(payload.pairwise_oof_evidence)
    ) {
      throw new Error('invalid strategy redundancy OOF artifact payload')
    }
  }
  if (body.domain === "strategy_route_recovery") {
    const payload = body.payload
    if (
      payload.schema_version !== STRATEGY_ROUTE_RECOVERY_PACKET_SCHEMA
      || payload.reference_contract_version !== SELECTION_REFERENCE_CONTRACT_VERSION
      || payload.route_version !== STRATEGY_EVIDENCE_ALIGNED_ROUTE_VERSION
      || payload.affinity_version !== STRATEGY_AFFINITY_CHALLENGER_VERSION
      || !/^sha256:[a-f0-9]{64}$/i.test(String(payload.strategy_registry_checksum ?? ""))
      || !/^sha256:[a-f0-9]{64}$/i.test(String(payload.input_packet_checksum ?? ""))
      || !/^sha256:[a-f0-9]{64}$/i.test(String(payload.route_score_parity_checksum ?? ""))
      || !Array.isArray(payload.route_scores)
      || Number(payload.candidate_count) !== rowCount
      || Number(payload.route_score_count) !== rowCount
      || payload.route_scores.length !== rowCount
    ) {
      throw new Error("invalid strategy route recovery artifact payload")
    }
  }
  if (body.domain === 's12_research_minute_bars') {
    if (
      typeof body.payload.symbol !== 'string'
      || !Array.isArray(body.payload.bars)
      || body.payload.bars.length !== rowCount
    ) {
      throw new Error('invalid S12 research bars artifact payload')
    }
  }
  if (body.domain === 's12_structure_batch') {
    if (
      body.payload.schema_version !== 's12-durable-structure-batch-summary-v1'
      || typeof body.payload.run_id !== 'string'
      || Number(body.payload.candidate_count) !== rowCount
      || body.payload.coverage_passed !== true
    ) {
      throw new Error('invalid S12 structure batch artifact payload')
    }
  }
  if (body.domain === 'screener_funnel_chunk') {
    const chunkIndex = Number(body.payload.chunk_index)
    const chunkCount = Number(body.payload.chunk_count)
    const rowStart = Number(body.payload.row_start)
    const rowEnd = Number(body.payload.row_end_exclusive)
    if (
      body.payload.storage_mode !== 'chunked_r2_child_v1'
      || body.payload.logical_domain !== 'screener_funnel'
      || ![
        'screener-funnel-evidence-v2',
        'screener-funnel-evidence-v3',
      ].includes(body.payload.logical_schema_version)
      || !Array.isArray(body.payload.items)
      || body.payload.items.length !== rowCount
      || !Number.isInteger(chunkIndex)
      || !Number.isInteger(chunkCount)
      || chunkIndex < 0
      || chunkCount <= chunkIndex
      || !Number.isInteger(rowStart)
      || !Number.isInteger(rowEnd)
      || rowStart < 0
      || rowEnd - rowStart !== rowCount
    ) {
      throw new Error('invalid screener chunk payload')
    }
  }
  if (body.schemaVersion === 'screener-funnel-evidence-index-v1') {
    const chunks = body.payload.chunks
    if (
      body.payload.storage_mode !== 'chunked_r2_manifest_v1'
      || ![
        'screener-funnel-evidence-v2',
        'screener-funnel-evidence-v3',
      ].includes(body.payload.logical_schema_version)
      || !/^sha256:[a-f0-9]{64}$/i.test(String(body.payload.logical_payload_checksum ?? ''))
      || !body.payload.payload_header
      || typeof body.payload.payload_header !== 'object'
      || Array.isArray(body.payload.payload_header)
      || !Array.isArray(chunks)
      || Number(body.payload.item_count) !== rowCount
      || !chunks.length
    ) {
      throw new Error('invalid screener chunk manifest payload')
    }
    let expectedRowStart = 0
    for (let index = 0; index < chunks.length; index++) {
      const chunk = chunks[index]
      const rowStart = Number(chunk?.row_start)
      const rowEnd = Number(chunk?.row_end_exclusive)
      if (
        !chunk
        || typeof chunk !== 'object'
        || Number(chunk.chunk_index) !== index
        || rowStart !== expectedRowStart
        || !Number.isInteger(rowEnd)
        || rowEnd < rowStart
        || Number(chunk.row_count) !== rowEnd - rowStart
        || Number(chunk.row_count) > 5000
        || typeof chunk.artifact_id !== 'string'
        || !chunk.artifact_id.startsWith('artifact:screener_funnel_chunk:')
        || typeof chunk.r2_key !== 'string'
        || !chunk.r2_key.includes('/domain=screener_funnel_chunk/')
        || !/^sha256:[a-f0-9]{64}$/i.test(String(chunk.checksum ?? ''))
        || chunk.schema_version !== 'screener-funnel-evidence-chunk-v1'
      ) {
        throw new Error(`invalid screener chunk manifest entry:${index}`)
      }
      expectedRowStart = rowEnd
    }
    if (expectedRowStart !== rowCount) throw new Error('screener chunk manifest row coverage mismatch')
  }
  return {
    domain: body.domain,
    businessDate: body.businessDate,
    producerRunId: body.producerRunId.trim(),
    retentionClass: body.retentionClass,
    schemaVersion: body.schemaVersion,
    payload: body.payload,
    rowCount,
    canonicalRunId: typeof body.canonicalRunId === 'string' ? body.canonicalRunId : null,
    metadata: body.metadata ?? {},
    createdAt: typeof body.createdAt === 'string' ? body.createdAt : undefined,
  }
}
adminControlRoutes.post('/api/internal/evidence-artifacts/screener-funnel', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  if (!c.env.ARTIFACTS) return c.json({ error: 'artifact_r2_binding_missing' }, 503)

  const body = await c.req.json().catch(() => null)
  let input: EvidenceArtifactWriteInput
  try {
    input = parseScreenerArtifactInput(body)
  } catch (error) {
    return c.json({ error: error instanceof Error ? error.message : 'invalid artifact input' }, 400)
  }

  const manifest = await writeEvidenceArtifact(c.env, input)
  return c.json({ ok: true, manifest })
})

// Transfer one verified-manifest object; full Atomic replay belongs to Node.
adminControlRoutes.post('/api/internal/evidence-artifacts/atomic-source/read', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  const input = await c.req.json().catch(() => null)
  const key = input?.r2_key
  if (!input || Object.keys(input).join(',') !== 'r2_key' || typeof key !== 'string'
    || !/^evidence\/class=canonical_model_evidence\/domain=screener_funnel(?:_chunk)?\//.test(key))
    return c.json({ error: 'atomic_artifact_key_invalid' }, 400)
  const row = await databaseForDataDomain(c.env, 'ops').prepare(`
    SELECT byte_size FROM run_artifacts WHERE r2_key=?
      AND domain IN ('screener_funnel','screener_funnel_chunk')
      AND retention_class='canonical_model_evidence' AND status='ready'
      AND checksum_verified_at IS NOT NULL AND payload_deleted_at IS NULL
    LIMIT 1`).bind(key).first<{ byte_size: number }>()
  if (!row) return c.json({ error: 'atomic_artifact_manifest_missing' }, 404)
  if (!Number.isSafeInteger(row.byte_size) || row.byte_size < 1 || row.byte_size > 8 * 1024 * 1024)
    return c.json({ error: 'atomic_artifact_requires_bounded_chunk' }, 413)
  const object = await c.env.ARTIFACTS?.get(key)
  if (!object) return c.json({ error: 'atomic_artifact_object_missing' }, 404)
  if (object.size !== row.byte_size) return c.json({ error: 'atomic_artifact_size_mismatch' }, 409)
  // The existing canonical reader validates every checksum and lineage in Node.
  return new Response(object.body, { headers: { 'Content-Type': 'application/json' } })
})

// Read exact, bounded retention objects by a registered manifest identity only.
adminControlRoutes.post('/api/internal/evidence-artifacts/retention/read', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  const input = await c.req.json().catch(() => null)
  if (!input || Object.keys(input).join(',') !== 'artifact_id'
    || typeof input.artifact_id !== 'string' || input.artifact_id.length > 400)
    return c.json({ error: 'retention_artifact_identity_invalid' }, 400)
  // A D1 or R2 failure here is the reader's to retry: answer 503 with the failing stage instead of
  // letting it escape to the default 500 handler.
  const transient = (stage: 'ops_manifest' | 'r2_get' | 'r2_body', error: unknown) => {
    console.error(`[retention/read] stage=${stage} artifact_id=${input.artifact_id} error=${String(error)}`)
    return c.json({ error: 'retention_artifact_read_transient', stage }, 503)
  }
  const opsDb = databaseForDataDomain(c.env, 'ops')
  let row: { artifact_id: string; r2_key: string; checksum: string; byte_size: number } | null
  try {
    row = await withD1ReadRetry('retention_artifact_manifest', 'run_artifacts', () => opsDb.prepare(`
      SELECT artifact_id, r2_key, checksum, byte_size FROM run_artifacts
       WHERE artifact_id=? AND schema_version='d1-retention-hot-window-drain-v1'
         AND retention_class='ten_year_cold_archive' AND status='ready'
         AND checksum_verified_at IS NOT NULL AND payload_deleted_at IS NULL
      LIMIT 1`).bind(input.artifact_id).first<{
        artifact_id: string; r2_key: string; checksum: string; byte_size: number
      }>())
  } catch (error) {
    return transient('ops_manifest', error)
  }
  if (!row) return c.json({ error: 'retention_artifact_manifest_missing' }, 404)
  if (!Number.isSafeInteger(row.byte_size) || row.byte_size < 1 || row.byte_size > 8 * 1024 * 1024)
    return c.json({ error: 'retention_artifact_requires_bounded_chunk' }, 413)
  let object: { size: number; text(): Promise<string> } | null | undefined
  try {
    object = await c.env.ARTIFACTS?.get(row.r2_key)
  } catch (error) {
    return transient('r2_get', error)
  }
  if (!object) return c.json({ error: 'retention_artifact_object_missing' }, 404)
  if (object.size !== row.byte_size) return c.json({ error: 'retention_artifact_size_mismatch' }, 409)
  let text: string
  try {
    text = await object.text()
  } catch (error) {
    return transient('r2_body', error)
  }
  const { sha256Text } = await import('../lib/datasetSnapshots')
  if (await sha256Text(text) !== row.checksum)
    return c.json({ error: 'retention_artifact_checksum_mismatch' }, 409)
  return new Response(text, { headers: { 'Content-Type': 'application/json; charset=utf-8',
    'X-Artifact-Checksum': row.checksum, 'Cache-Control': 'private, no-store' } })
})

adminControlRoutes.post('/api/internal/evidence-artifacts/s12-research/read', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  if (!c.env.ARTIFACTS) return c.json({ error: 'artifact_r2_binding_missing' }, 503)
  const body = await c.req.json().catch(() => null) as { r2_key?: unknown } | null
  const r2Key = typeof body?.r2_key === 'string' ? body.r2_key.trim() : ''
  if (!/^evidence\/class=raw_market_unreferenced\/domain=s12_research_minute_bars\//.test(r2Key)) {
    return c.json({ error: 'invalid_s12_research_artifact_key' }, 400)
  }
  const manifest = await databaseForDataDomain(c.env, 'ops').prepare(`
    SELECT artifact_id
      FROM run_artifacts
     WHERE r2_key=?
       AND domain='s12_research_minute_bars'
       AND schema_version IN ('s12-research-minute-bars-v2','s12-research-minute-bars-v3')
       AND retention_class='raw_market_unreferenced'
       AND status='ready'
     LIMIT 1
  `).bind(r2Key).first<{ artifact_id?: string }>()
  if (!manifest?.artifact_id) return c.json({ error: 'artifact_manifest_not_found' }, 404)
  const object = await c.env.ARTIFACTS.get(r2Key)
  if (!object) return c.json({ error: 'artifact_object_not_found' }, 404)
  return c.json({ ok: true, body: await object.text() })
})

// D1 M2: shared per-run predictions contract (write is KV-gated, default off).
// `gate` lets the controller skip compaction (and the contract upload) entirely while the gate is off.
for (const operation of ['write', 'read', 'gate'] as const) {
  adminControlRoutes.post(`/api/internal/evidence-artifacts/predictions-run-contract/${operation}`, async (c) => {
    const authError = requireServiceToken(c)
    if (authError) return authError
    const owner = await import('../lib/predictionsRunContract')
    const text = await c.req.text()
    if (new TextEncoder().encode(text).length > owner.PREDICTIONS_RUN_CONTRACT_MAX_BYTES + 65536) {
      return c.json({ error: 'predictions_run_contract_request_byte_limit' }, 413)
    }
    try {
      const input = JSON.parse(text)
      if (operation === 'write') return c.json({ ok: true, ...await owner.writePredictionsRunContract(c.env, input) })
      if (operation === 'gate') {
        if (!input || typeof input !== 'object' || Array.isArray(input) || Object.keys(input).length) return c.json({ error: 'predictions_run_contract_request_invalid' }, 400)
        return c.json({ ok: true, ...await owner.predictionsRunContractWriterEnabled(c.env) })
      }
      if (!input || Object.keys(input).join(',') !== 'artifact_id') return c.json({ error: 'predictions_run_contract_request_invalid' }, 400)
      const { body } = await owner.readPredictionsRunContract(c.env, input.artifact_id)
      return c.json({ ok: true, body })
    } catch (error) {
      const message = error instanceof Error ? error.message : 'predictions_run_contract_failed'
      return c.json({ error: message }, /_(invalid|limit)$/.test(message) ? 400 : 500)
    }
  })
}

adminControlRoutes.post('/api/internal/evidence-artifacts/legacy-screener/resolve', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError
  if (!c.env.ARTIFACTS) return c.json({ error: 'artifact_r2_binding_missing' }, 503)

  const body = await c.req.json().catch(() => null) as any
  try {
    const result = await resolveScreenerEvidence(c.env, body?.artifacts)
    return c.json({ ok: true, ...result })
  } catch (error) {
    const status = error instanceof LegacyEvidenceResolveError ? error.statusCode : 500
    const message = error instanceof Error ? error.message : 'legacy_evidence_resolve_failed'
    return c.json({ error: message }, status as any)
  }
})

for (const operation of ['write', 'read', 'reconcile', 'preflight', 'gate'] as const) {
  adminControlRoutes.post(`/api/internal/evidence-artifacts/allocator-forecast/${operation}`, async (c) => {
    const authError = requireServiceToken(c)
    if (authError) return authError
    const owner = await import('../lib/allocatorEvFeatureArchive')
    const limit = operation === 'write' ? owner.ALLOCATOR_FORECAST_MAX_BYTES : 8192
    const reader = c.req.raw.body?.getReader()
    if (!reader) return c.json({ error: 'allocator_forecast_request_missing' }, 400)
    try {
      const decoder = new TextDecoder('utf-8', { fatal: true })
      let text = '', size = 0
      for (;;) {
        const chunk = await reader.read()
        if (chunk.done) break
        size += chunk.value.byteLength
        if (size > limit) { await reader.cancel(); return c.json({ error: 'allocator_forecast_request_byte_limit' }, 413) }
        text += decoder.decode(chunk.value, { stream: true })
      }
      text += decoder.decode()
      const input = JSON.parse(text)
      if (operation === 'preflight' || operation === 'gate') {
        if (!input || Object.keys(input).length) return c.json({ error: 'allocator_forecast_request_invalid' }, 400)
        return c.json({ ok: true, ...await (operation === 'gate'
          ? owner.allocatorForecastWriterGate(c.env) : owner.allocatorForecastArchivePreflight(c.env)) })
      }
      if (operation === 'write') return c.json({ ok: true, ...await owner.writeAllocatorForecastArchive(c.env, input) })
      if (operation === 'reconcile') return c.json({ ok: true, ...await owner.reconcileAllocatorForecastReferences(c.env, input) })
      if (!input || Object.keys(input).join(',') !== 'artifact_id') return c.json({ error: 'allocator_forecast_request_invalid' }, 400)
      const result = await owner.readAllocatorForecastArchive(c.env, input.artifact_id)
      return new Response(result.body, { headers: { 'Content-Type': 'application/json; charset=utf-8',
        'X-Artifact-Checksum': result.manifest.checksum, 'Cache-Control': 'private, no-store' } })
    } catch (error) {
      return c.json({ error: error instanceof Error ? error.message : 'allocator_forecast_failed' }, 409)
    } finally { reader.releaseLock() }
  })
}

function nullableText(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const trimmed = value.trim()
  return trimmed ? trimmed : null
}

function nullableNumber(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return value
  if (typeof value === 'string' && value.trim()) {
    const parsed = Number(value)
    return Number.isFinite(parsed) ? parsed : null
  }
  return null
}

function nullableInteger(value: unknown): number | null {
  const parsed = nullableNumber(value)
  return parsed === null ? null : Math.trunc(parsed)
}

function stateSpaceSeriesMetaBySymbol(body: any): Map<string, any> {
  const out = new Map<string, any>()
  const rows = Array.isArray(body?.series_meta) ? body.series_meta : []
  for (const row of rows) {
    const symbol = nullableText(row?.symbol)
    if (symbol) out.set(symbol, row)
  }
  return out
}

adminControlRoutes.post('/api/internal/state-space-shadow/callback', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError

  const body = await c.req.json().catch(() => null) as any
  const runDate = nullableText(body?.run_date)
  if (!body || !runDate) {
    return c.json({ error: 'run_date is required' }, 400)
  }

  const result = body?.result && typeof body.result === 'object' ? body.result : {}
  const overlays = result?.overlays && typeof result.overlays === 'object' ? result.overlays : {}
  const seriesMeta = stateSpaceSeriesMetaBySymbol(body)
  const runId = nullableText(body?.run_id) ?? ''
  const horizon = nullableInteger(body?.horizon)
  const functionCallId = nullableText(body?.function_call_id)
  const elapsedS = nullableNumber(body?.elapsed_s ?? result?.elapsed_s)
  const callbackJson = JSON.stringify({
    schema_version: body?.schema_version ?? null,
    source: body?.source ?? null,
    version_by_model: body?.version_by_model ?? null,
    result_metrics: result?.metrics ?? null,
  })

  const learningDb = databaseForDataDomain(c.env, 'learning')
  const statements = []
  const sql = `
    INSERT INTO state_space_shadow_results (
      run_date, run_id, source, model_name, symbol, stock_id, horizon,
      forecast_pct, up_prob, confidence, direction, model_version, n_used,
      degraded, fallback_reason, error, diagnostics_json, overlay_json,
      callback_json, function_call_id, elapsed_s, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
    ON CONFLICT(run_date, run_id, model_name, symbol) DO UPDATE SET
      source=excluded.source,
      stock_id=excluded.stock_id,
      horizon=excluded.horizon,
      forecast_pct=excluded.forecast_pct,
      up_prob=excluded.up_prob,
      confidence=excluded.confidence,
      direction=excluded.direction,
      model_version=excluded.model_version,
      n_used=excluded.n_used,
      degraded=excluded.degraded,
      fallback_reason=excluded.fallback_reason,
      error=excluded.error,
      diagnostics_json=excluded.diagnostics_json,
      overlay_json=excluded.overlay_json,
      callback_json=excluded.callback_json,
      function_call_id=excluded.function_call_id,
      elapsed_s=excluded.elapsed_s,
      updated_at=datetime('now')
  `

  for (const [modelName, overlay] of Object.entries(overlays) as Array<[string, any]>) {
    const rows = Array.isArray(overlay?.results) ? overlay.results : []
    for (const row of rows) {
      const symbol = nullableText(row?.symbol)
      if (!symbol) continue
      const meta = seriesMeta.get(symbol) ?? {}
      statements.push(learningDb.prepare(sql).bind(
        runDate,
        runId,
        nullableText(body?.source) ?? 'modal_state_space_shadow',
        modelName,
        symbol,
        nullableInteger(row?.stock_id ?? meta?.stock_id),
        horizon,
        nullableNumber(row?.forecast_pct),
        nullableNumber(row?.up_prob),
        nullableNumber(row?.confidence),
        nullableText(row?.direction),
        nullableText(row?.model_version ?? overlay?.version),
        nullableInteger(row?.n_used),
        row?.degraded ? 1 : 0,
        nullableText(row?.fallback_reason),
        nullableText(row?.error),
        JSON.stringify(row?.diagnostics ?? null),
        JSON.stringify(row),
        callbackJson,
        functionCallId,
        elapsedS,
      ))
    }
  }

  if (!statements.length) {
    return c.json({ ok: true, total: 0, success_count: 0, mode: 'state_space_shadow_callback' })
  }

  const t0 = Date.now()
  const results = await learningDb.batch(statements)
  const changesTotal = results.reduce((sum: number, item: any) => {
    const meta = item?.meta ?? {}
    return sum + Number(meta.changes ?? meta.rows_written ?? 0)
  }, 0)
  return c.json({
    ok: true,
    total: statements.length,
    success_count: results.length,
    changes_total: changesTotal,
    duration_ms: Date.now() - t0,
    mode: 'state_space_shadow_callback',
  })
})

adminControlRoutes.post('/api/internal/state-space-v2/callback', async (c) => {
  const authError = requireServiceToken(c)
  if (authError) return authError

  const packet = await c.req.json().catch(() => null)
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const marketDb = databaseForDataDomain(c.env, 'market')
  const { persistStateSpaceV2Packet, matureStateSpaceV2Evidence } = await import('../lib/stateSpaceV2Evidence')
  try {
    const persisted = await persistStateSpaceV2Packet(learningDb, packet)
    const throughDate = String((packet as any)?.as_of_date ?? '')
    const maturity = await matureStateSpaceV2Evidence(learningDb, marketDb, throughDate)
    return c.json({
      ok: true,
      mode: 'state_space_v2_observation_only',
      production_effect: false,
      persisted,
      maturity,
    })
  } catch (error: any) {
    return c.json({
      ok: false,
      error: error?.message ?? String(error),
      mode: 'state_space_v2_observation_only',
      production_effect: false,
    }, 409)
  }
})

adminControlRoutes.get('/api/admin/adaptive-params', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { getAdaptiveParams } = await import('../lib/adaptiveConfig')
  const params = await getAdaptiveParams(c.env.KV)
  return c.json(params)
})

adminControlRoutes.post('/api/admin/adaptive-params', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json().catch(() => null) as any
  if (!body) return c.json({ error: 'Invalid JSON' }, 400)

  const { getAdaptiveParams, setAdaptiveParams } = await import('../lib/adaptiveConfig')
  const current = await getAdaptiveParams(c.env.KV)
  const merged = { ...current, ...body, version: (current.version ?? 0) + 1 }
  await setAdaptiveParams(c.env.KV, merged, { source: 'manual', fallback: false })
  return c.json({ success: true, params: merged })
})

async function handleSchedulerCallback(c: any) {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const body = await c.req.json().catch(() => null) as any
  if (!body || typeof body.task !== 'string' || typeof body.status !== 'string') {
    return c.json({
      error: 'Body must be { task, status, summary?, duration_ms?, error?, run_id? }',
    }, 400)
  }
  const { classifySchedulerSummary, isSchedulerStatus, logSchedulerResult } = await import('../lib/schedulerRunLogger')
  if (!isSchedulerStatus(body.status)) {
    return c.json({ error: 'status must be one of success/skipped/error/blocked/triggered/running' }, 400)
  }
  const callbackRunDate = typeof body.run_date === 'string'
    ? body.run_date
    : typeof body.date === 'string'
      ? body.date
      : undefined
  const callbackRunId = typeof body.run_id === 'string' ? body.run_id : undefined
  if (body.task === 'finlab-progress') {
    const { validFinLabStageProgress, matchesFinLabParent, recordFinLabStageProgress } = await import('../lib/finlabStageProgress')
    const progress = body.metadata?.stage_progress
    if (!validFinLabStageProgress(progress) || progress.run_id !== callbackRunId || progress.run_date !== callbackRunDate)
      return c.json({ error: 'invalid_finlab_progress' }, 400)
    const parent = await c.env.KV.get(`scheduler:run:finlab-v4-backfill:${callbackRunDate}`, 'json')
    if (!matchesFinLabParent(progress, parent)
      || (['success','error','skipped'].includes(parent?.status) && progress.phases.some(p => p.status === 'running')))
      return c.json({ success: false, ignored: true, reason: 'stale_finlab_progress' })
    const accepted = await recordFinLabStageProgress(databaseForDataDomain(c.env, 'ops'), progress)
    return c.json({ success: accepted, ignored: !accepted })
  }
  if (body.task === 'pipeline-batch-progress') {
    const { validPipelineBatchProgress, recordPipelineBatchProgress } = await import('../lib/pipelineBatchProgress')
    if (!callbackRunDate || !callbackRunId || !validPipelineBatchProgress(body.progress))
      return c.json({ error: 'invalid_pipeline_batch_progress' }, 400)
    const accepted = await recordPipelineBatchProgress(databaseForDataDomain(c.env,'ops'),callbackRunDate,callbackRunId,body.progress)
    return c.json({ success: accepted, ignored: !accepted })
  }
  if (body.task === 'pipeline-progress') {
    const { recordPipelineProgress, validPipelineProgress } = await import('../lib/pipelineProgress')
    if (!callbackRunDate || !callbackRunId || !validPipelineProgress(body.progress))
      return c.json({ error: 'invalid_pipeline_progress' }, 400)
    const accepted = await recordPipelineProgress(databaseForDataDomain(c.env, 'ops'), callbackRunDate, callbackRunId, body.progress)
    return c.json({ success: accepted, ignored: !accepted })
  }
  if (body.task === 'finlab-revenue-monthly') {
    // HL1-1#B2: its own fence (KV month state), readback and alerting; never the daily FinLab head or outbox.
    const { handleFinLabRevenueMonthlyCallback } = await import('../lib/finlabRevenueMonthly')
    return c.json(await handleFinLabRevenueMonthlyCallback(c.env, body))
  }
  if (body.task === 'finlab-fundamental-quarterly') {
    // Board #559: its own fence (KV quarter cycle state), coverage readback and alerting; never the daily FinLab head or outbox.
    const { handleFinLabFundamentalQuarterlyCallback } = await import('../lib/finlabFundamentalQuarterly')
    return c.json(await handleFinLabFundamentalQuarterlyCallback(c.env, body))
  }
  const callbackAttemptId = typeof body.attempt_id === 'string' ? body.attempt_id : undefined
  const callbackMetadata = body.metadata && typeof body.metadata === 'object' && !Array.isArray(body.metadata)
    ? body.metadata as Record<string, unknown>
    : undefined
  const callbackSchedulerTicketId = typeof body.scheduler_ticket_id === 'string'
    ? body.scheduler_ticket_id.trim()
    : ''
  const callbackSchedulerRunId = typeof body.scheduler_run_id === 'string'
    ? body.scheduler_run_id.trim()
    : ''
  let active8FreshnessStatus: string | null = null
  let active8FreshnessBusinessDate: string | null = null
  let screenerCallbackMetadata: Record<string, any> = {}
  let screenerChainRunId: string | undefined
  let screenerShouldContinue = false
  let screenerCallbackLineageAccepted = false

  if (
    body.task === 'weekly-backtest'
    && ['success', 'error', 'skipped'].includes(String(body.status))
  ) {
    if (!callbackRunDate || !callbackRunId) {
      return c.json({ error: 'weekly backtest callback missing run_date or run_id' }, 400)
    }
    const { acceptWeeklyBacktestCallback } = await import('../lib/weeklyResearchRunFence')
    const fence = await acceptWeeklyBacktestCallback(databaseForDataDomain(c.env, 'ops'), {
      runDate: callbackRunDate,
      runId: callbackRunId,
      callbackStatus: String(body.status),
    })
    if (!fence.accepted) {
      return c.json({
        success: false,
        ignored: true,
        reason: fence.reason,
        incoming_run_id: callbackRunId,
        active_run_id: fence.activeRunId,
      }, 409)
    }
  }

  let verifiedNativeL4Closure = false
  let nativeL4ClosureTransient = false
  let active8TicketSettlement: string | undefined
  if (['active8-oof-daily', 'active8-oof-weekly', 'active8-oof-monthly'].includes(body.task)) {
    const hasSchedulerTicketIdentity = Boolean(callbackSchedulerTicketId || callbackSchedulerRunId)
    if (hasSchedulerTicketIdentity && !(callbackSchedulerTicketId && callbackSchedulerRunId)) {
      return c.json({
        ok: false,
        retryable: true,
        error: 'active8_callback_scheduler_ticket_identity_incomplete',
      }, 400)
    }
    const nativeClosure=callbackMetadata?.native_l4_daily_closure as Record<string,unknown>|undefined
    if (nativeClosure && body.task==='active8-oof-daily') {
      const { verifyL4DailyClosureWithRetry }=await import('../lib/l4DistributionClosure')
      if (body.status==='success') {
        const verification=await verifyL4DailyClosureWithRetry(c.env,nativeClosure,callbackRunDate ?? '')
        const closureFence = await import('../lib/active8DailyClosureFence')
        if (verification.status==='verified') {
          verifiedNativeL4Closure = true
          if (callbackRunDate) await closureFence.clearActive8DailyClosureUnverified(c.env.KV, callbackRunDate)
            .catch(error => console.warn('[scheduler-callback] closure fence clear failed:', error))
        } else {
          if (verification.status==='failed' && callbackRunDate) {
            // Deterministic: the remaining watchdog slots re-check this receipt instead of re-running the job.
            await closureFence.recordActive8DailyClosureUnverified(c.env, callbackRunDate, {
              receipt: nativeClosure, reason: verification.reason, runId: callbackRunId, attemptId: callbackAttemptId,
            }).catch(error => console.warn('[scheduler-callback] closure fence write failed:', error))
          }
          // D1 capacity errors that outlast the bounded retries are answered with 200, not 503: the controller
          // posts this callback once (no retry), so a non-200 fails the Cloud Run execution and the controller's
          // daily dispatch guard then blocks the whole date until a Wei-signed repair. The daily job is
          // dispatched by the last watchdog slot (07:55 TW), so no later tick re-runs this date; a transient
          // error is continued below through the bounded active8_oof_continuation queue instead.
          body.status='error'
          nativeL4ClosureTransient = verification.status==='transient'
          body.error=verification.status==='transient'
            ? `new_l4_daily_closure_verification_transient:retryable:attempts=${verification.attempts}:${verification.reason}`
            : `new_l4_daily_closure_unverified:${verification.reason}`
          body.summary=`${String(body.summary ?? '')} ${body.error}`.trim()
        }
      }
    } else {
    const { persistActive8OofFreshnessAudit } = await import('../lib/active8OofFreshness')
    const freshnessEvidence = callbackMetadata?.oof_freshness
    const freshnessBusinessDate = freshnessEvidence && typeof freshnessEvidence === 'object'
      && typeof (freshnessEvidence as Record<string, unknown>).business_date === 'string'
      ? String((freshnessEvidence as Record<string, unknown>).business_date).slice(0, 10)
      : null
    const freshness = await persistActive8OofFreshnessAudit(c.env, {
      task: body.task,
      runId: callbackRunId,
      attemptId: callbackAttemptId,
      runDate: callbackRunDate,
      cadence: typeof callbackMetadata?.cadence === 'string' ? callbackMetadata.cadence : undefined,
      callbackStatus: body.status,
      evidence: freshnessEvidence,
    })
    active8FreshnessStatus = freshness.status
    active8FreshnessBusinessDate = freshnessBusinessDate
    let monthlyTrainingVerified = false
    const monthlyClosure = callbackMetadata?.monthly_training_closure
    if (body.status === 'success' && monthlyClosure && typeof monthlyClosure === 'object') {
      try {
        const { verifyMonthlyTrainingClosure } = await import('../lib/monthlyTrainingClosure')
        await verifyMonthlyTrainingClosure(c.env, monthlyClosure as Record<string, unknown>, body.task,
          callbackMetadata?.cadence, callbackRunDate ?? '', callbackMetadata?.cohort_id)
        monthlyTrainingVerified = true
      } catch {
        body.status = 'error'; body.error = 'monthly_training_closure_unverified'
      }
    }
    if (body.status === 'success' && freshness.status !== 'fresh' && !monthlyTrainingVerified) {
      body.status = 'error'
      body.error = [
        'active8_oof_freshness_closure_failed',
        freshness.reason,
        `expected=${freshness.expectedMaxDate ?? 'missing'}`,
        `effective=${freshness.effectiveMaxDate ?? 'missing'}`,
      ].join(':')
      body.summary = `${String(body.summary ?? '')} ${body.error}`.trim()
    }
    }
    const cadence = String(callbackMetadata?.cadence ?? '').toLowerCase()
    const continuationAttempt = Math.max(0, Number(callbackMetadata?.continuation_attempt ?? 0))
    const continuationMaxAttempts = Math.min(ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS,
      Math.max(1, Number(callbackMetadata?.continuation_max_attempts ?? 12)))
    if (nativeL4ClosureTransient && callbackMetadata && callbackRunDate) {
      // Same bounded continuation as active8_allocator_readiness_incomplete below; error only once exhausted.
      body.status = continuationAttempt < continuationMaxAttempts ? 'triggered' : 'error'
      if (body.status === 'triggered') {
        callbackMetadata.lifecycle_status = 'pending'
        callbackMetadata.dependency_retry_reason = 'new_l4_daily_closure_verification_transient'
      }
    }
    if (body.task === 'active8-oof-daily' && body.status === 'success'
      && active8FreshnessStatus === 'fresh' && callbackRunDate) {
      // The materialization callback must refresh its real serving consumer
      // BEFORE settling child/root tickets. A detached best-effort refresh could
      // leave a successful root with stale state and no durable retry.
      const readinessRunDate = active8FreshnessBusinessDate ?? callbackRunDate
      try {
        const { runDailyAllocatorEvReadiness } = await import('../lib/updateOrchestrator')
        const readiness = await runDailyAllocatorEvReadiness(c.env, readinessRunDate, {
          knowledgeCutoffDate: callbackRunDate,
          runId: `${callbackRunId ?? `active8-oof-daily:${callbackRunDate}`}:allocator-readiness:${callbackAttemptId ?? Date.now()}`,
          attemptId: callbackAttemptId,
        })
        if (!readiness.ok) throw new Error(readiness.summary)
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        body.status = continuationAttempt < continuationMaxAttempts ? 'triggered' : 'error'
        body.error = `active8_allocator_readiness_incomplete:${message}`
        body.summary = `${String(body.summary ?? '')} ${body.error}`.trim()
        if (callbackMetadata) {
          callbackMetadata.lifecycle_status = 'pending'
          callbackMetadata.dependency_retry_reason = 'active8_allocator_readiness_incomplete'
        }
        await logSchedulerResult(c.env.KV, 'allocator-ev-readiness', {
          status: 'error', summary: body.error, duration_ms: 0, error: message,
          run_id: callbackRunId, attempt_id: callbackAttemptId, run_date: readinessRunDate,
        })
      }
    }
    const forwardData = callbackMetadata?.forward_learning_data as Record<string, unknown> | undefined
    if (
      body.task === 'active8-oof-daily'
      && verifiedNativeL4Closure === true
      && body.status === 'success'
      && callbackRunDate
      && nativeClosure
      && forwardData?.status === 'refreshed'
    ) {
      const closureFence = await import('../lib/active8DailyClosureFence')
      await closureFence.recordActive8DailyClosureVerified(c.env, callbackRunDate, {
        receipt: nativeClosure,
        forwardData: {
          status: 'refreshed',
          latest_observed_signal_date: typeof forwardData.latest_observed_signal_date === 'string'
            ? forwardData.latest_observed_signal_date : null,
          latest_mature_evaluation_date: typeof forwardData.latest_mature_evaluation_date === 'string'
            ? forwardData.latest_mature_evaluation_date : null,
          latest_training_eligible_date: typeof forwardData.latest_training_eligible_date === 'string'
            ? forwardData.latest_training_eligible_date : null,
        },
        runId: callbackRunId,
        attemptId: callbackAttemptId,
        ticketId: callbackSchedulerTicketId || undefined,
        schedulerRunId: callbackSchedulerRunId || undefined,
      }).catch(error => console.warn('[scheduler-callback] verified closure receipt write failed:', error))
    }
    const lifecycleStatus = String(callbackMetadata?.lifecycle_status ?? '').toLowerCase()
    const expectedCohortId = String(callbackMetadata?.cohort_id ?? '').trim()
    let storedTicketFound = false
    let storedTicketAcceptedAt: string | null = null
    let storedTicketMeta: {
      oofProducer?: Active8OofProducer
      fullFitProducer?: Active8OofProducer
      authorizedAt: string | null
      lastAuthReminderAt: string | null
      reauthorizedCount: number
    } = { authorizedAt: null, lastAuthReminderAt: null, reauthorizedCount: 0 }
    let colabProducerRejected = false
    let resolvedOofProducer: Active8OofProducer | undefined
    let resolvedFullFitProducer: Active8OofProducer | undefined
    let resolvedAuthorizedAt: string | null = null
    let isColabCohort = false

    const callbackCadence: 'daily' | 'weekly' | 'monthly' = cadence === 'monthly'
      ? 'monthly'
      : cadence === 'weekly'
        ? 'weekly'
        : 'daily'
    const nowMs = Date.now()

    try {
      // S1: Colab is monthly-only; skip Ops D1 ticket lookup on daily/weekly callbacks so daily path stays 100% identical to main.
      if (callbackCadence === 'monthly' && callbackSchedulerTicketId && callbackSchedulerRunId) {
        const ticketRow = await databaseForDataDomain(c.env, 'ops').prepare(`
          SELECT metadata_json, accepted_at FROM scheduler_execution_tickets_v1
           WHERE ticket_id=? AND run_id=?
           LIMIT 1
        `).bind(callbackSchedulerTicketId, callbackSchedulerRunId)
          .first<{ metadata_json: string | null; accepted_at: string | null }>()
        if (ticketRow) {
          storedTicketFound = true
          storedTicketAcceptedAt = ticketRow.accepted_at ?? null
          storedTicketMeta = parseTicketProducerMetadata(ticketRow.metadata_json, { nowMs })
        }
      }
      const metaObj = callbackMetadata && typeof callbackMetadata === 'object'
        ? (callbackMetadata as Record<string, unknown>)
        : null
      const storedIsColab = isColabProducerSelection(storedTicketMeta) || Boolean(storedTicketMeta.authorizedAt)
      const shouldCheckProducer = (
        storedIsColab
        || hasExclusiveColabSignal(metaObj)
        || metaObj?.oof_producer !== undefined
        || metaObj?.full_fit_producer !== undefined
        || metaObj?.producer !== undefined
        || metaObj?.dispatch !== undefined
        || metaObj?.full_fit_dispatch !== undefined
      )
      if (shouldCheckProducer) {
        const reconciled = reconcileActive8OofProducers({
          cadence: callbackCadence,
          expectedOofProducer: storedTicketMeta.oofProducer,
          expectedFullFitProducer: storedTicketMeta.fullFitProducer,
          payload: metaObj,
          requireProducerWhenColab: body.status === 'triggered',
          expectModalWhenUnset: storedTicketFound,
        })
        resolvedOofProducer = reconciled.oofProducer
        resolvedFullFitProducer = reconciled.fullFitProducer
        isColabCohort = reconciled.isColab
        resolvedAuthorizedAt = latestAuthorizedAtWithNow(
          [
            storedTicketMeta.authorizedAt,
            extractAuthorizedAtFromPayload(metaObj, { nowMs }),
          ],
          nowMs,
        )
        const isReauthorization = Boolean(
          resolvedAuthorizedAt
          && storedTicketMeta.authorizedAt
          && Date.parse(resolvedAuthorizedAt) > Date.parse(storedTicketMeta.authorizedAt),
        )
        if (
          isColabCohort
          && storedTicketFound
          && callbackSchedulerTicketId
          && callbackSchedulerRunId
          && (
            (resolvedOofProducer && resolvedOofProducer !== storedTicketMeta.oofProducer)
            || (resolvedFullFitProducer && resolvedFullFitProducer !== storedTicketMeta.fullFitProducer)
            || (resolvedAuthorizedAt && resolvedAuthorizedAt !== storedTicketMeta.authorizedAt)
          )
        ) {
          try {
            const opsDb = databaseForDataDomain(c.env, 'ops')
            let setSql = "COALESCE(metadata_json,'{}')"
            const binds: unknown[] = []
            if (resolvedOofProducer) {
              setSql = `json_set(${setSql},'$.oof_producer',?)`
              binds.push(resolvedOofProducer)
            }
            if (resolvedFullFitProducer) {
              setSql = `json_set(${setSql},'$.full_fit_producer',?)`
              binds.push(resolvedFullFitProducer)
            }
            if (resolvedAuthorizedAt) {
              setSql = `json_set(${setSql},'$.authorized_at',?)`
              binds.push(resolvedAuthorizedAt)
            }
            if (isReauthorization) {
              setSql = `json_set(${setSql},'$.reauthorized_count',?)`
              binds.push(storedTicketMeta.reauthorizedCount + 1)
            }
            await opsDb.prepare(`
              UPDATE scheduler_execution_tickets_v1
                 SET metadata_json=${setSql}
               WHERE ticket_id=? AND run_id=?
            `).bind(...binds, callbackSchedulerTicketId, callbackSchedulerRunId).run()
          } catch (metadataPersistError) {
            console.warn('[active8-colab] failed to persist producer/authorized_at metadata (best-effort, continuing enqueue)', {
              ticketId: callbackSchedulerTicketId,
              runId: callbackSchedulerRunId,
              oofProducer: resolvedOofProducer,
              fullFitProducer: resolvedFullFitProducer,
              authorizedAt: resolvedAuthorizedAt,
              isReauthorization,
              error: metadataPersistError instanceof Error ? metadataPersistError.message : String(metadataPersistError),
            })
          }
        }
      }
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error)
      if (!isActive8OofColabFailClosedError(reason)) throw error
      colabProducerRejected = true
      body.status = 'error'
      body.error = reason
      body.summary = `${String(body.summary ?? '')} ${reason}`.trim()
    }

    const continuationEligible = (
      !colabProducerRejected
      && body.status === 'triggered'
      && ['daily', 'weekly', 'monthly'].includes(cadence)
      // callback_status=triggered is emitted only while a durable dependency
      // still needs a continuation. Daily may need to finish immutable prep,
      // forward materialization, exact-candidate promotion, or OPB closure;
      // weekly/monthly may also be waiting on their bound full-fit lifecycle.
      && ['pending', 'spawned', 'materialized', 'shadow_evaluated'].includes(lifecycleStatus)
      && Boolean(callbackRunDate)
      && Boolean(cadence === 'daily' || expectedCohortId)
    )

    if (continuationEligible && isColabCohort) {
      const metaObj = callbackMetadata && typeof callbackMetadata === 'object'
        ? (callbackMetadata as Record<string, unknown>)
        : null
      const isColabComputeWait = (
        metaObj?.external_compute_pending === true
        || continuationMaxAttempts >= ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS
        || hasExclusiveColabSignal(metaObj)
      )
      const nextAttempt = continuationAttempt + 1
      const colabBudget = evaluateColabContinuationBudget({
        authorizedAt: resolvedAuthorizedAt,
        acceptedAt: storedTicketAcceptedAt,
        lastAuthReminderAt: storedTicketMeta.lastAuthReminderAt,
        nowMs,
        attempt: nextAttempt,
      })
      if (!colabBudget.allowed) {
        body.status = 'error'
        body.error = colabBudget.reason
        body.summary = `${String(body.summary ?? '')} ${colabBudget.reason}`.trim()
        if (colabBudget.preAuthTimedOut && colabBudget.acceptedAt && colabBudget.elapsedMs !== null) {
          await sendOperatorAlertBestEffort(
            c.env,
            'active8-colab-auth-timeout',
            formatColabPreAuthTimeoutMessage({
              cohortId: expectedCohortId,
              ticketId: callbackSchedulerTicketId,
              runDate: callbackRunDate,
              acceptedAt: colabBudget.acceptedAt,
              elapsedMs: colabBudget.elapsedMs,
            }),
          )
        }
      } else if (isColabComputeWait || continuationAttempt < continuationMaxAttempts) {
        if (
          colabBudget.preAuthReminderDue
          && colabBudget.acceptedAt
          && colabBudget.elapsedMs !== null
          && colabBudget.remainingMs !== null
        ) {
          const reminderResult = await sendOperatorAlertBestEffort(
            c.env,
            'active8-colab-auth-reminder',
            formatColabPreAuthReminderMessage({
              cohortId: expectedCohortId,
              ticketId: callbackSchedulerTicketId,
              runDate: callbackRunDate,
              acceptedAt: colabBudget.acceptedAt,
              elapsedMs: colabBudget.elapsedMs,
              remainingMs: colabBudget.remainingMs,
            }),
          )
          if (
            (operatorAlertDelivered(reminderResult) || reminderResult === 'not_sent:no_channel_configured')
            && storedTicketFound
            && callbackSchedulerTicketId
            && callbackSchedulerRunId
          ) {
            try {
              await databaseForDataDomain(c.env, 'ops').prepare(`
                UPDATE scheduler_execution_tickets_v1
                   SET metadata_json=json_set(COALESCE(metadata_json,'{}'),'$.last_auth_reminder_at',?)
                 WHERE ticket_id=? AND run_id=?
              `).bind(new Date(nowMs).toISOString(), callbackSchedulerTicketId, callbackSchedulerRunId).run()
            } catch (reminderPersistError) {
              console.warn('[active8-colab] failed to persist last_auth_reminder_at (best-effort, continuing enqueue)', {
                ticketId: callbackSchedulerTicketId,
                runId: callbackSchedulerRunId,
                error: reminderPersistError instanceof Error ? reminderPersistError.message : String(reminderPersistError),
              })
            }
          }
        }
        await c.env.UPDATE_QUEUE.send({
          type: 'active8_oof_continuation',
          cursor: 0,
          triggerTime: callbackRunDate,
          runId: callbackRunId,
          schedulerTicketId: callbackSchedulerTicketId || undefined,
          schedulerRunId: callbackSchedulerRunId || undefined,
          oofCadence: cadence as 'daily' | 'weekly' | 'monthly',
          oofExpectedCohortId: expectedCohortId || undefined,
          oofContinuationAttempt: nextAttempt,
          ...(resolvedOofProducer ? { oofProducer: resolvedOofProducer } : {}),
          ...(resolvedFullFitProducer ? { fullFitProducer: resolvedFullFitProducer } : {}),
          ...(resolvedAuthorizedAt ? { oofAuthorizedAt: resolvedAuthorizedAt } : {}),
        }, { delaySeconds: active8OofColabContinuationDelay(nextAttempt) })
      }
    } else if (continuationEligible && continuationAttempt < continuationMaxAttempts) {
      await c.env.UPDATE_QUEUE.send({
        type: 'active8_oof_continuation',
        cursor: 0,
        triggerTime: callbackRunDate,
        runId: callbackRunId,
        schedulerTicketId: callbackSchedulerTicketId || undefined,
        schedulerRunId: callbackSchedulerRunId || undefined,
        oofCadence: cadence as 'daily' | 'weekly' | 'monthly',
        oofExpectedCohortId: expectedCohortId || undefined,
        oofContinuationAttempt: continuationAttempt + 1,
      }, { delaySeconds: active8OofContinuationDelay(continuationAttempt + 1) })
    }
    if (['success', 'error', 'skipped'].includes(String(body.status))) {
      // Never answered with a non-200: see settleOrQueueActive8CallbackTickets (one POST, --max-retries=0,
      // date-wide dispatch guard). A failed settlement is retried by the update queue instead.
      const { settleOrQueueActive8CallbackTickets } = await import('../lib/active8CallbackSettlement')
      const settled = await settleOrQueueActive8CallbackTickets(c.env, {
        task: body.task,
        status: body.status,
        summary: String(body.summary ?? body.status),
        businessDate: callbackRunDate,
        callbackRunId,
        schedulerTicketId: callbackSchedulerTicketId || undefined,
        schedulerRunId: callbackSchedulerRunId || undefined,
        ticketError: body.status === 'error' ? String(body.error ?? body.summary ?? body.status) : undefined,
        childError: body.error != null ? String(body.error) : undefined,
        verifiedNativeL4Closure,
      }, (alert) => {
        // Without an ExecutionContext (local harness) the alert still runs; it only loses its lifetime extension.
        try { c.executionCtx.waitUntil(alert) } catch { /* no ExecutionContext */ }
      })
      active8TicketSettlement = settled.settlement
      if (settled.settlement !== 'settled') {
        body.summary = `${String(body.summary ?? '')} ticket_settlement=${settled.settlement}`.trim()
      }
    }
  }

  if (
    body.task === 'dataset-snapshot-export'
    && ['success', 'error'].includes(String(body.status))
    && callbackRunDate
    && callbackRunId
  ) {
    // The post-close job writes the PIT residual shadow before its export, so the
    // funnel enrichment the 14:20 chain parked runs here (an export error can still
    // carry the shadow). Best effort: its outcome is logged on its own task.
    c.executionCtx.waitUntil((async () => {
      try {
        const { runPitResidualFunnelEnrichmentAfterSnapshot } = await import('../lib/pitResidualFunnelEnrichment')
        await runPitResidualFunnelEnrichmentAfterSnapshot(c.env, { businessDate: callbackRunDate })
      } catch (e) {
        console.warn('[scheduler-callback] PIT residual funnel enrichment after snapshot failed:', e)
      }
    })())
  }

  if (body.task === 'dataset-snapshot-export' && body.status === 'success') {
    if (!callbackRunDate || !callbackRunId) {
      return c.json({ error: 'dataset snapshot callback missing run_date or run_id' }, 400)
    }
    try {
      const { enqueueActive8AfterDatasetSnapshot } = await import('../lib/active8SnapshotReadyContinuation')
      await enqueueActive8AfterDatasetSnapshot(c.env, {
        businessDate: callbackRunDate,
        snapshotRunId: callbackRunId,
        summary: String(body.summary ?? ''),
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      await logSchedulerResult(c.env.KV, 'active8-oof-daily', {
        status: 'error',
        summary: `dataset snapshot ready continuation failed: ${message}`,
        duration_ms: 0,
        error: message,
        run_id: callbackRunId,
        run_date: callbackRunDate,
      }, c.env as any)
      return c.json({
        ok: false,
        retryable: true,
        error: 'dataset_snapshot_active8_continuation_failed',
        detail: message,
      }, 503)
    }
  }

  if (body.task === 'finlab-v4-backfill' && callbackRunDate) {
    const current = await c.env.KV.get(
      `scheduler:run:finlab-v4-backfill:${callbackRunDate}`,
      'json',
    ) as { run_id?: string; summary?: string } | null
    const fence = resolveFinLabDispatchFence({
      activeRunId: current?.run_id,
      activeSummary: current?.summary,
      incomingRunId: callbackRunId,
      incomingAttempt: body.dispatch_attempt ?? body.result?.dispatch_attempt ?? body.metadata?.dispatch_attempt,
    })
    if (fence.ignored) {
      return c.json({
        success: true,
        ignored: true,
        reason: fence.reason,
        run_id: callbackRunId,
        dispatch_attempt: fence.incomingAttempt,
        active_run_id: current?.run_id ?? null,
        active_dispatch_attempt: fence.activeAttempt,
      })
    }
    body.summary = finLabCallbackSummary(String(body.summary ?? ''), fence.incomingAttempt, current?.summary)
      + finLabCompositionBlockerSuffix(body.result)
    if (body.status === 'running' && callbackRunId) {
      // Best effort: losing the marker must not lose the start heartbeat written below.
      try {
        await c.env.KV.put(finLabStartMarkerKey(callbackRunDate, callbackRunId, fence.incomingAttempt),
          new Date().toISOString(), { expirationTtl: 2 * 86400 })
      } catch (error) {
        const message = `finlab start marker write failed run_id=${callbackRunId}: ${error instanceof Error ? error.message : String(error)}`
        console.warn(`[finlab-v4-backfill] ${message}`)
        await writeSystemLog(databaseForDataDomain(c.env, 'ops'), 'warn', 'finlab-v4-backfill', message)
      }
    }
  }

  if (body.task === 'screener' && ['success', 'error', 'skipped'].includes(String(body.status))) {
    screenerCallbackMetadata = body.metadata && typeof body.metadata === 'object' && !Array.isArray(body.metadata)
      ? body.metadata as Record<string, any>
      : {}
    screenerChainRunId = typeof body.chain_run_id === 'string'
      ? body.chain_run_id
      : typeof screenerCallbackMetadata.chain_run_id === 'string'
        ? screenerCallbackMetadata.chain_run_id
        : undefined
    screenerShouldContinue = Boolean(
      screenerChainRunId
      || body.continue_post_screener_pipeline
      || screenerCallbackMetadata.continue_post_screener_pipeline,
    )
    screenerCallbackLineageAccepted = !screenerShouldContinue
    if (screenerShouldContinue) {
      if (!callbackRunDate || !screenerChainRunId || !callbackRunId) {
        return c.json({
          error: 'screener callback missing run_date, chain_run_id, or producer run_id',
        }, 400)
      }
      const { recordCanonicalScreenerCallback } = await import('../lib/screenerRecoveryWatchdog')
      const receipt = await recordCanonicalScreenerCallback(databaseForDataDomain(c.env, 'ops'), {
        businessDate: callbackRunDate,
        canonicalRunId: screenerChainRunId,
        producerRunId: callbackRunId,
        status: body.status,
        error: String(body.error ?? body.summary ?? body.status),
      })
      if (!receipt.accepted) {
        return c.json({
          success: false,
          ignored: true,
          reason: receipt.reason,
          canonical_run_id: receipt.canonicalRunId,
          producer_run_id: receipt.producerRunId,
        }, 409)
      }
      screenerCallbackLineageAccepted = true
    }
  }

  let acceptedPipelineL3Seal = false
  if(body.task==='pipeline' && body.status==='triggered' && body.l3_receipt) {
    if(c.env.PAPER_DAILY_PLAN_OWNER!=='premarket_once_v1')return c.json({error:'premarket_owner_mismatch'},409)
    const seal=body.l3_receipt as any
    if(seal.run_date!==callbackRunDate || seal.run_id!==callbackRunId || seal.schema_version!=='premarket-l3-seal-v1'
      || !/^[a-f0-9]{64}$/.test(seal.checksum??''))return c.json({error:'premarket_seal_invalid'},400)
    const { acceptPipelineL3Seal } = await import('../lib/pipelineL3SealAcceptance')
    const saved=await acceptPipelineL3Seal(databaseForDataDomain(c.env,'ops'),callbackRunDate,callbackRunId)
    if(!saved)return c.json({error:'stale_pipeline_l3_seal'},409)
    acceptedPipelineL3Seal = true
  }
  const criticalTerminalCallback = ['pipeline', 'allocator-ev-feature-snapshot-backfill', 'verify-v2']
    .includes(String(body.task))
    && ['success', 'error', 'skipped'].includes(String(body.status))
  let verifyCallbackCanonicalRunId: string | null = null
  if (criticalTerminalCallback) {
    if (!callbackRunDate || !callbackRunId) {
      return c.json({ error: 'critical callback missing run_date or run_id' }, 400)
    }
    if (body.task === 'pipeline') {
      if (
        body.status === 'error'
        && body.premarket_redispatchable === true
        && c.env.PAPER_DAILY_PLAN_OWNER === 'premarket_once_v1'
      ) {
        const [{ twToday }, { paperExecutionNow }, { premarketPublicationCutoff }, { redactSchedulerRunText }] = await Promise.all([
          import('../lib/dateUtils'),
          import('../lib/paperExecutionScope'),
          import('../lib/premarketPublicationWindow'),
          import('../lib/schedulerRunLogger'),
        ])
        const today = twToday()
        if (today > callbackRunDate && paperExecutionNow() < premarketPublicationCutoff(today)) {
          const opsDb = databaseForDataDomain(c.env, 'ops')
          const deferred = await deferPremarketResumeFailure(opsDb, {
            businessDate: callbackRunDate,
            runId: callbackRunId,
          })
          if (deferred) {
            const redispatchReason = typeof body.premarket_redispatch_reason === 'string' && body.premarket_redispatch_reason.trim()
              ? body.premarket_redispatch_reason.trim().slice(0, 120)
              : 'redispatch_pending'
            const redactedError = redactSchedulerRunText(String(body.error ?? ''), c.env).slice(0, 300)
            await logSchedulerResult(c.env.KV, 'pipeline', {
              status: 'running',
              summary: `premarket_resume_failed_redispatch_pending reason=${redispatchReason} run_id=${callbackRunId}`,
              duration_ms: Number(body.duration_ms ?? 0),
              error: redactedError || undefined,
              run_id: callbackRunId,
              attempt_id: callbackAttemptId,
              run_date: callbackRunDate,
            })
            await writeSystemLog(
              opsDb,
              'warn',
              'premarket-resume',
              `premarket_resume_failed_redispatch_pending date=${callbackRunDate} run_id=${callbackRunId} reason=${redispatchReason} error=${redactedError}`.slice(0, 500),
              {
                business_date: callbackRunDate,
                run_id: callbackRunId,
                premarket_redispatch_reason: redispatchReason,
                error: redactedError,
              },
            )
            return c.json({ ok: true, deferred: true, reason: 'premarket_resume_redispatch_pending' })
          }
        }
      }
      const accepted = await acceptPipelineExecutionCallback(databaseForDataDomain(c.env, 'ops'), {
        businessDate: callbackRunDate,
        runId: callbackRunId,
        status: body.status === 'success' ? 'success' : 'error',
        error: body.error != null ? String(body.error) : null,
      })
      if (!accepted) {
        const current = await databaseForDataDomain(c.env, 'ops').prepare(`
          SELECT canonical_run_id
            FROM pipeline_stage_runs
           WHERE business_date=? AND stage='pipeline_execution'
        `).bind(callbackRunDate).first() as { canonical_run_id?: string | null } | null
        return c.json({
          success: false,
          ignored: true,
          reason: 'stale_pipeline_callback',
          incoming_run_id: callbackRunId,
          active_run_id: current?.canonical_run_id ?? null,
        }, 409)
      }
      if (body.status === 'success' && body.entry_decision === 'no_new_entries') {
        // board#519 A: the next premarket reads this decision back together with the funnel record.
        const { recordL1EntryDecision } = await import('../lib/l1NoNewEntriesDay')
        await recordL1EntryDecision(databaseForDataDomain(c.env, 'ops'), {
          businessDate: callbackRunDate, runId: callbackRunId, l1EmptyReason: body.l1_empty_reason,
        })
      }
      if (body.status === 'success' && body.l4_held_risk_load != null) {
        // board#673: held-risk D1 read fell back to the sealed capture; one alert per day.
        try {
          const { sendL4HeldRiskLoadAlertIfNeeded } = await import('../lib/l4HeldRiskLoadAlert')
          await sendL4HeldRiskLoadAlertIfNeeded(c.env, callbackRunDate, body.l4_held_risk_load)
        } catch (error) {
          console.warn('[adminControlRoutes] l4_held_risk_load alert failed (non-fatal):',
            error instanceof Error ? error.name : typeof error)
        }
      }
    } else {
      const stageName = body.task === 'verify-v2' ? 'verify_v2' : 'post_pipeline_chain'
      const stage = await databaseForDataDomain(c.env, 'ops').prepare(`
        SELECT canonical_run_id, cursor_key, status
          FROM pipeline_stage_runs
         WHERE business_date=? AND stage=?
      `).bind(callbackRunDate, stageName).first() as {
        canonical_run_id?: string | null
        cursor_key?: string | null
        status?: string | null
      } | null
      const identityMatches = body.task === 'verify-v2'
        ? String(stage?.cursor_key ?? '') === callbackRunId
        : String(stage?.canonical_run_id ?? '') === callbackRunId
      if (!stage || !identityMatches) {
        return c.json({
          success: false,
          ignored: true,
          reason: body.task === 'verify-v2'
            ? 'stale_verify_callback'
            : 'stale_allocator_snapshot_callback',
          incoming_run_id: callbackRunId,
          active_run_id: stage?.canonical_run_id ?? null,
          expected_producer_run_id: stage?.cursor_key ?? null,
        }, 409)
      }
      if (body.task === 'verify-v2') {
        verifyCallbackCanonicalRunId = String(stage.canonical_run_id ?? '').trim() || null
      }
    }
  }

  if (
    body.task === 'ga-shadow-daily' &&
    ['success', 'error', 'skipped'].includes(String(body.status))
  ) {
    if (!callbackRunDate || !callbackRunId) {
      return c.json({ error: 'GA shadow callback missing run_date or run_id' }, 400)
    }
    if (body.status !== 'error') {
      try {
        const { refreshActiveGaShadowProjection } = await import('../lib/gaProductionShadow')
        const projectionSummary = await refreshActiveGaShadowProjection(c.env)
        body.summary = `${String(body.summary ?? '')} | ${projectionSummary}`.trim()
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        return c.json({
          ok: false,
          retryable: true,
          error: 'ga_shadow_projection_readback_failed',
          detail: message,
        }, 503)
      }
    }
  }

  if (
    ['weekly-optuna', 'monthly-optuna', 'weekly-audit', 'model-ic-full-check'].includes(String(body.task))
    && ['success', 'error', 'skipped'].includes(String(body.status))
  ) {
    if (!callbackSchedulerTicketId || !callbackSchedulerRunId) {
      return c.json({
        ok: false,
        retryable: true,
        error: 'optuna_callback_missing_scheduler_ticket_identity',
      }, 400)
    }
    try {
      const { settleResearchCallback } = await import('../lib/researchCallbackSettlement')
      await settleResearchCallback(databaseForDataDomain(c.env, 'ops'), {
        task: String(body.task), date: callbackRunDate ?? '',
        ticketId: callbackSchedulerTicketId,
        runId: callbackSchedulerRunId,
        status: body.status as 'success' | 'error' | 'skipped',
        summary: String(body.summary ?? body.status),
        error: body.status === 'error' ? String(body.error ?? body.summary ?? body.status) : undefined,
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      if (message === 'research_callback_ticket_identity_mismatch')
        return c.json({ ok: false, ignored: true, error: message }, 409)
      return c.json({
        ok: false,
        retryable: true,
        error: 'optuna_scheduler_ticket_settlement_failed',
        detail: message,
      }, 503)
    }
  }

  if (body.task === 'finlab-taxonomy-refresh' && body.status === 'success') {
    // M6: the refreshed owner reaches stocks.sector before the run is logged as done.
    const { completeFinLabTaxonomyRefresh } = await import('../lib/finlabTaxonomy')
    Object.assign(body, await completeFinLabTaxonomyRefresh(c.env, String(body.summary ?? '')))
  }

  let r33CallbackSupersedePrevious = false
  let r33CallbackSeverity: 'normal' | 'critical' | undefined
  if (body.task === 'r33-auto-promotion') {
    const rawEngineResult = (
      callbackMetadata?.engine_result && typeof callbackMetadata.engine_result === 'object' && !Array.isArray(callbackMetadata.engine_result)
        ? callbackMetadata.engine_result as Record<string, unknown>
        : body.result && typeof body.result === 'object' && !Array.isArray(body.result)
          ? body.result as Record<string, unknown>
          : null
    )
    if (rawEngineResult && typeof rawEngineResult.status === 'string') {
      const [{ classifyR33AutoPromotionOutcome }, { twToday }] = await Promise.all([
        import('../lib/controllerDailyWorkflows'),
        import('../lib/dateUtils'),
      ])
      const outcome = classifyR33AutoPromotionOutcome(rawEngineResult, callbackRunDate ?? twToday())
      body.status = outcome.schedulerStatus
      body.summary = outcome.summary
      if (outcome.notification !== 'none') {
        body.error = body.error != null ? String(body.error) : outcome.summary
      }
      if (outcome.notification === 'critical') {
        r33CallbackSeverity = 'critical'
      }
    } else {
      const explicitCritical = String(body.severity ?? callbackMetadata?.severity ?? '').trim().toLowerCase() === 'critical'
      if (explicitCritical) {
        r33CallbackSeverity = 'critical'
        if (!/\bseverity=critical\b/i.test(String(body.summary ?? ''))) {
          body.summary = `${String(body.summary ?? '')} severity=critical`.trim()
        }
      }
    }

    if (['success', 'error', 'skipped'].includes(String(body.status))) {
      const hasTicketIdentity = Boolean(callbackSchedulerTicketId || callbackSchedulerRunId)
      if (hasTicketIdentity && !(callbackSchedulerTicketId && callbackSchedulerRunId)) {
        return c.json({
          ok: false,
          retryable: true,
          error: 'r33_auto_promotion_callback_ticket_identity_incomplete',
        }, 400)
      }
      if (callbackSchedulerTicketId && callbackSchedulerRunId) {
        const opsDb = databaseForDataDomain(c.env, 'ops')
        const ticket = await opsDb.prepare(`
          SELECT task, business_date, run_id, status, last_error
            FROM scheduler_execution_tickets_v1
           WHERE ticket_id=?
           LIMIT 1
        `).bind(callbackSchedulerTicketId).first<{
          task: string
          business_date: string
          run_id: string
          status: string
          last_error: string | null
        }>()
        if (
          !ticket
          || ticket.task !== 'r33-auto-promotion'
          || ticket.run_id !== callbackSchedulerRunId
          || (callbackRunDate && ticket.business_date !== callbackRunDate)
        ) {
          return c.json({
            ok: false,
            ignored: true,
            error: 'r33_auto_promotion_callback_ticket_identity_mismatch',
          }, 409)
        }
        const alreadyTimedOut = ticket.status === 'error'
          && typeof ticket.last_error === 'string'
          && ticket.last_error.includes('outcome=controller_timeout')
        if (alreadyTimedOut) {
          // Late callback after 45m watchdog timeout: keep recording the real outcome and any critical alert.
          r33CallbackSupersedePrevious = true
          if (body.status === 'success') {
            const { updateSchedulerExecutionTicket } = await import('../lib/schedulerExecutionTickets')
            await updateSchedulerExecutionTicket(opsDb, {
              ticketId: callbackSchedulerTicketId,
              runId: callbackSchedulerRunId,
              status: 'success',
              authority: 'scheduler_http',
              summary: String(body.summary ?? 'success'),
              recoverTerminalFailure: true,
            }).catch((err) => console.warn('[scheduler-callback] r33 late success ticket recovery failed:', err))
          }
        } else {
          try {
            const { updateSchedulerExecutionTicket } = await import('../lib/schedulerExecutionTickets')
            await updateSchedulerExecutionTicket(opsDb, {
              ticketId: callbackSchedulerTicketId,
              runId: callbackSchedulerRunId,
              status: body.status as 'success' | 'error' | 'skipped',
              authority: 'scheduler_http',
              summary: String(body.summary ?? body.status),
              error: body.status === 'error' ? String(body.error ?? body.summary ?? body.status) : undefined,
            })
          } catch (error) {
            const message = error instanceof Error ? error.message : String(error)
            return c.json({
              ok: false,
              retryable: true,
              error: 'r33_auto_promotion_scheduler_ticket_settlement_failed',
              detail: message,
            }, 503)
          }
        }
      }
    }
  }

  const logAcceptedCallbackTask = () => logSchedulerResult(c.env.KV, String(body.task), {
    supersedePrevious: acceptedPipelineL3Seal || r33CallbackSupersedePrevious,
    status: body.status,
    summary: String(body.summary ?? ''),
    duration_ms: Number(body.duration_ms ?? 0),
    severity: r33CallbackSeverity,
    error: body.error != null ? String(body.error) : undefined,
    run_id: callbackRunId,
    attempt_id: callbackAttemptId,
    run_date: callbackRunDate,
  })
  if (!criticalTerminalCallback) await logAcceptedCallbackTask()
  if (acceptedPipelineL3Seal) {
    const { acceptEveningRootL3Wait } = await import('../lib/pipelineL3SealAcceptance')
    const rootAccepted = await acceptEveningRootL3Wait(databaseForDataDomain(c.env, 'ops'),
      callbackRunDate!, callbackRunId!, String(body.l3_receipt.checksum))
    if (rootAccepted) await logSchedulerResult(c.env.KV, 'evening-chain', {
      status: 'triggered', supersedePrevious: true, strict: true,
      summary: `awaiting_premarket l3_sealed=true cloud_compute_stopped=true run_id=${callbackRunId}`,
      duration_ms: 0, run_id: callbackRunId, run_date: callbackRunDate,
    })
  }
  if (
    body.task === 'pipeline'
    && body.sequence_adj_open_null
    && (body.status === 'success' || body.status === 'triggered')
  ) {
    const { notifySequenceAdjOpenNullIfNeeded } = await import('../lib/sequenceAdjOpenNullAlert')
    await notifySequenceAdjOpenNullIfNeeded(c.env, body.sequence_adj_open_null, callbackRunDate)
  }
  if (body.task === 'finlab-v4-backfill' && ['success', 'error', 'skipped'].includes(String(body.status)) && callbackRunDate) {
    const stockIdAlerts = body.result?.stock_id_validation_alerts ?? body.stock_id_validation_alerts
    if (Array.isArray(stockIdAlerts) && stockIdAlerts.length > 0) {
      const { notifyFinLabStockIdValidationIfNeeded } = await import('../lib/finLabStockIdValidationAlert')
      await notifyFinLabStockIdValidationIfNeeded(c.env, stockIdAlerts, callbackRunDate, callbackRunId)
    }
    const dispatchAttempt = Number(
      body.dispatch_attempt
      ?? body.result?.dispatch_attempt
      ?? body.metadata?.dispatch_attempt
      ?? 1,
    )
    if (Number.isFinite(dispatchAttempt) && dispatchAttempt > 1) {
      // C28-25: a late lane still unpublished before the cutoff is not a watchdog failure; it retries.
      const lateLaneWaiting = body.status === 'error'
        && classifyFinLabLateLaneNotReady(`${String(body.summary ?? '')} ${String(body.error ?? '')}`)
        && !finLabLateRetryCutoffPassed(callbackRunDate)
      await logSchedulerResult(c.env.KV, 'finlab-backfill-watchdog', {
        status: body.status === 'success' ? 'success' : body.status === 'skipped' ? 'skipped' : lateLaneWaiting ? 'waiting' : 'error',
        summary: lateLaneWaiting
          ? `FinLab watchdog late lane not ready dispatch_attempt=${dispatchAttempt}; retrying until ${finLabLateRetryCutoffTw()} TW`
          : `FinLab watchdog terminal callback status=${body.status} dispatch_attempt=${dispatchAttempt}`,
        duration_ms: Number(body.duration_ms ?? 0),
        error: body.error != null ? String(body.error) : undefined,
        run_id: callbackRunId,
        run_date: callbackRunDate,
        supersedePrevious: true,
      })
    }
  }

  if (body.task === 'optuna-per-regime' && ['success', 'error', 'skipped'].includes(String(body.status))) {
    const queueEntryId = nullableText(body.queue_entry_id ?? body.metadata?.queue_entry_id)
    if (queueEntryId && callbackRunId) {
      const { closeOptunaRunD1Lock, settleTriggeredEntry } = await import('../lib/optunaQueue')
      const settled = await settleTriggeredEntry(c.env.KV, {
        id: queueEntryId,
        run_id: callbackRunId,
        outcome: body.status,
        sandbox_id: nullableText(body.sandbox_id ?? body.result?.push?.sandbox_id) ?? undefined,
        note: `callback_${body.status} run_id=${callbackRunId} summary=${String(body.summary ?? '').slice(0, 240)}`,
        error: body.error != null ? String(body.error) : undefined,
        max_retries: 3,
      })
      if (settled.applied) {
        await closeOptunaRunD1Lock(databaseForDataDomain(c.env, 'ops'), queueEntryId, String(body.status))
      } else {
        console.warn(
          `[scheduler-callback] ignored optuna-per-regime callback queue_entry_id=${queueEntryId} ` +
          `run_id=${callbackRunId} reason=${settled.reason}`,
        )
      }
    }
  }
  if (
    (String(body.task) === 'weekly-optuna' || String(body.task) === 'monthly-optuna') &&
    ['success', 'error', 'skipped'].includes(String(body.status)) &&
    (Array.isArray(callbackMetadata?.candidate_ids) && callbackMetadata.candidate_ids.length > 0
      || typeof body.candidate_id === 'string' && Boolean(body.candidate_id))
  ) {
    c.executionCtx.waitUntil((async () => {
      try {
        const metadataCandidateIds = Array.isArray(callbackMetadata?.candidate_ids)
          ? callbackMetadata.candidate_ids.map((id: unknown) => String(id)).filter(Boolean)
          : []
        const candidateIds = metadataCandidateIds.length > 0
          ? metadataCandidateIds
          : (typeof body.candidate_id === 'string' && body.candidate_id ? [body.candidate_id] : [])
        const { runParameterCandidateValidationChain } = await import('../lib/controllerResearchWorkflows')
        const summary = await runParameterCandidateValidationChain(c.env, {
          cadence: String(callbackMetadata?.cadence ?? String(body.task).replace('-optuna', '')),
          runDate: callbackRunDate,
          runId: callbackRunId,
          candidateIds,
          source: String(body.task),
          metadata: callbackMetadata,
        })
        await logSchedulerResult(c.env.KV, 'parameter-candidate-validation', {
          status: classifySchedulerSummary(summary),
          summary,
          duration_ms: 0,
          run_id: callbackRunId,
          run_date: callbackRunDate,
        })
      } catch (error: any) {
        await logSchedulerResult(c.env.KV, 'parameter-candidate-validation', {
          status: 'error',
          summary: error?.message ?? 'parameter candidate validation chain failed',
          duration_ms: 0,
          error: String(error),
          run_id: callbackRunId,
          run_date: callbackRunDate,
        })
      }
    })())
  }
  if (
    REPORT_ARTIFACT_TASKS.has(String(body.task)) &&
    body.status === 'success' &&
    callbackRunDate &&
    callbackRunId
  ) {
    c.executionCtx.waitUntil((async () => {
      try {
        const { recordSchedulerRunReportArtifact } = await import('../lib/datasetSnapshots')
        await recordSchedulerRunReportArtifact(c.env, {
          task: String(body.task),
          status: String(body.status),
          businessDate: callbackRunDate,
          runId: callbackRunId,
          summary: String(body.summary ?? ''),
          durationMs: Number(body.duration_ms ?? 0),
          error: body.error != null ? String(body.error) : undefined,
        })
      } catch (e) {
        console.warn('[scheduler-callback] R2 scheduler report artifact failed:', e)
      }
    })())
  }

  if (body.task === 'finlab-v4-backfill' && ['success', 'error', 'skipped'].includes(String(body.status))) {
    const continueEveningChain = Boolean(
      body.continue_evening_chain ||
      body.result?.continue_evening_chain ||
      body.metadata?.continue_evening_chain,
    )
    const forceContinuation = Boolean(
      body.force ||
      body.result?.force ||
      body.metadata?.force,
    )
    if (body.status === 'success' && continueEveningChain && callbackRunDate) {
      await logSchedulerResult(c.env.KV, 'evening-chain', {
        status: 'running',
        summary: `FinLab canonical backfill completed for ${callbackRunDate}; queueing market data continuation`,
        duration_ms: 0,
        run_id: callbackRunId,
        run_date: callbackRunDate,
        supersedePrevious: true,
      })
      const { queueFinLabCompletion } = await import('../lib/finlabCompletionOutbox')
      await queueFinLabCompletion(c.env, callbackRunDate, callbackRunId!, forceContinuation)
    } else if (body.status === 'success' && callbackRunDate && callbackRunId) {
      const { queueFinLabCompletion } = await import('../lib/finlabCompletionOutbox')
      await queueFinLabCompletion(c.env, callbackRunDate, callbackRunId, forceContinuation, false)
    } else if (body.status === 'error' && continueEveningChain && callbackRunDate
      && classifyFinLabLateLaneNotReady(`${String(body.summary ?? '')} ${String(body.error ?? '')}`)
      && !finLabLateRetryCutoffPassed(callbackRunDate)) {
      const waiting = `status=waiting awaiting_late_lane fields=${finLabLatePublicationFields().join(',')} `
        + `cutoff=${finLabLateRetryCutoffTw()} TW; FinLab watchdog retries run_id=${callbackRunId ?? 'unknown'}; `
        + String(body.summary ?? body.status)
      await logSchedulerResult(c.env.KV, 'update', {
        status: 'waiting', summary: waiting, duration_ms: 0, run_id: callbackRunId, run_date: callbackRunDate,
      })
      await logSchedulerResult(c.env.KV, 'evening-chain', {
        status: 'waiting', summary: waiting, duration_ms: 0, run_id: callbackRunId, run_date: callbackRunDate,
        supersedePrevious: true,
      })
    } else if (body.status !== 'success' && continueEveningChain) {
      await logSchedulerResult(c.env.KV, 'update', {
        status: 'blocked',
        summary: `status=blocked blocked_by=finlab-v4-backfill executed=false; ${String(body.summary ?? body.status)}`,
        duration_ms: 0,
        error: body.error != null ? String(body.error) : undefined,
        run_id: callbackRunId,
        run_date: callbackRunDate,
      }, c.env as any)
      await logSchedulerResult(c.env.KV, 'evening-chain', {
        status: body.status === 'skipped' ? 'skipped' : 'error',
        summary: `root chain stopped at FinLab canonical callback: ${String(body.summary ?? body.status)}`,
        duration_ms: 0,
        error: body.error != null ? String(body.error) : undefined,
        run_id: callbackRunId,
        run_date: callbackRunDate,
      }, c.env as any)
    }
  }

  if (body.task === 'screener' && ['success', 'error', 'skipped'].includes(String(body.status))) {
    if (callbackRunDate) {
      await c.env.KV.delete(`lock:screener:${callbackRunDate}`).catch(() => {})
    }

    if (body.status === 'success' && callbackRunDate && screenerShouldContinue && screenerCallbackLineageAccepted) {
      const continuationRunId = screenerChainRunId || callbackRunId || `screener-callback-${callbackRunDate}`
      const { enqueuePostScreenerPipelineContinuation } = await import('../lib/postScreenerContinuation')
      await enqueuePostScreenerPipelineContinuation(c.env, {
        triggerTime: callbackRunDate,
        runId: continuationRunId,
        shardCount: Number(body.shard_count ?? screenerCallbackMetadata.shard_count ?? 1),
        source: 'screener-v2-callback',
        summary: `event-driven chain accepted screener-v2 callback for ${callbackRunDate}; screener_run_id=${callbackRunId ?? 'n/a'}; chain_run_id=${continuationRunId}`,
      })
      // The screener matrix is already sealed here. Preserve its decision evidence
      // even if the later ML pipeline fails; this grants no learning/promotion authority.
      if (callbackRunId) {
        try {
          await c.env.UPDATE_QUEUE.send({
            type: 'strategy_decision_prefill',
            cursor: 0,
            cursorKey: '',
            triggerTime: callbackRunDate,
            runId: callbackRunId,
          })
        } catch (cause) {
          const error = cause instanceof Error ? cause.message : String(cause)
          console.error(`strategy decision prefill enqueue failed date=${callbackRunDate} screener_run_id=${callbackRunId}: ${error}`)
          await logSchedulerResult(c.env.KV, 'strategy-decision-prefill', {
            status: 'error',
            summary: `prefill enqueue failed for canonical screener ${callbackRunId}`,
            error,
            duration_ms: 0,
            run_id: callbackRunId,
            run_date: callbackRunDate,
          }).catch(() => {})
        }
      }
      const watchdog = await c.env.KV.get(
        `scheduler:run:screener-v2-watchdog:${callbackRunDate}`,
        'json',
      ) as { status?: string; summary?: string; run_id?: string } | null
      if (
        callbackRunId
        && ['running', 'triggered'].includes(String(watchdog?.status ?? ''))
        && String(watchdog?.summary ?? '').includes(callbackRunId)
      ) {
        await logSchedulerResult(c.env.KV, 'screener-v2-watchdog', {
          status: 'success',
          summary: `Screener watchdog terminal callback accepted screener_run_id=${callbackRunId} chain_run_id=${continuationRunId}`,
          duration_ms: Number(body.duration_ms ?? 0),
          run_id: watchdog?.run_id,
          run_date: callbackRunDate,
          supersedePrevious: true,
        })
      }
    } else if (body.status !== 'success' && callbackRunDate && screenerShouldContinue && screenerCallbackLineageAccepted) {
      await logSchedulerResult(c.env.KV, 'evening-chain', {
        status: body.status === 'skipped' ? 'skipped' : 'error',
        summary: `root chain stopped at screener callback: ${String(body.summary ?? body.status)}`,
        duration_ms: 0,
        error: body.error != null ? String(body.error) : undefined,
        run_id: screenerChainRunId || callbackRunId,
        run_date: callbackRunDate,
      }, c.env as any)
    }
  }

  if (
    body.task === 'allocator-ev-feature-snapshot-backfill'
    && ['success', 'error', 'skipped'].includes(String(body.status))
  ) {
    if (!callbackRunDate || !callbackRunId) {
      return c.json({ error: 'allocator snapshot callback missing run_date or run_id' }, 400)
    }
    if (body.status === 'success') {
      const continuation = await queuePostPipelineStage(c.env, {
        businessDate: callbackRunDate,
        runId: callbackRunId,
        resumeWaiting: true,
        expectedCanonicalRunId: callbackRunId,
      })
      if (continuation.canonicalRunId !== callbackRunId) {
        return c.json({ success: false, ignored: true, reason: 'stale_allocator_snapshot_callback' }, 409)
      }
      await logAcceptedCallbackTask()
      await logSchedulerResult(c.env.KV, 'post-pipeline-chain', {
        status: 'triggered',
        summary: continuation.queued
          ? `snapshot callback resumed canonical stage run_id=${continuation.canonicalRunId}`
          : `snapshot callback observed canonical stage status=${continuation.status} run_id=${continuation.canonicalRunId}`,
        duration_ms: 0,
        run_id: continuation.canonicalRunId,
        run_date: callbackRunDate,
      }, c.env as any)
    } else {
      const callbackError = String(body.error ?? body.summary ?? body.status)
      const transientD1Failure = body.status === 'error' && isTransientD1Reset(callbackError)
      const stage = transientD1Failure
        ? await databaseForDataDomain(c.env, 'ops').prepare(`
            SELECT attempt_count FROM pipeline_stage_runs
             WHERE business_date=? AND stage='post_pipeline_chain' AND canonical_run_id=?
          `).bind(callbackRunDate, callbackRunId).first() as { attempt_count?: number | string | null } | null
        : null
      const nextAttempt = Math.max(1, Number(stage?.attempt_count ?? 1))
      if (transientD1Failure && nextAttempt < 3) {
        const callbackAttemptId = String(body.attempt_id ?? 'unknown-attempt')
        const retryDedupeKey = `allocator:snapshot-transient-retry:${callbackRunDate}:${callbackRunId}:${callbackAttemptId}`
        const alreadyScheduled = Boolean(await c.env.KV.get(retryDedupeKey))
        const marked = await markPipelineStageFenced(databaseForDataDomain(c.env, 'ops'), {
          businessDate: callbackRunDate,
          stage: 'post_pipeline_chain',
          canonicalRunId: callbackRunId,
          status: 'waiting',
          error: callbackError,
        })
        if (!marked) {
          return c.json({ success: false, ignored: true, reason: 'stale_allocator_snapshot_callback' }, 409)
        }
        if (!alreadyScheduled) {
          await (c.env.UPDATE_QUEUE as any).send({
            type: 'allocator_ev_lifecycle_recovery',
            cursor: 0,
            triggerTime: callbackRunDate,
            runId: callbackRunId,
            attempt: nextAttempt,
          }, { delaySeconds: Math.min(300, 60 * (2 ** (nextAttempt - 1))) })
          await c.env.KV.put(retryDedupeKey, new Date().toISOString(), { expirationTtl: 86400 })
        }
        await logAcceptedCallbackTask()
        await logSchedulerResult(c.env.KV, 'evening-chain', {
          status: 'running',
          summary: `allocator snapshot transient D1 failure scheduled=${!alreadyScheduled} attempt=${nextAttempt}/2; awaiting durable recovery`,
          duration_ms: 0,
          error: callbackError,
          run_id: callbackRunId,
          attempt_id: callbackAttemptId,
          run_date: callbackRunDate,
        }, c.env as any)
      } else {
        const marked = await markPipelineStageFenced(databaseForDataDomain(c.env, 'ops'), {
          businessDate: callbackRunDate,
          stage: 'post_pipeline_chain',
          canonicalRunId: callbackRunId,
          status: 'error',
          error: callbackError,
        })
        if (!marked) {
          return c.json({ success: false, ignored: true, reason: 'stale_allocator_snapshot_callback' }, 409)
        }
        await logAcceptedCallbackTask()
        await logSchedulerResult(c.env.KV, 'evening-chain', {
          status: body.status === 'skipped' ? 'skipped' : 'error',
          summary: `root chain stopped at allocator snapshot callback: ${String(body.summary ?? body.status)}`,
          duration_ms: 0,
          error: body.error != null ? String(body.error) : undefined,
          run_id: callbackRunId,
          attempt_id: body.attempt_id != null ? String(body.attempt_id) : undefined,
          run_date: callbackRunDate,
        }, c.env as any)
      }
    }
  }

  if (body.task === 'pipeline' && ['success', 'error', 'skipped'].includes(String(body.status))) {
    try {
      if (callbackRunDate) {
        const lockKey = `lock:ml-predict:${callbackRunDate}`
        const lockOwner = await c.env.KV.get(lockKey).catch(() => null)
        if (lockOwner === callbackRunId || lockOwner === '1') {
          await c.env.KV.delete(lockKey).catch(() => {})
        }
      }
      if (body.status === 'success') {
        if (!callbackRunDate || !callbackRunId) {
          throw new Error('pipeline callback missing run_date or run_id for post-pipeline continuation')
        }
        if (body.serving_publication_checksum !== undefined) {
          // Serving was published before the open. Research and verification wait
          // for the 14:20 post-close dispatch, which queues this same post-pipeline owner.
          const { verifyServingOnlyCallback } = await import('../lib/postcloseResearch')
          const dispatchAt = await verifyServingOnlyCallback(c.env, callbackRunDate, callbackRunId, body.serving_publication_checksum)
          const dispatchNote = dispatchAt ? ` at ${dispatchAt.slice(0, 10)} ${dispatchAt.slice(11, 16)}` : ''
          const servingStillCurrent = await isPipelineStageCanonicalState(databaseForDataDomain(c.env, 'ops'), {
            businessDate: callbackRunDate,
            stage: 'pipeline_execution',
            canonicalRunId: callbackRunId,
            status: 'success',
          })
          if (!servingStillCurrent) {
            return c.json({ success: false, ignored: true, reason: 'stale_pipeline_callback' }, 409)
          }
          const { resumeActive8PremarketTickets } = await import('../lib/active8PremarketWait')
          await resumeActive8PremarketTickets(c.env, callbackRunDate)
          await logAcceptedCallbackTask()
          // The root stays running so the board keeps this chain date; wait_until tells the status
          // reader it is parked on the dispatch, so its stall SLA starts there instead of now.
          await logSchedulerResult(c.env.KV, 'evening-chain', {
            status: 'running',
            summary: `pipeline serving published; research waits for the after-close dispatch${dispatchNote} run_id=${callbackRunId}`,
            duration_ms: 0,
            run_id: callbackRunId,
            run_date: callbackRunDate,
            wait_until: dispatchAt,
            strict: true,
          }, c.env as any)
          await logSchedulerResult(c.env.KV, 'post-pipeline-chain', {
            status: 'waiting',
            summary: `Serving published; research and verification wait for the after-close dispatch${dispatchNote} run_id=${callbackRunId}`,
            duration_ms: 0,
            run_id: callbackRunId,
            run_date: callbackRunDate,
            // The chain stage state keeps it as the stage's wait_until (opsChainStageState chainStageWaitSummary).
            wait_until: dispatchAt,
          }, c.env as any)
          return c.json({ ok: true, task: body.task, status: body.status, serving_published: true, research_status: 'queued_postclose' })
        }
        const continuation = await queuePostPipelineStage(c.env, {
          businessDate: callbackRunDate,
          runId: callbackRunId,
          authority: {
            stage: 'pipeline_execution',
            canonicalRunId: callbackRunId,
            status: 'success',
          },
        })
        if (continuation.canonicalRunId !== callbackRunId) {
          const ownershipConflict = [
            'post_pipeline_stage_owner_conflict',
            `incoming_run_id=${callbackRunId}`,
            `active_run_id=${continuation.canonicalRunId}`,
            `active_status=${continuation.status}`,
            'root_owner_unchanged=true',
          ].join(':')
          return c.json({
            ok: false,
            retryable: true,
            waiting: true,
            error: 'post_pipeline_stage_owner_conflict',
            incoming_run_id: callbackRunId,
            active_run_id: continuation.canonicalRunId,
            active_status: continuation.status,
            root_owner_unchanged: true,
            detail: ownershipConflict,
          }, 409)
        }
        const executionStillCurrent = await isPipelineStageCanonicalState(databaseForDataDomain(c.env, 'ops'), {
          businessDate: callbackRunDate,
          stage: 'pipeline_execution',
          canonicalRunId: callbackRunId,
          status: 'success',
        })
        if (!executionStillCurrent) {
          return c.json({ success: false, ignored: true, reason: 'stale_pipeline_callback' }, 409)
        }
        const { resumeActive8PremarketTickets } = await import('../lib/active8PremarketWait')
        await resumeActive8PremarketTickets(c.env, callbackRunDate)
        await logAcceptedCallbackTask()
        await logSchedulerResult(c.env.KV, 'evening-chain', {
          status: 'running',
          summary: `pipeline terminal success accepted; post-pipeline owner confirmed run_id=${callbackRunId}`,
          duration_ms: 0,
          run_id: callbackRunId,
          run_date: callbackRunDate,
          strict: true,
        }, c.env as any)
        await logSchedulerResult(c.env.KV, 'post-pipeline-chain', {
          status: 'triggered',
          summary: continuation.queued
            ? `post-pipeline canonical stage durably queued run_id=${continuation.canonicalRunId}`
            : `post-pipeline canonical stage already status=${continuation.status} run_id=${continuation.canonicalRunId}`,
          duration_ms: 0,
          run_id: continuation.canonicalRunId,
          run_date: callbackRunDate,
        }, c.env as any)
      } else {
        const executionStillCurrent = callbackRunDate && callbackRunId
          ? await isPipelineStageCanonicalState(databaseForDataDomain(c.env, 'ops'), {
              businessDate: callbackRunDate,
              stage: 'pipeline_execution',
              canonicalRunId: callbackRunId,
              status: 'error',
            })
          : false
        if (!executionStillCurrent) {
          return c.json({ success: false, ignored: true, reason: 'stale_pipeline_callback' }, 409)
        }
        await logAcceptedCallbackTask()
        await logSchedulerResult(c.env.KV, 'evening-chain', {
          status: body.status === 'skipped' ? 'skipped' : 'error',
          summary: `root chain stopped at pipeline callback: ${String(body.summary ?? body.status)}`,
          duration_ms: 0,
          error: body.error != null ? String(body.error) : undefined,
          run_id: callbackRunId,
          run_date: callbackRunDate,
        }, c.env as any)
        // The pipeline may fail before post-verify/Active-8 ever exists. The
        // same root closure owner must terminalize its durable ticket now.
        const { closeEveningChainRootIfComplete } = await import('../lib/eveningChainRootClosure')
        await closeEveningChainRootIfComplete(databaseForDataDomain(c.env, 'ops'), {
          businessDate: callbackRunDate!, canonicalRunId: callbackRunId,
        })
      }
    } catch (e: any) {
      const callbackError = e?.message ?? 'post-pipeline callback chain failed'
      const executionStillCurrent = callbackRunDate && callbackRunId
        ? await isPipelineStageCanonicalState(databaseForDataDomain(c.env, 'ops'), {
            businessDate: callbackRunDate,
            stage: 'pipeline_execution',
            canonicalRunId: callbackRunId,
          })
        : false
      if (!executionStillCurrent) {
        return c.json({ success: false, ignored: true, reason: 'stale_pipeline_callback' }, 409)
      }
      await logSchedulerResult(c.env.KV, 'post-pipeline-chain', {
        status: 'error',
        summary: callbackError,
        duration_ms: 0,
        error: String(e),
        run_id: callbackRunId,
        run_date: callbackRunDate,
      }, c.env as any)
      return c.json({
        ok: false,
        retryable: true,
        error: 'post_pipeline_callback_chain_failed',
        detail: callbackError,
      }, 503)
    }
  }

  if (body.task === 's12-structure-batch') {
    if (!callbackRunDate || !callbackRunId) {
      return c.json({ error: 'S12 structure callback missing run_date or run_id' }, 400)
    }
    const callbackSource = String(body.metadata?.source ?? 'unknown')
    const researchOnly = ['historical_shadow', 'manual_repair'].includes(callbackSource)
    const callbackSucceeded = String(body.status) === 'success'
    const retiredServingSource = ['evening_chain', 'intraday_watch', 'intraday_session', 'unknown'].includes(callbackSource)
    await logSchedulerResult(c.env.KV, 's12-research-structure', {
      status: retiredServingSource ? 'skipped' : callbackSucceeded ? 'success' : 'error',
      summary: retiredServingSource
        ? `retired S12 serving callback drained without pipeline continuation source=${callbackSource} date=${callbackRunDate} run_id=${callbackRunId}`
        : callbackSucceeded
          ? `research-only S12 structure callback complete source=${callbackSource} date=${callbackRunDate} run_id=${callbackRunId}`
          : `research-only S12 structure callback failed source=${callbackSource}: ${String(body.summary ?? body.error ?? body.status)}`,
      duration_ms: Number(body.duration_ms ?? 0),
      error: !callbackSucceeded && researchOnly && body.error != null ? String(body.error) : undefined,
      run_id: callbackRunId,
      run_date: callbackRunDate,
    }, c.env as any)
  }

  const verifyCanContinue = body.task === 'verify-v2'
    && ['success', 'skipped'].includes(String(body.status))
    && c.env.ML_CONTROLLER_URL
  if (verifyCanContinue) {
    if (!callbackRunDate || !callbackRunId || !verifyCallbackCanonicalRunId) {
      return c.json({ error: 'verify callback missing canonical identity for post-verify continuation' }, 400)
    }
    const marked = await markPipelineStageFenced(databaseForDataDomain(c.env, 'ops'), {
      businessDate: callbackRunDate,
      stage: 'verify_v2',
      canonicalRunId: verifyCallbackCanonicalRunId,
      cursorKey: callbackRunId,
      status: 'success',
    })
    if (!marked) {
      return c.json({ success: false, ignored: true, reason: 'stale_verify_callback' }, 409)
    }
    const continuation = await queuePostVerifyStage(c.env, {
      businessDate: callbackRunDate,
      runId: verifyCallbackCanonicalRunId,
      authority: {
        stage: 'verify_v2',
        canonicalRunId: verifyCallbackCanonicalRunId,
        status: 'success',
        cursorKey: callbackRunId,
      },
    })
    if (continuation.canonicalRunId !== verifyCallbackCanonicalRunId) {
      return c.json({ success: false, ignored: true, reason: 'post_verify_stage_owner_conflict' }, 409)
    }
    await logAcceptedCallbackTask()
    await logSchedulerResult(c.env.KV, 'post-verify-chain', {
      status: 'triggered',
      summary: continuation.queued
        ? `post-verify continuation durably queued run_id=${continuation.canonicalRunId}`
        : `post-verify continuation already ${continuation.status} run_id=${continuation.canonicalRunId}`,
      duration_ms: 0,
      run_id: verifyCallbackCanonicalRunId,
      run_date: callbackRunDate,
    }, c.env as any)
  }

  if (body.task === 'verify-v2' && String(body.status) === 'error') {
    if (!callbackRunDate || !callbackRunId || !verifyCallbackCanonicalRunId) {
      return c.json({ error: 'verify callback missing canonical identity' }, 400)
    }
    const error = body.error != null ? String(body.error) : String(body.summary ?? 'verify-v2 callback failed')
    const marked = await markPipelineStageFenced(databaseForDataDomain(c.env, 'ops'), {
      businessDate: callbackRunDate,
      stage: 'verify_v2',
      canonicalRunId: verifyCallbackCanonicalRunId,
      cursorKey: callbackRunId,
      status: 'error',
      error,
    })
    if (!marked) {
      return c.json({ success: false, ignored: true, reason: 'stale_verify_callback' }, 409)
    }
    await logAcceptedCallbackTask()
    await logSchedulerResult(c.env.KV, 'post-verify-chain', {
      status: 'error',
      summary: `post-verify chain blocked by verify-v2 error: ${String(body.summary ?? '')}`,
      duration_ms: 0,
      error: body.error != null ? String(body.error) : undefined,
      run_id: verifyCallbackCanonicalRunId,
      run_date: callbackRunDate,
    }, c.env as any)
    await logSchedulerResult(c.env.KV, 'evening-chain', {
      status: 'error',
      summary: `root chain stopped at verify-v2 callback: ${String(body.summary ?? '')}`,
      duration_ms: 0,
      error: body.error != null ? String(body.error) : undefined,
      run_id: verifyCallbackCanonicalRunId,
      run_date: callbackRunDate,
    }, c.env as any)
  }

  if (body.task === 'weekly-audit' && body.status === 'success'
    && body.metadata?.source === 'weekly_operations'
    && body.metadata?.audit_report && resolveReportDeliveryChannel(c.env) !== 'not_sent:no_channel_configured') {
    // Preserve the existing best-effort report notification after background completion.
    const key = `weekly-audit:notification:${callbackRunDate}:${callbackRunId}`
    if (!await c.env.KV.get(key)) {
      const { sendOperatorAlert } = await import('../lib/operatorAlert')
      await sendOperatorAlert(c.env,
        `Weekly AI Audit Report (${body.metadata.audit_report_date})\n\n${body.metadata.audit_report}`.slice(0, 2000))
      await c.env.KV.put(key, 'attempted', { expirationTtl: 60 * 60 * 24 * 35 })
    }
  }

  console.log(
    `[scheduler-callback] ${body.task} ${body.status} ` +
    `run_id=${body.run_id ?? '-'} duration=${body.duration_ms}ms`,
  )

  return c.json({ ok: true, task: body.task, status: body.status,
    ...(active8TicketSettlement ? { ticket_settlement: active8TicketSettlement } : {}) })
}

adminControlRoutes.post('/api/admin/scheduler-callback', handleSchedulerCallback)
adminControlRoutes.post('/api/admin/cron-callback', handleSchedulerCallback)
