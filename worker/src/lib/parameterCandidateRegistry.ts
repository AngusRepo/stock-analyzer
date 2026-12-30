export type ParameterCandidateStatus =
  | 'NO_CANDIDATE'
  | 'SHADOW_COLLECTING'
  | 'VALIDATION_BLOCKED'
  | 'EVIDENCE_INSUFFICIENT'
  | 'NOT_PROMOTION_READY'
  | 'INFRA_BLOCKED'
  | 'PROMOTION_READY'
  | 'APPROVAL_REQUIRED'
  | 'PROD_ACTIVE'

export const PARAMETER_CANDIDATE_SCHEMA_VERSION = 'parameter-candidate-registry-v1'
export const PRODUCTION_OVERRIDE_HEADER = 'X-Confirm-Production-Override'

type JsonRecord = Record<string, unknown>

export interface ParameterCandidateRecordInput {
  source: string
  candidateId?: string
  sandboxId?: string
  configHash?: string
  cadence?: string
  runId?: string
  status?: ParameterCandidateStatus
  metadata?: JsonRecord | null
}

export interface ParameterCandidateEvidenceInput {
  candidateId: string
  evidenceType?: string
  decision?: string
  evidence?: JsonRecord | null
  promotionPacketId?: string | null
}

export interface CandidateEvidenceValidationInput {
  candidateId?: string
  evidencePacket?: JsonRecord | null
  promotionPacketId?: string | null
}

export interface ProductionOverrideInput {
  route: string
  reason: string
  actor?: string | null
  candidateId?: string | null
  promotionPacketId?: string | null
  detail?: JsonRecord | null
}

function safeJson(value: unknown): string {
  return JSON.stringify(value ?? null)
}

function parseJson(raw: unknown): JsonRecord {
  if (!raw) return {}
  if (typeof raw === 'object' && !Array.isArray(raw)) return raw as JsonRecord
  try {
    const parsed = JSON.parse(String(raw))
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed as JsonRecord : {}
  } catch {
    return {}
  }
}

function sanitizeIdPart(value: string): string {
  return value.trim().replace(/[^A-Za-z0-9:._-]+/g, '_').slice(0, 180)
}

export function normalizeParameterCandidateSource(source: unknown): string {
  const text = String(source ?? '').trim().toLowerCase()
  return sanitizeIdPart(text || 'unknown')
}

export function candidateIdFromSandbox(source: string, sandboxId: string): string {
  const suffix = sandboxId.replace(/^trading:config:sandbox:/, '')
  return `parameter:${normalizeParameterCandidateSource(source)}:${sanitizeIdPart(suffix)}`
}

export function evidenceDecision(evidence: JsonRecord | null | undefined): string {
  const root = recordValue(evidence)
  const declared = [root, recordValue(root.gate), recordValue(root.validation_packet),
    recordValue(recordValue(root.gate).validation_packet)]
  // A top-level PASS must never override a failed evaluator or validation
  // packet. Check every declared result, not just the first truthy alias.
  if (declared.some((item) =>
    (item.decision != null && String(item.decision).toUpperCase() !== 'PASS') ||
    item.passed === false || (Array.isArray(item.failed_gates) && item.failed_gates.length > 0))) return 'FAIL'
  const gate = evidence?.gate && typeof evidence.gate === 'object' ? evidence.gate as JsonRecord : {}
  const packet = evidence?.validation_packet && typeof evidence.validation_packet === 'object'
    ? evidence.validation_packet as JsonRecord
    : gate.validation_packet && typeof gate.validation_packet === 'object'
      ? gate.validation_packet as JsonRecord
      : {}
  const gateDecision = String(gate.decision ?? evidence?.decision ?? '').toUpperCase()
  const packetDecision = String(packet.decision ?? '').toUpperCase()
  if (gateDecision === 'PASS' && packetDecision === 'PASS') return 'PASS'
  return 'FAIL'
}

export async function ensureParameterCandidateTables(db: D1Database): Promise<void> {
  await db.batch([
    db.prepare(
      `CREATE TABLE IF NOT EXISTS parameter_candidate_registry (
        candidate_id TEXT PRIMARY KEY,
        source TEXT NOT NULL,
        config_hash TEXT,
        sandbox_id TEXT,
        cadence TEXT,
        run_id TEXT,
        status TEXT NOT NULL,
        metadata_json TEXT,
        latest_evidence_json TEXT,
        promotion_packet_id TEXT,
        created_at TEXT NOT NULL DEFAULT (datetime('now')),
        updated_at TEXT NOT NULL DEFAULT (datetime('now'))
      )`,
    ),
    db.prepare(
      `CREATE TABLE IF NOT EXISTS parameter_candidate_evidence (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        candidate_id TEXT NOT NULL,
        evidence_type TEXT NOT NULL,
        decision TEXT NOT NULL,
        evidence_json TEXT,
        promotion_packet_id TEXT,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
      )`,
    ),
    db.prepare(
      `CREATE TABLE IF NOT EXISTS parameter_candidate_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        candidate_id TEXT,
        event_type TEXT NOT NULL,
        detail_json TEXT,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
      )`,
    ),
  ])
}

export async function recordParameterCandidateEvent(
  db: D1Database,
  candidateId: string | null,
  eventType: string,
  detail: JsonRecord | null = null,
): Promise<void> {
  await ensureParameterCandidateTables(db)
  await db.prepare(
    `INSERT INTO parameter_candidate_events (candidate_id, event_type, detail_json)
     VALUES (?, ?, ?)`,
  ).bind(candidateId, eventType, safeJson(detail)).run()
}

export async function recordParameterCandidateFromSandbox(
  db: D1Database,
  input: ParameterCandidateRecordInput,
): Promise<{ candidate_id: string; status: ParameterCandidateStatus }> {
  await ensureParameterCandidateTables(db)
  const source = normalizeParameterCandidateSource(input.source)
  const candidateId = input.candidateId
    ? sanitizeIdPart(input.candidateId)
    : input.sandboxId
      ? candidateIdFromSandbox(source, input.sandboxId)
      : `parameter:${source}:${Date.now()}`
  const status = input.status ?? 'SHADOW_COLLECTING'
  const metadata = {
    schema_version: PARAMETER_CANDIDATE_SCHEMA_VERSION,
    ...(input.metadata ?? {}),
  }

  await db.prepare(
    `INSERT INTO parameter_candidate_registry
       (candidate_id, source, config_hash, sandbox_id, cadence, run_id, status, metadata_json, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
     ON CONFLICT(candidate_id) DO UPDATE SET
       source = excluded.source,
       config_hash = COALESCE(excluded.config_hash, parameter_candidate_registry.config_hash),
       sandbox_id = COALESCE(excluded.sandbox_id, parameter_candidate_registry.sandbox_id),
       cadence = COALESCE(excluded.cadence, parameter_candidate_registry.cadence),
       run_id = COALESCE(excluded.run_id, parameter_candidate_registry.run_id),
       status = CASE
         WHEN parameter_candidate_registry.sandbox_id = excluded.sandbox_id
          AND parameter_candidate_registry.config_hash = excluded.config_hash
         THEN parameter_candidate_registry.status ELSE excluded.status END,
       metadata_json = excluded.metadata_json,
       updated_at = datetime('now')`,
  ).bind(
    candidateId,
    source,
    input.configHash ?? null,
    input.sandboxId ?? null,
    input.cadence ?? null,
    input.runId ?? null,
    status,
    safeJson(metadata),
  ).run()

  await recordParameterCandidateEvent(db, candidateId, 'candidate_registered', {
    source,
    sandbox_id: input.sandboxId ?? null,
    cadence: input.cadence ?? null,
    run_id: input.runId ?? null,
    status,
  })
  const stored = await db.prepare(
    'SELECT status FROM parameter_candidate_registry WHERE candidate_id = ?',
  ).bind(candidateId).first<{ status: ParameterCandidateStatus }>()
  return { candidate_id: candidateId, status: stored?.status ?? status }
}

export async function recordGaParameterCandidate(
  db: D1Database,
  input: {
    promotionKey?: string
    runId?: string
    cadence?: string
    promotion?: JsonRecord | null
    metadata?: JsonRecord | null
  },
): Promise<{ candidate_id: string; status: ParameterCandidateStatus }> {
  const level = String(input.promotion?.level ?? input.promotion?.approved_level ?? '').trim()
  const promotionStatus = String(input.promotion?.status ?? '').trim().toLowerCase()
  const status: ParameterCandidateStatus = promotionStatus === 'approved' && (level === 'L3' || level === 'L4')
    ? 'PROD_ACTIVE'
    : input.promotion?.approvalRequiredForNextLevel
      ? 'APPROVAL_REQUIRED'
      : 'SHADOW_COLLECTING'
  return recordParameterCandidateFromSandbox(db, {
    source: 'ga_optimizer',
    candidateId: `parameter:ga_optimizer:${sanitizeIdPart(input.promotionKey ?? input.runId ?? String(Date.now()))}`,
    runId: input.runId,
    cadence: input.cadence,
    status,
    metadata: {
      ...(input.metadata ?? {}),
      promotion: input.promotion ?? null,
      level: level || null,
      mutates_trading_config: false,
    },
  })
}

function recordValue(value: unknown): JsonRecord {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? value as JsonRecord
    : {}
}

function boolValue(value: unknown): boolean {
  return value === true || String(value ?? '').toUpperCase() === 'PASS'
}

function stringArray(value: unknown): string[] {
  return Array.isArray(value)
    ? value.map((item) => String(item ?? '').trim()).filter(Boolean)
    : []
}

function numberValue(value: unknown): number | null {
  const number = Number(value)
  return Number.isFinite(number) ? number : null
}

function passLike(value: unknown): boolean {
  if (value === true) return true
  const text = String(value ?? '').trim().toUpperCase()
  return text === 'PASS' || text === 'OK' || text === 'READY' || text === 'TRUE'
}

function nestedEvidence(root: JsonRecord, snakeKey: string, camelKey: string): JsonRecord {
  return recordValue(root[snakeKey] ?? root[camelKey])
}

export const ML_THRESHOLD_POLICY_REQUIRED_EVIDENCE = [
  'walk_forward_oos',
  'cpcv_pbo',
  'regime_segments',
  'twse_otc_segments',
  'turnover_capacity',
  'collapse_guard',
] as const

export function buildMlThresholdPolicyCandidateEvidence(input: {
  candidate: JsonRecord
  validation?: JsonRecord | null
  source?: string
  candidateId?: string | null
}): JsonRecord {
  const candidate = recordValue(input.candidate)
  const validation = recordValue(input.validation)
  const evidenceRoot = recordValue(
    validation.validation_evidence ??
    validation.evidence ??
    candidate.validation_evidence ??
    candidate.validationEvidence,
  )
  const thresholds = recordValue(candidate.thresholds ?? candidate.scoring)
  const trainedUntil = String(candidate.trained_until ?? candidate.trainedUntil ?? '').slice(0, 10)
  const effectiveFrom = String(candidate.effective_from ?? candidate.effectiveFrom ?? '').slice(0, 10)
  const blockers: string[] = []
  const checks: Record<string, boolean> = {}

  if (candidate.mutates_trading_config === true || validation.mutates_trading_config === true) {
    blockers.push('threshold_policy_candidate_must_not_mutate_trading_config')
  }
  for (const key of ['strongBuyThreshold', 'buyThreshold', 'sellThreshold', 'strongSellThreshold']) {
    if (numberValue(thresholds[key]) == null) blockers.push(`threshold_missing:${key}`)
  }
  if (!trainedUntil || !effectiveFrom) {
    blockers.push('threshold_policy_missing_trained_until_or_effective_from')
  } else if (effectiveFrom <= trainedUntil) {
    blockers.push('threshold_policy_lookahead_guard_failed')
  }

  for (const key of ML_THRESHOLD_POLICY_REQUIRED_EVIDENCE) {
    const camel = key.replace(/_([a-z])/g, (_match, letter: string) => letter.toUpperCase())
    const item = nestedEvidence(evidenceRoot, key, camel)
    const ok = passLike(item.status ?? item.decision ?? item.pass ?? evidenceRoot[key] ?? evidenceRoot[camel])
    checks[key] = ok
    if (!ok) blockers.push(`validation_evidence_missing_or_failed:${key}`)
  }

  const cpcvPbo = nestedEvidence(evidenceRoot, 'cpcv_pbo', 'cpcvPbo')
  const pbo = numberValue(cpcvPbo.pbo ?? evidenceRoot.pbo)
  if (pbo != null && pbo >= 0.5) blockers.push('pbo_too_high')

  const collapse = nestedEvidence(evidenceRoot, 'collapse_guard', 'collapseGuard')
  if (collapse.all_hold === true || collapse.allHold === true) blockers.push('all_hold_collapse')
  if (collapse.all_buy === true || collapse.allBuy === true) blockers.push('all_buy_collapse')

  const decision = blockers.length === 0 ? 'PASS' : 'FAIL'
  return {
    schema_version: 'ml-threshold-policy-candidate-validation-v1',
    source: input.source ?? 'ml_threshold_policy',
    validator: 'threshold_policy_candidate_gate',
    candidate_id: input.candidateId ?? candidate.policy_id ?? candidate.policyId ?? null,
    decision,
    validation_status: decision === 'PASS' ? 'PROMOTION_READY' : 'EVIDENCE_INSUFFICIENT',
    mutation_policy: {
      mutates_trading_config: false,
      runtime_owner: 'ml_threshold_policy_resolver',
      production_effect: false,
    },
    required_evidence: [...ML_THRESHOLD_POLICY_REQUIRED_EVIDENCE],
    checks,
    blockers,
    validation_packet: {
      schema_version: 'ml-threshold-policy-promotion-packet-v1',
      decision,
      trained_until: trainedUntil || null,
      effective_from: effectiveFrom || null,
      thresholds,
      pbo,
      collapse_guard: collapse,
      blockers,
    },
    gate: {
      decision,
      validation_packet: { decision },
      checks,
    },
  }
}

export function buildGaOptimizerPolicyValidationEvidence(input: {
  learningState: JsonRecord
  promotion: JsonRecord
  latestKey: string
  historyKey?: string | null
  promotionKey?: string | null
  kvReadbackOk?: boolean
  candidateId?: string | null
}): JsonRecord {
  const learningState = recordValue(input.learningState)
  const promotion = recordValue(input.promotion)
  const best = recordValue(learningState.best)
  const gate = recordValue(best.gate ?? learningState.gate)
  const metrics = recordValue(best.metrics ?? learningState.metrics)
  const candidateValidation = recordValue(learningState.validation)
  const candidateEvidence = recordValue(best.evidence)
  const bestCandidate = recordValue(best.candidate)
  const bestCandidateParams = recordValue(bestCandidate.params)
  const learnedAlphaFramework = recordValue(
    learningState.best_alphaFramework ??
    learningState.bestAlphaFramework ??
    bestCandidateParams.alphaFramework,
  )
  const thresholdPolicyCandidate = recordValue(
    learningState.best_threshold_policy ??
    learningState.bestThresholdPolicy ??
    learningState.ml_threshold_policy ??
    best.threshold_policy ??
    best.thresholdPolicy ??
    bestCandidateParams.mlThresholdPolicy ??
    bestCandidateParams.ml_threshold_policy,
  )
  const thresholdPolicyValidation = Object.keys(thresholdPolicyCandidate).length > 0
    ? buildMlThresholdPolicyCandidateEvidence({
      candidate: thresholdPolicyCandidate,
      validation: recordValue(thresholdPolicyCandidate.validation_evidence ?? thresholdPolicyCandidate.validationEvidence),
      source: 'ga_optimizer',
      candidateId: input.candidateId ?? null,
    })
    : null
  const missingEvidence = stringArray(promotion.missingEvidence)
  const level = String(promotion.level ?? '').trim() || 'L0'
  const nextLevel = String(promotion.nextLevel ?? '').trim() || null
  const pendingApprovalLevel = String(promotion.pendingApprovalLevel ?? '').trim() || null
  const targetLevel = pendingApprovalLevel ?? nextLevel ?? level
  const checks = {
    policy_candidate: Object.keys(learnedAlphaFramework).length > 0,
    primary_gate: gate.passed !== false &&
      (gate.decision == null || String(gate.decision).toUpperCase() === 'PASS') &&
      (boolValue(gate.passed) || boolValue(gate.decision)),
    candidate_specific_validation: candidateValidation.status === 'completed',
    pit_look_ahead_check: metrics.look_ahead_check === 'PASS',
    stable_history: !missingEvidence.includes('stable_history'),
    pbo_mc_cost_governance: !missingEvidence.includes('pbo_mc_cost_governance'),
    kv_readback: input.kvReadbackOk === true,
    sandbox_config_required: false,
    mutates_trading_config: false,
  }
  const pass = checks.policy_candidate &&
    checks.primary_gate &&
    checks.candidate_specific_validation &&
    checks.pit_look_ahead_check &&
    checks.stable_history &&
    checks.pbo_mc_cost_governance &&
    checks.kv_readback &&
    missingEvidence.length === 0 &&
    (!thresholdPolicyValidation || thresholdPolicyValidation.decision === 'PASS') &&
    ['L3', 'L4'].includes(String(targetLevel))

  return {
    schema_version: 'ga-optimizer-policy-validation-v1',
    source: 'ga_optimizer',
    validator: 'ga_specific_policy_packet',
    candidate_id: input.candidateId ?? null,
    decision: pass ? 'PASS' : 'FAIL',
    validation_status: pass ? 'PROMOTION_READY' : 'EVIDENCE_INSUFFICIENT',
    validation_packet: {
      schema_version: 'ga-optimizer-promotion-packet-v1',
      decision: pass ? 'PASS' : 'FAIL',
      source: 'ga_optimizer',
      target_level: targetLevel,
      current_level: level,
      latest_key: input.latestKey,
      history_key: input.historyKey ?? null,
      promotion_key: input.promotionKey ?? null,
      sandbox_config_required: false,
      mutates_trading_config: false,
      manual_approval_required: false,
      promotion_mode: 'automatic_candidate_specific_evidence',
      learned_alpha_framework_sections: Object.keys(learnedAlphaFramework).sort(),
      metrics: {
        score: best.score ?? null,
        sharpe: metrics.sharpe ?? null,
        pbo: metrics.pbo ?? null,
        mdd_95th: metrics.mdd_95th ?? null,
        trade_count: metrics.trade_count ?? null,
      },
      candidate_validation: candidateValidation,
      candidate_specific_evidence: candidateEvidence,
      checks,
      missing_evidence: missingEvidence,
      threshold_policy_candidate: thresholdPolicyValidation,
      blocked_reason: pass ? null : 'ga_policy_packet_evidence_incomplete',
    },
    gate: {
      decision: pass ? 'PASS' : 'FAIL',
      validation_packet: { decision: pass ? 'PASS' : 'FAIL' },
      checks,
    },
  }
}

export async function recordParameterCandidateEvidence(
  db: D1Database,
  input: ParameterCandidateEvidenceInput,
): Promise<{ candidate_id: string; status: ParameterCandidateStatus; promotion_packet_id: string | null }> {
  if (!input.candidateId?.trim() || input.evidence?.candidate_id !== input.candidateId) {
    throw new Error('candidate_evidence_identity_mismatch')
  }
  await ensureParameterCandidateTables(db)
  const previous = await latestCandidateRow(db, input.candidateId)
  if (!previous) throw new Error('candidate_not_registered')
  const decision = evidenceDecision(input.evidence) === 'PASS' &&
    (input.decision == null || String(input.decision).toUpperCase() === 'PASS') ? 'PASS' : 'FAIL'
  if (input.promotionPacketId && input.evidence?.promotion_packet_id &&
      input.promotionPacketId !== input.evidence.promotion_packet_id) throw new Error('promotion_packet_mismatch')
  let promotionPacketId = decision === 'PASS'
    ? input.promotionPacketId ?? previous.promotion_packet_id ?? `promotion_packet:${sanitizeIdPart(input.candidateId)}:${crypto.randomUUID()}`
    : null
  const requestedStatus = String(input.evidence?.validation_status ?? '').toUpperCase()
  const nonPromotionStatus = requestedStatus === 'EVIDENCE_INSUFFICIENT' ||
    requestedStatus === 'NOT_PROMOTION_READY' ||
    requestedStatus === 'INFRA_BLOCKED'
    ? requestedStatus as ParameterCandidateStatus
    : 'NOT_PROMOTION_READY'
  const status: ParameterCandidateStatus = decision === 'PASS' ? 'PROMOTION_READY' : nonPromotionStatus
  const evidence = {
    schema_version: PARAMETER_CANDIDATE_SCHEMA_VERSION,
    ...(input.evidence ?? {}),
    candidate_id: input.candidateId,
    decision,
    promotion_packet_id: promotionPacketId,
  }

  let serialized = safeJson(evidence)
  if (previous.status === status && previous.latest_evidence_json === serialized &&
      previous.promotion_packet_id === promotionPacketId) {
    return { candidate_id: input.candidateId, status, promotion_packet_id: promotionPacketId }
  }
  if (decision === 'PASS' && !input.promotionPacketId && previous.promotion_packet_id) {
    promotionPacketId = `promotion_packet:${sanitizeIdPart(input.candidateId)}:${crypto.randomUUID()}`
    evidence.promotion_packet_id = promotionPacketId
    serialized = safeJson(evidence)
  }
  const results = await db.batch([db.prepare(
    `INSERT INTO parameter_candidate_evidence
       (candidate_id, evidence_type, decision, evidence_json, promotion_packet_id)
     VALUES ((SELECT candidate_id FROM parameter_candidate_registry
       WHERE candidate_id=? AND status=? AND latest_evidence_json IS ? AND promotion_packet_id IS ?), ?, ?, ?, ?)`,
  ).bind(
    input.candidateId,
    previous.status,
    previous.latest_evidence_json,
    previous.promotion_packet_id,
    input.evidenceType ?? 'candidate_specific_validation',
    decision,
    serialized,
    promotionPacketId,
  ),

  db.prepare(
    `UPDATE parameter_candidate_registry
     SET status = ?, latest_evidence_json = ?, promotion_packet_id = ?, updated_at = datetime('now')
     WHERE candidate_id = ?`,
  ).bind(status, serialized, promotionPacketId, input.candidateId),
  db.prepare(`INSERT INTO parameter_candidate_events (candidate_id,event_type,detail_json) VALUES (?,?,?)`)
    .bind(input.candidateId, 'candidate_evidence_recorded', safeJson({
    decision,
    status,
    promotion_packet_id: promotionPacketId,
    evidence_type: input.evidenceType ?? 'candidate_specific_validation',
  }))])
  if (results.length !== 3 || results.some((result) => !result.success || Number(result.meta?.changes) !== 1)) {
    throw new Error('candidate_evidence_write_incomplete')
  }
  const verified = await latestCandidateRow(db, input.candidateId)
  if (verified?.status !== status || verified.latest_evidence_json !== serialized ||
      verified.promotion_packet_id !== promotionPacketId) throw new Error('candidate_evidence_readback_mismatch')
  return { candidate_id: input.candidateId, status, promotion_packet_id: promotionPacketId }
}

async function latestCandidateRow(
  db: D1Database,
  candidateId: string,
): Promise<{
  candidate_id: string
  status: string
  latest_evidence_json: string | null
  promotion_packet_id: string | null
} | null> {
  await ensureParameterCandidateTables(db)
  return await db.prepare(
    `SELECT candidate_id, status, latest_evidence_json, promotion_packet_id
     FROM parameter_candidate_registry
     WHERE candidate_id = ?`,
  ).bind(candidateId).first<any>()
}

async function candidateRowByPromotionPacket(
  db: D1Database,
  promotionPacketId: string,
): Promise<{
  candidate_id: string
  status: string
  latest_evidence_json: string | null
  promotion_packet_id: string | null
} | null> {
  await ensureParameterCandidateTables(db)
  return await db.prepare(
    `SELECT candidate_id, status, latest_evidence_json, promotion_packet_id
     FROM parameter_candidate_registry
     WHERE promotion_packet_id = ?`,
  ).bind(promotionPacketId).first<any>()
}

export async function validateParameterCandidateEvidencePacket(
  db: D1Database,
  input: CandidateEvidenceValidationInput,
): Promise<{ ok: boolean; error?: string; candidate_id?: string; promotion_packet_id?: string | null }> {
  const packet = input.evidencePacket ?? null
  const candidateId = String(input.candidateId ?? packet?.candidate_id ?? '').trim()
  if (!candidateId) return { ok: false, error: 'candidate_id_required' }

  if (packet) {
    const packetCandidateId = String(packet.candidate_id ?? '').trim()
    if (!packetCandidateId || typeof packet.candidate_id !== 'string') {
      return { ok: false, error: 'evidence_candidate_id_required', candidate_id: candidateId }
    }
    if (packetCandidateId !== candidateId) {
      return { ok: false, error: 'candidate_id_evidence_mismatch', candidate_id: candidateId }
    }
    if (input.promotionPacketId && packet.promotion_packet_id && input.promotionPacketId !== packet.promotion_packet_id) {
      return { ok: false, error: 'promotion_packet_mismatch', candidate_id: candidateId }
    }
    if (evidenceDecision(packet) !== 'PASS') {
      return { ok: false, error: 'evidence_packet_not_pass', candidate_id: candidateId }
    }
    // Submitted PASS is diagnostic; authority must come from the persisted row.
  }

  const row = await latestCandidateRow(db, candidateId)
  if (!row) return { ok: false, error: 'candidate_not_registered', candidate_id: candidateId }
  if (String(row.status) !== 'PROMOTION_READY') {
    return { ok: false, error: 'candidate_not_promotion_ready', candidate_id: candidateId }
  }
  if (input.promotionPacketId && row.promotion_packet_id !== input.promotionPacketId) {
    return { ok: false, error: 'promotion_packet_mismatch', candidate_id: candidateId }
  }
  const evidence = parseJson(row.latest_evidence_json)
  if (evidence?.candidate_id !== candidateId) {
    return { ok: false, error: 'candidate_id_evidence_mismatch', candidate_id: candidateId }
  }
  if (evidenceDecision(evidence) !== 'PASS') {
    return { ok: false, error: 'latest_evidence_not_pass', candidate_id: candidateId }
  }
  const search = recordValue(recordValue(recordValue(evidence.gate).inputs).research_search_validation)
  if (search.status !== 'PASS' || typeof search.run_key !== 'string' || !search.run_key ||
      typeof search.selected_trial_id !== 'string' || !search.selected_trial_id ||
      typeof search.validation_receipt_id !== 'string' || !/^[a-f0-9]{64}$/.test(search.validation_receipt_id) ||
      typeof search.panel_checksum !== 'string' || !/^[a-f0-9]{64}$/.test(search.panel_checksum) ||
      !Array.isArray(search.trial_receipt_ids) || !search.trial_receipt_ids.length ||
      search.trial_receipt_ids.some(value => typeof value !== 'string' || !/^[a-f0-9]{64}$/.test(value))) {
    return { ok: false, error: 'verified_search_binding_required', candidate_id: candidateId }
  }
  const canonical = (value: unknown) => JSON.stringify(value, (_key, item) =>
    item && typeof item === 'object' && !Array.isArray(item)
      ? Object.fromEntries(Object.keys(item).sort().map(key => [key, item[key]])) : item)
  if (packet && canonical(packet) !== canonical(evidence)) {
    return { ok: false, error: 'submitted_evidence_not_canonical', candidate_id: candidateId }
  }
  return {
    ok: true,
    candidate_id: candidateId,
    promotion_packet_id: row.promotion_packet_id ?? null,
  }
}

export async function validatePromotionPacketForProd(
  db: D1Database,
  input: CandidateEvidenceValidationInput,
): Promise<{ ok: boolean; error?: string; candidate_id?: string; promotion_packet_id?: string | null }> {
  const promotionPacketId = String(input.promotionPacketId ?? '').trim()
  if (!promotionPacketId) return { ok: false, error: 'promotion_packet_id_required' }
  if (!input.candidateId) {
    const row = await candidateRowByPromotionPacket(db, promotionPacketId)
    if (!row) return { ok: false, error: 'promotion_packet_not_found', promotion_packet_id: promotionPacketId }
    return validatePromotionPacketForProd(db, {
      ...input,
      candidateId: row.candidate_id,
    })
  }
  const validation = await validateParameterCandidateEvidencePacket(db, input)
  if (!validation.ok) return validation
  if (validation.promotion_packet_id !== promotionPacketId) {
    return {
      ok: false,
      error: 'promotion_packet_mismatch',
      candidate_id: validation.candidate_id,
      promotion_packet_id: validation.promotion_packet_id,
    }
  }
  return validation
}

export async function markParameterCandidatePromoted(
  db: D1Database,
  input: {
    candidateId: string
    promotionPacketId: string
    detail?: JsonRecord | null
  },
): Promise<void> {
  await ensureParameterCandidateTables(db)
  const result = await db.prepare(
    `UPDATE parameter_candidate_registry
        SET status = 'PROD_ACTIVE', updated_at = datetime('now')
      WHERE candidate_id = ?
        AND promotion_packet_id = ?
        AND status = 'PROMOTION_READY'`,
  ).bind(input.candidateId, input.promotionPacketId).run()
  if (Number(result.meta?.changes ?? 0) !== 1) {
    throw new Error('parameter_candidate_promoted_transition_identity_mismatch')
  }
  await recordParameterCandidateEvent(db, input.candidateId, 'candidate_promoted', {
    promotion_packet_id: input.promotionPacketId,
    ...(input.detail ?? {}),
  })
}

export function isExplicitProductionOverride(headerValue: unknown, reason: unknown): boolean {
  return String(headerValue ?? '').trim().toLowerCase() === 'true' && String(reason ?? '').trim().length >= 8
}

export async function recordProductionOverride(
  db: D1Database,
  input: ProductionOverrideInput,
): Promise<{ audit_id: string }> {
  await ensureParameterCandidateTables(db)
  const auditId = `production_override:${Date.now()}`
  await recordParameterCandidateEvent(db, input.candidateId ?? null, 'production_override', {
    audit_id: auditId,
    route: input.route,
    reason: input.reason,
    actor: input.actor ?? null,
    promotion_packet_id: input.promotionPacketId ?? null,
    detail: input.detail ?? null,
  })
  return { audit_id: auditId }
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL, schema verification & locks (additive; D1 unchanged) ──
//
// Shared writers on `learning.parameter_candidate_registry`,
// `learning.parameter_candidate_evidence`, and `learning.parameter_candidate_events`:
//   - worker/src/lib/parameterCandidateRegistry.ts (954-b5):
//     PARAMETER_CANDIDATE_REGISTRY_UPSERT_PG_SQL, PARAMETER_CANDIDATE_EVIDENCE_INSERT_PG_SQL,
//     PARAMETER_CANDIDATE_REGISTRY_UPDATE_EVIDENCE_PG_SQL, PARAMETER_CANDIDATE_MARK_PROMOTED_PG_SQL,
//     PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL
//   - ml-controller/routers/config_pool.py (954-b6)
//   - worker/src/lib/gaProductionShadow.ts (954-b6)
//
// Transaction lock sequence for `recordParameterCandidateEvidence` / state mutations (READ COMMITTED):
//   1. PARAMETER_CANDIDATE_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. PARAMETER_CANDIDATE_ADVISORY_LOCK_PG_SQL (`learning:parameter_candidate:<candidate_id>`)
//   3. PARAMETER_CANDIDATE_ROW_LOCK_REGISTRY_PG_SQL (`SELECT candidate_id ... FOR UPDATE`)
//   4. PARAMETER_CANDIDATE_EVIDENCE_INSERT_PG_SQL,
//      PARAMETER_CANDIDATE_REGISTRY_UPDATE_EVIDENCE_PG_SQL,
//      PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL
//
// On PostgreSQL, `learning` domain DDL (`build_pg_ddl.py`) owns all 3 parameter_candidate_*
// tables; runtime code NEVER executes `CREATE TABLE IF NOT EXISTS`.

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const PARAMETER_CANDIDATE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PARAMETER_CANDIDATE_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:parameter_candidate:' || $1::text, 0))"

export const PARAMETER_CANDIDATE_ROW_LOCK_REGISTRY_PG_SQL = `
SELECT candidate_id
  FROM learning.parameter_candidate_registry
 WHERE candidate_id = $1
 ORDER BY candidate_id ASC
   FOR UPDATE
`.trim()

export const PARAMETER_CANDIDATE_VERIFY_PG_SCHEMA_SQL = `
SELECT c.relname AS table_name
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'learning'
   AND c.relkind IN ('r', 'p')
   AND c.relname IN (
     'parameter_candidate_registry',
     'parameter_candidate_evidence',
     'parameter_candidate_events'
   )
 ORDER BY c.relname ASC
`.trim()

export async function ensureParameterCandidateTablesPg(
  queryPg: <T = Record<string, unknown>>(sql: string, params?: unknown[]) => Promise<T[]>,
): Promise<string[]> {
  const expected = [
    'parameter_candidate_events',
    'parameter_candidate_evidence',
    'parameter_candidate_registry',
  ]
  const rows = await queryPg<{ table_name?: string }>(PARAMETER_CANDIDATE_VERIFY_PG_SCHEMA_SQL, [])
  const found = rows.map((row) => String(row.table_name ?? '')).sort()
  if (JSON.stringify(found) !== JSON.stringify(expected)) {
    throw new Error(`parameter_candidate_pg_schema_missing:${found.join(',')}`)
  }
  return found
}

export const PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL = `
INSERT INTO learning.parameter_candidate_events (candidate_id, event_type, detail_json)
VALUES ($1, $2, $3)
`.trim()

export const PARAMETER_CANDIDATE_REGISTRY_UPSERT_PG_SQL = `
INSERT INTO learning.parameter_candidate_registry
  (candidate_id, source, config_hash, sandbox_id, cadence, run_id, status, metadata_json, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, ${PG_NOW_UTC_EXPR})
ON CONFLICT (candidate_id) DO UPDATE SET
  source = EXCLUDED.source,
  config_hash = COALESCE(EXCLUDED.config_hash, learning.parameter_candidate_registry.config_hash),
  sandbox_id = COALESCE(EXCLUDED.sandbox_id, learning.parameter_candidate_registry.sandbox_id),
  cadence = COALESCE(EXCLUDED.cadence, learning.parameter_candidate_registry.cadence),
  run_id = COALESCE(EXCLUDED.run_id, learning.parameter_candidate_registry.run_id),
  status = CASE
    WHEN learning.parameter_candidate_registry.sandbox_id = EXCLUDED.sandbox_id
     AND learning.parameter_candidate_registry.config_hash = EXCLUDED.config_hash
    THEN learning.parameter_candidate_registry.status ELSE EXCLUDED.status END,
  metadata_json = EXCLUDED.metadata_json,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()

export const PARAMETER_CANDIDATE_STATUS_BY_ID_PG_SQL = `
SELECT status
  FROM learning.parameter_candidate_registry
 WHERE candidate_id = $1
`.trim()

export const PARAMETER_CANDIDATE_EVIDENCE_INSERT_PG_SQL = `
INSERT INTO learning.parameter_candidate_evidence
  (candidate_id, evidence_type, decision, evidence_json, promotion_packet_id)
VALUES (
  (SELECT candidate_id
     FROM learning.parameter_candidate_registry
    WHERE candidate_id = $1
      AND status = $2
      AND latest_evidence_json IS NOT DISTINCT FROM $3
      AND promotion_packet_id IS NOT DISTINCT FROM $4),
  $5, $6, $7, $8
)
`.trim()

export const PARAMETER_CANDIDATE_REGISTRY_UPDATE_EVIDENCE_PG_SQL = `
UPDATE learning.parameter_candidate_registry
   SET status = $1,
       latest_evidence_json = $2,
       promotion_packet_id = $3,
       updated_at = ${PG_NOW_UTC_EXPR}
 WHERE candidate_id = $4
`.trim()

export const PARAMETER_CANDIDATE_LATEST_ROW_PG_SQL = `
SELECT candidate_id, status, latest_evidence_json, promotion_packet_id
  FROM learning.parameter_candidate_registry
 WHERE candidate_id = $1
`.trim()

export const PARAMETER_CANDIDATE_BY_PROMOTION_PACKET_PG_SQL = `
SELECT candidate_id, status, latest_evidence_json, promotion_packet_id
  FROM learning.parameter_candidate_registry
 WHERE promotion_packet_id = $1
`.trim()

export const PARAMETER_CANDIDATE_MARK_PROMOTED_PG_SQL = `
UPDATE learning.parameter_candidate_registry
   SET status = 'PROD_ACTIVE',
       updated_at = ${PG_NOW_UTC_EXPR}
 WHERE candidate_id = $1
   AND promotion_packet_id = $2
   AND status = 'PROMOTION_READY'
`.trim()
