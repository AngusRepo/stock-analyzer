import { Hono } from 'hono'
import { twToday } from '../lib/dateUtils'
import { getBearerToken, isPrimaryAdmin, verifyActiveJWT, requireAdminJWT, requireAdminOrServiceToken, requireServiceToken } from '../lib/auth'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import {
  buildStrategyFormalMatureCompatibilitySql,
  buildStrategyRedundancyBackfillDatesSql,
} from '../lib/selectionReferenceEvidence'
import {
  completeLearningDataDomainCutover,
  inspectLearningDataDomainCompletion,
  LEARNING_CUTOVER_CONFIRMATION,
} from '../lib/dataDomainCutoverCompletion'
import {
  completeFormalDataDomainCutover,
  formalDataDomainCutoverConfirmation,
  inspectFormalDataDomainCutover,
  parseFormalDataDomain,
} from '../lib/dataDomainFormalCutover'
import { runDailyUpdate } from '../lib/updateOrchestrator'
import type { Bindings, Variables } from '../types'
import { executionSubmissionControl } from '../lib/executionSubmissionControl'

export const adminWriteRoutes = new Hono<{ Bindings: Bindings; Variables: Variables }>()

async function executionActor(c: { req: { header: (name: string) => string | undefined }; env: Bindings }): Promise<string> {
  const token = getBearerToken(c.req.header('Authorization'))
  const verified = token ? await verifyActiveJWT(token, c.env) : null
  const payload = verified?.ok ? verified.payload : null
  return `admin:${String(payload?.sub ?? 'unknown').slice(0, 128)}`
}

// R17 one-click return to Paper: admin only, no approval needed (Wei D-8).
adminWriteRoutes.post('/api/admin/execution/return-to-paper', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError
  const body = await c.req.json<{ request_id?: unknown }>().catch(() => null)
  if (!body || typeof body.request_id !== 'string') return c.json({ error: 'request_id_required' }, 400)
  return c.json(await executionSubmissionControl(c.env, {
    kind: 'pause', request_id: body.request_id, actor: await executionActor(c), reason: 'admin_return_to_paper',
  }))
})

// R17 + SA 12/26 formal resume: Wei primary admin JWT ONLY + Worker HMAC binding actor & one-time request_id.
adminWriteRoutes.post('/api/admin/execution/resume', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError
  const token = getBearerToken(c.req.header('Authorization'))
  const verified = token ? await verifyActiveJWT(token, c.env) : null
  if (!verified?.ok || !isPrimaryAdmin(verified.payload, c.env.ADMIN_EMAIL)) {
    return c.json({ error: 'Primary admin only' }, 403)
  }
  const body = await c.req.json<Record<string, unknown>>().catch(() => null)
  const fields = ['request_id', 'reason', 'approval_scope', 'approval_expires_at', 'gate_receipt_sha256'] as const
  if (!body || fields.some((key) => typeof body[key] !== 'string')) return c.json({ error: 'resume_fields_required' }, 400)
  return c.json(await executionSubmissionControl(c.env, {
    kind: 'resume', actor: await executionActor(c),
    request_id: String(body.request_id), reason: String(body.reason),
    approval_scope: String(body.approval_scope), approval_expires_at: String(body.approval_expires_at),
    gate_receipt_sha256: String(body.gate_receipt_sha256),
  }))
})

// Card #964 (W4 + CR r1 F5 + CR r3 F3): Start Live trial from /bot UI — Wei primary admin JWT ONLY.
// Rejects anonymous, non-admin JWT, revoked JWT, non-primary admin, unset/empty ADMIN_EMAIL (403 fail-closed),
// missing confirmation_code, and service tokens (schedulers / agents / M1-c must NEVER call this endpoint).
adminWriteRoutes.post('/api/admin/execution/resume-trial', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError
  const token = getBearerToken(c.req.header('Authorization'))
  const verified = token ? await verifyActiveJWT(token, c.env) : null
  if (!verified?.ok || !isPrimaryAdmin(verified.payload, c.env.ADMIN_EMAIL)) {
    return c.json({ error: 'Primary admin only' }, 403)
  }
  const body = await c.req.json<{ request_id?: unknown; confirmed?: unknown; confirmation_code?: unknown }>().catch(() => null)
  if (!body || typeof body.request_id !== 'string' || !body.request_id.trim()) {
    return c.json({ error: 'request_id_required' }, 400)
  }
  if (body.confirmed !== true) {
    return c.json({ error: 'trial_start_confirmation_required' }, 400)
  }
  if (typeof body.confirmation_code !== 'string' || !body.confirmation_code.trim()) {
    return c.json({ error: 'trial_confirmation_code_required' }, 400)
  }
  return c.json(await executionSubmissionControl(c.env, {
    kind: 'resume-trial',
    request_id: body.request_id,
    actor: await executionActor(c),
    reason: 'admin_ui_start_trial',
    use_deployed_authorization: true,
    confirmation_code: body.confirmation_code.trim(),
  }))
})

adminWriteRoutes.get('/api/admin/execution/submission-state', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError
  return c.json(await executionSubmissionControl(c.env, { kind: 'state' }))
})

// CR r3 F2: On-demand read-only, ZERO-DB-WRITE broker holdings/open-orders readiness check
// (called ONLY when Wei clicks '開始試單' to open the confirmation modal — NEVER on 20s status polls).
adminWriteRoutes.get('/api/admin/execution/trial-broker-check', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError
  return c.json(await executionSubmissionControl(c.env, { kind: 'trial-broker-check' }))
})

adminWriteRoutes.get('/api/admin/execution/live-ledger-status', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError
  return c.json(await executionSubmissionControl(c.env, { kind: 'ledger_status' }))
})

adminWriteRoutes.post('/api/admin/pit-residual/funnel-enrichment/recover', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = { through_date?: string; max_dates?: number }
  const body: Body = await c.req.json<Body>().catch(() => ({}))
  const throughDate = String(body.through_date ?? twToday()).trim()
  const parsedMaxDates = Number(body.max_dates ?? 1)
  const maxDates = Number.isFinite(parsedMaxDates)
    ? Math.max(1, Math.min(5, Math.floor(parsedMaxDates)))
    : 1
  try {
    const { recoverMissingPitResidualFunnels } = await import('../lib/pitResidualFunnelEnrichment')
    const result = await recoverMissingPitResidualFunnels(c.env, { throughDate, maxDates })
    return c.json({
      ok: result.failures.length === 0,
      schema_version: 'pit-residual-funnel-recovery-v1',
      decision_effect: 'none',
      candidate_set_mutation_allowed: false,
      result,
    }, result.failures.length ? 409 : 200)
  } catch (error) {
    return c.json({
      ok: false,
      error: error instanceof Error ? error.message : String(error),
    }, 400)
  }
})

adminWriteRoutes.post('/api/admin/data-domains/learning/cutover/complete', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = { dry_run?: boolean }
  const body: Body = await c.req.json<Body>().catch(() => ({}))
  const dryRun = body.dry_run !== false
  const preflight = await inspectLearningDataDomainCompletion(c.env)

  if (dryRun) {
    const payload = {
      ok: preflight.ready,
      dry_run: true,
      confirmation_header: 'X-Confirm-Data-Domain-Cutover',
      confirmation_value: LEARNING_CUTOVER_CONFIRMATION,
      preflight,
      note: 'Control-ledger transition only; strict runtime routing and the legacy writer fence remain enforced.',
    }
    return preflight.ready ? c.json(payload) : c.json(payload, 409)
  }

  if (c.req.header('X-Confirm-Data-Domain-Cutover') !== LEARNING_CUTOVER_CONFIRMATION) {
    return c.json({
      ok: false,
      error: 'explicit_data_domain_cutover_confirmation_required',
      required_header: 'X-Confirm-Data-Domain-Cutover',
      required_value: LEARNING_CUTOVER_CONFIRMATION,
    }, 400)
  }
  if (!preflight.ready) {
    return c.json({ ok: false, error: 'learning_data_domain_completion_blocked', preflight }, 409)
  }

  try {
    const transition = await completeLearningDataDomainCutover(c.env)
    const readback = await inspectLearningDataDomainCompletion(c.env)
    const domain = readback.domain
    if (
      !readback.ready
      || domain?.cutover_status !== 'complete'
      || domain.current_writer_state !== 'cutover'
    ) {
      return c.json({
        ok: false,
        error: 'learning_data_domain_completion_readback_failed',
        transition,
        readback,
      }, 500)
    }
    return c.json({
      ok: true,
      dry_run: false,
      transition,
      readback,
      note: 'Learning is formally complete; legacy Learning writes are fenced and Time Travel remains the rollback source.',
    })
  } catch (error) {
    return c.json({
      ok: false,
      error: error instanceof Error ? error.message : String(error),
      preflight,
    }, 409)
  }
})

adminWriteRoutes.post('/api/admin/data-domains/:domain/cutover/complete', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const domain = parseFormalDataDomain(c.req.param('domain'))
  const body: { dry_run?: boolean } = await c.req
    .json<{ dry_run?: boolean }>()
    .catch(() => ({}))
  const dryRun = body.dry_run !== false
  const preflight = await inspectFormalDataDomainCutover(c.env, domain)
  if (dryRun) return preflight.ready ? c.json({ ok: true, dry_run: true, preflight }) : c.json({ ok: false, dry_run: true, preflight }, 409)
  const expectedConfirmation = formalDataDomainCutoverConfirmation(domain)
  if (c.req.header('X-Confirm-Data-Domain-Cutover') !== expectedConfirmation) {
    return c.json({
      ok: false,
      error: 'explicit_data_domain_cutover_confirmation_required',
      required_header: 'X-Confirm-Data-Domain-Cutover',
      required_value: expectedConfirmation,
    }, 400)
  }
  if (!preflight.ready) return c.json({ ok: false, error: 'formal_data_domain_cutover_blocked', preflight }, 409)
  const transition = await completeFormalDataDomainCutover(c.env, domain)
  return c.json({ ok: true, dry_run: false, transition })
})

adminWriteRoutes.post('/api/admin/update', async (c) => {
  const authError = await requireAdminJWT(c)
  if (authError) return authError

  const result = await runDailyUpdate(c.env)
  return c.json({ success: true, mode: 'sync', result })
})

adminWriteRoutes.post('/api/admin/costs/manual', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => null)
  if (!body?.source || typeof body.est_usd !== 'number') {
    return c.json({ error: 'Required: {source, est_usd, date?, model?, meta?}' }, 400)
  }

  const now = new Date()
  const date = body.date ?? twToday()

  await databaseForDataDomain(c.env, 'ops').prepare(
    `INSERT INTO cost_events (ts, date, source, provider, model, tokens_in, tokens_out, compute_sec, est_usd, meta)
     VALUES (?, ?, ?, ?, ?, 0, 0, ?, ?, ?)`
  ).bind(
    now.toISOString(),
    date,
    body.source,
    body.provider ?? 'manual',
    body.model ?? null,
    body.compute_sec ?? 0,
    body.est_usd,
    body.meta ? JSON.stringify(body.meta) : null,
  ).run()

  return c.json({ ok: true, recorded_usd: body.est_usd })
})

adminWriteRoutes.post('/api/admin/observability/snapshot', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => ({}))
  const { buildLiveObservabilityEventReport, persistObservabilitySnapshot } = await import('../lib/observabilityEvents')
  const report = await buildLiveObservabilityEventReport(c.env, {
    date: body?.date ?? c.req.query('date'),
    live: body?.live === true || c.req.query('live') === '1',
  })
  const audit = await persistObservabilitySnapshot(c.env, report)
  return c.json({
    success: true,
    version: report.version,
    date: report.date,
    generated_at: report.generated_at,
    overall: report.overall,
    counts: report.counts,
    audit,
  })
})

adminWriteRoutes.post('/api/admin/research/experiments', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => null)
  if (!body) return c.json({ error: 'Invalid JSON body' }, 400)

  const { normalizeResearchExperimentInput, putResearchExperiment, buildResearchReviewPacket } = await import('../lib/researchExperimentRegistry')
  const normalized = normalizeResearchExperimentInput(body)
  if (!normalized.ok || !normalized.record) {
    return c.json({ error: 'invalid_research_experiment', errors: normalized.errors }, 400)
  }

  const dryRun = body.dry_run !== false
  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      experiment: normalized.record,
      review_packet: buildResearchReviewPacket(normalized.record),
      hint: 'Re-POST with dry_run=false and X-Confirm-Research: true to persist in KV registry.',
    })
  }

  if (c.req.header('X-Confirm-Research') !== 'true') {
    return c.json({
      error: 'Real research registry write requires header X-Confirm-Research: true',
      hint: 'Run dry_run first. This route only persists research metadata and never retrains/promotes/deploys/trades.',
    }, 400)
  }

  await putResearchExperiment(c.env.KV, normalized.record)
  return c.json({
    success: true,
    mode: 'persisted',
    experiment: normalized.record,
    review_packet: buildResearchReviewPacket(normalized.record),
  })
})

adminWriteRoutes.post('/api/admin/research/model-upgrade/seed', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => ({}))
  const dryRun = body.dry_run !== false
  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      hint: 'Re-POST with dry_run=false and X-Confirm-Research:true to seed Strategy Lab model-upgrade experiments. This writes metadata only.',
    })
  }
  if (c.req.header('X-Confirm-Research') !== 'true') {
    return c.json({
      error: 'Model upgrade registry seed requires header X-Confirm-Research: true',
      hint: 'This only creates Strategy Lab experiment metadata; it never trains, promotes, deploys, or trades.',
    }, 400)
  }

  const { ensureModelUpgradeResearchRegistry } = await import('../lib/modelUpgradeResearchRegistry')
  const report = await ensureModelUpgradeResearchRegistry(c.env.KV)
  return c.json({
    success: true,
    mode: 'persisted',
    ...report,
    note: 'Model upgrade Strategy Lab experiments seeded; run dry-run evaluation plans next. Production model registry and voting remain unchanged.',
  })
})

adminWriteRoutes.post('/api/admin/research/model-upgrade/evaluation-run', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    candidate_ids?: string[]
    limit?: number
    dry_run?: boolean
    seed_missing?: boolean
    include_ready?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  if (body.dry_run === false) {
    return c.json({
      error: 'model_upgrade_evaluation_run_is_dry_run_only',
      hint: 'This route executes safe research dry-runs and writes review metadata only.',
    }, 400)
  }
  if (c.req.header('X-Confirm-Research') !== 'true') {
    return c.json({
      error: 'Model upgrade evaluation run requires header X-Confirm-Research: true',
      hint: 'This route may call safe dry-run controller endpoints and persist evaluation evidence; it never trains, promotes, deploys, or trades.',
    }, 400)
  }

  const { runModelUpgradeResearchEvaluations } = await import('../lib/modelUpgradeResearchRegistry')
  const report = await runModelUpgradeResearchEvaluations(c.env, {
    candidateIds: Array.isArray(body.candidate_ids) ? body.candidate_ids : undefined,
    limit: body.limit,
    seedMissing: body.seed_missing !== false,
    includeReady: body.include_ready === true,
  })
  return c.json({
    ...report,
    note: 'Model upgrade evaluation dry-runs completed. Review-ready rows still require manual Strategy Lab approval before any patch or promotion path.',
  })
})

adminWriteRoutes.post('/api/admin/research/experiments/:id/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    status?: string
    reason?: string
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const allowed = new Set([
    'running',
    'review_ready',
    'approved_for_shadow',
    'needs_more_evidence',
    'paper_active_requested',
    'approved_for_patch',
    'rejected',
    'archived',
  ])
  const status = String(body.status ?? '').trim()
  if (!allowed.has(status)) {
    return c.json({
      error: 'invalid_research_experiment_status',
      allowed: [...allowed],
    }, 400)
  }
  if (c.req.header('X-Confirm-Research') !== 'true') {
    return c.json({
      error: 'Research experiment status update requires header X-Confirm-Research: true',
      hint: 'This updates research metadata only; it cannot retrain, promote, deploy, or trade.',
    }, 400)
  }

  const { updateResearchExperimentStatus } = await import('../lib/researchExperimentRegistry')
  const experiment = await updateResearchExperimentStatus(
    c.env.KV,
    c.req.param('id'),
    status as 'running' | 'review_ready' | 'approved_for_shadow' | 'needs_more_evidence' | 'paper_active_requested' | 'approved_for_patch' | 'rejected' | 'archived',
  )
  if (!experiment) return c.json({ error: 'research experiment not found' }, 404)
  return c.json({
    success: true,
    mode: 'metadata_only',
    experiment,
    reason: body.reason ?? null,
    production_effect: false,
    blocked_capabilities: ['production retrain', 'model promote', 'production deploy', 'paper/live trade execution'],
  })
})

adminWriteRoutes.post('/api/admin/research/experiments/:id/patch-handoff', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    reviewer?: string
    reason?: string
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  if (body.dry_run === false) {
    return c.json({
      error: 'research_patch_handoff_is_metadata_only',
      hint: 'This route creates a patch handoff manifest only; it never writes runtime code, model_artifact_registry, or champion pointers.',
    }, 400)
  }
  if (c.req.header('X-Confirm-Research') !== 'true') {
    return c.json({
      error: 'Research patch handoff requires header X-Confirm-Research: true',
      hint: 'This writes review metadata only; no retrain, promote, deploy, or trade is allowed.',
    }, 400)
  }

  const { createResearchPatchHandoff } = await import('../lib/researchPatchHandoff')
  const result = await createResearchPatchHandoff(c.env.KV, c.req.param('id'), {
    reviewer: body.reviewer ?? 'Wei',
    reason: body.reason,
  })
  if (result.ok === false) return c.json({ error: result.error }, result.status as 400 | 404 | 409)
  return c.json({
    success: true,
    mode: 'metadata_only',
    handoff: result.handoff,
    production_effect: false,
    note: 'Patch handoff manifest created. It is a review checklist and artifact bridge only; production registry/pointers remain unchanged.',
  })
})

adminWriteRoutes.post('/api/admin/research/experiments/:id/artifact-intent', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    model_name?: string
    artifact_version?: string
    artifact_path?: string
    metadata_path?: string
    training_manifest_path?: string
    feature_policy_version?: string
    checksum?: string
    reviewer?: string
    reason?: string
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  if (body.dry_run === false) {
    return c.json({
      error: 'research_artifact_intent_is_metadata_only',
      hint: 'This route creates registry-intent metadata only; it does not write model_artifact_registry.',
    }, 400)
  }
  if (c.req.header('X-Confirm-Research') !== 'true') {
    return c.json({
      error: 'Research artifact intent requires header X-Confirm-Research: true',
      hint: 'This writes preflight metadata only; no registry write, retrain, promote, deploy, or trade is allowed.',
    }, 400)
  }

  const { createResearchArtifactIntent } = await import('../lib/researchArtifactIntent')
  const result = await createResearchArtifactIntent(c.env.KV, c.req.param('id'), body)
  if (result.ok === false) return c.json({ error: result.error }, result.status as 400 | 404 | 409)
  return c.json({
    success: true,
    mode: 'metadata_only',
    intent: result.intent,
    production_effect: false,
    note: 'Artifact registration intent created. It is a preflight packet only; model_artifact_registry remains unchanged.',
  })
})

adminWriteRoutes.post('/api/admin/research/experiments/:id/evaluation-plan/run', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type EvaluationRunBody = {
    dry_run?: boolean
    step_ids?: string[]
  }
  const body = await c.req.json<EvaluationRunBody>().catch(() => ({} as EvaluationRunBody))
  if (body.dry_run === false) {
    return c.json({
      error: 'research evaluation only supports dry_run=true',
      hint: 'P5 research control plane can execute dry-run backtest/walk-forward/verify only; it cannot retrain, promote, deploy or trade.',
    }, 400)
  }

  const id = c.req.param('id')
  const { RESEARCH_EXPERIMENT_PREFIX, updateResearchExperimentStatus } = await import('../lib/researchExperimentRegistry')
  const { buildResearchEvaluationPlan } = await import('../lib/researchEvaluationPlan')
  const { putResearchEvaluationRunReport, runResearchEvaluationPlan } = await import('../lib/researchEvaluationRunner')
  const record = await c.env.KV.get(`${RESEARCH_EXPERIMENT_PREFIX}${id}`, 'json')
  if (!record) return c.json({ error: 'research experiment not found' }, 404)

  const plan = buildResearchEvaluationPlan(record as Parameters<typeof buildResearchEvaluationPlan>[0])
  const report = await runResearchEvaluationPlan(c.env, plan, body.step_ids)
  const stored = await putResearchEvaluationRunReport(c.env.KV, report)
  const experiment = await updateResearchExperimentStatus(
    c.env.KV,
    id,
    report.verdict === 'ready_for_review' ? 'review_ready' : 'running',
  )
  return c.json({
    success: report.success,
    mode: report.mode,
    plan,
    report,
    stored,
    experiment,
  })
})

adminWriteRoutes.post('/api/admin/meta-learning/linucb/reward-ledger/refresh', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type RefreshBody = {
    start_date?: string
    end_date?: string
    limit?: number
    dry_run?: boolean
  }
  const body = await c.req.json<RefreshBody>().catch(() => ({} as RefreshBody))
  const { refreshLinUcbRewardLedger } = await import('../lib/metaLearningRewardLedger')
  const dryRun = body.dry_run !== false
  if (!dryRun && c.req.header('X-Confirm-Meta-Learning') !== 'true') {
    return c.json({
      error: 'LinUCB reward ledger write requires header X-Confirm-Meta-Learning: true',
      hint: 'Run dry_run first. This route only persists meta-learning evidence rows; it never deploys, promotes, retrains or trades.',
    }, 400)
  }

  const report = await refreshLinUcbRewardLedger(databaseForDataDomain(c.env, 'learning'), {
    startDate: body.start_date,
    endDate: body.end_date,
    limit: body.limit,
    dryRun,
    coldEnv: c.env,
  })
  return c.json({
    ...report,
    note: dryRun
      ? 'dry_run only; POST dry_run=false with X-Confirm-Meta-Learning:true to persist reward ledger evidence'
      : 'LinUCB reward ledger evidence persisted; Strategy Lab / OBS can now show per-arm samples and reward history',
  })
})

adminWriteRoutes.post('/api/admin/meta-learning/shadow-decisions', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => null)
  if (!body) return c.json({ error: 'Invalid JSON body' }, 400)

  const {
    normalizeMetaShadowDecisionInput,
    persistMetaShadowDecisionRows,
    summarizeMetaShadowDecisionRows,
  } = await import('../lib/metaLearningShadowDecisions')
  const normalized = normalizeMetaShadowDecisionInput(body)
  if (!normalized.ok) {
    return c.json({ error: 'invalid_meta_shadow_decisions', errors: normalized.errors }, 400)
  }

  const dryRun = body.dry_run !== false
  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      policy_id: normalized.rows[0]?.policy_id,
      summary: summarizeMetaShadowDecisionRows(normalized.rows),
      rows: normalized.rows.slice(0, 20),
      hint: 'Re-POST with dry_run=false and X-Confirm-Meta-Learning: true to persist shadow evidence.',
    })
  }

  if (c.req.header('X-Confirm-Meta-Learning') !== 'true') {
    return c.json({
      error: 'Meta shadow decision write requires header X-Confirm-Meta-Learning: true',
      hint: 'Run dry_run first. This route only persists shadow evidence rows; it never deploys, promotes, retrains or trades.',
    }, 400)
  }

  const persisted = await persistMetaShadowDecisionRows(databaseForDataDomain(c.env, 'learning'), normalized.rows)
  return c.json({
    success: true,
    mode: 'persisted',
    policy_id: normalized.rows[0]?.policy_id,
    persisted_rows: persisted,
    summary: summarizeMetaShadowDecisionRows(normalized.rows),
  })
})

adminWriteRoutes.post('/api/admin/meta-learning/neural-shadow/run', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    policy_id?: 'NeuralUCB' | 'NeuralTS' | 'NeuCB'
    start_date?: string
    end_date?: string
    limit?: number
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const policyId = body.policy_id === 'NeuralTS'
    ? 'NeuralTS'
    : body.policy_id === 'NeuCB'
      ? 'NeuCB'
      : 'NeuralUCB'
  const dryRun = body.dry_run !== false
  if (!dryRun && c.req.header('X-Confirm-Meta-Learning') !== 'true') {
    return c.json({
      error: 'Neural shadow run persistence requires header X-Confirm-Meta-Learning: true',
      hint: 'Run dry_run first. This route only persists shadow evidence rows; it never deploys, promotes, retrains production models or trades.',
    }, 400)
  }

  const { runNeuralMetaShadow } = await import('../lib/metaLearningShadowRunner')
  const report = await runNeuralMetaShadow(c.env, {
    policyId,
    startDate: body.start_date,
    endDate: body.end_date,
    limit: body.limit,
    dryRun,
  })
  return c.json({
    ...report,
    note: 'Neural meta shadow challenger evidence only; production LinUCB / trading config remain unchanged.',
  })
})

adminWriteRoutes.post('/api/admin/strategy/spec-registry/seed', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => ({}))
  const dryRun = body.dry_run !== false
  const { DEFAULT_STRATEGY_SPECS } = await import('../lib/strategySpec')
  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      strategy_count: DEFAULT_STRATEGY_SPECS.length,
      hint: 'Re-POST with dry_run=false and X-Confirm-Strategy-Learning:true to persist seed specs.',
    })
  }
  if (c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Strategy registry seed requires header X-Confirm-Strategy-Learning: true',
      hint: 'This writes strategy metadata only; it never deploys, promotes, retrains or trades.',
    }, 400)
  }
  const { seedDefaultStrategySpecRegistry } = await import('../lib/strategyLearning')
  const report = await seedDefaultStrategySpecRegistry(databaseForDataDomain(c.env, 'learning'))
  return c.json({
    success: true,
    mode: 'persisted',
    ...report,
  })
})

adminWriteRoutes.post('/api/admin/strategy-learning/resume', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  if (c.req.header('X-Confirm-Strategy-Learning-Recovery') !== 'true') {
    return c.json({
      error: 'Strategy learning recovery requires header X-Confirm-Strategy-Learning-Recovery: true',
      hint: 'This only resumes an existing canonical queued or expired-running run. Durable live authority is revalidated at the finalizer and cannot be created by this route.',
    }, 400)
  }

  type Body = { date?: string }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const date = body.date ?? c.req.query('date') ?? twToday()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) {
    return c.json({ error: 'date must be YYYY-MM-DD' }, 400)
  }

  const opsDb = databaseForDataDomain(c.env, 'ops')
  const run = await opsDb.prepare(`
    SELECT canonical_run_id, status, cursor_symbol, expected_candidates,
           processed_candidates, expected_decision_rows, persisted_decision_rows,
           lease_owner, lease_expires_at,
           production_authority_intent, policy_closure_status,
           CASE WHEN lease_expires_at IS NOT NULL AND lease_expires_at < CURRENT_TIMESTAMP THEN 1 ELSE 0 END lease_expired
      FROM strategy_learning_runs
     WHERE business_date=?
     LIMIT 1
  `).bind(date).first<{
    canonical_run_id: string
    status: string
    cursor_symbol: string | null
    expected_candidates: number
    processed_candidates: number
    expected_decision_rows: number
    persisted_decision_rows: number
    lease_owner: string | null
    lease_expires_at: string | null
    production_authority_intent: number
    policy_closure_status: string
    lease_expired: number
  }>()
  const recoverableProgress = run
    && Number(run.processed_candidates) > 0
    && Number(run.expected_candidates) > 0
    && Number(run.processed_candidates) <= Number(run.expected_candidates)
    && Number(run.expected_decision_rows) > 0
    && Number(run.persisted_decision_rows) <= Number(run.expected_decision_rows)
  const recoverableLease = run && (
    (run.status === 'queued' && !run.lease_owner && !run.lease_expires_at)
    || (run.status === 'running' && Number(run.lease_expired) === 1)
  )
  if (!run || !recoverableLease || !recoverableProgress) {
    return c.json({ error: `canonical_resumable_strategy_learning_recovery_required:${date}`, run }, 409)
  }

  const authority = await opsDb.prepare(`
    SELECT status, canonical_run_id
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage='post_verify_chain'
     LIMIT 1
  `).bind(date).first<{ status: string; canonical_run_id: string }>()
  if (!['running', 'waiting', 'success'].includes(String(authority?.status ?? ''))) {
    return c.json({ error: `post_verify_canonical_authority_required:${date}`, authority, run }, 409)
  }

  let mode = run.status === 'running' ? 'canonical_resume_expired_running' : 'canonical_resume_queued'
  if (authority.canonical_run_id !== run.canonical_run_id) {
    const { adoptStrategyLearningPostVerifyAuthority } = await import('../lib/strategyLearningRunState')
    const adopted = await adoptStrategyLearningPostVerifyAuthority(opsDb, {
      businessDate: date,
      canonicalRunId: authority.canonical_run_id,
    })
    if (!adopted) {
      return c.json({ error: `post_verify_canonical_authority_adoption_rejected:${date}`, authority, run }, 409)
    }
    run.canonical_run_id = authority.canonical_run_id
    mode = 'canonical_post_verify_authority_adopted'
  }

  await c.env.UPDATE_QUEUE.send({
    type: 'strategy_learning_materialize',
    cursor: 0,
    cursorKey: String(run.cursor_symbol ?? ''),
    triggerTime: date,
    runId: run.canonical_run_id,
    productionAuthorityIntent: Number(run.production_authority_intent ?? 0) === 1,
    leaseRetryAttempt: 0,
  })
  return c.json({
    success: true,
    mode,
    date,
    canonical_run_id: run.canonical_run_id,
    cursor_symbol: run.cursor_symbol,
    processed_candidates: Number(run.processed_candidates),
    expected_candidates: Number(run.expected_candidates),
    production_authority_intent: Number(run.production_authority_intent ?? 0) === 1,
    production_policy_mutation: 'revalidate_at_finalizer',
  })
})

adminWriteRoutes.post('/api/admin/strategy/decision-log/materialize', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    date?: string
    limit?: number
    after_symbol?: string
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const dryRun = body.dry_run !== false
  if (!dryRun && c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Strategy decision log materialization requires header X-Confirm-Strategy-Learning: true',
      hint: 'Run dry_run first. This persists Candidate/Active strategy evidence only; it never changes production decisions.',
    }, 400)
  }
  const { materializeStrategyDecisionLogChunk, seedDefaultStrategySpecRegistry } = await import('../lib/strategyLearning')
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const opsDb = databaseForDataDomain(c.env, 'ops')
  const date = body.date ?? c.req.query('date') ?? twToday()
  const { loadCanonicalScreenerRunIds } = await import('../lib/historicalScreenerArtifactEvidence')
  const canonicalRunIds = await loadCanonicalScreenerRunIds(c.env, date)
  const canonicalProducerRunId = canonicalRunIds[date] ?? null
  if (!canonicalProducerRunId) {
    return c.json({ error: `canonical_strategy_matrix_run_missing:${date}` }, 409)
  }
  if (!dryRun) await seedDefaultStrategySpecRegistry(learningDb)
  const report = await materializeStrategyDecisionLogChunk(learningDb, {
    date,
    afterSymbol: body.after_symbol,
    limit: body.limit,
    dryRun,
    candidateDb: opsDb,
    candidateReferenceDb: learningDb,
    recommendationDb: databaseForDataDomain(c.env, 'core'),
    marketDb: databaseForDataDomain(c.env, 'market'),
    canonicalProducerRunId,
    artifactEnv: c.env,
    producerRunId: `manual-strategy-learning-${date}-${Date.now().toString(36)}`,
  })
  return c.json({
    ...report,
    note: dryRun
      ? 'dry_run only; POST dry_run=false with X-Confirm-Strategy-Learning:true to persist decision evidence'
      : 'Strategy decision evidence persisted; Strategy Lab can now show match history and learning curve inputs.',
  })
})

adminWriteRoutes.post('/api/admin/strategy/evidence-v5/rebuild', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    as_of_date?: string
    max_dates?: number
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const asOfDate = body.as_of_date ?? c.req.query('as_of_date') ?? twToday()
  const maxDates = Math.max(1, Math.min(5, Math.floor(body.max_dates ?? 2)))
  const dryRun = body.dry_run !== false
  const { listHistoricalStrategyEvidenceV5Dates } = await import('../lib/strategyLearning')

  const { loadCanonicalScreenerRunIds } = await import('../lib/historicalScreenerArtifactEvidence')
  const candidateDates = await listHistoricalStrategyEvidenceV5Dates(
    databaseForDataDomain(c.env, 'learning'), {
      asOfDate,
      maxDates,
      resolveCanonicalScreenerRunIds: (date) => loadCanonicalScreenerRunIds(c.env, date),
    },
  )
  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      as_of_date: asOfDate,
      max_dates: maxDates,
      candidate_dates: candidateDates,
      note: 'Preview only; no strategy evidence or evening-chain status was mutated.',
    })
  }
  if (c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Historical strategy evidence rebuild requires header X-Confirm-Strategy-Learning: true',
      hint: 'Run dry_run first. This rebuilds PIT strategy evidence only and never marks evening-chain complete.',
    }, 400)
  }

  if (!candidateDates.length) {
    return c.json({
      success: true,
      mode: 'already_complete',
      as_of_date: asOfDate,
      max_dates: maxDates,
      queued_dates: [],
      note: 'No eligible historical PIT evidence dates require rebuild.',
    })
  }
  const runId = `strategy-evidence-rebuild-${asOfDate}-${Date.now().toString(36)}`
  await c.env.UPDATE_QUEUE.sendBatch(candidateDates.map((signalDate) => ({
    body: {
      type: 'strategy_evidence_rebuild' as const,
      cursor: 0,
      triggerTime: signalDate,
      runId: `${runId}:${signalDate}`,
      strategyEvidenceMaxDates: 1,
    },
  })))
  return c.json({
    success: true,
    mode: 'queued',
    as_of_date: asOfDate,
    max_dates: maxDates,
    run_id: runId,
    queued_dates: candidateDates,
    note: 'Each eligible historical PIT strategy evidence date was queued on the durable owner; evening-chain scheduler status is not mutated.',
  }, 202)
})

adminWriteRoutes.post('/api/admin/strategy/evidence-recovery/preflight', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = { signal_date?: string; as_of_date?: string }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const signalDate = body.signal_date ?? c.req.query('signal_date') ?? ''
  const asOfDate = body.as_of_date ?? c.req.query('as_of_date') ?? twToday()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate) || !/^\d{4}-\d{2}-\d{2}$/.test(asOfDate)) {
    return c.json({ success: false, error: 'valid signal_date and as_of_date are required' }, 400)
  }
  if (asOfDate < signalDate) {
    return c.json({ success: false, error: 'as_of_date must not precede signal_date' }, 400)
  }

  const [
    { loadCanonicalScreenerRunIds, loadHistoricalScreenerArtifactEvidence },
    { auditHistoricalSelectionEvidenceRecoveryPreflight },
  ] = await Promise.all([
    import('../lib/historicalScreenerArtifactEvidence'),
    import('../lib/historicalSelectionEvidenceRecoveryPreflight'),
  ])
  const canonicalRunIds = await loadCanonicalScreenerRunIds(c.env, asOfDate)
  const producerRunId = canonicalRunIds[signalDate]
  if (!producerRunId) {
    return c.json({
      success: false,
      signal_date: signalDate,
      as_of_date: asOfDate,
      status: 'unavailable',
      write_canonical: false,
      error: 'canonical_screener_run_missing',
    }, 409)
  }
  const artifactEvidence = await loadHistoricalScreenerArtifactEvidence(
    c.env,
    signalDate,
    producerRunId,
  )
  const preflight = await auditHistoricalSelectionEvidenceRecoveryPreflight(
    databaseForDataDomain(c.env, 'learning'),
    { signalDate, producerRunId, asOfDate, artifactEvidence },
  )
  return c.json({
    success: true,
    mode: 'read_only_preflight',
    signal_date: signalDate,
    as_of_date: asOfDate,
    ...preflight,
  })
})

adminWriteRoutes.post('/api/admin/strategy/route-backfill/eligibility', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    as_of_date?: string
    start_date?: string
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const asOfDate = body.as_of_date ?? c.req.query('as_of_date') ?? twToday()
  const startDate = body.start_date ?? c.req.query('start_date') ?? undefined
  const dryRun = body.dry_run !== false
  if (!/^\d{4}-\d{2}-\d{2}$/.test(asOfDate)) {
    return c.json({ success: false, error: 'valid as_of_date is required' }, 400)
  }
  if (startDate && (!/^\d{4}-\d{2}-\d{2}$/.test(startDate) || startDate > asOfDate)) {
    return c.json({ success: false, error: 'start_date must be a valid date not after as_of_date' }, 400)
  }
  if (!dryRun && c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      success: false,
      error: 'Strategy route eligibility audit requires header X-Confirm-Strategy-Learning: true',
      hint: 'Run dry_run first. This only refreshes eligibility receipts; it never changes weights, recommendations, or thresholds.',
    }, 400)
  }

  const [
    { auditStrategyRouteBackfillEligibility },
    { loadCanonicalScreenerRunIds },
  ] = await Promise.all([
    import('../lib/strategyRouteBackfillEligibility'),
    import('../lib/historicalScreenerArtifactEvidence'),
  ])
  const canonicalRunIds = await loadCanonicalScreenerRunIds(c.env, asOfDate)
  const rows = await auditStrategyRouteBackfillEligibility(
    databaseForDataDomain(c.env, 'learning'),
    asOfDate,
    {
      startDate,
      persist: !dryRun,
      canonicalRunIds,
    },
  )
  if (rows.length === 0) {
    return c.json({
      success: false,
      mode: dryRun ? 'dry_run' : 'persisted',
      as_of_date: asOfDate,
      start_date: startDate ?? null,
      error: 'canonical_route_eligibility_rows_missing',
      rows: [],
    }, 409)
  }
  return c.json({
    success: true,
    mode: dryRun ? 'dry_run' : 'persisted',
    as_of_date: asOfDate,
    start_date: startDate ?? null,
    counts: {
      total: rows.length,
      eligible: rows.filter((row) => row.status === 'eligible').length,
      unavailable: rows.filter((row) => row.status === 'unavailable').length,
      pending_maturity: rows.filter((row) => row.status === 'pending_maturity').length,
    },
    rows,
  })
})

adminWriteRoutes.post('/api/admin/strategy/redundancy/backfill', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    start_date?: string
    end_date?: string
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const startDate = body.start_date ?? c.req.query('start_date') ?? twToday()
  const endDate = body.end_date ?? c.req.query('end_date') ?? startDate
  const dryRun = body.dry_run !== false
  if (!/^\d{4}-\d{2}-\d{2}$/.test(startDate) || !/^\d{4}-\d{2}-\d{2}$/.test(endDate) || startDate > endDate) {
    return c.json({ error: 'valid start_date/end_date are required' }, 400)
  }
  const spanDays = Math.floor((Date.parse(`${endDate}T00:00:00Z`) - Date.parse(`${startDate}T00:00:00Z`)) / 86_400_000)
  if (!Number.isFinite(spanDays) || spanDays > 31) {
    return c.json({ error: 'strategy redundancy backfill range must be <= 31 calendar days' }, 400)
  }
  if (!dryRun && c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Strategy redundancy backfill requires header X-Confirm-Strategy-Learning: true',
      hint: 'Run dry_run first. This writes PIT evidence only and never changes strategy weights or recommendations.',
    }, 400)
  }

  const opsDb = databaseForDataDomain(c.env, 'ops')
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const canonicalRows = await opsDb.prepare(`
    SELECT substr(logical_run_key, 10, 10) AS signal_date, run_id
      FROM canonical_run_heads
     WHERE logical_run_key LIKE 'screener:%:TW:production:market_screener'
       AND substr(logical_run_key, 10, 10) BETWEEN ? AND ?
  `).bind(startDate, endDate).all<{ signal_date: string; run_id: string }>()
  const canonicalRunByDate = new Map(
    (canonicalRows.results ?? []).map((row) => [row.signal_date, row.run_id]),
  )
  const formalMatureCompatibility = buildStrategyFormalMatureCompatibilitySql('mr')
  const dateRows = await learningDb.prepare(buildStrategyRedundancyBackfillDatesSql(formalMatureCompatibility)).bind(
    JSON.stringify(Object.fromEntries(canonicalRunByDate)),
    startDate,
    endDate,
    ...formalMatureCompatibility.binds,
  ).all<{ signal_date: string; producer_run_id: string }>()
  const dates = (dateRows.results ?? [])
    .filter((row) => canonicalRunByDate.get(row.signal_date) === row.producer_run_id)
    .map((row) => row.signal_date)
  const {
    prepareStrategyRedundancyBackfill,
    rebuildStrategyRedundancyArtifactForDate,
  } = await import('../lib/marketScreener')
  const results: Array<Record<string, unknown>> = []
  for (const date of dates) {
    try {
      if (dryRun) {
        const result = await prepareStrategyRedundancyBackfill(c.env, date)
        results.push({ ...result, payload: undefined, status: 'eligible' })
      } else {
        const result = await rebuildStrategyRedundancyArtifactForDate(c.env, date)
        results.push({
          ...result,
          payload: undefined,
          status: result.status,
        })
      }
    } catch (error) {
      results.push({
        as_of_date: date,
        status: 'blocked',
        error: error instanceof Error ? error.message.slice(0, 500) : String(error).slice(0, 500),
      })
    }
  }
  const blocked = results.filter((row) => row.status === 'blocked').length
  return c.json({
    success: dates.length > 0 && blocked === 0,
    mode: dryRun ? 'dry_run' : 'persisted',
    start_date: startDate,
    end_date: endDate,
    dates_found: dates.length,
    blocked_dates: blocked,
    results,
  })
})

adminWriteRoutes.post('/api/admin/strategy/marginal-edge-v4/refresh', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    as_of_date?: string
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const asOfDate = body.as_of_date ?? c.req.query('as_of_date') ?? twToday()
  if (c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Strategy marginal-edge refresh requires header X-Confirm-Strategy-Learning: true',
      hint: 'This persists comparison-only marginal-edge evidence with promotion disabled and never marks evening-chain complete.',
    }, 400)
  }

  const { refreshStrategyMarginalEdgeV4 } = await import('../lib/strategyMarginalEdgeV4')
  const { loadCanonicalScreenerRunIds } = await import('../lib/historicalScreenerArtifactEvidence')
  const canonicalRunIds = await loadCanonicalScreenerRunIds(c.env, asOfDate)
  const report = await refreshStrategyMarginalEdgeV4(databaseForDataDomain(c.env, 'learning'), asOfDate, {
    allowPromotion: false,
    canonicalRunIds,
  })
  return c.json({
    success: true,
    mode: 'persisted_shadow',
    as_of_date: asOfDate,
    promotion_allowed: false,
    ...report,
    note: 'Marginal-edge evidence refreshed without promotion or evening-chain scheduler mutation.',
  })
})

adminWriteRoutes.post('/api/admin/strategy/cutover-continuity-repair', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  type Body = { start_date?: string; as_of_date?: string; dry_run?: boolean }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const startDate = body.start_date ?? '2026-07-01'
  const asOfDate = body.as_of_date ?? twToday()
  const dryRun = body.dry_run !== false
  const confirmation = 'repair-learning-cutover-continuity-v1'
  if (!dryRun && c.req.header('X-Confirm-Strategy-Learning') !== confirmation) {
    return c.json({ success: false, error: 'strategy_learning_cutover_continuity_confirmation_required', required_header: 'X-Confirm-Strategy-Learning', required_value: confirmation }, 400)
  }
  const { repairStrategyLearningCutoverContinuity } = await import('../lib/strategyLearningCutoverContinuity')
  const report = await repairStrategyLearningCutoverContinuity(c.env, { startDate, asOfDate, dryRun })
  return c.json({ success: true, report, note: 'PIT continuity repair only; no retrain, threshold change, promotion, job trigger, or order submission.' })
})

adminWriteRoutes.post('/api/admin/strategy/reward-ledger/refresh', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    start_date?: string
    end_date?: string
    limit?: number
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const dryRun = body.dry_run !== false
  if (!dryRun && c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Strategy reward ledger refresh requires header X-Confirm-Strategy-Learning: true',
      hint: 'Run dry_run first. This persists strategy reward evidence only; it never changes production decisions.',
    }, 400)
  }
  const { refreshStrategyRewardLedger } = await import('../lib/strategyLearning')
  const { loadCanonicalScreenerRunIds } = await import('../lib/historicalScreenerArtifactEvidence')
  const canonicalRunIds = await loadCanonicalScreenerRunIds(c.env, body.end_date ?? twToday())
  const report = await refreshStrategyRewardLedger(databaseForDataDomain(c.env, 'learning'), {
    startDate: body.start_date,
    endDate: body.end_date,
    limit: body.limit,
    dryRun,
    canonicalRunIds,
  })
  return c.json({
    ...report,
    note: dryRun
      ? 'dry_run only; POST dry_run=false with X-Confirm-Strategy-Learning:true to persist reward ledger evidence'
      : 'Strategy reward ledger persisted; adaptive policy can consume strategy-level reward curves.',
  })
})

adminWriteRoutes.post('/api/admin/strategy/production-policy/recover', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = { date?: string; closure_date?: string; dry_run?: boolean; publication_evidence?: boolean }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const date = body.date ?? c.req.query('date') ?? twToday()
  const requestedClosureDate = body.closure_date ?? c.req.query('closure_date')
  const dryRun = body.dry_run !== false
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) {
    return c.json({ error: 'date must be YYYY-MM-DD' }, 400)
  }
  if (requestedClosureDate != null && !/^\d{4}-\d{2}-\d{2}$/.test(requestedClosureDate)) {
    return c.json({ error: 'closure_date must be YYYY-MM-DD' }, 400)
  }
  if (!dryRun && c.req.header('X-Confirm-Strategy-Production-Policy') !== 'true') {
    return c.json({
      error: 'Production policy recovery requires header X-Confirm-Strategy-Production-Policy: true',
      hint: 'This writes one immutable firewall policy row. It cannot promote strategies or submit orders.',
    }, 400)
  }

  const learningDb = databaseForDataDomain(c.env, 'learning')
  const {
    auditFormalStrategyEvidenceFrontier,
    resolveExpectedMatureSignalDate,
  } = await import('../lib/eveningChainEvidenceClosure')
  const matureSignalDate = await resolveExpectedMatureSignalDate(c.env, date)
  const formalFrontier = await auditFormalStrategyEvidenceFrontier(
    learningDb,
    databaseForDataDomain(c.env, 'ops'),
    databaseForDataDomain(c.env, 'market'),
    matureSignalDate,
  )
  if (formalFrontier.backlog.length) {
    return c.json({
      error: `formal_strategy_evidence_frontier_incomplete:${date}`,
      mature_signal_date: matureSignalDate,
      formal_backlog: formalFrontier.backlog,
    }, 409)
  }
  const closure = await learningDb.prepare(`
    SELECT signal_date, status, labeler_version, evaluation_contract_version, candidate_count, strategy_count, matrix_rows
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date<=? AND status='success'
     ORDER BY signal_date DESC
     LIMIT 1
  `).bind(matureSignalDate ?? date).first<{
    signal_date?: string
    status?: string
    labeler_version?: string
    evaluation_contract_version?: string
    candidate_count?: number | string
    strategy_count?: number | string
    matrix_rows?: number | string
  }>()
  const closureDate = String(closure?.signal_date ?? '')
  const latestFormalDate = formalFrontier.readyDates.at(-1) ?? null
  if (
    closure?.status !== 'success'
    || closure.labeler_version !== 'strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1'
    || closure.evaluation_contract_version !== 'strategy-evaluation-v2'
    || Number(closure.candidate_count ?? 0) <= 0
    || Number(closure.strategy_count ?? 0) <= 0
    || Number(closure.matrix_rows ?? 0) !== Number(closure.candidate_count) * Number(closure.strategy_count)
    || (latestFormalDate != null && closureDate !== latestFormalDate)
  ) {
    return c.json({
      error: `formal_strategy_evidence_closure_required:${date}`,
      mature_signal_date: matureSignalDate,
      latest_formal_date: latestFormalDate,
      closure,
    }, 409)
  }
  if (requestedClosureDate != null && requestedClosureDate !== closureDate) {
    return c.json({ error: `latest_formal_strategy_evidence_closure_mismatch:${requestedClosureDate}:${closureDate}`, closure }, 409)
  }

  const [{ refreshStrategyAdaptivePolicyState, listStrategySpecsForLearning }, { refreshStrategyProductionContributionPolicy }, { loadStrategyEvidenceOwnerSnapshotBefore }] = await Promise.all([
    import('../lib/strategyLearning'),
    import('../lib/strategyProductionPolicyService'),
    import('../lib/strategyEvidenceOwnerFusion'),
  ])
  const [policy, specsResult] = await Promise.all([
    refreshStrategyAdaptivePolicyState(learningDb, { date, dryRun: true }),
    listStrategySpecsForLearning(learningDb),
  ])
  const eligibleStrategyIds = policy.promotion_gate
    .filter((gate) => gate.allocation_eligible === true)
    .map((gate) => gate.strategy_id)
    .sort()
  const { strategyPolicyPublicationCutoff } = await import('../lib/strategyMetricSnapshots')
  if (body.publication_evidence === true && date > twToday()) {
    return c.json({ error: 'publication_evidence_future_date_forbidden' }, 400)
  }
  const publicationCutoffAt = body.publication_evidence === true ? strategyPolicyPublicationCutoff(date) : undefined
  const evidenceOwnerSnapshot = await loadStrategyEvidenceOwnerSnapshotBefore(learningDb, specsResult.specs, date, publicationCutoffAt)
  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      date,
      closure_date: closureDate,
      eligible_strategy_ids: eligibleStrategyIds,
      closure,
      evidence_owner_snapshot: evidenceOwnerSnapshot,
      note: 'No production policy row was written.',
    })
  }
  if (!evidenceOwnerSnapshot.integration_ready) {
    return c.json({
      error: `strategy_evidence_owner_integration_not_ready:${evidenceOwnerSnapshot.active_materialized_profile_count}/${evidenceOwnerSnapshot.active_profile_count}`,
      evidence_owner_snapshot: evidenceOwnerSnapshot,
    }, 409)
  }

  const recovered = await refreshStrategyProductionContributionPolicy(learningDb, {
    knowledgeCutoffDate: date,
    strategies: specsResult.specs,
    gates: policy.promotion_gate,
    adaptiveState: policy.policy_state,
  }, { publicationCutoffAt })
  return c.json({
    success: true,
    mode: 'persisted',
    date,
    closure_date: closureDate,
    eligible_strategy_ids: eligibleStrategyIds,
    policy_id: recovered.state.policy_id,
    policy_version: recovered.state.version,
    checksum: recovered.checksum,
    evidence_owner_checksum: recovered.evidenceFusion.checksum,
    inserted: recovered.inserted,
    note: 'One immutable production firewall row persisted; no strategy promotion or order submission occurred.',
  })
})

adminWriteRoutes.post('/api/admin/entry-model-v2/replay', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    start_date?: string
    end_date?: string
    limit?: number
    symbols?: string[]
    min_rank?: number
    max_rank?: number
    dry_run?: boolean
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const startDate = body.start_date ?? c.req.query('start_date') ?? c.req.query('date') ?? twToday()
  const endDate = body.end_date ?? c.req.query('end_date') ?? c.req.query('date') ?? startDate
  const dryRun = body.dry_run !== false
  if (!dryRun && c.req.header('X-Confirm-Entry-Model-Replay') !== 'true') {
    return c.json({
      error: 'Entry Model V2 replay persistence requires header X-Confirm-Entry-Model-Replay: true',
      hint: 'Run dry_run first. This stores replay evidence only; it never promotes entry gates, deploys, retrains, or trades.',
    }, 400)
  }

  const {
    buildEntryModelReplayReportFromD1,
    persistEntryModelReplayReport,
  } = await import('../lib/entryModelReplay')
  const report = await buildEntryModelReplayReportFromD1(databaseForDataDomain(c.env, 'core'), {
    startDate,
    endDate,
    limit: body.limit,
    symbols: Array.isArray(body.symbols) ? body.symbols : undefined,
    minRank: body.min_rank,
    maxRank: body.max_rank,
  }, databaseForDataDomain(c.env, 'market'))
  const persisted = dryRun ? null : await persistEntryModelReplayReport(databaseForDataDomain(c.env, 'learning'), report)
  return c.json({
    success: true,
    mode: dryRun ? 'dry_run' : 'persisted',
    persisted,
    report,
    note: dryRun
      ? 'dry_run only; POST dry_run=false with X-Confirm-Entry-Model-Replay:true to persist replay evidence'
      : 'Entry Model V2 replay report persisted; promotion gate remains evidence-only until explicit production approval.',
  })
})

adminWriteRoutes.post('/api/admin/strategy/neutral-sentiment-relabel', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type Body = {
    signal_dates?: unknown
    signal_date?: unknown
    dry_run?: boolean
    mode?: 'relabel' | 'restore'
    restore_payload?: import('../lib/strategyNeutralRelabel').NeutralRelabelRestorePayload
    restore_r2_key?: string
  }
  const body = await c.req.json<Body>().catch(() => ({} as Body))
  const mode = body.mode ?? 'relabel'
  if (mode !== 'relabel' && mode !== 'restore') {
    return c.json({ success: false, error: `invalid mode: ${String(mode)}; expected 'relabel' or 'restore'` }, 400)
  }

  const rawDates = Array.isArray(body.signal_dates)
    ? body.signal_dates
    : typeof body.signal_date === 'string' && body.signal_date.trim()
      ? [body.signal_date]
      : []
  const signalDates = [...new Set(rawDates.map((item) => String(item ?? '').trim()).filter(Boolean))]
  if (!signalDates.length) {
    return c.json({ success: false, error: 'signal_dates must be a non-empty array of YYYY-MM-DD dates (max 5)' }, 400)
  }
  if (signalDates.length > 5) {
    return c.json({
      success: false,
      error: `signal_dates exceeds max 5 per request (received ${signalDates.length})`,
    }, 400)
  }
  if (signalDates.some((date) => !/^\d{4}-\d{2}-\d{2}$/.test(date))) {
    return c.json({ success: false, error: 'every entry in signal_dates must match YYYY-MM-DD' }, 400)
  }
  if (mode === 'restore' && signalDates.length !== 1) {
    return c.json({ success: false, error: 'restore mode accepts exactly 1 signal_date per request' }, 400)
  }

  const dryRun = body.dry_run !== false
  if (!dryRun && c.req.header('X-Confirm-Strategy-Learning') !== 'true') {
    return c.json({
      error: 'Strategy neutral-sentiment relabel/restore requires header X-Confirm-Strategy-Learning: true',
      hint: 'Run dry_run first. Non-dry-run mutates learning strategy_label_matrix_v4, selection_reference_snapshots_v1 labeler, and 0193 strategy_decision_log.',
    }, 400)
  }

  const {
    isLearningWriteFreezeWindowTw,
    isNeutralRelabelBelowFloorReport,
    runStrategyNeutralRelabelForDate,
    runStrategyNeutralRestoreForDate,
  } = await import('../lib/strategyNeutralRelabel')

  if (!dryRun) {
    const testNowMs = Number((c.env as unknown as Record<string, unknown>).__TEST_NOW_MS)
    const now = Number.isFinite(testNowMs) ? new Date(testNowMs) : new Date()
    const freeze = isLearningWriteFreezeWindowTw(now)
    if (freeze.frozen) {
      return c.json({
        success: false,
        error: 'learning_write_freeze_window',
        tw_time: freeze.twTime,
        window: 'TW 01:00-07:00',
        hint: 'Non-dry-run neutral-sentiment relabel/restore is blocked during TW 01:00-07:00 to avoid colliding with scheduled learning batch writes (v5 rebuild / retention drain).',
      }, 409)
    }
  }

  if (mode === 'restore') {
    const signalDate = signalDates[0]
    if (dryRun) {
      const report = await runStrategyNeutralRestoreForDate(c.env, {
        signalDate,
        dryRun: true,
        restorePayload: body.restore_payload,
        restoreR2Key: body.restore_r2_key,
      })
      return c.json({
        success: report.ok,
        mode: 'dry_run',
        operation: 'restore',
        signal_dates: signalDates,
        day: report,
        note: 'Preview only; no strategy evidence was mutated.',
      }, report.ok ? 200 : 400)
    }
    const runId = `strategy-neutral-restore-${signalDate}-${Date.now().toString(36)}`
    if (!body.restore_payload && typeof body.restore_r2_key === 'string' && body.restore_r2_key.trim()) {
      await c.env.UPDATE_QUEUE.sendBatch([{
        body: {
          type: 'strategy_neutral_relabel' as const,
          cursor: 0,
          triggerTime: signalDate,
          runId: `${runId}:${signalDate}`,
          neutralRelabelMode: 'restore' as const,
          neutralRelabelRestoreR2Key: body.restore_r2_key.trim(),
        },
      }])
      return c.json({
        success: true,
        mode: 'queued',
        operation: 'restore',
        run_id: runId,
        queued_dates: signalDates,
        note: 'Restore job queued on durable owner (1 message = 1 day).',
      }, 202)
    }
    const report = await runStrategyNeutralRestoreForDate(c.env, {
      signalDate,
      dryRun: false,
      runId,
      restorePayload: body.restore_payload,
      restoreR2Key: body.restore_r2_key,
    })
    return c.json({
      success: report.ok,
      mode: 'restored',
      operation: 'restore',
      run_id: runId,
      day: report,
    }, report.ok ? 200 : 400)
  }

  if (dryRun) {
    const days = []
    for (const signalDate of signalDates) {
      days.push(await runStrategyNeutralRelabelForDate(c.env, { signalDate, dryRun: true }))
    }
    const belowFloorDates = days
      .filter((day) => isNeutralRelabelBelowFloorReport(day))
      .map((day) => day.signal_date)
    const totals = {
      days: days.length,
      ok_days: days.filter((day) => day.ok && !day.aborted).length,
      below_floor_days: belowFloorDates.length,
      aborted_days: days.filter((day) => (day.aborted || !day.ok) && !isNeutralRelabelBelowFloorReport(day)).length,
      chunk_count: days.reduce((sum, day) => sum + day.chunk_count, 0),
      r2_read_bytes: days.reduce((sum, day) => sum + day.r2_read_bytes, 0),
      recomputed_cells: days.reduce((sum, day) => sum + day.recomputed_cells, 0),
      s0193_newly_evaluable: days.reduce((sum, day) => sum + day.s0193_newly_evaluable, 0),
      s0193_new_hits: days.reduce((sum, day) => sum + day.s0193_new_hits, 0),
      other_strategy_diffs: days.reduce((sum, day) => sum + day.other_strategy_diffs, 0),
      selected_symbols_changed: days.reduce((sum, day) => sum + day.selection_delta.selected_symbols_changed, 0),
      estimated_write_rows: days.reduce((sum, day) => sum + day.estimated_write_rows.total, 0),
    }
    return c.json({
      success: days.length > 0 && totals.aborted_days === 0 && totals.ok_days > 0,
      mode: 'dry_run',
      operation: 'relabel',
      signal_dates: signalDates,
      below_floor_dates: belowFloorDates,
      totals,
      days,
      note: 'Preview only; no strategy evidence or evening-chain status was mutated.',
    })
  }

  const runId = `strategy-neutral-relabel-${signalDates[0]}-${Date.now().toString(36)}`
  await c.env.UPDATE_QUEUE.sendBatch(signalDates.map((signalDate) => ({
    body: {
      type: 'strategy_neutral_relabel' as const,
      cursor: 0,
      triggerTime: signalDate,
      runId: `${runId}:${signalDate}`,
      neutralRelabelMode: 'relabel' as const,
    },
  })))
  return c.json({
    success: true,
    mode: 'queued',
    operation: 'relabel',
    run_id: runId,
    queued_dates: signalDates,
    note: 'Each signal_date was queued on the durable owner (1 message = 1 day); max 7 relabeled dates per night to stay within V5 drain budget.',
  }, 202)
})

const ARTIFACT_DIGEST_PATH_RE = /^walk_forward\/w\d+\/hmm_detector\.joblib$/
const ARTIFACT_DIGEST_GENERATION_RE = /^[0-9]+$/
const ARTIFACT_DIGEST_SHA256_RE = /^[0-9a-f]{64}$/
const ARTIFACT_DIGEST_ALLOWED_KINDS = new Set(['walk_forward_hmm'])
const ARTIFACT_DIGEST_ALLOWED_REGISTERED_BY = new Set(['modal', 'controller', 'm1c'])

adminWriteRoutes.get('/api/admin/artifact-digests', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const artifactPath = String(c.req.query('path') ?? '').trim()
  const generation = String(c.req.query('generation') ?? '').trim()
  if (!ARTIFACT_DIGEST_PATH_RE.test(artifactPath) || !ARTIFACT_DIGEST_GENERATION_RE.test(generation)) {
    return c.json({ error: 'invalid_artifact_digest_query' }, 400)
  }

  const opsDb = databaseForDataDomain(c.env, 'ops')
  const row = await opsDb.prepare(
    `SELECT sha256, artifact_kind, source_ref, registered_by, created_at
     FROM artifact_expected_digests_v1
     WHERE artifact_path = ? AND generation = ?`,
  ).bind(artifactPath, generation).first<{
    sha256: string
    artifact_kind: string
    source_ref: string
    registered_by: string
    created_at: string
  }>()

  if (!row) {
    return c.json({ error: 'artifact_digest_not_found' }, 404)
  }
  return c.json({
    sha256: row.sha256,
    artifact_kind: row.artifact_kind,
    source_ref: row.source_ref,
    registered_by: row.registered_by,
    created_at: row.created_at,
  }, 200)
})

adminWriteRoutes.post('/api/admin/artifact-digests', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  let rawBody: unknown
  try {
    rawBody = await c.req.json()
  } catch {
    return c.json({ error: 'invalid_json_body' }, 400)
  }
  if (!rawBody || typeof rawBody !== 'object' || Array.isArray(rawBody)) {
    return c.json({ error: 'invalid_request_body' }, 400)
  }
  const body = rawBody as Record<string, unknown>

  const artifactPath = typeof body.artifact_path === 'string' ? body.artifact_path.trim() : ''
  const generation = typeof body.generation === 'string' ? body.generation.trim() : ''
  const sha256 = typeof body.sha256 === 'string' ? body.sha256.trim() : ''
  const artifactKind = typeof body.artifact_kind === 'string' ? body.artifact_kind.trim() : ''
  const sourceRef = typeof body.source_ref === 'string' ? body.source_ref.trim() : ''
  const registeredBy = typeof body.registered_by === 'string' ? body.registered_by.trim() : ''

  if (!ARTIFACT_DIGEST_PATH_RE.test(artifactPath)) {
    return c.json({ error: 'invalid_artifact_path' }, 400)
  }
  if (!ARTIFACT_DIGEST_GENERATION_RE.test(generation)) {
    return c.json({ error: 'invalid_generation' }, 400)
  }
  if (!ARTIFACT_DIGEST_SHA256_RE.test(sha256)) {
    return c.json({ error: 'invalid_sha256' }, 400)
  }
  if (!ARTIFACT_DIGEST_ALLOWED_KINDS.has(artifactKind)) {
    return c.json({ error: 'invalid_artifact_kind' }, 400)
  }
  if (!sourceRef || sourceRef.length > 256) {
    return c.json({ error: 'invalid_source_ref' }, 400)
  }
  if (!ARTIFACT_DIGEST_ALLOWED_REGISTERED_BY.has(registeredBy)) {
    return c.json({ error: 'invalid_registered_by' }, 400)
  }

  const opsDb = databaseForDataDomain(c.env, 'ops')
  const inserted = await opsDb.prepare(
    `INSERT OR IGNORE INTO artifact_expected_digests_v1
       (artifact_path, generation, sha256, artifact_kind, source_ref, registered_by)
     VALUES (?, ?, ?, ?, ?, ?)`,
  ).bind(artifactPath, generation, sha256, artifactKind, sourceRef, registeredBy).run()

  if (Number(inserted.meta?.changes ?? 0) > 0) {
    return c.json({
      status: 'created',
      artifact_path: artifactPath,
      generation,
      sha256,
      artifact_kind: artifactKind,
      source_ref: sourceRef,
      registered_by: registeredBy,
    }, 201)
  }

  const existing = await opsDb.prepare(
    `SELECT sha256, artifact_kind, source_ref, registered_by, created_at
     FROM artifact_expected_digests_v1
     WHERE artifact_path = ? AND generation = ?`,
  ).bind(artifactPath, generation).first<{
    sha256: string
    artifact_kind: string
    source_ref: string
    registered_by: string
    created_at: string
  }>()

  if (!existing) {
    return c.json({ error: 'artifact_digest_persist_failed' }, 500)
  }
  if (existing.sha256 === sha256) {
    return c.json({
      status: 'exists',
      artifact_path: artifactPath,
      generation,
      sha256: existing.sha256,
      artifact_kind: existing.artifact_kind,
      source_ref: existing.source_ref,
      registered_by: existing.registered_by,
    }, 200)
  }
  return c.json({
    error: 'artifact_digest_conflict',
    artifact_path: artifactPath,
    generation,
  }, 409)
})
