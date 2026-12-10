import { Hono } from 'hono'
import { twToday } from '../lib/dateUtils'
import { requireServiceToken } from '../lib/auth'
// Promotion still reads the legacy source (unchanged behaviour); moving it to
// Learning is the separate group C change awaiting Wei.
import { requireLegacyDatabase } from '../lib/legacyDatabase'
import type { Bindings, Variables } from '../types'

export const adminConfigWorkflowRoutes = new Hono<{ Bindings: Bindings; Variables: Variables }>()

adminConfigWorkflowRoutes.get('/api/admin/config/snapshots', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const { listSnapshots } = await import('../lib/tradingConfig')
  const limit = Math.max(1, Math.min(100, Number(c.req.query('limit')) || 20))
  const snapshots = await listSnapshots(c.env.KV, limit)
  return c.json({ success: true, count: snapshots.length, snapshots })
})

adminConfigWorkflowRoutes.get('/api/admin/config/snapshots/:id{.+}', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const { getSnapshot } = await import('../lib/tradingConfig')
  const id = c.req.param('id')
  if (!id || !id.startsWith('trading:config:snapshot:')) {
    return c.json({ error: 'snapshot id must start with trading:config:snapshot:' }, 400)
  }

  const snap = await getSnapshot(c.env.KV, id)
  if (!snap) return c.json({ error: 'snapshot not found (expired or never existed)' }, 404)
  return c.json({ success: true, id, ...snap })
})

adminConfigWorkflowRoutes.post('/api/admin/config/restore', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<{
    snapshot_id?: string
    dry_run?: boolean
    reason?: string
  }>().catch(() => null)
  if (!body?.snapshot_id) {
    return c.json({ error: 'Body requires { snapshot_id, dry_run?, reason? }' }, 400)
  }

  const dryRun = body.dry_run !== false
  const { getSnapshot, getTradingConfig, invalidateConfigCache, setTradingConfig } = await import('../lib/tradingConfig')
  const { diffConfig, summarizeDiff } = await import('../lib/configDiff')

  const target = await getSnapshot(c.env.KV, body.snapshot_id)
  if (!target) return c.json({ error: 'snapshot not found (expired or never existed)' }, 404)

  const current = await getTradingConfig(c.env.KV)
  const diff = diffConfig(current, target.config)

  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      snapshot_id: body.snapshot_id,
      target_pushed_at: target.pushed_at,
      target_source: target.meta.source,
      diff_summary: summarizeDiff(diff),
      diff,
      hint: 'Re-POST with dry_run=false + header X-Confirm-Restore: true to apply.',
    })
  }

  if (c.req.header('X-Confirm-Restore') !== 'true') {
    return c.json({
      error: 'Real restore requires header X-Confirm-Restore: true',
      hint: 'Run with dry_run=true first to preview diff, then re-POST with header.',
    }, 400)
  }

  const latestTarget = await getSnapshot(c.env.KV, body.snapshot_id)
  if (!latestTarget) return c.json({ error: 'restore target vanished mid-operation' }, 409)
  const { preserveStrategyGovernanceBlock } = await import('../lib/strategyGovernanceConfig')
  const nextConfig = await preserveStrategyGovernanceBlock(c.env.KV, latestTarget.config)
  let result: { snapshotId: string | null; skipped: boolean }
  try {
    result = await setTradingConfig(c.env.KV, nextConfig, {
      source: 'restore',
      push_id: body.snapshot_id,
    })
  } catch (error: any) {
    const detail = error instanceof Error ? error.message : String(error)
    if (detail.startsWith('trading_config_owner_guard:')) {
      return c.json({ error: 'trading_config_owner_guard', detail }, 409)
    }
    throw error
  }
  invalidateConfigCache()

  const auditKey = `audit:config-restore:${twToday()}`
  await c.env.KV.put(auditKey, JSON.stringify({
    restored_from: body.snapshot_id,
    new_snapshot_id: result.snapshotId,
    skipped: result.skipped,
    reason: body.reason ?? null,
    diff_summary: summarizeDiff(diff),
    restored_at: new Date().toISOString(),
  }), { expirationTtl: 90 * 86400 })

  return c.json({
    success: true,
    mode: 'restored',
    restored_from: body.snapshot_id,
    new_snapshot_id: result.snapshotId,
    skipped: result.skipped,
    audit_key: auditKey,
    diff_summary: summarizeDiff(diff),
  })
})

adminConfigWorkflowRoutes.get('/api/admin/config/sandbox', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const { listSandbox } = await import('../lib/tradingConfig')
  const limit = Math.max(1, Math.min(50, Number(c.req.query('limit')) || 20))
  const source = c.req.query('source') || undefined
  const entries = await listSandbox(c.env.KV, limit, source)
  return c.json({ success: true, count: entries.length, source_filter: source ?? null, entries })
})

adminConfigWorkflowRoutes.get('/api/admin/config/sandbox/:id{.+}', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const id = c.req.param('id')
  if (!id || !id.startsWith('trading:config:sandbox:')) {
    return c.json({ error: 'sandbox id must start with trading:config:sandbox:' }, 400)
  }

  const { getSandboxEntry } = await import('../lib/tradingConfig')
  const entry = await getSandboxEntry(c.env.KV, id)
  if (!entry) return c.json({ error: 'sandbox entry not found (expired or never existed)' }, 404)
  return c.json({ success: true, id, ...entry })
})

adminConfigWorkflowRoutes.post('/api/admin/config/promote', async (c) => {
  const authError = await requireServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<{
    sandbox_id?: string
    dry_run?: boolean
    reason?: string
    candidate_id?: string
    promotion_packet_id?: string
  }>().catch(() => null)
  if (!body?.sandbox_id) {
    return c.json({ error: 'Body requires { sandbox_id, dry_run?, reason? }' }, 400)
  }

  const dryRun = body.dry_run !== false
  const {
    buildChampionTradingConfig,
    getSandboxEntry,
    getTradingConfig,
    invalidateConfigCache,
    setTradingConfig,
    validateTradingConfig,
  } = await import('../lib/tradingConfig')
  const { preserveRiskOwnerFields } = await import('../lib/configPromotionOwners')
  const { diffConfig, summarizeDiff } = await import('../lib/configDiff')

  const sandbox = await getSandboxEntry(c.env.KV, body.sandbox_id)
  if (!sandbox) return c.json({ error: 'sandbox entry not found (expired or never existed)' }, 404)

  const currentRaw = await c.env.KV.get('trading:config', 'json') as Record<string, any> | null
  const current = await getTradingConfig(c.env.KV)
  const preview = preserveRiskOwnerFields(currentRaw, sandbox.config)
  const previewValidationErrors = validateTradingConfig(buildChampionTradingConfig(preview.config))
  const diff = diffConfig(current, preview.config)

  if (dryRun) {
    return c.json({
      success: true,
      mode: 'dry_run',
      sandbox_id: body.sandbox_id,
      sandbox_source: sandbox.source,
      sandbox_pushed_at: sandbox.pushed_at,
      preserved_owner_fields: preview.preserved,
      validation_errors: previewValidationErrors,
      diff_summary: summarizeDiff(diff),
      diff,
      hint: 'Re-POST with dry_run=false + header X-Confirm-Prod: true to promote.',
    })
  }

  if (c.req.header('X-Confirm-Prod') !== 'true') {
    return c.json({
      error: 'Real promote requires header X-Confirm-Prod: true',
      hint: 'Run with dry_run=true first to preview diff.',
    }, 400)
  }

  const {
    PRODUCTION_OVERRIDE_HEADER,
    isExplicitProductionOverride,
    recordProductionOverride,
    validatePromotionPacketForProd,
  } = await import('../lib/parameterCandidateRegistry')
  const evidenceValidation = await validatePromotionPacketForProd(requireLegacyDatabase(c.env, 'parameter_candidate_promotion'), {
    candidateId: body.candidate_id,
    promotionPacketId: body.promotion_packet_id,
  })
  const override = isExplicitProductionOverride(
    c.req.header(PRODUCTION_OVERRIDE_HEADER),
    body.reason,
  )
  if (!evidenceValidation.ok && !override) {
    return c.json({
      error: 'parameter_candidate_evidence_required',
      detail: evidenceValidation.error,
      candidate_id: evidenceValidation.candidate_id ?? body.candidate_id ?? null,
      promotion_packet_id: evidenceValidation.promotion_packet_id ?? body.promotion_packet_id ?? null,
      hint: 'Provide the PASS candidate promotion packet, or use an explicit audited production override.',
    }, 409)
  }
  const overrideAudit = override
    ? await recordProductionOverride(requireLegacyDatabase(c.env, 'parameter_candidate_promotion'), {
      route: '/api/admin/config/promote',
      reason: String(body.reason),
      actor: 'service_token',
      candidateId: body.candidate_id ?? evidenceValidation.candidate_id ?? null,
      promotionPacketId: body.promotion_packet_id ?? evidenceValidation.promotion_packet_id ?? null,
      detail: { sandbox_id: body.sandbox_id },
    })
    : null

  const latestSandbox = await getSandboxEntry(c.env.KV, body.sandbox_id)
  if (!latestSandbox) return c.json({ error: 'sandbox entry vanished mid-operation' }, 409)
  const latestCurrentRaw = await c.env.KV.get('trading:config', 'json') as Record<string, any> | null
  const ownerPreserved = preserveRiskOwnerFields(latestCurrentRaw, latestSandbox.config)
  const { preserveStrategyGovernanceBlock } = await import('../lib/strategyGovernanceConfig')
  const nextConfig = await preserveStrategyGovernanceBlock(c.env.KV, ownerPreserved.config)
  const validationErrors = validateTradingConfig(buildChampionTradingConfig(nextConfig))
  if (validationErrors.length > 0) {
    return c.json({
      error: 'promote_config_invalid',
      errors: validationErrors,
      preserved_owner_fields: ownerPreserved.preserved,
    }, 409)
  }
  let result: { snapshotId: string | null; skipped: boolean }
  try {
    result = await setTradingConfig(c.env.KV, nextConfig, {
      source: `promote:${latestSandbox.source}`,
      push_id: body.sandbox_id,
    })
  } catch (error: any) {
    const detail = error instanceof Error ? error.message : String(error)
    if (detail.startsWith('trading_config_owner_guard:')) {
      return c.json({ error: 'trading_config_owner_guard', detail }, 409)
    }
    throw error
  }
  invalidateConfigCache()

  const auditKey = `audit:config-promote:${twToday()}`
  await c.env.KV.put(auditKey, JSON.stringify({
    promoted_from: body.sandbox_id,
    source: sandbox.source,
    new_snapshot_id: result.snapshotId,
    skipped: result.skipped,
    reason: body.reason ?? null,
    candidate_id: evidenceValidation.candidate_id ?? body.candidate_id ?? null,
    promotion_packet_id: evidenceValidation.promotion_packet_id ?? body.promotion_packet_id ?? null,
    production_override_audit: overrideAudit,
    preserved_owner_fields: ownerPreserved.preserved,
    diff_summary: summarizeDiff(diff),
    promoted_at: new Date().toISOString(),
  }), { expirationTtl: 90 * 86400 })

  return c.json({
    success: true,
    mode: 'promoted',
    promoted_from: body.sandbox_id,
    new_snapshot_id: result.snapshotId,
    skipped: result.skipped,
    audit_key: auditKey,
    candidate_id: evidenceValidation.candidate_id ?? body.candidate_id ?? null,
    promotion_packet_id: evidenceValidation.promotion_packet_id ?? body.promotion_packet_id ?? null,
    production_override_audit: overrideAudit,
    preserved_owner_fields: ownerPreserved.preserved,
    diff_summary: summarizeDiff(diff),
  })
})
