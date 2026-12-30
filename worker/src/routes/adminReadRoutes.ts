import { Hono } from 'hono'
import { twToday } from '../lib/dateUtils'
import { requireAdminOrServiceToken } from '../lib/auth'
import { DATASET_SNAPSHOT_COLD_READ_ERROR } from '../lib/retentionDatasetSnapshotCold'
import { activeDataDomains, databaseForDataDomain } from '../lib/dataDomainRegistry'
import { verifiedDataDomainControlPlaneDatabase } from '../lib/legacyDatabase'
import type { Bindings, Variables } from '../types'

export const adminReadRoutes = new Hono<{ Bindings: Bindings; Variables: Variables }>()
const STRATEGY_LEARNING_READ_CACHE_TTL_SECONDS = 600

adminReadRoutes.get('/api/scheduler/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const [{ getSchedulerStatus }, { obsRecentRead }] = await Promise.all([
    import('../lib/schedulerStatus'),
    import('../lib/obsRecentReads'),
  ])
  // Always read fresh; the result is kept so a /obs UI poll can reuse it for up to 30s.
  const status = await obsRecentRead(`scheduler:${twToday()}`, () => getSchedulerStatus(c.env), { reuse: false })
  return c.json(status)
})

adminReadRoutes.get('/api/admin/data-quality/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const [{ buildDataQualityReport }, { obsRecentRead }] = await Promise.all([
    import('../lib/dataQualityMonitor'),
    import('../lib/obsRecentReads'),
  ])
  const date = c.req.query('date')
  return c.json(await obsRecentRead(
    `data_quality:${date ?? `expected:${twToday()}`}`,
    () => buildDataQualityReport(c.env, { date }),
    { reuse: c.req.query('cache') === 'ui' },
  ))
})

adminReadRoutes.get('/api/admin/expected-return/serving-state', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') || twToday()
  const [
    { readCurrentExpectedReturnServingState },
    { inspectExpectedReturnCandidateEvidence },
    { inspectAllocatorEvMaturityCoverage },
  ] = await Promise.all([
    import('../lib/expectedReturnServingState'),
    import('../lib/expectedReturnCandidateEvidence'),
    import('../lib/allocatorEvDailyLifecycle'),
  ])
  const [serving, candidates, maturity] = await Promise.all([
    readCurrentExpectedReturnServingState(c.env, date),
    inspectExpectedReturnCandidateEvidence(databaseForDataDomain(c.env, 'learning')),
    inspectAllocatorEvMaturityCoverage(databaseForDataDomain(c.env, 'learning'), date),
  ])
  return c.json({ success: true, date, serving, candidates, maturity })
})


// D1-M3: cold-archive read failures are 503 with a stable code (details stay in the log), never a 404.
function datasetSnapshotColdReadFailed(c: any, error: unknown) {
  console.error('dataset_snapshot_cold_read_failed', error instanceof Error ? error.message.slice(0, 160) : 'unknown')
  return c.json({ success: false, error: DATASET_SNAPSHOT_COLD_READ_ERROR }, 503)
}

async function handleDatasetSnapshotList(c: any) {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { listDatasetSnapshots } = await import('../lib/datasetSnapshots')
  const filters = {
    kind: c.req.query('kind'),
    businessDate: c.req.query('date'),
    accessTier: c.req.query('access_tier') as any,
    limit: Number.parseInt(c.req.query('limit') ?? '50', 10),
  }
  const hot = await listDatasetSnapshots(c.env, filters)
  try {
    const { withColdDatasetSnapshots } = await import('../lib/retentionDatasetSnapshotCold')
    return c.json({ success: true, ...await withColdDatasetSnapshots(c.env, filters, hot) })
  } catch (error) {
    return datasetSnapshotColdReadFailed(c, error)
  }
}

async function handleDatasetSnapshotManifest(c: any) {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { getDatasetSnapshotManifest } = await import('../lib/datasetSnapshots')
  const snapshotId = c.req.param('id')
  const manifest = await getDatasetSnapshotManifest(c.env, snapshotId)
  if (manifest) return c.json({ success: true, manifest })
  try {
    const { coldDatasetSnapshotManifest } = await import('../lib/retentionDatasetSnapshotCold')
    const cold = await coldDatasetSnapshotManifest(c.env, snapshotId)
    if (cold) return c.json({ success: true, cold_archive: true, manifest: cold })
  } catch (error) {
    return datasetSnapshotColdReadFailed(c, error)
  }
  return c.json({ error: 'dataset snapshot not found' }, 404)
}

async function handleDatasetSnapshotPreview(c: any) {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { readDatasetSnapshotPreview } = await import('../lib/datasetSnapshots')
  const bytes = Number.parseInt(c.req.query('bytes') ?? `${128 * 1024}`, 10)
  let preview = await readDatasetSnapshotPreview(c.env, c.req.param('id'), bytes)
  if (preview.found === false) {
    try {
      const { coldDatasetSnapshotPreview } = await import('../lib/retentionDatasetSnapshotCold')
      preview = await coldDatasetSnapshotPreview(c.env, c.req.param('id'), bytes) ?? preview
    } catch (error) {
      return datasetSnapshotColdReadFailed(c, error)
    }
  }
  const status = preview.found === false ? 404 : 200
  return c.json({ success: status === 200, ...preview }, status as any)
}

adminReadRoutes.get('/api/admin/datasets/snapshots', handleDatasetSnapshotList)
adminReadRoutes.get('/api/admin/datasets/snapshots/:id/manifest', handleDatasetSnapshotManifest)
adminReadRoutes.get('/api/admin/datasets/snapshots/:id/preview', handleDatasetSnapshotPreview)
adminReadRoutes.get('/api/datasets/snapshots', handleDatasetSnapshotList)
adminReadRoutes.get('/api/datasets/snapshots/:id/manifest', handleDatasetSnapshotManifest)
adminReadRoutes.get('/api/datasets/snapshots/:id/preview', handleDatasetSnapshotPreview)

adminReadRoutes.get('/api/admin/datasets/retention-plan', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { D1_HOT_WINDOW_DAYS, buildDatasetRetentionPlan } = await import('../lib/datasetSnapshots')
  const businessDate = c.req.query('date') || twToday()
  const hotWindowDays = Number.parseInt(
    c.req.query('hot_window_days') ?? c.req.query('hotWindowDays') ?? `${D1_HOT_WINDOW_DAYS}`,
    10,
  )
  return c.json({
    success: true,
    plan: await buildDatasetRetentionPlan(c.env, { businessDate, hotWindowDays }),
  })
})

adminReadRoutes.get('/api/admin/datasets/audit-json-retention-plan', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { AUDIT_JSON_RETENTION_DEFAULT_DAYS, buildAuditJsonRetentionPlan } = await import('../lib/auditJsonArchive')
  const hotWindowDays = Number.parseInt(
    c.req.query('retention_days') ?? c.req.query('retentionDays') ?? `${AUDIT_JSON_RETENTION_DEFAULT_DAYS}`,
    10,
  )
  return c.json({
    success: true,
    plan: await buildAuditJsonRetentionPlan(c.env, {
      businessDate: c.req.query('date') || twToday(),
      retentionDays: hotWindowDays,
      targets: c.req.queries('target') ?? (c.req.query('targets') ? [c.req.query('targets')] : null),
    }),
  })
})

adminReadRoutes.get('/api/admin/gate/predeploy', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildDeployGateReport } = await import('../lib/deployGate')
  const date = c.req.query('date')
  const includeLiveController = c.req.query('live') === '1'
  // CD and release callers (p9_gate.ps1 sends live=1) never pass cache=ui, so their gate reads fresh.
  if (c.req.query('cache') !== 'ui' || includeLiveController) {
    return c.json(await buildDeployGateReport(c.env, { date, includeLiveController }))
  }
  const [{ obsRecentRead }, { getSchedulerStatus }, { buildDataQualityReport }] = await Promise.all([
    import('../lib/obsRecentReads'),
    import('../lib/schedulerStatus'),
    import('../lib/dataQualityMonitor'),
  ])
  return c.json(await buildDeployGateReport(c.env, { date }, {
    scheduler: obsRecentRead(`scheduler:${twToday()}`, () => getSchedulerStatus(c.env), { reuse: true }),
    dataQuality: obsRecentRead(
      `data_quality:${date ?? `expected:${twToday()}`}`,
      () => buildDataQualityReport(c.env, { date }),
      { reuse: true },
    ),
  }))
})

adminReadRoutes.get('/api/admin/observability/events', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildLiveObservabilityEventReport } = await import('../lib/observabilityEvents')
  return c.json(await buildLiveObservabilityEventReport(c.env, {
    date: c.req.query('date'),
    live: c.req.query('live') === '1',
    reuseRecent: c.req.query('cache') === 'ui',
  }))
})

adminReadRoutes.get('/api/admin/observability/evidence-clocks', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildShadowEvidenceClockReport } = await import('../lib/shadowEvidenceClocks')
  return c.json(await buildShadowEvidenceClockReport(c.env))
})

adminReadRoutes.get('/api/admin/observability/audit', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { listObservabilityAuditEvents, normalizeObservabilityAuditFilters } = await import('../lib/observabilityEvents')
  const filters = normalizeObservabilityAuditFilters({
    date: c.req.query('date'),
    severity: c.req.query('severity'),
    domain: c.req.query('domain'),
    limit: c.req.query('limit'),
  })
  return c.json({
    success: true,
    date: filters.date,
    events: await listObservabilityAuditEvents(c.env, filters),
  })
})

adminReadRoutes.get('/api/admin/observability/drilldown', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildLiveObservabilityEventReport, listObservabilityAuditEvents } = await import('../lib/observabilityEvents')
  const { buildObservabilityDrilldown } = await import('../lib/observabilityDrilldown')
  const date = c.req.query('date')
  const report = await buildLiveObservabilityEventReport(c.env, {
    date,
    live: c.req.query('live') === '1',
  })
  const auditRows = await listObservabilityAuditEvents(c.env, {
    date: date ?? report.date,
    limit: 300,
  }).catch(() => [])
  return c.json(buildObservabilityDrilldown(report, { auditRows }))
})

// Read-only egress probe for tw-news-ingest: HTTP status and announcement counts of TWSE and TPEx
// (direct and via the controller proxy) as seen from the Worker. Never reads or writes D1.
adminReadRoutes.get('/api/admin/news/tw-source-probe', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { probeTwNewsSources } = await import('../lib/twNewsIngest')
  return c.json(await probeTwNewsSources(c.env))
})

adminReadRoutes.get('/api/admin/ops/runbook', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildOpsRunbook } = await import('../lib/opsRunbook')
  return c.json(buildOpsRunbook())
})

adminReadRoutes.get('/api/admin/ops/resource-audit', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildOpsResourceAudit } = await import('../lib/opsRunbook')
  return c.json(await buildOpsResourceAudit(c.env))
})

adminReadRoutes.get('/api/admin/storage/capacity', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const {
    inspectStorageCapacityTelemetry,
    buildStorageCapacityGrowthEstimate,
    loadStorageCapacityBackfillBaselines,
  } = await import('../lib/storageCapacityTelemetry')
  const opsDb = databaseForDataDomain(c.env, 'ops')
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const today = twToday()
  const [d1Rows, capacityHistory, r2Manifest, r2Snapshots, gcsManifest, backfillBaselines] = await Promise.all([
    inspectStorageCapacityTelemetry(c.env),
    opsDb.prepare(`
      SELECT domain, binding_name, used_bytes, observed_date
        FROM storage_capacity_daily
       WHERE observed_date >= date(?, '-45 days')
         AND date(observed_at, '+8 hours') = observed_date
       ORDER BY observed_date ASC, observed_at ASC
    `).bind(today).all<{
      domain: string
      binding_name: string
      used_bytes: number
      observed_date: string
    }>(),
    opsDb.prepare(`
      SELECT COUNT(*) AS object_count, COALESCE(SUM(byte_size), 0) AS tracked_bytes
        FROM run_artifacts
       WHERE r2_key IS NOT NULL
         AND status NOT IN ('deleted', 'purged')
    `).first<{ object_count: number; tracked_bytes: number }>(),
    learningDb.prepare(`
      SELECT COUNT(DISTINCT r2_key) AS object_count,
             COALESCE(SUM(CAST(json_extract(metadata_json, '$.archived_blob_bytes') AS INTEGER)), 0)
               AS tracked_bytes
        FROM dataset_snapshots
       WHERE primary_store='r2'
         AND r2_key IS NOT NULL
         AND status='ready'
    `).first<{ object_count: number; tracked_bytes: number }>(),
    learningDb.prepare(`
      WITH tracked_components AS (
        SELECT DISTINCT
               json_extract(component.value, '$.gcs_uri') AS object_uri,
               CAST(COALESCE(json_extract(component.value, '$.bytes'), 0) AS INTEGER) AS byte_size
          FROM dataset_snapshots snapshot,
               json_each(
                 CASE
                   WHEN json_valid(snapshot.metadata_json)
                   THEN COALESCE(json_extract(snapshot.metadata_json, '$.component_meta'), '{}')
                   ELSE '{}'
                 END
               ) component
         WHERE snapshot.primary_store='gcs'
           AND snapshot.status='ready'
           AND json_extract(component.value, '$.gcs_uri') IS NOT NULL
      )
      SELECT COUNT(*) AS object_count, COALESCE(SUM(byte_size), 0) AS tracked_bytes
        FROM tracked_components
    `).first<{ object_count: number; tracked_bytes: number }>(),
    loadStorageCapacityBackfillBaselines(c.env),
  ])
  const baselineByDomain = new Map(
    (backfillBaselines.results ?? []).map((row) => [row.domain, row.baseline_after] as const),
  )
  const legacyBaseline = [...baselineByDomain.values()].sort().at(-1) ?? null
  const capacities = d1Rows.map((row) => {
    const history = (capacityHistory.results ?? [])
      .filter((point) => point.binding_name === row.binding_name)
      .map((point) => ({ observed_date: point.observed_date, used_bytes: Number(point.used_bytes) }))
    history.push({ observed_date: today, used_bytes: row.used_bytes })
    const baselineAfter = row.domain === 'legacy'
      ? legacyBaseline
      : baselineByDomain.get(row.domain) ?? null
    const estimate = buildStorageCapacityGrowthEstimate({
      currentUsedBytes: row.used_bytes,
      maxBytes: row.max_bytes,
      history,
      baselineAfter,
    })
    const previous = history
      .filter((point) => point.observed_date < today)
      .sort((a, b) => b.observed_date.localeCompare(a.observed_date))[0]
    return {
      ...row,
      previous_observed_date: previous?.observed_date ?? null,
      growth_baseline_status: estimate.status,
      growth_baseline_after: estimate.baseline_after,
      growth_observation_count: estimate.observation_count,
      required_growth_observations: estimate.required_observations,
      daily_growth_bytes: estimate.daily_growth_bytes,
      median_daily_growth_bytes: estimate.median_daily_growth_bytes,
      net_daily_growth_bytes: estimate.net_daily_growth_bytes,
      projected_days_to_warning_65pct: estimate.projected_days_to_warning_65pct,
      projected_days_to_critical_90pct: estimate.projected_days_to_critical_90pct,
      projected_days_to_max: estimate.projected_days_to_max,
    }
  })
  return c.json({
    success: true,
    schema_version: 'storage-capacity-snapshot-v2',
    mode: 'read_only',
    generated_at: new Date().toISOString(),
    forecast_policy: 'max_median_and_interval_net_daily_growth_after_domain_backfill_with_7_observation_minimum',
    d1: {
      count: capacities.length,
      expected_count: 8,
      capacities,
    },
    r2: {
      count: c.env.ARTIFACTS ? 1 : 0,
      binding_name: 'ARTIFACTS',
      tracked_object_count: Number(r2Manifest?.object_count ?? 0) + Number(r2Snapshots?.object_count ?? 0),
      tracked_bytes: Number(r2Manifest?.tracked_bytes ?? 0) + Number(r2Snapshots?.tracked_bytes ?? 0),
      utilization_pct: null,
      capacity_basis: 'no_fixed_bucket_quota',
    },
    gcs: {
      count: Number(gcsManifest?.object_count ?? 0) > 0 ? 1 : 0,
      binding_name: 'GCS_BUCKET_NAME',
      tracked_object_count: Number(gcsManifest?.object_count ?? 0),
      tracked_bytes: Number(gcsManifest?.tracked_bytes ?? 0),
      utilization_pct: null,
      capacity_basis: 'manifest_distinct_component_uri',
    },
  })
})

adminReadRoutes.get('/api/admin/strategy/specs', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { listStrategySpecsForLearning } = await import('../lib/strategyLearning')
  const { validateStrategySpec } = await import('../lib/strategySpec')
  const { STRATEGY_OWNER_BOUNDARIES } = await import('../lib/strategyOwnerFreeze')
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const { specs, source } = await listStrategySpecsForLearning(learningDb)
  return c.json({
    success: true,
    version: specs[0]?.version ?? 'strategy-spec-v1',
    mode: 'read_only',
    source,
    specs: specs.map((spec) => ({ ...spec, validation: validateStrategySpec(spec) })),
    owner_boundaries: STRATEGY_OWNER_BOUNDARIES,
  })
})
adminReadRoutes.get('/api/admin/strategy/evidence-profiles', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const [
    {
      workerReadCacheKey,
      shouldBypassWorkerReadCache,
      requestWaitUntil,
      workerReadCacheHeaders,
    },
    {
      STRATEGY_EVIDENCE_PROFILES_READ_CACHE_TTL_SECONDS,
      outcomeHorizonTargetDbLabel,
      readLatestAuthorityBridgeMetricRows,
      readOutcomeHorizonCoverage,
      readThroughWorkerCacheWithStaleFallback,
      workerReadCacheLastGoodKey,
    },
  ] = await Promise.all([
    import('../lib/workerReadCache'),
    import('../lib/strategyEvidenceProfilesRead'),
  ])

  const today = twToday()
  let degraded = false
  const cached = await readThroughWorkerCacheWithStaleFallback(
    c.env.KV,
    workerReadCacheKey('strategy:evidence-profiles:v1', { date: today }),
    async () => {
      const [
        { listStrategySpecsForLearning },
        {
          CURRENT_CANONICAL_OUTCOME_HORIZON_DAYS,
          listStrategyEvidenceProfiles,
          STRATEGY_EVIDENCE_PROFILE_VERSION,
        },
        { shadowDatabaseForDataDomain },
        { STRATEGY_ROUTE_MIN_TOTAL_DATES, STRATEGY_ROUTE_CHALLENGER_VERSION },
        { STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION },
        { loadStrategyProductionPolicyBefore },
      ] = await Promise.all([
        import('../lib/strategyLearning'),
        import('../lib/strategyEvidenceProfile'),
        import('../lib/dataDomainRegistry'),
        import('../lib/strategyRouteCalibration'),
        import('../lib/strategyEvidenceMetrics'),
        import('../lib/strategyProductionPolicyStore'),
      ])
      const learningDb = databaseForDataDomain(c.env, 'learning')
      const { specs, source } = await listStrategySpecsForLearning(learningDb)
      const runtimeSpecs = specs.filter((spec) => spec.status !== 'retired')
      const shadowLearningDb = shadowDatabaseForDataDomain(c.env, 'learning') ?? learningDb
      const targetDbLabel = outcomeHorizonTargetDbLabel(c.env)
      const [horizonCoverageResult, metricArtifactResult] = await Promise.all([
        readOutcomeHorizonCoverage(c.env.KV, shadowLearningDb, targetDbLabel),
        readLatestAuthorityBridgeMetricRows(shadowLearningDb, STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION),
      ])
      degraded = horizonCoverageResult.degraded || metricArtifactResult.degraded
      const multiHorizonCoverage = horizonCoverageResult.coverage
      const availableOutcomeHorizonDays = [...new Set([
        CURRENT_CANONICAL_OUTCOME_HORIZON_DAYS,
        ...multiHorizonCoverage.map((row) => row.horizon_days),
      ])].sort((left, right) => left - right)
      const profiles = listStrategyEvidenceProfiles(runtimeSpecs, { availableOutcomeHorizonDays })
      const [routeCalibration, loadedProductionPolicy] = await Promise.all([
        learningDb.prepare(`
          SELECT run_id, as_of_date, status, date_count, gate_json, created_at,
                 candidate_route_version
            FROM strategy_route_calibration_runs_v1
           WHERE candidate_route_version=?
           ORDER BY as_of_date DESC, created_at DESC, run_id DESC
           LIMIT 1
        `).bind(STRATEGY_ROUTE_CHALLENGER_VERSION).first<{
          run_id: string
          as_of_date: string
          status: string
          date_count: number
          candidate_route_version: string
          gate_json: string
          created_at: string
        }>(),
        loadStrategyProductionPolicyBefore(
          learningDb,
          twToday(),
          runtimeSpecs.map((spec) => spec.id),
        ).catch(() => null),
      ])
      const productionPolicyState = loadedProductionPolicy?.state
      const formalPolicy = productionPolicyState?.base_weight_source === 'adaptive_strategy_policy_v2'
        ? await learningDb.prepare(`
          SELECT policy_id, version, status, knowledge_cutoff_date,
                 lifecycle_recommendations_json, evidence_json, created_at
            FROM strategy_adaptive_policy_history_v2
           WHERE status='active'
             AND knowledge_cutoff_date=?
           ORDER BY CASE WHEN created_at=? THEN 0 ELSE 1 END, created_at DESC
           LIMIT 1
        `).bind(
          productionPolicyState.knowledge_cutoff_date,
          productionPolicyState.base_weight_run_id ?? '',
        ).first<{
          policy_id: string
          version: string
          status: string
          knowledge_cutoff_date: string
          lifecycle_recommendations_json: string
          evidence_json: string
          created_at: string
        }>()
        : null
      const parseObject = (value: string | null | undefined): Record<string, unknown> => {
        try {
          const parsed = JSON.parse(String(value ?? '{}'))
          return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
            ? parsed as Record<string, unknown>
            : {}
        } catch {
          return {}
        }
      }
      const metricArtifacts = metricArtifactResult.rows
      const metricByProfile = new Map<string, typeof metricArtifacts>()
      for (const row of metricArtifacts) {
        const key = `${row.strategy_id}|${row.strategy_version}`
        metricByProfile.set(key, [...(metricByProfile.get(key) ?? []), row])
      }
      const profilesWithMetrics = profiles.map((profile) => {
        const rows = (metricByProfile.get(`${profile.strategy_id}|${profile.strategy_version}`) ?? [])
          .filter((row) => Number(row.primary_horizon_days) === profile.primary_horizon_days)
        const byMetric = new Map(rows.map((row) => [row.metric_name, row]))
        const metricEvidence = profile.required_metrics.map((metric) => {
          const row = byMetric.get(metric)
          return row ? {
            metric, value: row.metric_value, status: row.metric_status,
            sample_count: Number(row.sample_count), mature_dates: Number(row.mature_dates),
            outcome_as_of_date: row.outcome_as_of_date, definition_version: row.definition_version,
            evidence: parseObject(row.evidence_json),
          } : {
            metric, value: null, status: 'not_materialized' as const, sample_count: 0, mature_dates: 0,
            outcome_as_of_date: null, definition_version: null, evidence: {},
          }
        })
        return {
          ...profile,
          metric_evidence: metricEvidence,
          metric_completion: {
            materialized: metricEvidence.filter((row) => row.value != null).length,
            ready: metricEvidence.filter((row) => row.status === 'ready').length,
            total: metricEvidence.length,
          },
        }
      })
      const { loadStrategyEvidenceOwnerSnapshotBefore } = await import('../lib/strategyEvidenceOwnerFusion')
      const evidenceOwnerSnapshot = await loadStrategyEvidenceOwnerSnapshotBefore(
        shadowLearningDb, runtimeSpecs, twToday(),
      )
      const activeProfiles = profiles.filter((profile) => profile.strategy_status === 'active')
      const metricReadyProfiles = profilesWithMetrics.filter((profile) => (
        profile.metric_completion.ready === profile.metric_completion.total
      )).length
      const metricMaterializedProfiles = profilesWithMetrics.filter((profile) => (
        profile.metric_completion.materialized === profile.metric_completion.total
      )).length
      const metricAsOfDate = metricArtifacts.map((row) => row.outcome_as_of_date).sort().at(-1) ?? null
      const productionEvidence = productionPolicyState?.evidence
      const productionEvidenceRecord = productionEvidence
        ? productionEvidence as unknown as Record<string, unknown>
        : {}
      const formalPolicyLineage = productionPolicyState && loadedProductionPolicy ? {
        policy_id: productionPolicyState.policy_id,
        version: productionPolicyState.version,
        status: productionPolicyState.status,
        knowledge_cutoff_date: productionPolicyState.knowledge_cutoff_date,
        strategy_weights: productionPolicyState.strategy_weights,
        positive_weight_count: productionPolicyState.evidence.positive_weight_count,
        quarantined_strategy_ids: productionPolicyState.quarantined_strategy_ids,
        candidate_ready_strategy_ids: productionPolicyState.candidate_ready_strategy_ids,
        base_weight_source: productionPolicyState.base_weight_source,
        base_weight_run_id: productionPolicyState.base_weight_run_id,
        base_policy_version: formalPolicy?.version ?? null,
        base_policy_as_of_date: formalPolicy?.knowledge_cutoff_date ?? null,
        base_policy_run_id: formalPolicy?.created_at ?? null,
        base_lifecycle_recommendations: formalPolicy
          ? parseObject(formalPolicy.lifecycle_recommendations_json)
          : null,
        owner_strategy_decisions: (() => {
          const owner = productionEvidenceRecord.evidence_owner
          if (!owner || typeof owner !== 'object' || Array.isArray(owner)) return null
          const decisions = (owner as Record<string, unknown>).strategy_decisions
          return decisions && typeof decisions === 'object' && !Array.isArray(decisions)
            ? decisions as Record<string, unknown>
            : null
        })(),
        evidence: productionPolicyState.evidence,
        checksum: loadedProductionPolicy.checksum,
        created_at: loadedProductionPolicy.created_at,
      } : null
      const storedEvidenceOwner = productionEvidenceRecord.evidence_owner
        && typeof productionEvidenceRecord.evidence_owner === 'object'
        ? productionEvidenceRecord.evidence_owner as Record<string, unknown>
        : {}
      const storedOwnerVersion = String(storedEvidenceOwner.version ?? '')
      const storedOwnerChecksum = String(storedEvidenceOwner.checksum ?? '')
      const storedOwnerLineageValid = productionEvidenceRecord.production_effect === true
        && storedOwnerVersion === 'strategy-evidence-owner-fusion-v3'
        && storedOwnerChecksum.length === 64
        && String(productionPolicyState?.base_weight_run_id ?? '').includes(`${storedOwnerVersion}:${storedOwnerChecksum}`)
      const routeDates = Number(routeCalibration?.date_count ?? 0)
      const completeHorizonCoverage = [3, 5, 10].every((horizon) => (
        multiHorizonCoverage.some((row) => row.horizon_days === horizon && (row.outcome_rows == null || row.outcome_rows > 0))
      ))
      const primaryProfilesReady = profiles.filter((profile) => (
        profile.outcome_contract_status !== 'multi_horizon_pending'
      )).length
      const requiredMultiHorizonMetrics = [...new Set(activeProfiles.flatMap((profile) => profile.required_metrics))].sort()
      const materializedMultiHorizonMetrics = [...new Set(metricArtifacts
        .filter((row) => row.metric_value != null && Number.isFinite(Number(row.metric_value)))
        .map((row) => row.metric_name))].sort()
      const missingMultiHorizonMetrics = requiredMultiHorizonMetrics.filter((metric) => !materializedMultiHorizonMetrics.includes(metric))
      const servingProductionPolicyAvailable = loadedProductionPolicy != null
      const formalOwnerIntegrated = storedOwnerLineageValid

      return {
        success: true, mode: 'read_only', source,
        schema_version: STRATEGY_EVIDENCE_PROFILE_VERSION,
        runtime_strategy_count: runtimeSpecs.length,
        profile_count: profiles.length,
        complete: profiles.length === runtimeSpecs.length,
        multi_horizon_authority: formalOwnerIntegrated ? 'formal_owner' : evidenceOwnerSnapshot.integration_ready ? 'formal_owner_input_ready' : 'shadow_only',
        multi_horizon_coverage: multiHorizonCoverage,
        coverage_source: horizonCoverageResult.coverageSource,
        coverage_as_of: horizonCoverageResult.coverageAsOf,
        lanes: {
          formal: {
            lane_id: 'formal_adaptive_policy',
            label: '正式策略政策',
            version: 'strategy-production-contribution-firewall-v3',
            status: servingProductionPolicyAvailable ? 'active' : 'unavailable',
            as_of_date: productionPolicyState?.knowledge_cutoff_date ?? null,
            base_policy_version: formalPolicy?.version ?? null,
            base_policy_as_of_date: formalPolicy?.knowledge_cutoff_date ?? null,
            production_effect: servingProductionPolicyAvailable,
            authority: 'pending_buy_and_strategy_weights',
            formal_policy_lineage: formalPolicyLineage,
          },
          threshold_route_shadow: {
            lane_id: 'strategy_threshold_route_shadow',
            label: 'Shadow A：各策略門檻與路由',
            version: routeCalibration?.candidate_route_version ?? STRATEGY_ROUTE_CHALLENGER_VERSION,
            status: routeCalibration?.status ?? 'not_materialized',
            as_of_date: routeCalibration?.as_of_date ?? null,
            mature_dates: routeDates,
            required_mature_dates: STRATEGY_ROUTE_MIN_TOTAL_DATES,
            remaining_mature_dates: Math.max(0, STRATEGY_ROUTE_MIN_TOTAL_DATES - routeDates),
            gate_results: parseObject(routeCalibration?.gate_json),
            production_effect: false,
            authority: 'comparison_only',
          },
          multi_horizon_formal: {
            lane_id: 'strategy_multi_horizon_formal_evidence',
            label: 'Multi-horizon formal evidence：策略專屬 3／5／10 日證據',
            version: STRATEGY_EVIDENCE_PROFILE_VERSION,
            status: formalOwnerIntegrated
              ? 'owner_integrated'
              : evidenceOwnerSnapshot.integration_ready
                ? 'owner_integration_ready'
                : completeHorizonCoverage ? 'outcomes_ready_metrics_materializing' : 'materializing',
            as_of_date: metricAsOfDate,
            horizon_coverage: multiHorizonCoverage,
            ready_primary_profiles: primaryProfilesReady,
            total_profiles: profiles.length,
            outcome_data_ready: completeHorizonCoverage && primaryProfilesReady === profiles.length,
            production_integration_ready: formalOwnerIntegrated,
            latest_input_integration_ready: completeHorizonCoverage
              && evidenceOwnerSnapshot.integration_ready,
            production_owner: formalOwnerIntegrated
              ? 'strategy-production-contribution-firewall-v3'
              : 'none_pending_strategy-production-contribution-firewall-v3',
            materialized_metrics: materializedMultiHorizonMetrics,
            missing_required_metrics: missingMultiHorizonMetrics,
            metric_materialized_profiles: metricMaterializedProfiles,
            metric_ready_profiles: metricReadyProfiles,
            evidence_owner_snapshot: evidenceOwnerSnapshot,
            active_policy_evidence_owner: storedEvidenceOwner,
            formal_policy_lineage: formalPolicyLineage,
            integration_effect: formalOwnerIntegrated ? 'status_aware_owner_input_active' : 'status_aware_owner_input_ready',
            production_effect: formalOwnerIntegrated,
            authority: formalOwnerIntegrated ? 'formal_owner' : 'formal_owner_input_pending_policy_closure',
          },
        },
        profiles: profilesWithMetrics.map((profile) => ({
          ...profile,
          production_authority: profile.strategy_status !== 'active'
            ? 'comparison_only'
            : formalOwnerIntegrated
              ? 'formal_owner_input_active'
              : evidenceOwnerSnapshot.integration_ready
                ? 'formal_owner_input_ready'
                : 'comparison_only',
        })),
      }
    },
    {
      ttlSeconds: STRATEGY_EVIDENCE_PROFILES_READ_CACHE_TTL_SECONDS,
      bypass: shouldBypassWorkerReadCache(c.req.query('fresh')),
      cacheable: (payload) => !degraded && payload.lanes.formal.production_effect === true,
      waitUntil: requestWaitUntil(c),
      // Fixed cross-day key (SA 12/12 decision): 24h expiry enforced via stale.as_of.
      lastGoodKey: workerReadCacheLastGoodKey(workerReadCacheKey('strategy:evidence-profiles:v1')),
    },
  )
  for (const [key, value] of Object.entries(workerReadCacheHeaders(cached, STRATEGY_EVIDENCE_PROFILES_READ_CACHE_TTL_SECONDS))) {
    c.header(key, value)
  }
  if (cached.stale) {
    c.header('X-SV-Stale', '1')
    return c.json({ ...cached.value, stale: cached.stale })
  }
  return c.json(cached.value)
})


adminReadRoutes.get('/api/admin/strategy/learning', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const rawDate = c.req.query('date')
  if (rawDate !== undefined && !/^\d{4}-\d{2}-\d{2}$/.test(rawDate)) {
    return c.json({ success: false, mode: 'read_only', error: 'invalid_date' }, 400)
  }
  const date = rawDate ?? twToday()
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const opsDb = databaseForDataDomain(c.env, 'ops')
  const [
    { buildStrategyLearningSummary },
    { loadRecordedStrategyDecisionEvidenceHealth },
    {
      workerReadCacheKey,
      shouldBypassWorkerReadCache,
      requestWaitUntil,
      workerReadCacheHeaders,
    },
    { readThroughWorkerCacheWithStaleFallback, workerReadCacheLastGoodKey },
  ] = await Promise.all([
    import('../lib/strategyLearning'),
    import('../lib/strategyDecisionEvidenceRecordedHealth'),
    import('../lib/workerReadCache'),
    import('../lib/strategyEvidenceProfilesRead'),
  ])
  const cached = await readThroughWorkerCacheWithStaleFallback(
    c.env.KV,
    workerReadCacheKey('strategy:learning:v1', { date }),
    () => buildStrategyLearningSummary(learningDb, date, {
      loadDecisionEvidenceHealth: (db, d) => loadRecordedStrategyDecisionEvidenceHealth(db, opsDb, d),
    }),
    {
      ttlSeconds: STRATEGY_LEARNING_READ_CACHE_TTL_SECONDS,
      bypass: shouldBypassWorkerReadCache(c.req.query('fresh')),
      cacheable: (summary) => (
        summary.decision_evidence_health?.latest_record_status === 'valid'
        || (
          summary.decision_evidence_health?.latest_record_status === 'missing'
          && summary.decision_evidence_health?.latest_valid_date != null
        )
      ) && summary.replacement_gate?.evidence_status !== 'unavailable',
      waitUntil: requestWaitUntil(c),
      // Fixed cross-day key for default (today) reads; explicit historical ?date= stays isolated per date.
      lastGoodKey: rawDate === undefined
        ? workerReadCacheLastGoodKey(workerReadCacheKey('strategy:learning:v1'))
        : undefined,
    },
  )
  for (const [key, value] of Object.entries(workerReadCacheHeaders(cached, STRATEGY_LEARNING_READ_CACHE_TTL_SECONDS))) {
    c.header(key, value)
  }
  if (cached.stale) {
    c.header('X-SV-Stale', '1')
    return c.json({
      success: true,
      mode: 'read_only',
      ...cached.value,
      stale: cached.stale,
    })
  }
  return c.json({
    success: true,
    mode: 'read_only',
    ...cached.value,
  })
})

adminReadRoutes.get('/api/admin/entry-model-v2/replay/latest', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { getLatestEntryModelReplayReport } = await import('../lib/entryModelReplay')
  const latest = await getLatestEntryModelReplayReport(databaseForDataDomain(c.env, 'learning'))
  return c.json({
    success: true,
    mode: 'read_only',
    latest,
  })
})

adminReadRoutes.post('/api/admin/strategy/dry-run', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  type StrategyDryRunBody = {
    date?: string
    candidates?: Array<Record<string, unknown>>
  }
  const body: StrategyDryRunBody = await c.req.json<StrategyDryRunBody>().catch(() => ({} as StrategyDryRunBody))
  const date = body.date ?? c.req.query('date') ?? twToday()
  const limit = Math.max(1, Math.min(Number.parseInt(c.req.query('limit') ?? '50', 10) || 50, 200))
  let candidates = body.candidates ?? []

  let candidateSource = 'request_body'
  const { listStrategySpecsForLearning, listStrategyLearningCandidates } = await import('../lib/strategyLearning')
  const { dryRunStrategySpec, listStrategySpecs } = await import('../lib/strategyLab')
  const learningDb = databaseForDataDomain(c.env, 'learning')
  const opsDb = databaseForDataDomain(c.env, 'ops')
  const { specs, source: specSource } = await listStrategySpecsForLearning(learningDb)
  if (!candidates.length) {
    candidates = await listStrategyLearningCandidates(opsDb, date, limit, '') as unknown as Array<Record<string, unknown>>
    candidateSource = 'screener_funnel_scoring_pass'
  }
  const runtimeSpecs = listStrategySpecs(specs)
  return c.json({
    success: true,
    mode: 'dry_run',
    date,
    source: candidateSource,
    spec_source: specSource,
    candidate_count: candidates.length,
    strategy_count: runtimeSpecs.length,
    results: runtimeSpecs.map((spec) => dryRunStrategySpec(spec, candidates as any)),
  })
})

adminReadRoutes.get('/api/admin/research/experiments', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const limit = Math.max(1, Math.min(Number.parseInt(c.req.query('limit') ?? '50', 10) || 50, 100))
  const { listResearchExperiments, buildResearchReviewPacket } = await import('../lib/researchExperimentRegistry')
  const { buildResearchEvaluationPlan } = await import('../lib/researchEvaluationPlan')
  const experiments = await listResearchExperiments(c.env.KV, limit)
  return c.json({
    success: true,
    mode: 'read_only',
    experiments: experiments.map((record) => ({
      ...record,
      review_packet: buildResearchReviewPacket(record),
      evaluation_plan: buildResearchEvaluationPlan(record),
    })),
  })
})

adminReadRoutes.get('/api/admin/research/experiments/:id/evaluation-plan', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const id = c.req.param('id')
  const { RESEARCH_EXPERIMENT_PREFIX } = await import('../lib/researchExperimentRegistry')
  const { buildResearchEvaluationPlan } = await import('../lib/researchEvaluationPlan')
  const record = await c.env.KV.get(`${RESEARCH_EXPERIMENT_PREFIX}${id}`, 'json') as any
  if (!record) return c.json({ error: 'research experiment not found' }, 404)
  return c.json({
    success: true,
    mode: 'read_only',
    plan: buildResearchEvaluationPlan(record),
  })
})

adminReadRoutes.get('/api/admin/research/experiments/:id/evaluation-runs', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const id = c.req.param('id')
  const limit = Math.max(1, Math.min(Number.parseInt(c.req.query('limit') ?? '20', 10) || 20, 50))
  const { listResearchEvaluationRunReports } = await import('../lib/researchEvaluationRunner')
  return c.json({
    success: true,
    mode: 'read_only',
    experiment_id: id,
    runs: await listResearchEvaluationRunReports(c.env.KV, id, limit),
  })
})

adminReadRoutes.get('/api/admin/research/experiments/:id/patch-handoffs', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const id = c.req.param('id')
  const limit = Math.max(1, Math.min(Number.parseInt(c.req.query('limit') ?? '10', 10) || 10, 50))
  const { listResearchPatchHandoffs } = await import('../lib/researchPatchHandoff')
  return c.json({
    success: true,
    mode: 'read_only',
    experiment_id: id,
    handoffs: await listResearchPatchHandoffs(c.env.KV, id, limit),
  })
})

adminReadRoutes.get('/api/admin/research/experiments/:id/artifact-intents', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const id = c.req.param('id')
  const limit = Math.max(1, Math.min(Number.parseInt(c.req.query('limit') ?? '10', 10) || 10, 50))
  const { listResearchArtifactIntents } = await import('../lib/researchArtifactIntent')
  return c.json({
    success: true,
    mode: 'read_only',
    experiment_id: id,
    intents: await listResearchArtifactIntents(c.env.KV, id, limit),
  })
})

adminReadRoutes.get('/api/admin/research/model-upgrade/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { buildModelUpgradeResearchStatus } = await import('../lib/modelUpgradeResearchRegistry')
  return c.json(await buildModelUpgradeResearchStatus(c.env.KV))
})

adminReadRoutes.post('/api/admin/research/gate', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const body = await c.req.json<any>().catch(() => ({}))
  const { evaluateResearchInternGate } = await import('../lib/researchInternGate')
  return c.json({
    success: true,
    mode: 'read_only',
    gate: evaluateResearchInternGate(body),
  })
})

adminReadRoutes.get('/api/admin/costs/today', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
  // cost_daily is the Ops view over cost_events (same owner as /costs/month).
  const { results } = await databaseForDataDomain(c.env, 'ops').prepare(
    `SELECT source, provider, model, calls, tokens_in_total, tokens_out_total,
            compute_sec_total, est_usd_total
     FROM cost_daily WHERE date = ? ORDER BY est_usd_total DESC`
  ).bind(date).all<any>()

  const total = (results ?? []).reduce((sum: number, row: any) => sum + (row.est_usd_total ?? 0), 0)
  return c.json({ date, total_usd: Math.round(total * 10000) / 10000, breakdown: results ?? [] })
})

adminReadRoutes.get('/api/admin/costs/month', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const opsDb = databaseForDataDomain(c.env, 'ops')
  const { results } = await opsDb.prepare(
    `SELECT source, provider, model, SUM(est_usd) AS total_usd, COUNT(*) AS calls,
            SUM(COALESCE(tokens_in, 0)) AS tokens_in, SUM(COALESCE(tokens_out, 0)) AS tokens_out
     FROM cost_events WHERE date >= date('now', '-30 days')
     GROUP BY source, provider, model ORDER BY total_usd DESC`
  ).all<any>()

  const total = (results ?? []).reduce((sum: number, row: any) => sum + (row.total_usd ?? 0), 0)
  const { results: daily } = await opsDb.prepare(
    `SELECT date, ROUND(SUM(est_usd), 4) AS total_usd
     FROM cost_events WHERE date >= date('now', '-30 days')
     GROUP BY date ORDER BY date`
  ).all<any>()

  return c.json({
    total_usd: Math.round(total * 10000) / 10000,
    by_source: results ?? [],
    by_day: daily ?? [],
  })
})

adminReadRoutes.get('/api/admin/cron-logs', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
  const { getCronLogs } = await import('../lib/schedulerRunLogger')
  const logs = await getCronLogs(c.env.KV, date)
  return c.json({ date, logs })
})

adminReadRoutes.get('/api/admin/data-domains/cutover-readiness', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const [
    { inspectDataDomainCutoverReadiness },
    { inspectLatestEveningChainClosure },
    { inspectStorageCapacityTelemetry, buildStorageCapacityGrowthEstimate, loadStorageCapacityBackfillBaselines },
    { buildDataDomainTenYearClosure, buildTenYearCapacityClosureReceipt },
  ] = await Promise.all([
    import('../lib/dataDomainCutoverReadiness'),
    import('../lib/dataDomainShadowBackfillDrain'),
    import('../lib/storageCapacityTelemetry'),
    import('../lib/dataDomainTenYearClosure'),
  ])
  const opsDb = databaseForDataDomain(c.env, 'ops')
  const [latestEveningChain, capacityRows, archivePolicyResult, capacityHistory, backfillBaselines] = await Promise.all([
    inspectLatestEveningChainClosure(c.env.KV, c.env),
    inspectStorageCapacityTelemetry(c.env),
    opsDb.prepare(
      `WITH ranked_runs AS (
         SELECT r.run_id, r.policy_id, r.status, r.completed_at,
                ROW_NUMBER() OVER (
                  PARTITION BY r.policy_id
                  ORDER BY COALESCE(r.completed_at, r.created_at) DESC, r.run_id DESC
                ) AS ordinal
           FROM data_retention_runs r
           JOIN data_retention_policies executor_policy
             ON executor_policy.policy_id=r.policy_id
          WHERE executor_policy.action='archive_scrub'
             OR r.run_id LIKE 'retention-hot-window-drain:%'
             OR r.run_id LIKE 'legacy-hot-data-retirement:%'
             OR r.run_id LIKE 'oof-hot-data-retirement:%'
       )
       SELECT p.policy_id,
              CASE WHEN r.status='success'
                         AND r.completed_at >= datetime('now', '-7 days')
                         AND (r.run_id NOT LIKE 'retention-hot-window-drain:%' OR (
                           EXISTS (SELECT 1 FROM data_retention_run_items i WHERE i.run_id=r.run_id)
                           AND NOT EXISTS (
                             SELECT 1 FROM data_retention_run_items i
                              WHERE i.run_id=r.run_id AND (i.backlog_remaining=1 OR i.status='error')
                           )
                         ))
                          AND (
                            p.action='archive_scrub'
                            OR r.run_id LIKE 'retention-hot-window-drain:%'
                            OR (p.policy_id='legacy_hot_r2_v1'
                                AND r.run_id LIKE 'legacy-hot-data-retirement:%')
                            OR (p.policy_id='oof_lineage_cold_archive_v2'
                                AND r.run_id LIKE 'oof-hot-data-retirement:%')
                          )
                   THEN 1 ELSE 0 END AS operational
         FROM data_retention_policies p
         LEFT JOIN ranked_runs r
           ON r.policy_id=p.policy_id
          AND r.ordinal=1
        WHERE p.status='active'
          AND p.action IN ('archive_scrub', 'archive_delete')
        ORDER BY p.policy_id`,
    ).all<{ policy_id: string; operational: number }>(),
    opsDb.prepare(`
      SELECT domain, binding_name, used_bytes, observed_date
        FROM storage_capacity_daily
       WHERE observed_date >= date(?, '-45 days')
         AND date(observed_at, '+8 hours') = observed_date
       ORDER BY observed_date ASC, observed_at ASC
    `).bind(twToday()).all<{
      domain: string
      binding_name: string
      used_bytes: number
      observed_date: string
    }>(),
    loadStorageCapacityBackfillBaselines(c.env),
  ])
  const baselineByDomain = new Map(
    (backfillBaselines.results ?? []).map((row) => [row.domain, row.baseline_after] as const),
  )
  const legacyBaseline = [...baselineByDomain.values()].sort().at(-1) ?? null
  const requestedDomain = c.req.query('domain')
  const readinessContext = {
    upstreamTerminalReady: latestEveningChain.terminalSuccess,
    parityNotBefore: latestEveningChain.timestamp,
    learningTargetDb: c.env.LEARNING_DB,
  }
  const controlPlaneDb = await verifiedDataDomainControlPlaneDatabase(c.env)
  const report = await inspectDataDomainCutoverReadiness(controlPlaneDb, requestedDomain, readinessContext)
  const closureReport = requestedDomain
    ? await inspectDataDomainCutoverReadiness(controlPlaneDb, null, readinessContext)
    : report
  const activeDomains = [...activeDataDomains(c.env)].sort()
  const capacityForecasts = capacityRows.map((row) => {
    const history = (capacityHistory.results ?? [])
      .filter((point) => point.binding_name === row.binding_name)
      .map((point) => ({ observed_date: point.observed_date, used_bytes: Number(point.used_bytes) }))
    history.push({ observed_date: twToday(), used_bytes: row.used_bytes })
    const baselineAfter = row.domain === 'legacy'
      ? legacyBaseline
      : baselineByDomain.get(row.domain) ?? null
    const estimate = buildStorageCapacityGrowthEstimate({
      currentUsedBytes: row.used_bytes,
      maxBytes: row.max_bytes,
      history,
      baselineAfter,
    })
    return { domain: row.domain, ...estimate }
  })
  const capacity = buildTenYearCapacityClosureReceipt({
    databases: capacityRows,
    archivePolicies: (archivePolicyResult.results ?? []).map((row) => ({
      policy_id: String(row.policy_id),
      operational: Number(row.operational) === 1,
    })),
    growthForecasts: capacityForecasts,
  })
  const { inspectLearningTenYearRetentionReadiness } = await import('../lib/learningTenYearRetentionReadiness')
  const learningRetention = await inspectLearningTenYearRetentionReadiness(
    databaseForDataDomain(c.env, 'learning'), opsDb, twToday(),
  )
  const navColdStorage = learningRetention.nav_cold_storage
  const tenYearClosure = buildDataDomainTenYearClosure({
    learningRetention,
    navColdStorage,
    activeDomains,
    strictRequested: String(c.env.MULTI_D1_STRICT ?? '').trim().toLowerCase() === 'true',
    domains: closureReport.domains,
    capacity,
  })
  return c.json({
    success: true, latest_evening_chain: latestEveningChain, ...report,
    storage_capacity: capacityRows,
    storage_capacity_forecasts: capacityForecasts,
    active_domains: activeDomains,
    strict_requested: String(c.env.MULTI_D1_STRICT ?? '').trim().toLowerCase() === 'true',
    ten_year_closure: tenYearClosure,
  })
})

adminReadRoutes.get('/api/admin/data-domains/backfill-retirement-readiness', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const { inspectDataDomainBackfillRetirementReadiness } = await import(
    '../lib/dataDomainBackfillRetirementReadiness'
  )
  return c.json(await inspectDataDomainBackfillRetirementReadiness(await verifiedDataDomainControlPlaneDatabase(c.env), c.env.KV, databaseForDataDomain(c.env, 'ops')))
})

/** Card #1045 (cloudsql-migration): PG-native SQL equivalents (additive only; D1 execution paths stay untouched). */
export const ADMIN_READ_STORAGE_CAPACITY_45D_PG_SQL = `SELECT domain, binding_name, used_bytes, observed_date
  FROM ops.storage_capacity_daily
 WHERE observed_date >= substr(sv_compat.sqlite_datetime($1, '-45 days'), 1, 10)
   AND substr(sv_compat.sqlite_datetime(observed_at, '+8 hours'), 1, 10) = observed_date
 ORDER BY observed_date ASC, observed_at ASC, domain ASC, binding_name ASC`

export const ADMIN_READ_R2_MANIFEST_SUMMARY_PG_SQL = `SELECT COUNT(*)::bigint AS object_count,
       COALESCE(SUM(byte_size), 0)::bigint AS tracked_bytes
  FROM ops.run_artifacts
 WHERE r2_key IS NOT NULL
   AND status NOT IN ('deleted', 'purged')`

export const ADMIN_READ_COSTS_TODAY_PG_SQL = `SELECT source, provider, model, calls::bigint AS calls,
       tokens_in_total::bigint AS tokens_in_total,
       tokens_out_total::bigint AS tokens_out_total,
       compute_sec_total::double precision AS compute_sec_total,
       est_usd_total::double precision AS est_usd_total
  FROM ops.cost_daily
 WHERE date = $1
 ORDER BY est_usd_total DESC NULLS LAST, source ASC, provider ASC NULLS FIRST, model ASC NULLS FIRST`

export const ADMIN_READ_COSTS_MONTH_BY_SOURCE_PG_SQL = `SELECT source, provider, model,
       SUM(est_usd)::double precision AS total_usd,
       COUNT(*)::bigint AS calls,
       SUM(COALESCE(tokens_in, 0))::bigint AS tokens_in,
       SUM(COALESCE(tokens_out, 0))::bigint AS tokens_out
  FROM ops.cost_events
 WHERE date >= to_char(((statement_timestamp() AT TIME ZONE 'UTC')::date - interval '30 days')::date, 'YYYY-MM-DD')
 GROUP BY source, provider, model
 ORDER BY total_usd DESC NULLS LAST, source ASC, provider ASC NULLS FIRST, model ASC NULLS FIRST`

export const ADMIN_READ_COSTS_MONTH_BY_DAY_PG_SQL = `SELECT date,
       ROUND(SUM(est_usd)::numeric, 4)::double precision AS total_usd
  FROM ops.cost_events
 WHERE date >= to_char(((statement_timestamp() AT TIME ZONE 'UTC')::date - interval '30 days')::date, 'YYYY-MM-DD')
 GROUP BY date
 ORDER BY date ASC`

