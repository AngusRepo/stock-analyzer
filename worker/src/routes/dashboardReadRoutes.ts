import { Hono } from 'hono'
import { readStockModelSignals } from '../lib/retentionPredictionsReader'
import { twToday } from '../lib/dateUtils'
import { requireAdminOrServiceToken } from '../lib/auth'
import { controllerJson } from '../lib/controllerClient'
import type { Bindings, Variables } from '../types'
import { buildDashboardV4ChartPacket } from '../lib/dashboardV4Contract'
import { readMarketRegimeState } from '../lib/marketRegimeState'
import { readV41DataRuntimeStatus } from '../lib/v41DataRuntime'
import { databaseForDataDomain, databaseForTable } from '../lib/dataDomainRegistry'
import {
  freezeFlowRouting,
  routedQueryFirst,
  type DualSqlSpec,
} from '../lib/pgNativeRouting'

export const DASHBOARD_BACKTEST_LATEST_SQL: DualSqlSpec = {
  id: 'research.dashboard.backtest_latest',
  d1Sql: 'SELECT * FROM backtest_results ORDER BY run_date DESC, created_at DESC LIMIT 1',
  pgSql: 'SELECT * FROM research.backtest_results ORDER BY run_date DESC, created_at DESC NULLS LAST LIMIT 1',
}

export const DASHBOARD_MC_LATEST_SQL: DualSqlSpec = {
  id: 'research.dashboard.mc_latest',
  d1Sql: 'SELECT * FROM monte_carlo_results ORDER BY run_date DESC, created_at DESC LIMIT 1',
  pgSql: 'SELECT * FROM research.monte_carlo_results ORDER BY run_date DESC, created_at DESC NULLS LAST LIMIT 1',
}

export const DASHBOARD_PBO_ATTEMPT_SQL: DualSqlSpec = {
  id: 'research.dashboard.pbo_latest_attempt',
  d1Sql: `
      SELECT
        a.attempt_id,
        a.run_date,
        a.source,
        a.status,
        a.n_partitions,
        a.observed_trades,
        a.required_trades,
        a.source_provenance_json,
        a.pbo_result_id,
        a.production_effect,
        a.created_at,
        p.pbo AS numeric_pbo,
        p.n_combinations AS numeric_n_combinations,
        p.n_oos_negative AS numeric_n_oos_negative,
        p.oos_mean_return AS numeric_oos_mean_return,
        p.is_mean_return AS numeric_is_mean_return,
        p.degradation AS numeric_degradation,
        p.go_live_verdict AS numeric_go_live_verdict,
        p.verdict_reason AS numeric_verdict_reason
      FROM pbo_attempt_receipts a
      LEFT JOIN pbo_results p ON p.id = a.pbo_result_id
      ORDER BY a.run_date DESC, a.created_at DESC, a.attempt_id DESC
      LIMIT 1
    `,
  pgSql:
    'SELECT a.attempt_id, a.run_date, a.source, a.status, a.n_partitions, ' +
    'a.observed_trades, a.required_trades, a.source_provenance_json, a.pbo_result_id, ' +
    'a.production_effect, a.created_at, p.pbo AS numeric_pbo, ' +
    'p.n_combinations AS numeric_n_combinations, p.n_oos_negative AS numeric_n_oos_negative, ' +
    'p.oos_mean_return AS numeric_oos_mean_return, p.is_mean_return AS numeric_is_mean_return, ' +
    'p.degradation AS numeric_degradation, p.go_live_verdict AS numeric_go_live_verdict, ' +
    'p.verdict_reason AS numeric_verdict_reason ' +
    'FROM research.pbo_attempt_receipts a ' +
    'LEFT JOIN research.pbo_results p ON p.id = a.pbo_result_id ' +
    'ORDER BY a.run_date DESC, a.created_at DESC NULLS LAST, a.attempt_id DESC LIMIT 1',
}

export const DASHBOARD_PBO_LATEST_SQL: DualSqlSpec = {
  id: 'research.dashboard.pbo_latest_result',
  d1Sql: `SELECT id, run_date, source, n_partitions, n_combinations, n_trades, pbo,
              n_oos_negative, oos_mean_return, is_mean_return, degradation,
              go_live_verdict, verdict_reason, created_at
         FROM pbo_results
        ORDER BY run_date DESC, created_at DESC
        LIMIT 1`,
  pgSql:
    'SELECT id, run_date, source, n_partitions, n_combinations, n_trades, pbo, ' +
    'n_oos_negative, oos_mean_return, is_mean_return, degradation, ' +
    'go_live_verdict, verdict_reason, created_at ' +
    'FROM research.pbo_results ORDER BY run_date DESC, created_at DESC NULLS LAST LIMIT 1',
}

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared tables: core.stocks, market.stock_prices, paper.paper_execution_events,
// market.sector_flow, paper.decision_logs (all read-only).
export const DASHBOARD_STOCK_IDENTITY_PG_SQL =
  'SELECT id, symbol, name, market, sector FROM core.stocks WHERE id = $1'

export const DASHBOARD_STOCK_PRICES_PG_SQL =
  'SELECT date, open, high, low, close, volume FROM market.stock_prices WHERE stock_id = $1 AND date >= $2 ORDER BY date ASC'

export const DASHBOARD_PAPER_PREVIEW_EVENTS_PG_SQL = `
  SELECT event_type, status, reason, detail_json, created_at
  FROM paper.paper_execution_events
  WHERE symbol = $1
    AND event_type IN ('finlab_preview', 'finlab_execution_preview')
    AND status IN ('blocked', 'warning', 'error')
  ORDER BY created_at DESC, id ASC
  LIMIT 50
`

export const DASHBOARD_SECTOR_FLOW_BY_SECTOR_PG_SQL = `
  SELECT date, sector, classification, total_net, foreign_net, trust_net
  FROM market.sector_flow
  WHERE sector = $1
  ORDER BY date DESC, classification DESC NULLS LAST, id DESC
  LIMIT $2
`

export const DASHBOARD_DECISION_LOGS_BY_DATE_PG_SQL =
  'SELECT * FROM paper.decision_logs WHERE date = $1 ORDER BY total_score DESC NULLS LAST, id ASC'

import {
  ARCHIVED_STATUS_LABEL,
  loadDrainedDatasetArchiveStatus,
} from '../lib/retentionArchivedDisplay'
import { paperDomainDatabase } from '../lib/paperDomainDatabase'
import { readThroughWorkerCache, requestWaitUntil, shouldBypassWorkerReadCache, workerReadCacheHeaders, workerReadCacheKey } from '../lib/workerReadCache'

export const dashboardReadRoutes = new Hono<{ Bindings: Bindings; Variables: Variables }>()

function navReadDate(value: string | undefined): string | null {
  const date = value ?? twToday()
  return /^\d{4}-\d{2}-\d{2}$/.test(date) && Number.isFinite(Date.parse(date))
    && new Date(date).toISOString().slice(0, 10) === date && date <= twToday() ? date : null
}

dashboardReadRoutes.get('/api/dashboard/v4/nav/comparisons', async c => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  c.header('Cache-Control', 'no-store, max-age=0')
  const date = navReadDate(c.req.query('date'))
  if (!date) return c.json({ error: 'invalid_date' }, 400)
  const { readPairedNav } = await import('../lib/pairedNavReadModel')
  return c.json(await readPairedNav(databaseForDataDomain(c.env, 'learning'), date))
})

dashboardReadRoutes.get('/api/dashboard/v4/strategy-ab/recommendations', async c => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  c.header('Cache-Control', 'no-store, max-age=0')
  const date = navReadDate(c.req.query('date'))
  if (!date) return c.json({ error: 'invalid_date' }, 400)
  const { readStrategyAbRecommendations } = await import('../lib/strategyAbRecommendations')
  return c.json(await readStrategyAbRecommendations(c.env, date))
})

dashboardReadRoutes.post('/api/admin/strategy-ab/research-recommendations', async c => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const raw = await c.req.text()
  if (new TextEncoder().encode(raw).length > 64 * 1024) return c.json({ error: 'packet_too_large' }, 413)
  const { validateResearchRecommendations } = await import('../lib/strategyAbRecommendations')
  let packet
  try { packet = validateResearchRecommendations(JSON.parse(raw)) }
  catch { return c.json({ error: 'invalid_strategy_ab_research_packet' }, 400) }
  if (!navReadDate(packet.date)) return c.json({ error: 'invalid_date' }, 400)
  const { writeEvidenceArtifact } = await import('../lib/artifactLifecycle')
  const artifact = await writeEvidenceArtifact(c.env, {
    domain: 'strategy-ab-recommendations', businessDate: packet.date,
    producerRunId: `research-ab:${packet.date}:${packet.source_checksums!.allocation_context}`,
    retentionClass: 'ten_year_cold_archive', schemaVersion: packet.schema_version,
    payload: { ...packet }, rowCount: packet.A.picks.length + packet.B.picks.length,
    metadata: { production_effect: false, nav_maturity_credit: 0, scope: packet.scope },
  })
  await c.env.KV.put(`strategy-ab:recommendations:${packet.date}`, JSON.stringify({ r2_key: artifact.r2_key, checksum: artifact.checksum }))
  return c.json({ status: 'archived', artifact_id: artifact.artifact_id, production_effect: false, nav_maturity_credit: 0 })
})

dashboardReadRoutes.get('/api/dashboard/v4/nav/comparisons/:pairId', async c => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  c.header('Cache-Control', 'no-store, max-age=0')
  const date = navReadDate(c.req.query('date')), pair = c.req.param('pairId')
  if (!date || !/^[a-f0-9]{64}$/.test(pair)) return c.json({ error: 'invalid_nav_query' }, 400)
  const { readNavComparison } = await import('../lib/navTradingRoom')
  return c.json(await readNavComparison(databaseForDataDomain(c.env, 'learning'), pair, date))
})

function parseDashboardId(s: string | undefined | null): number | null {
  const n = Number.parseInt(s ?? '', 10)
  return Number.isFinite(n) && n > 0 ? n : null
}

function parseDashboardPosInt(s: string | undefined | null, fallback: number, max: number): number {
  const n = Number.parseInt(s ?? '', 10)
  if (!Number.isFinite(n) || n <= 0) return fallback
  return Math.min(n, max)
}

function isStateSpaceOverlay(name: string, model: Record<string, any>): boolean {
  return (
    name === 'KalmanFilter' ||
    name === 'MarkovSwitching' ||
    model.model_type === 'state_space_overlay' ||
    model.balance_family === 'state_space'
  )
}

dashboardReadRoutes.get('/api/dashboard/v4/stocks/:id/chart', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const id = parseDashboardId(c.req.param('id'))
  if (!id) return c.json({ error: 'invalid_stock_id' }, 400)

  const days = parseDashboardPosInt(c.req.query('days'), 180, 720)
  const since = new Date(Date.now() - days * 86400000).toISOString().slice(0, 10)
  const stock = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT id, symbol, name, market, sector FROM stocks WHERE id=?',
  ).bind(id).first<any>()
  if (!stock) return c.json({ error: 'stock_not_found' }, 404)

  const signalLimit = parseDashboardPosInt(c.req.query('signals'), 80, 300)
  const flowLimit = parseDashboardPosInt(c.req.query('flow'), 90, 300)

  const [prices, signals, regimeState, dataQuality, previewEvents, finlabDiff, sectorFlow, finlabAlertArchive] = await Promise.all([
    databaseForDataDomain(c.env, 'market').prepare(
      'SELECT date, open, high, low, close, volume FROM stock_prices WHERE stock_id=? AND date>=? ORDER BY date',
    ).bind(id, since).all<any>().then((r) => r.results ?? []),
    readStockModelSignals(c.env, id, signalLimit) as Promise<any[]>,
    readMarketRegimeState(c.env.KV).catch(() => null),
    import('../lib/dataQualityMonitor')
      .then(({ buildDataQualityReport }) => buildDataQualityReport(c.env, { date: c.req.query('date') }))
      .catch(() => ({ overall: 'unknown', checks: [] })),
    paperDomainDatabase(c.env).prepare(`
      SELECT event_type, status, reason, detail_json, created_at
      FROM paper_execution_events
      WHERE symbol=?
        AND event_type IN ('finlab_preview', 'finlab_execution_preview')
        AND status IN ('blocked', 'warning', 'error')
      ORDER BY created_at DESC
      LIMIT 50
    `).bind(stock.symbol).all<any>().then((r) => r.results ?? []).catch(() => []),
    c.env.KV.get('finlab:v4:latest_diff', 'json')
      .then((raw: any) => Array.isArray(raw?.rows) ? raw.rows : [])
      .catch(() => []),
    stock.sector
      ? databaseForDataDomain(c.env, 'market').prepare(`
          SELECT date, sector, classification, total_net, foreign_net, trust_net
          FROM sector_flow
          WHERE sector=?
          ORDER BY date DESC
          LIMIT ?
        `).bind(stock.sector, flowLimit).all<any>().then((r) => r.results ?? [])
      : Promise.resolve([]),
    loadDrainedDatasetArchiveStatus(
      databaseForDataDomain(c.env, 'ops'),
      'paper_process_hot_v1',
      'paper_execution_events',
      since,
    ).catch(() => ({ archived: false, status_label: null, archived_before_date: null })),
  ])

  const packet = buildDashboardV4ChartPacket({
    stock,
    priceRows: prices,
    modelSignals: signals,
    regimeState: regimeState as any,
    sectorFlowRows: sectorFlow,
    dataQuality: dataQuality as any,
    finlabDiffRows: finlabDiff as any[],
    previewEvents,
  })
  return c.json({
    ...packet,
    ...(finlabAlertArchive.archived || (previewEvents.length === 0 && finlabAlertArchive.archived_before_date)
      ? {
          finlab_alert_history_archived: true,
          finlab_alert_history_status_label: ARCHIVED_STATUS_LABEL,
          finlab_alert_history_archived_before_date: finlabAlertArchive.archived_before_date,
        }
      : {}),
  })
})

dashboardReadRoutes.get('/api/dashboard/v4/data-runtime/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
  return c.json(await readV41DataRuntimeStatus(
    databaseForDataDomain(c.env, 'market'),
    databaseForDataDomain(c.env, 'ops'),
    date,
  ))
})

dashboardReadRoutes.get('/api/dashboard/v4/expected-return/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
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
  return c.json({ date, serving, candidates, maturity })
})

dashboardReadRoutes.get('/api/dashboard/v4/pipeline/maturity', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return c.json({ error: 'invalid_date' }, 400)
  const { buildPipelineDecisionMaturityPacket } = await import('../lib/pipelineDecisionMaturity')
  // ~12 s and ~1.4 MB per build (Grok 11/25; ~20 learning/market reads, one up to 4.2 s).
  // /pipeline polled it every minute per open tab. Maturity evidence moves with the evening
  // chain and label jobs, so one shared 5-minute copy serves every viewer; ?fresh=1 rebuilds.
  const ttlSeconds = 300
  const cached = await readThroughWorkerCache(c.env.KV, workerReadCacheKey('pipeline:maturity:v2', { date }),
    () => buildPipelineDecisionMaturityPacket(c.env, date), {
      ttlSeconds,
      bypass: shouldBypassWorkerReadCache(c.req.query('fresh')),
      // A packet built while a sub-read failed is served once, never shared for 5 minutes.
      cacheable: (packet) => !packet.source_query_error_count,
      waitUntil: requestWaitUntil(c),
    })
  for (const [name, value] of Object.entries(workerReadCacheHeaders(cached, ttlSeconds))) c.header(name, value)
  c.header('Cache-Control', 'no-store, max-age=0')
  return c.json(cached.value)
})

dashboardReadRoutes.get('/api/dashboard/v4/pipeline/ev-calibration', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  const date = twToday()
  const { readPipelineEvCalibration } = await import('../lib/pipelineEvCalibration')
  // 只在盤後變：5 日標籤約 TW 22:15 寫入、新 R33 計畫約 23:30。快取以台北日期為 key、2 小時，
  // 最壞是新到期的一天晚 2 小時出現；每次重建 5 類唯讀查詢（約 25 份計畫 payload 展開）。
  // Worker 在 workers.dev，Cache API 不是有效快取（見 workerReadCache.ts），沿用共用的記憶體＋KV 讀取快取。
  const ttlSeconds = 7200
  const cached = await readThroughWorkerCache(c.env.KV, workerReadCacheKey('pipeline:ev-calibration:v1', { date }),
    () => readPipelineEvCalibration(c.env, date), {
      ttlSeconds,
      bypass: shouldBypassWorkerReadCache(c.req.query('fresh')),
      waitUntil: requestWaitUntil(c),
    })
  for (const [name, value] of Object.entries(workerReadCacheHeaders(cached, ttlSeconds))) c.header(name, value)
  c.header('Cache-Control', 'no-store, max-age=0')
  return c.json(cached.value)
})

dashboardReadRoutes.get('/api/backtest/latest', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const routing = await freezeFlowRouting(c.env, ['research'])
  const row = await routedQueryFirst({
    domain: 'research',
    db: databaseForDataDomain(c.env, 'research'),
    routing,
    sql: DASHBOARD_BACKTEST_LATEST_SQL,
  })
  return c.json(row ?? null)
})

dashboardReadRoutes.get('/api/backtest/monte-carlo', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const routing = await freezeFlowRouting(c.env, ['research'])
  const row = await routedQueryFirst({
    domain: 'research',
    db: databaseForDataDomain(c.env, 'research'),
    routing,
    sql: DASHBOARD_MC_LATEST_SQL,
  })
  return c.json(row ?? null)
})

dashboardReadRoutes.get('/api/observability/decisions', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
  const { results } = await databaseForTable(c.env, 'decision_logs').prepare(
    'SELECT * FROM decision_logs WHERE date=? ORDER BY total_score DESC'
  ).bind(date).all()
  return c.json({ date, decisions: results ?? [] })
})

dashboardReadRoutes.get('/api/observability/model-health', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const date = c.req.query('date') ?? twToday()
  try {
    const lineage = await controllerJson<any>(c.env, '/model_pool/lineage', { timeoutMs: 30_000 })
    const models = Object.entries(lineage?.models ?? {})
      .filter(([modelName, raw]) => !isStateSpaceOverlay(modelName, raw as Record<string, any>))
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([modelName, raw]) => {
        const model = raw as Record<string, any>
        const ic = model.ic_4w_avg ?? model.rolling_ic ?? null
        const sourceOfTruth = lineage?.source_of_truth ?? 'model_champion_pointers/model_artifact_registry'
        return {
          date,
          model_name: modelName,
          lifecycle_status: model.status ?? 'unknown',
          lifecycle_weight: model.weight_mult ?? 1,
          ic_mean: ic,
          ic_4w_avg: model.ic_4w_avg ?? null,
          rolling_ic: model.rolling_ic ?? null,
          last_ic_status: model.last_ic_status ?? null,
          last_ic_root_cause: model.last_ic_root_cause ?? model.lifecycle_diagnosis?.root_cause ?? null,
          last_ic_sample_count: model.last_ic_sample_count ?? 0,
          last_ic_error: model.last_ic_error ?? model.lifecycle_diagnosis?.error ?? null,
          lifecycle_diagnosis: model.lifecycle_diagnosis ?? null,
          serving_owner: model.serving_owner ?? null,
          serving_artifact_id: model.serving_artifact_id ?? null,
          serving_block_reason: model.serving_block_reason ?? null,
          target_semantic_version: model.target_semantic_version ?? null,
          offline_gate_decision: model.offline_gate_decision ?? null,
          live_gate_status: model.live_gate_status ?? null,
          weekly_ic_count: Array.isArray(model.weekly_ic) ? model.weekly_ic.length : 0,
          metadata_exists: model.metadata_exists ?? null,
          drift_detected: Number(model.consecutive_negative_weeks ?? 0) > 0 ? 1 : 0,
          created_at: lineage?.last_updated ?? new Date().toISOString(),
          source_of_truth: sourceOfTruth,
        }
      })
    return c.json({ date, models, source_of_truth: lineage?.source_of_truth ?? 'model_champion_pointers/model_artifact_registry', last_updated: lineage?.last_updated ?? null })
  } catch (e: any) {
    return c.json({
      date,
      models: [],
      source_of_truth: 'model_champion_pointers/model_artifact_registry',
      error: 'd1_champion_pool_unavailable',
      warning: e?.message ?? String(e),
    }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/status', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  try {
    return c.json(await controllerJson<any>(c.env, '/model_pool/status', { timeoutMs: 60_000 }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e) }, 502)
  }
})

// view=summary (first paint) | evidence&snapshot=<id> (same observation) | full (legacy shape,
// default: unchanged direct controller read, never cached, for the pre-split frontend).
// Summary: ?fresh=1 starts a new observation (Refresh button, after a promotion);
// ?revalidate=<stale id> is the page's background refresh of a stale snapshot (accepts a newer
// fresh snapshot or a peer observation in this isolate before starting its own).
dashboardReadRoutes.get('/api/model-pool/workbench', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  c.header('Cache-Control', 'private, no-store')
  const view = c.req.query('view') ?? 'full'
  if (!['summary', 'evidence', 'full'].includes(view)) return c.json({ error: 'invalid_view' }, 400)
  if (view === 'full') {
    try {
      return c.json(await controllerJson<any>(c.env, '/model_pool/workbench', { timeoutMs: 60_000 }))
    } catch (e: any) {
      return c.json({ status: 'error', error: e?.message ?? String(e) }, 502)
    }
  }
  const snapshot = await import('../lib/modelPoolWorkbenchSnapshot')
  try {
    if (view === 'evidence') {
      const id = c.req.query('snapshot') ?? ''
      const found = await snapshot.loadModelPoolWorkbenchSnapshotById(c.env.KV, id)
      // The summary's snapshot expired or was replaced: the page re-reads the summary.
      if (!found) return c.json({ status: 'error', error: 'model_pool_snapshot_expired', snapshot_id: id }, 409)
      return c.json({ snapshot: found.meta, ...snapshot.modelPoolWorkbenchEvidence(found.payload) })
    }
    const revalidateParam = c.req.query('revalidate') ?? ''
    const revalidate = /^[a-f0-9]{24}$/.test(revalidateParam) ? revalidateParam : null
    const loaded = await snapshot.loadModelPoolWorkbenchSnapshot(
      c.env.KV,
      () => controllerJson<any>(c.env, '/model_pool/workbench', { timeoutMs: 120_000 }),
      {
        mode: shouldBypassWorkerReadCache(c.req.query('fresh')) ? 'fresh' : revalidate ? 'revalidate' : 'cached',
        staleId: revalidate,
        waitUntil: requestWaitUntil(c),
      },
    )
    c.header('X-SV-Cache', loaded.meta.cache)
    c.header('X-SV-Cache-Age', String(loaded.meta.age_seconds))
    // A degraded observation is not stored, so its evidence half cannot be read by id later:
    // it travels inline with this summary.
    const evidence = loaded.meta.degraded ? snapshot.modelPoolWorkbenchEvidence(loaded.payload) : null
    return c.json({
      snapshot: loaded.meta,
      ...snapshot.modelPoolWorkbenchSummary(loaded.payload),
      ...(evidence ? { selection: evidence.selection, promotion_queue: evidence.promotion_queue } : {}),
    })
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e) }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/lineage', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  try {
    return c.json(await controllerJson<any>(c.env, '/model_pool/lineage', { timeoutMs: 60_000 }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e), models: {}, events: [] }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/artifact_registry', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const params = new URLSearchParams()
  for (const key of ['model_name', 'state', 'candidate_type', 'limit']) {
    const value = c.req.query(key)
    if (value) params.set(key, value)
  }
  const qs = params.toString()

  try {
    return c.json(await controllerJson<any>(c.env, `/model_pool/artifact_registry${qs ? `?${qs}` : ''}`, { timeoutMs: 60_000 }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e), artifacts: [] }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/artifact_registry/selection', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const params = new URLSearchParams()
  for (const key of ['model_name', 'limit']) {
    const value = c.req.query(key)
    if (value) params.set(key, value)
  }
  const qs = params.toString()

  try {
    return c.json(await controllerJson<any>(c.env, `/model_pool/artifact_registry/selection${qs ? `?${qs}` : ''}`, { timeoutMs: 60_000 }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e), models: {} }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/artifact_registry/promotion_queue', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const params = new URLSearchParams()
  for (const key of ['model_name', 'limit']) {
    const value = c.req.query(key)
    if (value) params.set(key, value)
  }
  const qs = params.toString()

  try {
    return c.json(await controllerJson<any>(c.env, `/model_pool/artifact_registry/promotion_queue${qs ? `?${qs}` : ''}`, { timeoutMs: 60_000 }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e), queue: [] }, 502)
  }
})

dashboardReadRoutes.post('/api/model-pool/artifact_registry/promotion_controller', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  try {
    const body = await c.req.json().catch(() => ({}))
    return c.json(await controllerJson<any>(c.env, '/model_pool/artifact_registry/promotion_controller', {
      method: 'POST',
      jsonBody: body,
      timeoutMs: 30_000,
    }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e) }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/overview', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
  try {
    return c.json(await controllerJson<any>(c.env, '/model_pool/overview', { timeoutMs: 60_000 }))
  } catch {
    return c.json({ status: 'unavailable', error: 'Model pool overview unavailable' }, 502)
  }
})

dashboardReadRoutes.get('/api/model-pool/artifact_registry/champion_pointers', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const params = new URLSearchParams()
  for (const key of ['model_name', 'limit']) {
    const value = c.req.query(key)
    if (value) params.set(key, value)
  }
  const qs = params.toString()

  try {
    return c.json(await controllerJson<any>(c.env, `/model_pool/artifact_registry/champion_pointers${qs ? `?${qs}` : ''}`, { timeoutMs: 60_000 }))
  } catch (e: any) {
    return c.json({ status: 'error', error: e?.message ?? String(e), models: {} }, 502)
  }
})

dashboardReadRoutes.get('/api/backtest/pbo', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError

  const routing = await freezeFlowRouting(c.env, ['research'])
  const db = databaseForDataDomain(c.env, 'research')
  const [attemptRow, latestNumericResult] = await Promise.all([
    routedQueryFirst<Record<string, any>>({
      domain: 'research',
      db,
      routing,
      sql: DASHBOARD_PBO_ATTEMPT_SQL,
    }),
    routedQueryFirst<Record<string, any>>({
      domain: 'research',
      db,
      routing,
      sql: DASHBOARD_PBO_LATEST_SQL,
    }),
  ])

  let latestAttempt: Record<string, any> | null = null
  if (attemptRow) {
    let sourceProvenance: Record<string, any> | null = null
    try {
      const parsed = JSON.parse(String(attemptRow.source_provenance_json || '{}'))
      sourceProvenance = parsed && typeof parsed === 'object' ? parsed : null
    } catch {
      sourceProvenance = null
    }
    const numericResult = attemptRow.pbo_result_id == null
      ? null
      : {
          id: attemptRow.pbo_result_id,
          pbo: attemptRow.numeric_pbo,
          n_combinations: attemptRow.numeric_n_combinations,
          n_oos_negative: attemptRow.numeric_n_oos_negative,
          oos_mean_return: attemptRow.numeric_oos_mean_return,
          is_mean_return: attemptRow.numeric_is_mean_return,
          degradation: attemptRow.numeric_degradation,
          go_live_verdict: attemptRow.numeric_go_live_verdict,
          verdict_reason: attemptRow.numeric_verdict_reason,
        }
    latestAttempt = {
      attempt_id: attemptRow.attempt_id,
      run_date: attemptRow.run_date,
      source: attemptRow.source,
      status: attemptRow.status,
      n_partitions: attemptRow.n_partitions,
      observed_trades: attemptRow.observed_trades,
      required_trades: attemptRow.required_trades,
      source_provenance: sourceProvenance,
      pbo_result_id: attemptRow.pbo_result_id,
      production_effect: Boolean(attemptRow.production_effect),
      created_at: attemptRow.created_at,
      numeric_result: numericResult,
    }
  }

  return c.json({
    status: 'ok',
    latest_attempt: latestAttempt,
    latest_numeric_result: latestNumericResult ?? null,
  })
})
