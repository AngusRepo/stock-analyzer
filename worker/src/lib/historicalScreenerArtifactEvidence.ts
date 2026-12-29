import type { Bindings } from '../types'
import {
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION,
} from './strategySpec'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  verifyStrategyRouteRecoveryPacket,
  type StrategyRouteRecoveryScore,
} from './strategyRouteRecoveryPacket'

export const HISTORICAL_SCREENER_ARTIFACT_SOURCE_LABELER = 'strategy-labeler-v1' as const

const SOURCE_LABELERS = [HISTORICAL_SCREENER_ARTIFACT_SOURCE_LABELER,
  STRATEGY_FORMAL_LABELER_LEGACY_VERSION, STRATEGY_FORMAL_LABELER_PRIOR_VERSION, STRATEGY_FORMAL_LABELER_VERSION] as const

export type HistoricalScreenerArtifactEvidence = {
  artifact_id: string
  artifact_checksum: string
  producer_run_id: string
  canonical_at: string
  source_labeler_version: typeof SOURCE_LABELERS[number]
  candidate_count: number
  strategy_count: number
  expected_cell_count: number
  matrix_coverage_ratio: number
  regime: 'bull' | 'bear' | 'volatile' | 'sideways' | null
  route_recovery_packet_schema: string | null
  route_recovery_packet_checksum: string | null
  route_recovery_parity_checksum: string | null
  route_recovery_candidate_count: number
  route_recovery_score_count: number
  route_recovery_artifact_id: string | null
  route_recovery_r2_key: string | null
  route_recovery_artifact_checksum: string | null
  route_recovery_packet_ready: boolean
  route_recovery_scores: StrategyRouteRecoveryScore[]
}

type ArtifactIndexRow = {
  artifact_id: string
  r2_key: string
  checksum: string
  canonical_at: string
}

export async function loadCanonicalScreenerRunIds(
  env: Pick<Bindings, 'DB' | 'OPS_DB'>,
  asOfDate: string,
): Promise<Record<string, string>> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(asOfDate)) return {}
  const opsDb = databaseForDataDomain(env as Bindings, 'ops')
  const result = await opsDb.prepare(`
    SELECT substr(logical_run_key, 10, 10) AS signal_date, run_id
      FROM canonical_run_heads
     WHERE logical_run_key LIKE 'screener:%:TW:production:market_screener'
       AND substr(logical_run_key, 10, 10) <= ?
     ORDER BY signal_date DESC
  `).bind(asOfDate).all<{ signal_date: string; run_id: string }>().catch(() => ({ results: [] }))
  return Object.fromEntries((result.results ?? [])
    .filter((row) => /^\d{4}-\d{2}-\d{2}$/.test(row.signal_date) && Boolean(row.run_id))
    .map((row) => [row.signal_date, row.run_id]))
}

function finiteInteger(value: unknown): number | null {
  const parsed = Number(value)
  return Number.isInteger(parsed) && parsed > 0 ? parsed : null
}

function normalizeRegime(value: unknown): HistoricalScreenerArtifactEvidence['regime'] {
  const normalized = String(value ?? '').trim().toLowerCase()
  if (normalized.startsWith('bull')) return 'bull'
  if (normalized.startsWith('bear')) return 'bear'
  if (normalized.startsWith('volatile')) return 'volatile'
  if (normalized.startsWith('sideway')) return 'sideways'
  return null
}

async function sha256(body: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(body))
  return `sha256:${[...new Uint8Array(digest)].map((value) => value.toString(16).padStart(2, '0')).join('')}`
}

export async function loadHistoricalScreenerArtifactEvidence(
  env: Pick<Bindings, 'DB' | 'OPS_DB' | 'ARTIFACTS'>,
  signalDate: string,
  producerRunId: string,
): Promise<HistoricalScreenerArtifactEvidence | null> {
  if (!env.ARTIFACTS || !/^\d{4}-\d{2}-\d{2}$/.test(signalDate) || !producerRunId) return null
  const opsDb = databaseForDataDomain(env as Bindings, 'ops')
  const row = await opsDb.prepare(`
    SELECT a.artifact_id, a.r2_key, a.checksum, p.canonical_at
      FROM pipeline_runs p
      JOIN run_artifacts a ON a.producer_run_id=p.run_id
     WHERE p.run_id=? AND p.business_date=? AND p.domain='screener'
       AND p.canonical_at IS NOT NULL
       AND a.domain='screener_funnel' AND a.status='ready'
       AND a.schema_version='screener-funnel-evidence-index-v1'
       AND a.payload_deleted_at IS NULL
     ORDER BY a.created_at DESC
     LIMIT 1
  `).bind(producerRunId, signalDate).first<ArtifactIndexRow>().catch(() => null)
  if (!row?.r2_key || !row.checksum || !row.canonical_at) return null

  const object = await (env.ARTIFACTS as any).get(row.r2_key).catch(() => null)
  if (!object) return null
  const body = await object.text().catch(() => '')
  if (!body || await sha256(body) !== row.checksum) return null

  let manifest: any
  try {
    manifest = JSON.parse(body)
  } catch {
    return null
  }
  const strategyPool = manifest?.payload?.payload_header?.metadata?.strategyCandidatePool
  const telemetry = strategyPool?.layer1_telemetry ?? strategyPool?.telemetry ?? {}
  const sourceLabeler = String(
    strategyPool?.strategy_labeler_version ?? telemetry?.strategy_labeler_version ?? '',
  ).trim()
  const candidateCount = finiteInteger(
    strategyPool?.strategy_matrix_candidate_count ?? telemetry?.strategy_matrix_candidate_count,
  )
  const strategyCount = finiteInteger(
    strategyPool?.strategy_matrix_strategy_count ?? telemetry?.strategy_matrix_strategy_count,
  )
  const expectedCellCount = finiteInteger(
    strategyPool?.strategy_matrix_expected_cell_count ?? telemetry?.strategy_matrix_expected_cell_count,
  )
  const coverageRatio = Number(
    strategyPool?.strategy_matrix_coverage_ratio ?? telemetry?.strategy_matrix_coverage_ratio,
  )
  const routePacket = strategyPool?.route_recovery_packet ?? telemetry?.route_recovery_packet
  const routePacketSchema = String(routePacket?.schema_version ?? '').trim() || null
  const routePacketChecksum = String(routePacket?.input_packet_checksum ?? '').trim() || null
  const routeParityChecksum = String(routePacket?.route_score_parity_checksum ?? '').trim() || null
  const routeCandidateCount = finiteInteger(routePacket?.candidate_count) ?? 0
  const routeScoreCount = finiteInteger(routePacket?.route_score_count) ?? 0
  const checksumPattern = /^sha256:[a-f0-9]{64}$/i
  const routeArtifactId = String(routePacket?.artifact_id ?? "").trim() || null
  const routeR2Key = String(routePacket?.r2_key ?? "").trim() || null
  const routeArtifactChecksum = String(routePacket?.artifact_checksum ?? "").trim() || null
  const declaredRoutePacketReady = routePacketSchema === "strategy-route-recovery-packet-v1"
    && routeCandidateCount === candidateCount
    && routeScoreCount === candidateCount
    && checksumPattern.test(routePacketChecksum ?? "")
    && checksumPattern.test(routeParityChecksum ?? "")
    && Boolean(routeArtifactId)
    && Boolean(routeR2Key)
    && checksumPattern.test(routeArtifactChecksum ?? "")
  let routePacketReady = false
  let routeRecoveryScores: StrategyRouteRecoveryScore[] = []
  if (declaredRoutePacketReady && routeR2Key && routeArtifactChecksum) {
    const routeObject = await (env.ARTIFACTS as any).get(routeR2Key).catch(() => null)
    const routeBody = routeObject ? await routeObject.text().catch(() => "") : ""
    if (routeBody && await sha256(routeBody) === routeArtifactChecksum) {
      try {
        const routeEnvelope = JSON.parse(routeBody)
        const routePayload = routeEnvelope?.payload
        routePacketReady = routeEnvelope?.schema_version === routePacketSchema
          && routeEnvelope?.domain === "strategy_route_recovery"
          && routeEnvelope?.business_date === signalDate
          && routePayload?.input_packet_checksum === routePacketChecksum
          && routePayload?.route_score_parity_checksum === routeParityChecksum
          && routePayload?.candidate_count === routeCandidateCount
          && routePayload?.route_score_count === routeScoreCount
          && Array.isArray(routePayload?.route_scores)
          && routePayload.route_scores.every((score: any) =>
            score?.signal_date === signalDate && score?.producer_run_id === producerRunId)
          && await verifyStrategyRouteRecoveryPacket(routePayload)
        if (routePacketReady) routeRecoveryScores = routePayload.route_scores
      } catch {
        routePacketReady = false
      }
    }
  }
  if (
    manifest?.schema_version !== 'screener-funnel-evidence-index-v1'
    || manifest?.business_date !== signalDate
    || manifest?.payload?.storage_mode !== 'chunked_r2_manifest_v1'
    || manifest?.payload?.logical_schema_version !== 'screener-funnel-evidence-v3'
    || !SOURCE_LABELERS.some(version => version === sourceLabeler)
    || candidateCount == null
    || strategyCount == null
    || expectedCellCount !== candidateCount * strategyCount
    || coverageRatio !== 1
  ) return null

  return {
    artifact_id: row.artifact_id,
    artifact_checksum: row.checksum,
    producer_run_id: producerRunId,
    canonical_at: row.canonical_at,
    source_labeler_version: sourceLabeler as typeof SOURCE_LABELERS[number],
    candidate_count: candidateCount,
    strategy_count: strategyCount,
    expected_cell_count: expectedCellCount,
    matrix_coverage_ratio: coverageRatio,
    regime: normalizeRegime(strategyPool?.strategy_portfolio_metrics?.regime),
    route_recovery_packet_schema: routePacketSchema,
    route_recovery_packet_checksum: routePacketChecksum,
    route_recovery_parity_checksum: routeParityChecksum,
    route_recovery_candidate_count: routeCandidateCount,
    route_recovery_score_count: routeScoreCount,
    route_recovery_artifact_id: routeArtifactId,
    route_recovery_r2_key: routeR2Key,
    route_recovery_artifact_checksum: routeArtifactChecksum,
    route_recovery_packet_ready: routePacketReady,
    route_recovery_scores: routeRecoveryScores,
  }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
// `loadCanonicalScreenerRunIds` uses `ILIKE` for SQLite case-insensitive `LIKE` parity and
// `legacy_rowid ASC` matching SQLite table-scan + stable temp B-tree order.
// `loadHistoricalScreenerArtifactEvidence` uses `a.artifact_id ASC` matching SQLite
// `idx_artifact_retention_history (domain, schema_version, artifact_id)` + stable temp B-tree order.
export const HISTORICAL_SCREENER_ARTIFACT_EVIDENCE_PG_SQL = {
  loadCanonicalScreenerRunIds: {
    statementKey: 'ops:read:4f220ff65a50dcc5',
    pgSql: `SELECT substr(logical_run_key, 10, 10) AS signal_date, run_id
  FROM ops.canonical_run_heads
 WHERE logical_run_key ILIKE 'screener:%:TW:production:market_screener'
   AND substr(logical_run_key, 10, 10) <= $1
 ORDER BY signal_date DESC NULLS LAST, legacy_rowid ASC`,
  },
  loadHistoricalScreenerArtifactEvidence: {
    statementKey: 'ops:read:67a6ca0b3085e2b8',
    pgSql: `SELECT a.artifact_id, a.r2_key, a.checksum, p.canonical_at
  FROM ops.pipeline_runs p
  JOIN ops.run_artifacts a ON a.producer_run_id = p.run_id
 WHERE p.run_id = $1 AND p.business_date = $2 AND p.domain = 'screener'
   AND p.canonical_at IS NOT NULL
   AND a.domain = 'screener_funnel' AND a.status = 'ready'
   AND a.schema_version = 'screener-funnel-evidence-index-v1'
   AND a.payload_deleted_at IS NULL
 ORDER BY a.created_at DESC NULLS LAST, a.artifact_id ASC
 LIMIT 1`,
  },
} as const
