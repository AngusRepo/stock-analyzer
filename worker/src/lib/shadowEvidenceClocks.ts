import { databaseForDataDomain } from './dataDomainRegistry'
import {
  freezeFlowRouting,
  routedQueryAll,
  type DualSqlSpec,
  type FlowRoutingContext,
} from './pgNativeRouting'
import { rfsSparseClock } from './rfsSparseClock'
import type { Bindings } from '../types'
import {
  STRATEGY_ROUTE_CHALLENGER_VERSION,
  STRATEGY_ROUTE_MIN_OOS_DATES,
  STRATEGY_ROUTE_MIN_TOTAL_DATES,
  STRATEGY_ROUTE_MIN_TRAIN_DATES,
} from './strategyRouteCalibration'

export type EvidenceClockMechanism = 'shadow_a' | 'rfs_allocator' | 'execution_parity'

export type EvidenceClock = {
  mechanism: EvidenceClockMechanism
  label: string
  governance: 'comparison_only' | 'manual_only'
  auto_promote: false
  status: string
  latest_evidence_date: string | null
  sample_count: number | null
  distinct_dates: number | null
  supported_regimes: string[]
  coverage: number | null
  incumbent_delta: number | null
  confidence_bound: number | null
  blockers: string[]
  artifact_or_packet_checksum: string | null
  details: Record<string, unknown>
}

export type EvidenceClockReport = {
  success: true
  mode: 'read_only'
  schema_version: 'shadow-evidence-clocks-v1'
  generated_at: string
  clocks_are_independent: true
  production_effect: false
  clocks: EvidenceClock[]
}

function jsonRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>
  try {
    const parsed = JSON.parse(String(value ?? '{}'))
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {}
  } catch {
    return {}
  }
}

function finite(value: unknown): number | null {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function stringList(value: unknown): string[] {
  return Array.isArray(value) ? [...new Set(value.map((item) => String(item ?? '').trim()).filter(Boolean))] : []
}

function unavailable(
  mechanism: EvidenceClockMechanism,
  label: string,
  governance: EvidenceClock['governance'],
  error: unknown,
): EvidenceClock {
  const reason = error instanceof Error ? error.message : String(error)
  return {
    mechanism,
    label,
    governance,
    auto_promote: false,
    status: 'owner_read_unavailable',
    latest_evidence_date: null,
    sample_count: null,
    distinct_dates: null,
    supported_regimes: [],
    coverage: null,
    incumbent_delta: null,
    confidence_bound: null,
    blockers: [`owner_read_failed:${reason}`],
    artifact_or_packet_checksum: null,
    details: {
      unavailable: true,
      display_status: '讀不到',
      unavailable_reason: reason,
    },
  }
}

async function shadowAClock(env: Bindings): Promise<EvidenceClock> {
  const db = databaseForDataDomain(env, 'learning')
  const row = await db.prepare(`
    SELECT run_id, artifact_version, candidate_route_version, as_of_date, status,
           sample_count, date_count, train_start_date, train_end_date,
           oos_start_date, oos_end_date,
           paired_sample_count, paired_date_count, challenger_incumbent_delta,
           challenger_incumbent_delta_lcb90, gate_json, evidence_artifact_id
      FROM strategy_route_calibration_runs_v1
     WHERE candidate_route_version=?
     ORDER BY as_of_date DESC, created_at DESC, run_id DESC
     LIMIT 1
  `).bind(STRATEGY_ROUTE_CHALLENGER_VERSION).first<Record<string, unknown>>()
  const priorRow = await db.prepare(
    'SELECT run_id, artifact_version, candidate_route_version, as_of_date, status, ' +
    'sample_count, date_count, paired_sample_count, paired_date_count ' +
    'FROM strategy_route_calibration_runs_v1 WHERE candidate_route_version<>? ' +
    'ORDER BY as_of_date DESC, created_at DESC, run_id DESC LIMIT 1',
  ).bind(STRATEGY_ROUTE_CHALLENGER_VERSION).first<Record<string, unknown>>()
  return shadowAClockFromRows(row, priorRow)
}

/** Shadow A clock from the latest challenger-version run and the latest run of any other version
 * (shared with the read-only monitoring Worker, which reads the same rows by index seeks). */
export function shadowAClockFromRows(
  row: Record<string, unknown> | null | undefined,
  priorRow: Record<string, unknown> | null | undefined,
): EvidenceClock {
  const gate = jsonRecord(row?.gate_json)
  const gateMetadata = jsonRecord(gate._metadata)
  const blockers = stringList(gate.failed_gates ?? gate.blockers)
  if (row && ['fail', 'blocked'].includes(String(row.status ?? '').toLowerCase()) && !blockers.length) {
    blockers.push('route_gate_failed_without_structured_blocker')
  }
  const sampleCount = Number(row?.paired_sample_count ?? row?.sample_count ?? 0)
  const total = Number(row?.sample_count ?? 0)
  if (row && String(row.status ?? '').toLowerCase() === 'pending_maturity' && sampleCount === 0) {
    blockers.push('current_route_cohort_waiting_for_mature_outcomes')
  }
  const priorSampleCount = Number(priorRow?.paired_sample_count ?? priorRow?.sample_count ?? 0)
  return {
    mechanism: 'shadow_a',
    label: 'Shadow A route comparison',
    governance: 'comparison_only',
    auto_promote: false,
    status: row ? String(row.status ?? 'unknown') : 'not_materialized',
    latest_evidence_date: row ? String(row.as_of_date ?? '') || null : null,
    sample_count: sampleCount,
    distinct_dates: Number(row?.paired_date_count ?? row?.date_count ?? 0),
    supported_regimes: stringList(gate.supported_regimes ?? gate.regimes),
    coverage: total > 0 ? sampleCount / total : null,
    incumbent_delta: finite(row?.challenger_incumbent_delta),
    confidence_bound: finite(row?.challenger_incumbent_delta_lcb90),
    blockers,
    artifact_or_packet_checksum: row ? String(row.evidence_artifact_id ?? row.run_id ?? '') || null : null,
    details: {
      run_id: row?.run_id ?? null,
      artifact_version: row?.artifact_version ?? null,
      candidate_route_version: row?.candidate_route_version ?? STRATEGY_ROUTE_CHALLENGER_VERSION,
      train_start_date: row?.train_start_date ?? null,
      train_end_date: row?.train_end_date ?? null,
      oos_start_date: row?.oos_start_date ?? null,
      oos_end_date: row?.oos_end_date ?? null,
      maturity: {
        observed_total_dates: Number(row?.date_count ?? 0),
        observed_paired_dates: Number(row?.paired_date_count ?? 0),
        minimum_train_dates: STRATEGY_ROUTE_MIN_TRAIN_DATES,
        minimum_oos_dates: STRATEGY_ROUTE_MIN_OOS_DATES,
        minimum_total_dates: STRATEGY_ROUTE_MIN_TOTAL_DATES,
      },
      cohort_reset: Boolean(
        row && priorRow &&
        row.candidate_route_version !== priorRow.candidate_route_version &&
        sampleCount === 0 && priorSampleCount > 0
      ),
      prior_cohort: priorRow ? {
        run_id: priorRow.run_id ?? null,
        candidate_route_version: priorRow.candidate_route_version ?? null,
        as_of_date: priorRow.as_of_date ?? null,
        status: priorRow.status ?? null,
        sample_count: priorSampleCount,
        distinct_dates: Number(priorRow.paired_date_count ?? priorRow.date_count ?? 0),
      } : null,
      gate_metadata: gateMetadata,
      gate,
    },
  }
}

type RfsRow = { date: string; market_segment: string | null; evidence: string }

export async function rfsClock(env: Bindings): Promise<EvidenceClock> {
  const db = databaseForDataDomain(env, 'core')
  const { results } = await db.prepare(`
    SELECT date, market_segment,
           json_extract(alpha_allocation, '$.rfs_shadow_challenger') AS evidence
      FROM daily_recommendations
     WHERE json_type(alpha_allocation, '$.rfs_shadow_challenger')='object'
     ORDER BY date DESC, rank ASC
     LIMIT 5000
  `).all<RfsRow>()
  const rows = results ?? []
  const packets = rows.map((row) => ({ ...row, packet: jsonRecord(row.evidence) }))
  const dates = [...new Set(packets.map((row) => row.date))]
  const latestDate = dates[0] ?? null
  const latest = packets.filter((row) => row.date === latestDate)
  const latestPacketMap = new Map<string, typeof latest[number]>()
  for (const row of latest) {
    const checksum = String(row.packet.packet_checksum ?? '').trim()
    latestPacketMap.set(checksum || JSON.stringify(row.packet), row)
  }
  const latestPackets = [...latestPacketMap.values()]
  const packetChecksum = latestPackets.length === 1
    ? String(latestPackets[0].packet.packet_checksum ?? '') || null
    : null
  const blockers = [...new Set(latestPackets.flatMap((row) => stringList(row.packet.validation_blockers)))]
  if (latestPackets.some((row) => String(row.packet.status ?? '') === 'shadow_error')) blockers.push('rfs_shadow_builder_error')
  if (latestPackets.length > 1) blockers.push('rfs_packet_mismatch_same_date')
  const metadataComplete = latestPackets.length > 0 && latestPackets.every((row) =>
    typeof row.packet.source_expected_return_candidate_count === 'number'
    && Number.isInteger(row.packet.source_expected_return_candidate_count)
    && row.packet.source_expected_return_candidate_count >= 0
    && Array.isArray(row.packet.validation_blockers))
  if (latestPackets.length && !metadataComplete) blockers.push('rfs_packet_metadata_missing')
  const candidateCount = latestPackets.reduce(
    (sum, row) => sum + Math.max(0, Number(row.packet.source_expected_return_candidate_count ?? 0)),
    0,
  )
  const excludedMissingAdv = latestPackets.reduce(
    (sum, row) => sum + stringList(row.packet.excluded_missing_adv_symbols).length,
    0,
  )
  const usableCandidateCount = Math.max(0, candidateCount - excludedMissingAdv)
  const uniqueBlockers = [...new Set(blockers)]
  const status = !latestPackets.length
    ? 'not_materialized'
    : latestPackets.length > 1
      ? 'blocked_mixed_packets'
      : !metadataComplete
        ? 'blocked_missing_packet_metadata'
      : candidateCount === 0
        ? 'observed_zero_candidates'
        : uniqueBlockers.length
          ? 'blocked'
          : 'collecting'
  return {
    mechanism: 'rfs_allocator',
    label: 'RFS allocator comparison',
    governance: 'comparison_only',
    auto_promote: false,
    status,
    latest_evidence_date: latestDate,
    sample_count: metadataComplete ? candidateCount : null,
    distinct_dates: dates.length,
    supported_regimes: [...new Set(packets.map((row) => String(row.market_segment ?? '')).filter(Boolean))],
    coverage: metadataComplete && candidateCount > 0 ? usableCandidateCount / candidateCount : null,
    incumbent_delta: null,
    confidence_bound: null,
    blockers: uniqueBlockers,
    artifact_or_packet_checksum: packetChecksum,
    details: {
      latest_recommendation_rows: latest.length,
      latest_packet_count: latestPackets.length,
      sample_count_semantic: 'latest_packet_formal_expected_return_candidates',
      date_count_semantic: 'observed_packet_dates_including_empty_runs',
      candidate_count: metadataComplete ? candidateCount : null,
      usable_candidate_count: metadataComplete ? usableCandidateCount : null,
      zero_candidate_run_materialized: metadataComplete && latestPackets.length === 1 && candidateCount === 0,
      packet_statuses: latestPackets.map((row) => String(row.packet.status ?? 'unknown')),
      production_effect: false,
    },
  }
}

export const EXECUTION_PARITY_CLOCK_INTENTS_SQL: DualSqlSpec = {
  id: 'exec.shadow_clock.intents_30d',
  d1Sql: `SELECT trade_date, symbol, lower(side) AS side, status
      FROM broker_execution_intents WHERE trade_date >= date('now', '-30 days')
      ORDER BY trade_date DESC, symbol`,
  pgSql:
    "SELECT trade_date, symbol, LOWER(side) AS side, status " +
    "FROM execution.broker_execution_intents " +
    "WHERE trade_date >= to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-30 days', 'YYYY-MM-DD') " +
    "ORDER BY trade_date DESC, symbol",
}

export type IntentRow = { trade_date: string; symbol: string; side: string; status: string }

async function executionParityClock(env: Bindings, routing: FlowRoutingContext): Promise<EvidenceClock> {
  const paperDb = databaseForDataDomain(env, 'paper')
  const executionDb = databaseForDataDomain(env, 'execution')
  const [paperResult, realRows] = await Promise.all([
    paperDb.prepare(`SELECT trade_date, symbol, lower(side) AS side, status
      FROM paper_order_intents WHERE trade_date >= date('now', '-30 days')
      ORDER BY trade_date DESC, symbol`).all<IntentRow>(),
    routedQueryAll<IntentRow>({
      domain: 'execution',
      db: executionDb,
      routing,
      sql: EXECUTION_PARITY_CLOCK_INTENTS_SQL,
    }),
  ])
  return executionParityClockFromRows(paperResult.results ?? [], realRows)
}

/** Execution parity clock from the last 30 days of paper and broker intents (shared with the monitoring Worker). */
export function executionParityClockFromRows(paper: IntentRow[], real: IntentRow[]): EvidenceClock {
  const realKeys = new Set(real.map((row) => `${row.trade_date}|${row.symbol}|${row.side}`))
  const paperKeys = new Set(paper.map((row) => `${row.trade_date}|${row.symbol}|${row.side}`))
  const matched = real.filter((row) => paperKeys.has(`${row.trade_date}|${row.symbol}|${row.side}`)).length
  const unmatched = [...realKeys].filter((key) => !paperKeys.has(key)).length
  const latest = [...paper.map((row) => row.trade_date), ...real.map((row) => row.trade_date)].sort().at(-1) ?? null
  return {
    mechanism: 'execution_parity',
    label: 'Execution parity',
    governance: 'manual_only',
    auto_promote: false,
    status: real.length === 0 ? 'not_applicable_no_real_intents' : 'safety_boundary_violation_real_intents_present',
    latest_evidence_date: latest,
    sample_count: real.length,
    distinct_dates: new Set(real.map((row) => row.trade_date)).size,
    supported_regimes: [],
    coverage: real.length ? matched / real.length : null,
    incumbent_delta: null,
    confidence_bound: null,
    blockers: real.length ? ['real_execution_intents_present', ...(unmatched ? [`unmatched_real_intents:${unmatched}`] : [])] : [],
    artifact_or_packet_checksum: null,
    details: { real_intents: real.length, paper_intents: paper.length, matched_intents: matched, production_effect: false },
  }
}

export async function buildShadowEvidenceClockReport(
  env: Bindings,
  flowRouting?: FlowRoutingContext,
): Promise<EvidenceClockReport> {
  const executionRoutingPromise = flowRouting
    ? Promise.resolve(flowRouting)
    : freezeFlowRouting(env, ['execution'])
  const results = await Promise.all([
    shadowAClock(env).catch((error) => unavailable('shadow_a', 'Shadow A route comparison', 'comparison_only', error)),
    rfsSparseClock(env).catch((error) => unavailable('rfs_allocator', 'RFS allocator comparison', 'comparison_only', error)),
    executionRoutingPromise
      .then((routing) => executionParityClock(env, routing))
      .catch((error) => unavailable('execution_parity', 'Execution parity', 'manual_only', error)),
  ])
  return {
    success: true,
    mode: 'read_only',
    schema_version: 'shadow-evidence-clocks-v1',
    generated_at: new Date().toISOString(),
    clocks_are_independent: true,
    production_effect: false,
    clocks: results,
  }
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL (additive; D1 unchanged) ──

export const SHADOW_A_CLOCK_CURRENT_PG_SQL = `
SELECT run_id, artifact_version, candidate_route_version, as_of_date, status,
       sample_count, date_count, train_start_date, train_end_date,
       oos_start_date, oos_end_date,
       paired_sample_count, paired_date_count, challenger_incumbent_delta,
       challenger_incumbent_delta_lcb90, gate_json, evidence_artifact_id
  FROM learning.strategy_route_calibration_runs_v1
 WHERE candidate_route_version = $1
 ORDER BY as_of_date DESC NULLS LAST, created_at DESC NULLS LAST, run_id DESC
 LIMIT 1
`.trim()

export const SHADOW_A_CLOCK_PRIOR_PG_SQL = `
SELECT run_id, artifact_version, candidate_route_version, as_of_date, status,
       sample_count, date_count, paired_sample_count, paired_date_count
  FROM learning.strategy_route_calibration_runs_v1
 WHERE candidate_route_version <> $1
 ORDER BY as_of_date DESC NULLS LAST, created_at DESC NULLS LAST, run_id DESC
 LIMIT 1
`.trim()

// Single-parse MATERIALIZED CTE for `alpha_allocation::jsonb` (Card #979).
// SQLite EXPLAIN QUERY PLAN scans `idx_rec_date` (`date DESC`) forward (`id ASC`) + stable TEMP B-TREE on `rank ASC`.
export const RFS_CLOCK_DAILY_RECOMMENDATIONS_PG_SQL = `
WITH parsed AS MATERIALIZED (
  SELECT id, date, rank, market_segment,
         CASE WHEN sv_compat.json_valid(alpha_allocation) THEN alpha_allocation::jsonb END AS alloc_j
    FROM core.daily_recommendations
   WHERE alpha_allocation IS NOT NULL
)
SELECT date,
       market_segment,
       (alloc_j -> 'rfs_shadow_challenger')::text AS evidence
  FROM parsed
 WHERE jsonb_typeof(alloc_j -> 'rfs_shadow_challenger') = 'object'
 ORDER BY date DESC NULLS LAST, rank ASC NULLS FIRST, id ASC
 LIMIT 5000
`.trim()

export const PAPER_ORDER_INTENTS_30D_PG_SQL = `
SELECT trade_date, symbol, LOWER(side) AS side, status
  FROM paper.paper_order_intents
 WHERE trade_date >= to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-30 days', 'YYYY-MM-DD')
 ORDER BY trade_date DESC NULLS LAST, symbol ASC NULLS FIRST, legacy_rowid DESC
`.trim()
