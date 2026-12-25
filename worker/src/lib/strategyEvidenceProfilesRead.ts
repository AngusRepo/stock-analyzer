import type { Bindings } from '../types'
import { shadowDatabaseForDataDomain } from './dataDomainRegistry'
import { STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION } from './strategyEvidenceMetrics'
import {
  readThroughWorkerCache,
  type ReadCacheEnvelope,
  type ReadCacheResult,
} from './workerReadCache'

export const STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY = 'strategy:outcomes:horizon-counts:v1'
export const STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION = 'strategy-outcome-horizon-counts-v1'
// 14-day display snapshot TTL (Wei W1-a / C1); overwritten nightly by materializeStrategyMultiHorizonOutcomes.
export const STRATEGY_OUTCOME_HORIZON_COUNTS_TTL_SECONDS = 14 * 24 * 60 * 60
export const STRATEGY_EVIDENCE_PROFILES_READ_CACHE_TTL_SECONDS = 600
// Last-good stale fallback TTL (Wei W3-a / design D6).
export const STRATEGY_READ_STALE_LAST_GOOD_TTL_SECONDS = 24 * 60 * 60
// 15 s cap on nightly snapshot write so a slow D1 never threatens the 240 s materializer task timeout (S7).
export const STRATEGY_OUTCOME_HORIZON_COUNTS_TIMEOUT_MS = 15_000
export const STRATEGY_MULTI_HORIZON_DAYS = [3, 5, 10] as const

export type OutcomeHorizonCountTargetDb = 'learning' | 'shadow_learning'

export type OutcomeHorizonCountItem = {
  horizon_days: number
  outcome_rows: number
}

export type StrategyOutcomeHorizonCountsSnapshot = {
  schema_version: typeof STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION
  counts: OutcomeHorizonCountItem[]
  as_of_date: string
  computed_at: string
  target_db: OutcomeHorizonCountTargetDb
}

export type OutcomeHorizonCoverageRow = {
  horizon_days: number
  outcome_rows: number | null
}

export type OutcomeHorizonCoverageReadResult = {
  coverage: OutcomeHorizonCoverageRow[]
  coverageSource: 'materialized_counts' | 'presence_probe'
  coverageAsOf: string | null
  degraded: boolean
}

export type StrategyEvidenceMetricApiRow = {
  strategy_id: string
  strategy_version: string
  primary_horizon_days: number
  metric_name: string
  metric_value: number | null
  metric_status: 'ready' | 'insufficient_samples' | 'dependency_pending' | 'not_available'
  sample_count: number
  mature_dates: number
  outcome_as_of_date: string
  definition_version: string
  evidence_json: string
}

export type LatestMetricRowsReadResult = {
  rows: StrategyEvidenceMetricApiRow[]
  degraded: boolean
}

export type StaleFallbackMeta = {
  as_of: string
  reason: 'source_unavailable'
}

export type StaleFallbackReadResult<T> = ReadCacheResult<T> & {
  stale: StaleFallbackMeta | null
}

type KvLike = Pick<KVNamespace, 'get' | 'put'>

export const OUTCOME_HORIZON_COUNT_SQL = `
  SELECT COUNT(*) AS outcome_rows
    FROM canonical_selection_outcomes_v1
   WHERE horizon_days=?
`

export const OUTCOME_HORIZON_PRESENCE_PROBE_SQL = `
  SELECT 1 AS present
    FROM canonical_selection_outcomes_v1
   WHERE horizon_days=?
   LIMIT 1
`

export const LATEST_METRIC_V2_RUN_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         datetime(s.created_at) AS created_at_norm
    FROM strategy_evidence_metric_snapshot_runs_v2 s
   WHERE s.outcome_as_of_date=(
     SELECT MAX(r.outcome_as_of_date)
       FROM strategy_evidence_metric_snapshot_runs_v2 r
   )
     AND s.definition_version=?
     AND s.source_mode='authority_bridge'
     AND s.status='ready'
     AND EXISTS (
       SELECT 1
         FROM strategy_evidence_metric_snapshot_rows_v2 m
        WHERE m.snapshot_run_id=s.snapshot_run_id
          AND json_extract(m.row_json,'$.definition_version')=?
     )
`

export const LATEST_METRIC_V2_MAX_DATE_SQL = `
  SELECT MAX(s.outcome_as_of_date) AS outcome_as_of_date
    FROM strategy_evidence_metric_snapshot_runs_v2 s
`

export const LATEST_METRIC_V2_PREV_DATE_SQL = `
  SELECT MAX(s.outcome_as_of_date) AS outcome_as_of_date
    FROM strategy_evidence_metric_snapshot_runs_v2 s
   WHERE s.outcome_as_of_date<?
`

export const LATEST_METRIC_V2_RUNS_FOR_DATE_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         datetime(s.created_at) AS created_at_norm
    FROM strategy_evidence_metric_snapshot_runs_v2 s
   WHERE s.outcome_as_of_date=?
     AND s.definition_version=?
     AND s.source_mode='authority_bridge'
     AND s.status='ready'
     AND EXISTS (
       SELECT 1
         FROM strategy_evidence_metric_snapshot_rows_v2 m
        WHERE m.snapshot_run_id=s.snapshot_run_id
          AND json_extract(m.row_json,'$.definition_version')=?
     )
`

export const LATEST_METRIC_V2_ROWS_SQL = `
  SELECT json_extract(m.row_json,'$.strategy_id') strategy_id,
         json_extract(m.row_json,'$.strategy_version') strategy_version,
         json_extract(m.row_json,'$.primary_horizon_days') primary_horizon_days,
         json_extract(m.row_json,'$.metric_name') metric_name,
         json_extract(m.row_json,'$.metric_value') metric_value,
         json_extract(m.row_json,'$.metric_status') metric_status,
         json_extract(m.row_json,'$.sample_count') sample_count,
         json_extract(m.row_json,'$.mature_dates') mature_dates,
         json_extract(m.row_json,'$.outcome_as_of_date') outcome_as_of_date,
         json_extract(m.row_json,'$.definition_version') definition_version,
         json_extract(m.row_json,'$.evidence_json') evidence_json
    FROM strategy_evidence_metric_snapshot_rows_v2 m
   WHERE m.snapshot_run_id=?
     AND json_extract(m.row_json,'$.definition_version')=?
   ORDER BY strategy_id, strategy_version, metric_name
`

export const LATEST_METRIC_V1_RUNS_SINCE_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         datetime(s.created_at) AS created_at_norm
    FROM strategy_evidence_metric_snapshot_runs_v1 s
   WHERE s.outcome_as_of_date>=?
     AND s.definition_version=?
     AND s.source_mode='authority_bridge'
     AND s.status='ready'
   ORDER BY s.outcome_as_of_date DESC, datetime(s.created_at) DESC, s.snapshot_run_id DESC
`

export const LATEST_METRIC_V1_RUNS_ALL_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         datetime(s.created_at) AS created_at_norm
    FROM strategy_evidence_metric_snapshot_runs_v1 s
   WHERE s.definition_version=?
     AND s.source_mode='authority_bridge'
     AND s.status='ready'
   ORDER BY s.outcome_as_of_date DESC, datetime(s.created_at) DESC, s.snapshot_run_id DESC
`

export const LATEST_METRIC_V1_ROWS_SQL = `
  SELECT strategy_id, strategy_version, primary_horizon_days, metric_name, metric_value,
         metric_status, sample_count, mature_dates, outcome_as_of_date, definition_version,
         evidence_json
    FROM strategy_evidence_metrics_v1
   WHERE outcome_as_of_date=?
     AND definition_version=?
   ORDER BY strategy_id, strategy_version, metric_name
`

// Card #954 (P1 learning Phase 1 Batch 1): PG-native SQL constants (unwired; D1 SQL above unchanged)
// Phase 2 wiring notes:
// - Node `pg` driver returns COUNT(*)::bigint as string; callers already coerce via `Number(row?.outcome_rows ?? 0)`.
// - `created_at_norm` uses `round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0`
//   before `date_trunc('second', ...)` to compensate for IEEE-754 float64 `-1µs` Julian-day roundtrip drift
//   in `sv_compat.sqlite_datetime` (tracked separately in Card #962). Note: sub-ms `.9995s` values round up
//   rather than truncate; stored `created_at` values are second-precision `YYYY-MM-DD HH:MM:SS` or ms-ISO-8601.
export const OUTCOME_HORIZON_COUNT_PG_SQL = `
  SELECT COUNT(*) AS outcome_rows
    FROM learning.canonical_selection_outcomes_v1
   WHERE horizon_days = $1
`

export const OUTCOME_HORIZON_PRESENCE_PROBE_PG_SQL = `
  SELECT 1 AS present
    FROM learning.canonical_selection_outcomes_v1
   WHERE horizon_days = $1
   LIMIT 1
`

export const LATEST_METRIC_V2_RUN_PG_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         to_char(date_trunc('second', to_timestamp(round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0) AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') AS created_at_norm
    FROM learning.strategy_evidence_metric_snapshot_runs_v2 s
   WHERE s.outcome_as_of_date = (
     SELECT MAX(r.outcome_as_of_date)
       FROM learning.strategy_evidence_metric_snapshot_runs_v2 r
   )
     AND s.definition_version = $1
     AND s.source_mode = 'authority_bridge'
     AND s.status = 'ready'
     AND EXISTS (
       SELECT 1
         FROM learning.strategy_evidence_metric_snapshot_rows_v2 m
        WHERE m.snapshot_run_id = s.snapshot_run_id
          AND sv_compat.json_extract(m.row_json, '$.definition_version') = $2
     )
`

export const LATEST_METRIC_V2_MAX_DATE_PG_SQL = `
  SELECT MAX(s.outcome_as_of_date) AS outcome_as_of_date
    FROM learning.strategy_evidence_metric_snapshot_runs_v2 s
`

export const LATEST_METRIC_V2_PREV_DATE_PG_SQL = `
  SELECT MAX(s.outcome_as_of_date) AS outcome_as_of_date
    FROM learning.strategy_evidence_metric_snapshot_runs_v2 s
   WHERE s.outcome_as_of_date < $1
`

export const LATEST_METRIC_V2_RUNS_FOR_DATE_PG_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         to_char(date_trunc('second', to_timestamp(round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0) AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') AS created_at_norm
    FROM learning.strategy_evidence_metric_snapshot_runs_v2 s
   WHERE s.outcome_as_of_date = $1
     AND s.definition_version = $2
     AND s.source_mode = 'authority_bridge'
     AND s.status = 'ready'
     AND EXISTS (
       SELECT 1
         FROM learning.strategy_evidence_metric_snapshot_rows_v2 m
        WHERE m.snapshot_run_id = s.snapshot_run_id
          AND sv_compat.json_extract(m.row_json, '$.definition_version') = $3
     )
`

export const LATEST_METRIC_V2_ROWS_PG_SQL = `
  SELECT sv_compat.json_extract(m.row_json, '$.strategy_id') AS strategy_id,
         sv_compat.json_extract(m.row_json, '$.strategy_version') AS strategy_version,
         sv_compat.json_extract(m.row_json, '$.primary_horizon_days')::BIGINT AS primary_horizon_days,
         sv_compat.json_extract(m.row_json, '$.metric_name') AS metric_name,
         sv_compat.json_extract(m.row_json, '$.metric_value')::DOUBLE PRECISION AS metric_value,
         sv_compat.json_extract(m.row_json, '$.metric_status') AS metric_status,
         sv_compat.json_extract(m.row_json, '$.sample_count')::BIGINT AS sample_count,
         sv_compat.json_extract(m.row_json, '$.mature_dates')::BIGINT AS mature_dates,
         sv_compat.json_extract(m.row_json, '$.outcome_as_of_date') AS outcome_as_of_date,
         sv_compat.json_extract(m.row_json, '$.definition_version') AS definition_version,
         sv_compat.json_extract(m.row_json, '$.evidence_json') AS evidence_json
    FROM learning.strategy_evidence_metric_snapshot_rows_v2 m
   WHERE m.snapshot_run_id = $1
     AND sv_compat.json_extract(m.row_json, '$.definition_version') = $2
   ORDER BY strategy_id ASC NULLS FIRST, strategy_version ASC NULLS FIRST, metric_name ASC NULLS FIRST
`

export const LATEST_METRIC_V1_RUNS_SINCE_PG_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         to_char(date_trunc('second', to_timestamp(round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0) AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') AS created_at_norm
    FROM learning.strategy_evidence_metric_snapshot_runs_v1 s
   WHERE s.outcome_as_of_date >= $1
     AND s.definition_version = $2
     AND s.source_mode = 'authority_bridge'
     AND s.status = 'ready'
   ORDER BY s.outcome_as_of_date DESC, to_char(date_trunc('second', to_timestamp(round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0) AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') DESC NULLS LAST, s.snapshot_run_id DESC
`

export const LATEST_METRIC_V1_RUNS_ALL_PG_SQL = `
  SELECT s.snapshot_run_id, s.outcome_as_of_date, s.created_at,
         to_char(date_trunc('second', to_timestamp(round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0) AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') AS created_at_norm
    FROM learning.strategy_evidence_metric_snapshot_runs_v1 s
   WHERE s.definition_version = $1
     AND s.source_mode = 'authority_bridge'
     AND s.status = 'ready'
   ORDER BY s.outcome_as_of_date DESC, to_char(date_trunc('second', to_timestamp(round((sv_compat.julianday(s.created_at) - 2440587.5) * 86400.0 * 1000.0) / 1000.0) AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') DESC NULLS LAST, s.snapshot_run_id DESC
`

export const LATEST_METRIC_V1_ROWS_PG_SQL = `
  SELECT strategy_id, strategy_version, primary_horizon_days, metric_name, metric_value,
         metric_status, sample_count, mature_dates, outcome_as_of_date, definition_version,
         evidence_json
    FROM learning.strategy_evidence_metrics_v1
   WHERE outcome_as_of_date = $1
     AND definition_version = $2
   ORDER BY strategy_id ASC, strategy_version ASC, metric_name ASC
`

type SnapshotRunCandidate = {
  snapshot_run_id: string
  outcome_as_of_date: string
  created_at: string
  created_at_norm: string | null
}

export function outcomeHorizonTargetDbLabel(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
): OutcomeHorizonCountTargetDb {
  return shadowDatabaseForDataDomain(env, 'learning') != null ? 'shadow_learning' : 'learning'
}

export async function writeOutcomeHorizonCountsSnapshot(
  kv: KvLike | undefined | null,
  db: D1Database,
  meta: {
    asOfDate: string
    targetDb: OutcomeHorizonCountTargetDb
    nowMs?: () => number
    ttlSeconds?: number
    timeoutMs?: number
  },
): Promise<StrategyOutcomeHorizonCountsSnapshot> {
  const timeoutMs = Math.max(1, Math.floor(meta.timeoutMs ?? STRATEGY_OUTCOME_HORIZON_COUNTS_TIMEOUT_MS))
  const runWrite = async (): Promise<StrategyOutcomeHorizonCountsSnapshot> => {
    const counts: OutcomeHorizonCountItem[] = []
    for (const horizonDays of STRATEGY_MULTI_HORIZON_DAYS) {
      const res = await db.prepare(OUTCOME_HORIZON_COUNT_SQL)
        .bind(horizonDays)
        .all<{ outcome_rows: number }>()
      const row = res?.results?.[0]
      counts.push({
        horizon_days: horizonDays,
        outcome_rows: Math.max(0, Math.trunc(Number(row?.outcome_rows ?? 0))),
      })
    }
    const snapshot: StrategyOutcomeHorizonCountsSnapshot = {
      schema_version: STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION,
      counts,
      as_of_date: meta.asOfDate,
      computed_at: new Date((meta.nowMs ?? Date.now)()).toISOString(),
      target_db: meta.targetDb,
    }
    if (kv) {
      await kv.put(
        STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY,
        JSON.stringify(snapshot),
        { expirationTtl: meta.ttlSeconds ?? STRATEGY_OUTCOME_HORIZON_COUNTS_TTL_SECONDS },
      )
    }
    return snapshot
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      runWrite(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`horizon_counts_snapshot_timeout_${timeoutMs}ms`)), timeoutMs)
      }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}

function parseValidHorizonCountsSnapshot(
  raw: string | null,
  expectedTargetDb: OutcomeHorizonCountTargetDb,
): StrategyOutcomeHorizonCountsSnapshot | null {
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw) as Partial<StrategyOutcomeHorizonCountsSnapshot> | null
    if (!parsed || typeof parsed !== 'object') return null
    if (parsed.schema_version !== STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION) return null
    if (parsed.target_db !== expectedTargetDb) return null
    if (typeof parsed.as_of_date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(parsed.as_of_date)) return null
    if (typeof parsed.computed_at !== 'string' || !Number.isFinite(Date.parse(parsed.computed_at))) return null
    if (!Array.isArray(parsed.counts)) return null
    const normalized: OutcomeHorizonCountItem[] = []
    const seen = new Set<number>()
    for (const item of parsed.counts) {
      if (!item || typeof item !== 'object') return null
      const horizonDays = Number((item as { horizon_days?: unknown }).horizon_days)
      const outcomeRows = Number((item as { outcome_rows?: unknown }).outcome_rows)
      if (!(STRATEGY_MULTI_HORIZON_DAYS as readonly number[]).includes(horizonDays)) return null
      if (!Number.isFinite(outcomeRows) || outcomeRows < 0 || !Number.isInteger(outcomeRows)) return null
      if (seen.has(horizonDays)) return null
      seen.add(horizonDays)
      normalized.push({ horizon_days: horizonDays, outcome_rows: outcomeRows })
    }
    if (seen.size !== STRATEGY_MULTI_HORIZON_DAYS.length) return null
    normalized.sort((a, b) => a.horizon_days - b.horizon_days)
    return {
      schema_version: STRATEGY_OUTCOME_HORIZON_COUNTS_SCHEMA_VERSION,
      counts: normalized,
      as_of_date: parsed.as_of_date,
      computed_at: parsed.computed_at,
      target_db: parsed.target_db,
    }
  } catch {
    return null
  }
}

export async function readOutcomeHorizonCoverage(
  kv: KvLike | undefined | null,
  db: D1Database,
  targetDb: OutcomeHorizonCountTargetDb,
): Promise<OutcomeHorizonCoverageReadResult> {
  if (kv) {
    try {
      const raw = await kv.get(STRATEGY_OUTCOME_HORIZON_COUNTS_KV_KEY)
      const snapshot = parseValidHorizonCountsSnapshot(raw, targetDb)
      if (snapshot) {
        return {
          coverage: snapshot.counts.filter((row) => row.outcome_rows > 0),
          coverageSource: 'materialized_counts',
          coverageAsOf: snapshot.as_of_date,
          degraded: false,
        }
      }
    } catch {
      // Snapshot read error falls through to the 3 bounded LIMIT 1 probes.
    }
  }

  try {
    const coverage: OutcomeHorizonCoverageRow[] = []
    for (const horizonDays of STRATEGY_MULTI_HORIZON_DAYS) {
      const probe = await db.prepare(OUTCOME_HORIZON_PRESENCE_PROBE_SQL)
        .bind(horizonDays)
        .first<{ present: number }>()
      if (probe != null) {
        coverage.push({ horizon_days: horizonDays, outcome_rows: null })
      }
    }
    return {
      coverage,
      coverageSource: 'presence_probe',
      coverageAsOf: null,
      degraded: false,
    }
  } catch (error) {
    console.warn('[evidence-profiles] degraded', 'horizon_coverage', error)
    return {
      coverage: [],
      coverageSource: 'presence_probe',
      coverageAsOf: null,
      degraded: true,
    }
  }
}

function compareBinaryString(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0
}

function compareSnapshotRunOrder(left: SnapshotRunCandidate, right: SnapshotRunCandidate): number {
  const dateDiff = compareBinaryString(left.outcome_as_of_date, right.outcome_as_of_date)
  if (dateDiff !== 0) return dateDiff
  const leftTime = left.created_at_norm ?? ''
  const rightTime = right.created_at_norm ?? ''
  const timeDiff = compareBinaryString(leftTime, rightTime)
  if (timeDiff !== 0) return timeDiff
  return compareBinaryString(left.snapshot_run_id, right.snapshot_run_id)
}

function pickLatestSnapshotRun(candidates: SnapshotRunCandidate[]): SnapshotRunCandidate | null {
  let best: SnapshotRunCandidate | null = null
  for (const candidate of candidates) {
    if (!best || compareSnapshotRunOrder(candidate, best) > 0) {
      best = candidate
    }
  }
  return best
}

async function readLatestV2AuthorityBridgeRun(
  db: D1Database,
  definitionVersion: string,
): Promise<SnapshotRunCandidate | null> {
  // Fast path: 1 index-seek query on the latest outcome_as_of_date via
  // sqlite_autoindex_strategy_evidence_metric_snapshot_runs_v2_2
  // (outcome_as_of_date, definition_version, source_mode, publication_scope).
  const latestResult = await db.prepare(LATEST_METRIC_V2_RUN_SQL)
    .bind(definitionVersion, definitionVersion)
    .all<SnapshotRunCandidate>()
  const fastWinner = pickLatestSnapshotRun(latestResult.results ?? [])
  if (fastWinner) return fastWinner

  // Rare fallback: latest date only had empty/other-definition/learning_target runs;
  // step backward across distinct outcome_as_of_date values via covering index seeks.
  const maxDateRow = await db.prepare(LATEST_METRIC_V2_MAX_DATE_SQL)
    .first<{ outcome_as_of_date: string | null }>()
  let cursorDate = maxDateRow?.outcome_as_of_date ?? null
  while (cursorDate) {
    const prevDateRow = await db.prepare(LATEST_METRIC_V2_PREV_DATE_SQL)
      .bind(cursorDate)
      .first<{ outcome_as_of_date: string | null }>()
    cursorDate = prevDateRow?.outcome_as_of_date ?? null
    if (!cursorDate) break
    const candidatesResult = await db.prepare(LATEST_METRIC_V2_RUNS_FOR_DATE_SQL)
      .bind(cursorDate, definitionVersion, definitionVersion)
      .all<SnapshotRunCandidate>()
    const winner = pickLatestSnapshotRun(candidatesResult.results ?? [])
    if (winner) return winner
  }
  return null
}

function sortMetricApiRows(rows: StrategyEvidenceMetricApiRow[]): StrategyEvidenceMetricApiRow[] {
  return [...rows].sort((left, right) => (
    String(left.strategy_id).localeCompare(String(right.strategy_id))
    || String(left.strategy_version).localeCompare(String(right.strategy_version))
    || String(left.metric_name).localeCompare(String(right.metric_name))
  ))
}

export async function readLatestAuthorityBridgeMetricRows(
  db: D1Database,
  definitionVersion: string = STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION,
): Promise<LatestMetricRowsReadResult> {
  try {
    const v2Winner = await readLatestV2AuthorityBridgeRun(db, definitionVersion)

    const v1CandidatesResult = v2Winner
      ? await db.prepare(LATEST_METRIC_V1_RUNS_SINCE_SQL)
        .bind(v2Winner.outcome_as_of_date, definitionVersion)
        .all<SnapshotRunCandidate>()
      : await db.prepare(LATEST_METRIC_V1_RUNS_ALL_SQL)
        .bind(definitionVersion)
        .all<SnapshotRunCandidate>()

    let v1Winner: SnapshotRunCandidate | null = null
    let v1WinnerRows: StrategyEvidenceMetricApiRow[] | null = null
    for (const candidate of v1CandidatesResult.results ?? []) {
      if (v2Winner && compareSnapshotRunOrder(candidate, v2Winner) < 0) {
        break
      }
      const rowsResult = await db.prepare(LATEST_METRIC_V1_ROWS_SQL)
        .bind(candidate.outcome_as_of_date, definitionVersion)
        .all<StrategyEvidenceMetricApiRow>()
      const rows = rowsResult.results ?? []
      if (rows.length > 0) {
        v1Winner = candidate
        v1WinnerRows = rows
        break
      }
    }

    if (!v2Winner && !v1Winner) {
      return { rows: [], degraded: false }
    }
    if (v1Winner && (!v2Winner || compareSnapshotRunOrder(v1Winner, v2Winner) > 0)) {
      return { rows: v1WinnerRows ?? [], degraded: false }
    }
    const v2RowsResult = await db.prepare(LATEST_METRIC_V2_ROWS_SQL)
      .bind(v2Winner!.snapshot_run_id, definitionVersion)
      .all<StrategyEvidenceMetricApiRow>()
    const v2Rows = v2RowsResult.results ?? []
    if (v1Winner && v2Winner && compareSnapshotRunOrder(v1Winner, v2Winner) === 0) {
      return { rows: sortMetricApiRows([...v2Rows, ...(v1WinnerRows ?? [])]), degraded: false }
    }
    return { rows: v2Rows, degraded: false }
  } catch (error) {
    console.warn('[evidence-profiles] degraded', 'metric_artifacts', error)
    return { rows: [], degraded: true }
  }
}

export function workerReadCacheLastGoodKey(key: string): string {
  return `${key}:last-good`
}

export async function readThroughWorkerCacheWithStaleFallback<T>(
  kv: KvLike | undefined | null,
  key: string,
  fetcher: () => Promise<T>,
  options: {
    ttlSeconds: number
    bypass?: boolean
    nowMs?: () => number
    cacheable?: (value: T) => boolean
    waitUntil?: (promise: Promise<unknown>) => void
    lastGoodKey?: string
    lastGoodTtlSeconds?: number
  },
): Promise<StaleFallbackReadResult<T>> {
  const now = options.nowMs ?? Date.now
  const lastGoodTtlSeconds = Math.max(60, Math.floor(options.lastGoodTtlSeconds ?? STRATEGY_READ_STALE_LAST_GOOD_TTL_SECONDS))
  const lastGoodKey = options.lastGoodKey ?? workerReadCacheLastGoodKey(key)

  try {
    const result = await readThroughWorkerCache(kv, key, fetcher, options)
    if (
      kv
      && (result.status === 'miss' || result.status === 'bypass')
      && (!options.cacheable || options.cacheable(result.value))
    ) {
      const envelope: ReadCacheEnvelope<T> = {
        value: result.value,
        captured_at: result.capturedAt,
      }
      const writePromise = (async () => {
        try {
          await kv.put(lastGoodKey, JSON.stringify(envelope), { expirationTtl: lastGoodTtlSeconds })
        } catch {
          // A failed last-good write must not fail the successful read.
        }
      })()
      if (options.waitUntil) {
        options.waitUntil(writePromise)
      } else {
        await writePromise
      }
    }
    return { ...result, stale: null }
  } catch (error) {
    if (options.bypass || !kv) throw error
    let raw: string | null = null
    try {
      raw = await kv.get(lastGoodKey)
    } catch {
      throw error
    }
    if (!raw) throw error
    let envelope: ReadCacheEnvelope<T> | null = null
    try {
      envelope = JSON.parse(raw) as ReadCacheEnvelope<T>
    } catch {
      throw error
    }
    if (!envelope || typeof envelope !== 'object' || !('value' in envelope) || typeof envelope.captured_at !== 'string') {
      throw error
    }
    const capturedMs = Date.parse(envelope.captured_at)
    if (!Number.isFinite(capturedMs)) throw error
    const ageSeconds = Math.max(0, Math.floor((now() - capturedMs) / 1000))
    if (ageSeconds >= lastGoodTtlSeconds) throw error
    console.warn('[strategy-read] stale_fallback', key, String(error))
    return {
      value: envelope.value,
      capturedAt: envelope.captured_at,
      ageSeconds,
      status: 'miss',
      stale: {
        as_of: envelope.captured_at,
        reason: 'source_unavailable',
      },
    }
  }
}
