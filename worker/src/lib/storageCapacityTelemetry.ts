import type { Bindings } from '../types'
import { databaseForDataDomain, type DataDomain } from './dataDomainRegistry'
import { verifiedDataDomainControlPlaneDatabase, optionalLegacyDatabase } from './legacyDatabase'

const D1_MAX_BYTES = 10_000_000_000

export async function loadStorageCapacityBackfillBaselines(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
): Promise<{ results: Array<{ domain: string; baseline_after: string }> }> {
  // Read from the control plane's current location (DATA_DOMAIN_CONTROL_PLANE);
  // a stale pre-copy Ops mirror would count the initial migration as growth.
  return (await verifiedDataDomainControlPlaneDatabase(env)).prepare(`
    SELECT domain, substr(MAX(updated_at), 1, 10) AS baseline_after
      FROM data_domain_backfill_cursors
     GROUP BY domain
  `).all<{ domain: string; baseline_after: string }>()
}

export type StorageCapacityStatus = 'healthy' | 'warning' | 'drain' | 'critical'

export type StorageCapacityRow = {
  domain: DataDomain | 'legacy'
  binding_name: string
  used_bytes: number
  max_bytes: number
  utilization_pct: number
  status: StorageCapacityStatus
}

function capacityStatus(utilizationPct: number): StorageCapacityStatus {
  if (utilizationPct >= 90) return 'critical'
  if (utilizationPct >= 75) return 'drain'
  if (utilizationPct >= 65) return 'warning'
  return 'healthy'
}

async function inspectBinding(
  domain: StorageCapacityRow['domain'],
  bindingName: string,
  db: D1Database,
): Promise<StorageCapacityRow> {
  const probe = await db.prepare('SELECT 1 AS storage_capacity_probe').all()
  const sizeAfter = Number(probe.meta?.size_after)
  if (!Number.isFinite(sizeAfter) || sizeAfter < 0) {
    throw new Error(`d1_capacity_size_unknown:${domain}:${bindingName}`)
  }
  // Worker D1 bindings expose authoritative database bytes through query
  // result metadata; prepared PRAGMA page counters are not supported.
  const usedBytes = sizeAfter
  const utilizationPct = Number(((usedBytes / D1_MAX_BYTES) * 100).toFixed(4))
  return {
    domain, binding_name: bindingName,
    used_bytes: usedBytes, max_bytes: D1_MAX_BYTES, utilization_pct: utilizationPct,
    status: capacityStatus(utilizationPct),
  }
}

export async function inspectStorageCapacityTelemetry(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
): Promise<StorageCapacityRow[]> {
  const sources: Array<{ domain: StorageCapacityRow['domain']; binding: string; db: D1Database }> = []
  // The frozen legacy DB is measured only while it is still bound.
  const legacyDb = optionalLegacyDatabase(env)
  if (legacyDb) sources.push({ domain: 'legacy', binding: 'DB', db: legacyDb })
  const optional: Array<[DataDomain, keyof Bindings]> = [
    ['core', 'CORE_DB'], ['market', 'MARKET_DB'], ['learning', 'LEARNING_DB'],
    ['ops', 'OPS_DB'], ['execution', 'EXECUTION_DB'], ['paper', 'PAPER_DB'],
    ['research', 'RESEARCH_DB'],
  ]
  for (const [domain, binding] of optional) {
    const db = env[binding] as D1Database | undefined
    if (db) sources.push({ domain, binding: String(binding), db })
  }
  return Promise.all(
    sources.map((source) => inspectBinding(source.domain, source.binding, source.db)),
  )
}

export async function collectStorageCapacityTelemetry(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  observedDate: string,
): Promise<StorageCapacityRow[]> {
  const rows = await inspectStorageCapacityTelemetry(env)
  const opsDb = databaseForDataDomain(env, 'ops')
  const statements = rows.map((row) => opsDb.prepare(`
    INSERT INTO storage_capacity_daily (
      observed_date, domain, binding_name, used_bytes, max_bytes,
      utilization_pct, status, measurement_source, observed_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'd1_result_meta_size_after', CURRENT_TIMESTAMP)
    ON CONFLICT(observed_date, domain, binding_name) DO UPDATE SET
      used_bytes=excluded.used_bytes, max_bytes=excluded.max_bytes,
      utilization_pct=excluded.utilization_pct, status=excluded.status,
      measurement_source=excluded.measurement_source, observed_at=CURRENT_TIMESTAMP
  `).bind(
    observedDate, row.domain, row.binding_name, row.used_bytes,
    row.max_bytes, row.utilization_pct, row.status,
  ))
  if (statements.length) await opsDb.batch(statements)
  return rows
}

export function assertCapacityBelowCritical(rows: StorageCapacityRow[]): void {
  const critical = rows.filter((row) => row.status === 'critical')
  if (critical.length) {
    throw new Error(`d1_capacity_critical:${critical.map((row) => `${row.domain}=${row.utilization_pct}%`).join(',')}`)
  }
}

export type StorageCapacityHistoryPoint = {
  observed_date: string
  used_bytes: number
}

export type StorageCapacityGrowthEstimate = {
  status: 'ready' | 'awaiting_post_cutover_observations'
  baseline_after: string | null
  observation_count: number
  required_observations: number
  daily_growth_bytes: number | null
  median_daily_growth_bytes: number | null
  net_daily_growth_bytes: number | null
  projected_days_to_warning_65pct: number | null
  projected_days_to_critical_90pct: number | null
  projected_days_to_max: number | null
}

function median(values: number[]): number | null {
  if (!values.length) return null
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 === 0
    ? Math.round((sorted[middle - 1] + sorted[middle]) / 2)
    : Math.round(sorted[middle])
}

export function buildStorageCapacityGrowthEstimate(input: {
  currentUsedBytes: number
  maxBytes?: number
  history: readonly StorageCapacityHistoryPoint[]
  baselineAfter?: string | null
  requiredObservations?: number
}): StorageCapacityGrowthEstimate {
  const maxBytes = input.maxBytes ?? D1_MAX_BYTES
  const requiredObservations = Math.max(3, input.requiredObservations ?? 7)
  const baselineAfter = String(input.baselineAfter ?? '').slice(0, 10) || null
  const byDate = new Map<string, number>()
  for (const point of input.history) {
    const observedDate = String(point.observed_date ?? '').slice(0, 10)
    const usedBytes = Number(point.used_bytes)
    if (!/^\d{4}-\d{2}-\d{2}$/.test(observedDate) || !Number.isFinite(usedBytes)) continue
    if (baselineAfter && observedDate <= baselineAfter) continue
    byDate.set(observedDate, usedBytes)
  }
  const points = [...byDate.entries()]
    .map(([observed_date, used_bytes]) => ({ observed_date, used_bytes }))
    .sort((a, b) => a.observed_date.localeCompare(b.observed_date))
  if (points.length < requiredObservations) {
    return {
      status: 'awaiting_post_cutover_observations',
      baseline_after: baselineAfter,
      observation_count: points.length,
      required_observations: requiredObservations,
      daily_growth_bytes: null,
      median_daily_growth_bytes: null,
      net_daily_growth_bytes: null,
      projected_days_to_warning_65pct: null,
      projected_days_to_critical_90pct: null,
      projected_days_to_max: null,
    }
  }
  const dailyDeltas: number[] = []
  for (let index = 1; index < points.length; index += 1) {
    const previous = points[index - 1]
    const current = points[index]
    const elapsedDays = Math.round(
      (Date.parse(`${current.observed_date}T00:00:00Z`) - Date.parse(`${previous.observed_date}T00:00:00Z`))
      / 86_400_000,
    )
    if (elapsedDays > 0) dailyDeltas.push((current.used_bytes - previous.used_bytes) / elapsedDays)
  }
  const medianDailyGrowthBytes = median(dailyDeltas)
  const first = points[0]
  const last = points[points.length - 1]
  const elapsedDays = Math.round(
    (Date.parse(`${last.observed_date}T00:00:00Z`) - Date.parse(`${first.observed_date}T00:00:00Z`))
    / 86_400_000,
  )
  const netDailyGrowthBytes = elapsedDays > 0
    ? Math.round((last.used_bytes - first.used_bytes) / elapsedDays)
    : null
  // Quiet days must not hide the growth from periodic batches. Keep the median
  // diagnostic, but never forecast below the observed interval's net growth.
  const dailyGrowthBytes = medianDailyGrowthBytes == null ? netDailyGrowthBytes
    : netDailyGrowthBytes == null ? medianDailyGrowthBytes
      : Math.max(medianDailyGrowthBytes, netDailyGrowthBytes)
  const projected = (limitBytes: number) => input.currentUsedBytes >= limitBytes ? 0
    : dailyGrowthBytes != null && dailyGrowthBytes > 0
      ? Math.floor((limitBytes - input.currentUsedBytes) / dailyGrowthBytes)
      : null
  return {
    status: 'ready',
    baseline_after: baselineAfter,
    observation_count: points.length,
    required_observations: requiredObservations,
    daily_growth_bytes: dailyGrowthBytes,
    median_daily_growth_bytes: medianDailyGrowthBytes,
    net_daily_growth_bytes: netDailyGrowthBytes,
    projected_days_to_warning_65pct: projected(maxBytes * 0.65),
    projected_days_to_critical_90pct: projected(maxBytes * 0.9),
    projected_days_to_max: projected(maxBytes),
  }
}

// D7a observation only: runway to the 90% critical line, alerted below this many days.
export const STORAGE_CAPACITY_RUNWAY_ALERT_DAYS = 30

export type StorageCapacityRunway = {
  domain: StorageCapacityRow['domain']
  binding_name: string
  utilization_pct: number
  forecast_status: StorageCapacityGrowthEstimate['status']
  daily_growth_bytes: number | null
  projected_days_to_critical_90pct: number | null
}

export async function loadStorageCapacityRunway(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  rows: readonly StorageCapacityRow[],
  observedDate: string,
): Promise<StorageCapacityRunway[]> {
  // Same history window and replay exclusion as storage-capacity-report.
  const [history, baselines] = await Promise.all([
    databaseForDataDomain(env, 'ops').prepare(`
      SELECT binding_name, used_bytes, observed_date
        FROM storage_capacity_daily
       WHERE observed_date >= date(?, '-45 days')
         AND date(observed_at, '+8 hours') = observed_date
       ORDER BY observed_date ASC, observed_at ASC
    `).bind(observedDate).all<{ binding_name: string; used_bytes: number; observed_date: string }>(),
    loadStorageCapacityBackfillBaselines(env),
  ])
  const baselineByDomain = new Map(
    (baselines.results ?? []).map((row) => [row.domain, row.baseline_after] as const),
  )
  const legacyBaseline = [...baselineByDomain.values()].sort().at(-1) ?? null
  return rows.map((row) => {
    const points = (history.results ?? [])
      .filter((point) => point.binding_name === row.binding_name)
      .map((point) => ({ observed_date: point.observed_date, used_bytes: Number(point.used_bytes) }))
    points.push({ observed_date: observedDate, used_bytes: row.used_bytes })
    const estimate = buildStorageCapacityGrowthEstimate({
      currentUsedBytes: row.used_bytes,
      maxBytes: row.max_bytes,
      history: points,
      baselineAfter: row.domain === 'legacy' ? legacyBaseline : baselineByDomain.get(row.domain) ?? null,
    })
    return {
      domain: row.domain,
      binding_name: row.binding_name,
      utilization_pct: row.utilization_pct,
      forecast_status: estimate.status,
      daily_growth_bytes: estimate.daily_growth_bytes,
      projected_days_to_critical_90pct: estimate.projected_days_to_critical_90pct,
    }
  })
}

// Card #956 (P3 ops 956-ng): Additive PG-native SQL constants (D1 runtime untouched).
// Shared writers across batches on `ops.storage_capacity_daily`:
//   - worker/src/lib/storageCapacityTelemetry.ts (956-ng): sole writer; single-row PK `(observed_date, domain, binding_name)` upsert.
// Deterministic ORDER BY tie-breakers verified against SQLite EXPLAIN QUERY PLAN:
//   - `loadBackfillBaselines`: `ORDER BY domain ASC` (matches SQLite GROUP BY sort order).
//   - `loadCapacityRunwayHistory`: `ORDER BY observed_date ASC, observed_at ASC, domain ASC, binding_name ASC`
//     (matches SQLite PK index scan `sqlite_autoindex_storage_capacity_daily_1` so caller `byDate.set()` last-row-wins is deterministic).
export const STORAGE_CAPACITY_TELEMETRY_PG_SQL = {
  loadBackfillBaselines: {
    statementKey: 'ops:read:4d27c026df424b45',
    pgSql: `SELECT domain, substr(MAX(updated_at), 1, 10) AS baseline_after
  FROM ops.data_domain_backfill_cursors
 GROUP BY domain
 ORDER BY domain ASC`,
  },
  upsertStorageCapacityDaily: {
    statementKey: 'ops:write:f6800edb28a74d1d',
    pgSql: `INSERT INTO ops.storage_capacity_daily (
  observed_date, domain, binding_name, used_bytes, max_bytes,
  utilization_pct, status, measurement_source, observed_at
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, 'd1_result_meta_size_after',
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (observed_date, domain, binding_name) DO UPDATE SET
  used_bytes = EXCLUDED.used_bytes,
  max_bytes = EXCLUDED.max_bytes,
  utilization_pct = EXCLUDED.utilization_pct,
  status = EXCLUDED.status,
  measurement_source = EXCLUDED.measurement_source,
  observed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  loadCapacityRunwayHistory: {
    statementKey: 'ops:read:889fce90ad29343d',
    pgSql: `SELECT binding_name, used_bytes, observed_date
  FROM ops.storage_capacity_daily
 WHERE observed_date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($1, '-45 days'))
   AND sv_compat.sqlite_date(sv_compat.sqlite_datetime(observed_at, '+8 hours')) = observed_date
 ORDER BY observed_date ASC NULLS FIRST, observed_at ASC NULLS FIRST, domain ASC, binding_name ASC`,
  },
} as const
