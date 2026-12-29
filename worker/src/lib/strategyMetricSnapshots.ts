import type { StrategyEvidenceMetricRow } from './strategyEvidenceMetrics'

export type MetricSnapshotResult = {
  profiles: number
  observations: number
  metric_rows: number
  ready_rows: number
  source: string
  snapshot_run_id: string
  payload_checksum: string
  summary: string
}

type SnapshotReceipt = {
  snapshot_run_id: string
  status: string
  profile_count: number
  observation_count: number
  metric_row_count: number
  ready_row_count: number
  payload_checksum: string
  materialization_source: string
}

async function sha256(text: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text))
  return [...new Uint8Array(hash)].map(byte => byte.toString(16).padStart(2, '0')).join('')
}

export function metricPayloadChecksum(rows: StrategyEvidenceMetricRow[]): Promise<string> {
  return sha256(JSON.stringify(rows))
}

export async function readMetricSnapshot(
  db: D1Database, date: string, definition: string, mode: string, scope: string,
): Promise<MetricSnapshotResult | null> {
  const receipt = await db.prepare(`
    SELECT snapshot_run_id, status, profile_count, observation_count, metric_row_count,
           ready_row_count, payload_checksum, materialization_source
      FROM strategy_evidence_metric_snapshot_runs_v2
     WHERE outcome_as_of_date=? AND definition_version=? AND source_mode=? AND publication_scope=?
  `).bind(date, definition, mode, scope).first<SnapshotReceipt>()
  if (!receipt) return null
  const stored = await db.prepare(`
    SELECT row_json FROM strategy_evidence_metric_snapshot_rows_v2
     WHERE snapshot_run_id=? ORDER BY row_index
  `).bind(receipt.snapshot_run_id).all<{ row_json: string }>()
  if (stored?.success === false || !Array.isArray(stored?.results)) {
    throw new Error(`strategy_metric_snapshot_read_failure:${receipt.snapshot_run_id}`)
  }
  const rows: StrategyEvidenceMetricRow[] = stored.results.map(row => JSON.parse(row.row_json))
  if (receipt.status !== 'ready'
    || rows.length !== Number(receipt.metric_row_count)
    || rows.filter(row => row.metric_status === 'ready').length !== Number(receipt.ready_row_count)
    || await metricPayloadChecksum(rows) !== receipt.payload_checksum
  ) {
    throw new Error(`strategy_metric_snapshot_integrity_failure:${receipt.snapshot_run_id}`)
  }
  return {
    profiles: Number(receipt.profile_count),
    observations: Number(receipt.observation_count),
    metric_rows: rows.length,
    ready_rows: Number(receipt.ready_row_count),
    source: receipt.materialization_source,
    snapshot_run_id: receipt.snapshot_run_id,
    payload_checksum: receipt.payload_checksum,
    summary: `strategy_evidence_metrics receipt=${receipt.snapshot_run_id} profiles=${receipt.profile_count} observations=${receipt.observation_count} rows=${rows.length} ready=${receipt.ready_row_count}`,
  }
}

export async function publishMetricSnapshot(db: D1Database, input: {
  date: string
  definition: string
  mode: string
  scope: string
  source: string
  profiles: number
  observations: number
  readyRows: number
  rows: StrategyEvidenceMetricRow[]
}): Promise<MetricSnapshotResult> {
  const checksum = await metricPayloadChecksum(input.rows)
  const scopeHash = await sha256(input.scope)
  const id = [input.definition, input.date, input.mode, scopeHash.slice(0, 20), checksum.slice(0, 20)].join(':')
  const statements = [db.prepare(`
    INSERT OR IGNORE INTO strategy_evidence_metric_snapshot_runs_v2 (
      snapshot_run_id, outcome_as_of_date, definition_version, source_mode, publication_scope,
      materialization_source, status, profile_count, observation_count, metric_row_count,
      ready_row_count, payload_checksum
    ) VALUES (?, ?, ?, ?, ?, ?, 'ready', ?, ?, ?, ?, ?)
  `).bind(id, input.date, input.definition, input.mode, input.scope, input.source,
    input.profiles, input.observations, input.rows.length, input.readyRows, checksum)]
  statements.push(...input.rows.map((row, index) => db.prepare(`
    INSERT OR IGNORE INTO strategy_evidence_metric_snapshot_rows_v2 (snapshot_run_id, row_index, row_json)
    SELECT ?, ?, ? WHERE EXISTS (
      SELECT 1 FROM strategy_evidence_metric_snapshot_runs_v2 WHERE snapshot_run_id=? AND payload_checksum=?
    )
  `).bind(id, index, JSON.stringify(row), id, checksum)))
  // Receipt and exact values become visible together. A losing claim cannot
  // write any rows, and old v1 receipts/values are never modified.
  await db.batch(statements)
  const receipt = await readMetricSnapshot(db, input.date, input.definition, input.mode, input.scope)
  if (!receipt || receipt.snapshot_run_id !== id || receipt.payload_checksum !== checksum) {
    throw new Error(`strategy_evidence_metric_snapshot_receipt_conflict:${input.date}:${input.mode}:${input.scope}`)
  }
  return receipt
}

export const METRIC_ROWS_CTE_SQL = `WITH metric_snapshot_rows AS (
 SELECT s.snapshot_run_id,s.created_at snapshot_created_at,s.source_mode,
 json_extract(m.row_json,'$.strategy_id') strategy_id,
 json_extract(m.row_json,'$.strategy_version') strategy_version,
 json_extract(m.row_json,'$.strategy_status') strategy_status,
 json_extract(m.row_json,'$.alpha_bucket') alpha_bucket,
 json_extract(m.row_json,'$.primary_horizon_days') primary_horizon_days,
 json_extract(m.row_json,'$.metric_name') metric_name,
 json_extract(m.row_json,'$.metric_value') metric_value,
 json_extract(m.row_json,'$.metric_status') metric_status,
 json_extract(m.row_json,'$.sample_count') sample_count,
 json_extract(m.row_json,'$.mature_dates') mature_dates,
 json_extract(m.row_json,'$.date_start') date_start,
 json_extract(m.row_json,'$.date_end') date_end,
 json_extract(m.row_json,'$.outcome_as_of_date') outcome_as_of_date,
 json_extract(m.row_json,'$.definition_version') definition_version,
 json_extract(m.row_json,'$.evidence_json') evidence_json
 FROM strategy_evidence_metric_snapshot_rows_v2 m
 JOIN strategy_evidence_metric_snapshot_runs_v2 s ON s.snapshot_run_id=m.snapshot_run_id AND s.status='ready'
 UNION ALL
 SELECT s.snapshot_run_id,s.created_at snapshot_created_at,s.source_mode,
m.strategy_id,m.strategy_version,m.strategy_status,m.alpha_bucket,m.primary_horizon_days,m.metric_name,m.metric_value,m.metric_status,m.sample_count,m.mature_dates,m.date_start,m.date_end,m.outcome_as_of_date,m.definition_version,m.evidence_json
 FROM strategy_evidence_metrics_v1 m
 JOIN strategy_evidence_metric_snapshot_runs_v1 s
 ON s.outcome_as_of_date=m.outcome_as_of_date AND s.definition_version=m.definition_version AND s.status='ready'
) `

// Cutoff is Taipei start-of-day. Late materialization cannot enter an earlier decision.
// DENSE_RANK selects one complete revision per date, not one row per metric/profile.
const metricRowsBeforeCutoffs = (publicationExpression: string) => `${METRIC_ROWS_CTE_SQL}, metric_revisions AS (
 SELECT *, DENSE_RANK() OVER (
   PARTITION BY outcome_as_of_date,definition_version,source_mode
   ORDER BY datetime(snapshot_created_at) DESC,snapshot_run_id DESC
 ) snapshot_rank FROM metric_snapshot_rows
 WHERE outcome_as_of_date < ? AND datetime(snapshot_created_at) < ${publicationExpression}
   AND source_mode='authority_bridge'
) `

export const METRIC_ROWS_BEFORE_CUTOFF_SQL = metricRowsBeforeCutoffs("datetime(?,'-8 hours')")
// Policy publication can consume prior-day outcomes already published today.
// Historical decision readers continue using the start-of-day query above.
export const METRIC_ROWS_BEFORE_PUBLICATION_SQL = metricRowsBeforeCutoffs('datetime(?)')

export function strategyPolicyPublicationCutoff(date: string, now = new Date()): string {
  const start = Date.parse(date + 'T00:00:00+08:00')
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || !Number.isFinite(start)
    || !Number.isFinite(now.getTime()) || now.getTime() < start)
    throw new Error('strategy_policy_publication_date_invalid')
  // Delayed recovery cannot import evidence first published on a later day.
  return new Date(Math.min(now.getTime(), start + 86400000)).toISOString()
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL & locks (additive; D1 unchanged) ──
//
// Shared writers on `learning.strategy_evidence_metric_snapshot_runs_v2` and
// `learning.strategy_evidence_metric_snapshot_rows_v2`:
//   - worker/src/lib/strategyMetricSnapshots.ts (954-b5; sole writer)
//
// Transaction lock sequence (READ COMMITTED):
//   1. STRATEGY_METRIC_SNAPSHOT_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. STRATEGY_METRIC_SNAPSHOT_ADVISORY_LOCK_PG_SQL
//      (`learning:strategy_metric_snapshot_v2:<date>:<definition>:<mode>:<scope>`)
//   3. PUBLISH_METRIC_SNAPSHOT_RUN_PG_SQL
//   4. STRATEGY_METRIC_SNAPSHOT_GUARD_LOCK_RUN_SHARE_PG_SQL (`FOR SHARE` on receipt row)
//   5. PUBLISH_METRIC_SNAPSHOT_ROW_PG_SQL (for each row)

export const STRATEGY_METRIC_SNAPSHOT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const STRATEGY_METRIC_SNAPSHOT_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_metric_snapshot_v2:' || $1::text || ':' || $2::text || ':' || $3::text || ':' || $4::text, 0))"

export const STRATEGY_METRIC_SNAPSHOT_GUARD_LOCK_RUN_SHARE_PG_SQL = `
SELECT snapshot_run_id
  FROM learning.strategy_evidence_metric_snapshot_runs_v2
 WHERE snapshot_run_id = $1
 ORDER BY snapshot_run_id ASC
   FOR SHARE
`.trim()

export const READ_METRIC_SNAPSHOT_RECEIPT_PG_SQL = `
SELECT snapshot_run_id, status, profile_count, observation_count, metric_row_count,
       ready_row_count, payload_checksum, materialization_source
  FROM learning.strategy_evidence_metric_snapshot_runs_v2
 WHERE outcome_as_of_date = $1
   AND definition_version = $2
   AND source_mode = $3
   AND publication_scope = $4
`.trim()

export const READ_METRIC_SNAPSHOT_ROWS_PG_SQL = `
SELECT row_json
  FROM learning.strategy_evidence_metric_snapshot_rows_v2
 WHERE snapshot_run_id = $1
 ORDER BY row_index ASC
`.trim()

export const PUBLISH_METRIC_SNAPSHOT_RUN_PG_SQL = `
INSERT INTO learning.strategy_evidence_metric_snapshot_runs_v2 (
  snapshot_run_id, outcome_as_of_date, definition_version, source_mode, publication_scope,
  materialization_source, status, profile_count, observation_count, metric_row_count,
  ready_row_count, payload_checksum
) VALUES ($1, $2, $3, $4, $5, $6, 'ready', $7, $8, $9, $10, $11)
ON CONFLICT DO NOTHING
`.trim()

export const PUBLISH_METRIC_SNAPSHOT_ROW_PG_SQL = `
INSERT INTO learning.strategy_evidence_metric_snapshot_rows_v2 (snapshot_run_id, row_index, row_json)
SELECT $1, $2, $3
 WHERE EXISTS (
   SELECT 1
     FROM learning.strategy_evidence_metric_snapshot_runs_v2
    WHERE snapshot_run_id = $4
      AND payload_checksum = $5
 )
ON CONFLICT DO NOTHING
`.trim()

// Single-parse MATERIALIZED CTE for `m.row_json::jsonb` (Card #979).
export const METRIC_ROWS_CTE_PG_SQL = `
WITH v2_parsed AS MATERIALIZED (
  SELECT s.snapshot_run_id,
         s.created_at AS snapshot_created_at,
         s.source_mode,
         CASE WHEN sv_compat.json_valid(m.row_json) THEN m.row_json::jsonb END AS rj
    FROM learning.strategy_evidence_metric_snapshot_rows_v2 m
    JOIN learning.strategy_evidence_metric_snapshot_runs_v2 s
      ON s.snapshot_run_id = m.snapshot_run_id
     AND s.status = 'ready'
),
metric_snapshot_rows AS (
  SELECT snapshot_run_id,
         snapshot_created_at,
         source_mode,
         (rj ->> 'strategy_id')::text AS strategy_id,
         (rj ->> 'strategy_version')::text AS strategy_version,
         (rj ->> 'strategy_status')::text AS strategy_status,
         (rj ->> 'alpha_bucket')::text AS alpha_bucket,
         (rj ->> 'primary_horizon_days')::bigint AS primary_horizon_days,
         (rj ->> 'metric_name')::text AS metric_name,
         (rj ->> 'metric_value')::double precision AS metric_value,
         (rj ->> 'metric_status')::text AS metric_status,
         (rj ->> 'sample_count')::bigint AS sample_count,
         (rj ->> 'mature_dates')::bigint AS mature_dates,
         (rj ->> 'date_start')::text AS date_start,
         (rj ->> 'date_end')::text AS date_end,
         (rj ->> 'outcome_as_of_date')::text AS outcome_as_of_date,
         (rj ->> 'definition_version')::text AS definition_version,
         (rj ->> 'evidence_json')::text AS evidence_json
    FROM v2_parsed
  UNION ALL
  SELECT s.snapshot_run_id,
         s.created_at AS snapshot_created_at,
         s.source_mode,
         m.strategy_id,
         m.strategy_version,
         m.strategy_status,
         m.alpha_bucket,
         m.primary_horizon_days,
         m.metric_name,
         m.metric_value,
         m.metric_status,
         m.sample_count,
         m.mature_dates,
         m.date_start,
         m.date_end,
         m.outcome_as_of_date,
         m.definition_version,
         m.evidence_json
    FROM learning.strategy_evidence_metrics_v1 m
    JOIN learning.strategy_evidence_metric_snapshot_runs_v1 s
      ON s.outcome_as_of_date = m.outcome_as_of_date
     AND s.definition_version = m.definition_version
     AND s.status = 'ready'
)
`.trim()

const metricRowsBeforeCutoffsPg = (publicationExpressionPg: string) => `${METRIC_ROWS_CTE_PG_SQL},
metric_revisions AS (
  SELECT *,
         DENSE_RANK() OVER (
           PARTITION BY outcome_as_of_date, definition_version, source_mode
           ORDER BY sv_compat.sqlite_datetime(snapshot_created_at) DESC NULLS LAST,
                    snapshot_run_id DESC
         ) AS snapshot_rank
    FROM metric_snapshot_rows
   WHERE outcome_as_of_date < $1
     AND sv_compat.sqlite_datetime(snapshot_created_at) < ${publicationExpressionPg}
     AND source_mode = 'authority_bridge'
)`

export const METRIC_ROWS_BEFORE_CUTOFF_PG_SQL = metricRowsBeforeCutoffsPg(
  "sv_compat.sqlite_datetime($2, '-8 hours')",
)

export const METRIC_ROWS_BEFORE_PUBLICATION_PG_SQL = metricRowsBeforeCutoffsPg(
  'sv_compat.sqlite_datetime($2)',
)
