/** Reuse the Controller's original committed authority, then fence exact D1
 * sources locally. No second evaluator, caller PASS, stored grant or new owner. */
import { controllerJson } from './controllerClient'
import type { Bindings } from '../types'
import transportPolicy from '../../../ml-controller/services/paired_nav_transport_policy.json'

type Row = Record<string, any>
type Anchor = { sql: string; params: any[]; rows: Row[] }
const tables = new Set(['active8_ensemble_pointer_v1', 'active8_ensemble_artifacts_v1',
  'model_artifact_registry', 'model_champion_pointers', 'model_champion_history',
  'paired_nav_review_records_v1', 'paired_nav_review_parts_v1',
  'paired_nav_frozen_manifests_v1', 'paired_nav_frozen_parts_v1', 'paired_nav_cold_objects_v1'])
const canonical = (v: any): any => Array.isArray(v) ? v.map(canonical) : v && typeof v === 'object'
  ? Object.fromEntries(Object.keys(v).sort().map(k => [k, canonical(v[k])])) : v
const same = (a: any, b: any) => JSON.stringify(canonical(a)) === JSON.stringify(canonical(b))
const rowSet = (rows: Row[]) => rows.map(row => JSON.stringify(canonical(row))).sort()
const fail = (): never => { throw new Error('nav_promotion_committed_ml_source_unverified') }
const identity = ['artifact_id', 'cohort_id', 'payload_checksum', 'base_artifact_set_checksum']

function validateAnchor(a: Anchor) {
  // Closed read-only grammar. Never execute arbitrary SQL received over HTTP.
  const match = /^SELECT (\*|part_no,payload_text) FROM ([a-z0-9_]+)(.*)$/.exec(a.sql)
  const predicate = /^(?: WHERE (?:singleton_id=1|(?:artifact_id|record_id|snapshot_id)=\?|(?:retired_at IS NULL AND )?(?:artifact_id|model_name) IN \(\?(?:,\?)*\)))?(?: ORDER BY part_no)?$/
  if (!match || !tables.has(match[2]) || !predicate.test(match[3]) || !Array.isArray(a.params)
    || (a.sql.match(/\?/g) ?? []).length !== a.params.length || !Array.isArray(a.rows)
    || a.rows.some(row => !row || typeof row !== 'object' || Array.isArray(row)
      || Object.keys(row).some(k => !/^[a-z][a-z0-9_]*$/.test(k))
      || Object.values(row).some(v => v !== null && !['string', 'number'].includes(typeof v)))) fail()
}

export type NavBaselineFence = { sql: string; params: any[] }
export async function readCommittedNavBaseline(db: D1Database, env: Bindings | undefined,
  formal: Row): Promise<NavBaselineFence> {
  if (!env?.ML_CONTROLLER_SECRET?.trim()) fail()
  const now = Date.now(), started = performance.now()
  const response = await controllerJson<Row>(env!, '/nav/committed-l3-baseline', {
    method: 'POST', timeoutMs: transportPolicy.controller_read_timeout_seconds * 1000,
    jsonBody: Object.fromEntries(identity.map(k => [k, formal[k]])),
  })
  if (response.schema_version !== 'active8-nav-committed-baseline-v1'
    || response.source !== 'original_committed_nav_publication' || response.read_only !== true
    || !identity.every(k => response.formal?.[k] === formal[k])
    || typeof response.observed_at !== 'string' || !/(?:Z|[+-]\d{2}:\d{2})$/.test(response.observed_at)
    || !Number.isFinite(Date.parse(response.observed_at)) || Date.parse(response.observed_at) < now
    || Date.parse(response.observed_at) > now + Math.ceil(performance.now() - started)
    || !Number.isFinite(Date.parse(response.published_at))
    || Date.parse(response.published_at) > Date.parse(response.observed_at)
    || !Array.isArray(response.anchors) || !response.anchors.length || response.anchors.length > 64) fail()
  const anchors = response.anchors as Anchor[]
  // The authenticated original reader must have read every authority family.
  const required = new Set([...tables].filter(t => !['paired_nav_frozen_parts_v1', 'paired_nav_cold_objects_v1'].includes(t)))
  const manifests = anchors.filter(a => a.sql.startsWith('SELECT * FROM paired_nav_frozen_manifests_v1')).flatMap(a => a.rows)
  for (const manifest of manifests) {
    if (!anchors.some(a => /^SELECT (?:\*|part_no,payload_text) FROM (?:paired_nav_frozen_parts_v1|paired_nav_cold_objects_v1) WHERE snapshot_id=\?/.test(a.sql)
      && a.params[0] === manifest.snapshot_id && a.rows.length > 0)) fail()
  }
  const conditions: string[] = [], params: any[] = []
  for (const anchor of anchors) {
    validateAnchor(anchor)
    required.delete(/^SELECT (?:\*|part_no,payload_text) FROM ([a-z0-9_]+)/.exec(anchor.sql)![1])
    const result = await db.prepare(anchor.sql).bind(...anchor.params).all<Row>()
    if (result.success === false || !Array.isArray(result.results) || !same(rowSet(result.results), rowSet(anchor.rows))) fail()
    // NULL-safe field comparison avoids JS/SQLite JSON float formatting drift.
    // Count + membership also fences an originally empty history population.
    conditions.push(`(SELECT COUNT(*) FROM (${anchor.sql}))=${anchor.rows.length}`)
    params.push(...anchor.params)
    if (anchor.rows.length) {
      const columns = Object.keys(anchor.rows[0]).sort()
      if (!columns.length || anchor.rows.some(row => !same(Object.keys(row).sort(), columns))) fail()
      conditions.push(`NOT EXISTS(SELECT 1 FROM json_each(?) e WHERE NOT EXISTS(SELECT 1 FROM (${anchor.sql}) s WHERE ${columns.map(k => `s.${k} IS json_extract(e.value,'$.${k}')`).join(' AND ')}))`)
      params.push(JSON.stringify(anchor.rows), ...anchor.params)
    }
  }
  if (required.size || params.length > 90) fail() // Leave bindings for downstream pointer/dependency CAS.
  const fence = { sql: conditions.join(' AND '), params }
  await db.prepare(`SELECT CASE WHEN ${fence.sql} THEN 1 ELSE json('nav_promotion_committed_ml_source_changed') END`)
    .bind(...params).first()
  return fence
}

// ── Card #954 (P1 learning Batch 5): PG-native SQL (additive; D1 unchanged) ──

const PG_AUTHORITY_TABLE_COLUMNS: Readonly<Record<string, readonly string[]>> = {
  active8_ensemble_pointer_v1: [
    'singleton_id', 'artifact_id', 'cohort_id', 'payload_checksum',
    'base_artifact_set_checksum', 'promoted_at', 'promotion_reason', 'promotion_evidence_json',
  ],
  active8_ensemble_artifacts_v1: [
    'artifact_id', 'cohort_id', 'training_run_id', 'knowledge_cutoff_date', 'schema_version',
    'payload_json', 'payload_checksum', 'base_artifact_set_checksum', 'validation_decision',
    'validation_json', 'archive_uri', 'state', 'production_effect', 'created_at', 'updated_at',
  ],
  model_artifact_registry: [
    'artifact_id', 'model_name', 'version', 'candidate_type', 'state', 'artifact_path',
    'metadata_path', 'training_run_id', 'training_manifest_path', 'trained_from_snapshot',
    'evaluation_baseline_version', 'final_compared_to', 'feature_policy_version', 'checksum',
    'source_run_date', 'is_monthly', 'offline_gate_status', 'offline_gate_decision',
    'offline_gate_failed_gates', 'offline_evidence_json', 'live_gate_status', 'live_evidence_json',
    'promotion_decision', 'approval_state', 'created_at', 'updated_at',
  ],
  model_champion_pointers: [
    'model_name', 'champion_version', 'champion_artifact_id', 'rollback_version',
    'rollback_artifact_id', 'promoted_at', 'promotion_reason', 'promotion_evidence_json', 'updated_at',
  ],
  model_champion_history: [
    'event_id', 'model_name', 'version', 'artifact_id', 'effective_at', 'retired_at',
    'source', 'evidence_grade', 'evidence_json', 'created_at',
  ],
  paired_nav_review_records_v1: [
    'record_id', 'record_kind', 'protocol_id', 'family_id', 'review_id',
    'as_of_date', 'payload_checksum', 'part_count', 'created_at',
  ],
  paired_nav_review_parts_v1: ['record_id', 'part_no', 'payload_text'],
  paired_nav_frozen_manifests_v1: [
    'snapshot_id', 'signal_date', 'source_run_id', 'frozen_at', 'payload_checksum',
    'part_count', 'prospective', 'snapshot_kind', 'parent_snapshot_id',
  ],
  paired_nav_frozen_parts_v1: ['snapshot_id', 'part_no', 'payload_text'],
  paired_nav_cold_objects_v1: [
    'snapshot_id', 'payload_checksum', 'object_key', 'payload_bytes', 'original_part_count',
    'view_kind', 'view_checksum', 'view_part_count', 'verified_at', 'retain_until',
  ],
}

export const ACTIVE8_NAV_BASELINE_FROZEN_MANIFESTS_PG_SQL =
  `SELECT ${PG_AUTHORITY_TABLE_COLUMNS.paired_nav_frozen_manifests_v1.join(', ')} FROM learning.paired_nav_frozen_manifests_v1`

export function buildCommittedNavBaselineAnchorPgSql(
  d1AnchorSql: string,
  paramOffset = 0,
): { pgSql: string; paramCount: number } {
  const match = /^SELECT (\*|part_no,payload_text) FROM ([a-z0-9_]+)(.*)$/.exec(d1AnchorSql)
  const predicate = /^(?: WHERE (?:singleton_id=1|(?:artifact_id|record_id|snapshot_id)=\?|(?:retired_at IS NULL AND )?(?:artifact_id|model_name) IN \(\?(?:,\?)*\)))?(?: ORDER BY part_no)?$/
  if (!match || !PG_AUTHORITY_TABLE_COLUMNS[match[2]] || !predicate.test(match[3])) {
    throw new Error('nav_promotion_committed_ml_source_unverified')
  }
  const cols = match[1] === '*'
    ? PG_AUTHORITY_TABLE_COLUMNS[match[2]].join(', ')
    : 'part_no, payload_text'
  let idx = paramOffset
  const pgTail = match[3].replace(/\?/g, () => `$${++idx}`)
  return {
    pgSql: `SELECT ${cols} FROM learning.${match[2]}${pgTail}`,
    paramCount: idx - paramOffset,
  }
}

export function buildCommittedNavBaselineFenceGuardPgSql(
  anchors: ReadonlyArray<{ sql: string; rowCount: number; columns?: readonly string[] }>,
): { pgSql: string; totalParams: number } {
  if (!anchors.length) throw new Error('nav_promotion_committed_ml_source_unverified')
  const conditions: string[] = []
  let idx = 0
  for (const anchor of anchors) {
    const countAnchor = buildCommittedNavBaselineAnchorPgSql(anchor.sql, idx)
    idx += countAnchor.paramCount
    conditions.push(`(SELECT COUNT(*) FROM (${countAnchor.pgSql}) AS _cnt) = ${anchor.rowCount}`)
    if (anchor.rowCount > 0) {
      const cols = [...(anchor.columns ?? [])].sort()
      if (!cols.length || cols.some((k) => !/^[a-z][a-z0-9_]*$/.test(k))) {
        throw new Error('nav_promotion_committed_ml_source_unverified')
      }
      const jsonParam = `$${++idx}`
      const memberAnchor = buildCommittedNavBaselineAnchorPgSql(anchor.sql, idx)
      idx += memberAnchor.paramCount
      const cmp = cols
        .map((k) => `(to_jsonb(s) -> '${k}') IS NOT DISTINCT FROM COALESCE(e.value -> '${k}', 'null'::jsonb)`)
        .join(' AND ')
      conditions.push(
        `NOT EXISTS (SELECT 1 FROM jsonb_array_elements(${jsonParam}::text::jsonb) AS e(value) ` +
        `WHERE NOT EXISTS (SELECT 1 FROM (${memberAnchor.pgSql}) AS s WHERE ${cmp}))`,
      )
    }
  }
  return {
    pgSql:
      `SELECT CASE WHEN ${conditions.join(' AND ')} THEN 1 ` +
      `ELSE CAST(('nav_promotion_committed_ml_source_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) ` +
      'END AS baseline_stable',
    totalParams: idx,
  }
}
