import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sha256Text } from './datasetSnapshots'

// Rebuilds archived Learning `predictions` chunks (R2 ten_year_cold_archive) whose rows carry the
// market risk of a later day. verify_service stamped market_risk_level/score from the latest
// market_risk row at verification time; the fix stamps the row as of the prediction's own date
// (verify_service.load_market_risk_asof). The fixed verifier only stamps rows it verifies now
// (verified_at IS NULL); hot rows verified before the fix get a separate one-off backfill, and
// archived rows can only be corrected here.
//
// Archives are content addressed and immutable, so a corrected chunk is a new object. One chunk:
//   1. GET the released chunk, verify the object checksum, the row_checksum and that the body
//      re-serializes byte for byte (so only the two stamped fields can change).
//   2. Re-stamp every verified row from core market_risk as of its own date; unverified rows keep
//      the NULL the verifier left them.
//   3. No change: done. Otherwise PUT the new body at its content address (create-only) and verify
//      the stored bytes.
//   4. ops, one batch: retire the old manifest to superseded_run, insert the new ready manifest
//      (only if this batch retired the old one) and its success run item. Readers list ready
//      ten_year_cold_archive manifests only, so they see the old chunk or the new one, never both.
//   5. learning, one batch: the release receipt of the new chunk plus the prediction_cold_stats_v1
//      bucket delta. The receipt marks the delta as applied, so a retry never applies it twice.
// A chunk this tool wrote whose learning half is missing (an interrupted run) is finished from the
// chunk it superseded before anything else; it is never re-stamped again until that delta is in.
// ops goes first: reconcileRetentionReleases repairs a learning receipt without an ops item only
// from a ready manifest, and the new manifest is ready from step 4 on.

type Row = Record<string, unknown>
type Manifest = {
  artifact_id: string
  domain: string
  business_date: string
  producer_run_id: string
  canonical_run_id: string | null
  r2_key: string
  checksum: string
  schema_version: string
  row_count: number
  byte_size: number
  retain_until: string | null
  metadata_json: string | null
  release_verified_at: string | null
}
type Risk = { level: unknown; score: unknown }
type ArtifactStore = {
  get(key: string): Promise<{ size?: number; text(): Promise<string> } | null>
  put(key: string, body: string, options?: Record<string, unknown>): Promise<unknown>
}
export type RetentionColdRestampEnv = Pick<Bindings, 'DB'> & Partial<Bindings>

export const RETENTION_COLD_RESTAMP_CONFIRM_PHRASE = 'RESTAMP_COLD_PREDICTION_MARKET_RISK_V1' as const
export const RETENTION_COLD_RESTAMP_SCHEMA = 'retention-cold-restamp-market-risk-v1' as const
const POLICY_ID = 'learning_lineage_v1'
const DOMAIN = 'retention_learning_lineage_v1_predictions'
const SCHEMA = 'd1-retention-hot-window-drain-v1'
const ITEM_DATASET = 'cold-restamp:predictions'
const MAX_ARCHIVE_BYTES = 7 * 1024 * 1024
const STATS = ['d_low_total', 'd_low_correct', 'd_high_total', 'd_high_correct'] as const
type StatsDelta = { stock_id: number; model_name: string } & Record<(typeof STATS)[number], number>

export type ChunkOutcome = {
  artifact_id: string
  status: 'unchanged' | 'restamped' | 'would_restamp' | 'completed_learning' | 'would_complete_learning' | 'release_unverified' | 'error'
  rows: number
  changed_rows: number
  score_rows: number
  level_rows: number
  /** Unverified rows that still carry a stamp (verification cleared later); reported, never changed. */
  unverified_stamped_rows: number
  new_artifact_id?: string
  new_r2_key?: string
  new_checksum?: string
  new_byte_size?: number
  cold_stats_delta?: StatsDelta[]
  error?: string
}

const RELEASE_VERIFIED_AT = `(SELECT MAX(i.completed_at) FROM data_retention_run_items i WHERE i.status='success'
        AND i.deleted_rows=a.row_count
        AND CASE WHEN json_valid(i.evidence_json) THEN json_extract(i.evidence_json,'$.artifact_id') END=+a.artifact_id
        AND CASE WHEN json_valid(i.evidence_json) THEN json_extract(i.evidence_json,'$.checksum') END=a.checksum)`
const MANIFEST_COLUMNS = `a.artifact_id,a.domain,a.business_date,a.producer_run_id,a.canonical_run_id,a.r2_key,a.checksum,
      a.schema_version,a.row_count,a.byte_size,a.retain_until,a.metadata_json,${RELEASE_VERIFIED_AT} release_verified_at`

function fail(code: string): never {
  throw new Error(`retention_cold_restamp_${code}`)
}

function metadataOf(manifest: Manifest): Record<string, any> {
  try {
    const value = JSON.parse(manifest.metadata_json || '{}')
    return value && typeof value === 'object' && !Array.isArray(value) ? value : {}
  } catch { return {} }
}

/** verify_service._prediction_bar_start: the prediction's own business date. */
function riskDate(row: Row): string {
  const source = row.prediction_date ? row.prediction_date : row.generated_at
  const text = String(source ?? '')
  if (!/^\d{4}-\d{2}-\d{2}/.test(text)) fail(`row_date_invalid:${String(row.id)}`)
  return text.slice(0, 10)
}

/** verify_service.load_market_risk_asof: the last core market_risk row dated on or before each date. */
export async function loadMarketRiskAsOf(core: D1Database, dates: Iterable<string>): Promise<Map<string, Risk | null>> {
  const wanted = [...new Set(dates)].sort()
  const out = new Map<string, Risk | null>()
  if (!wanted.length) return out
  const rows = ((await core.prepare(`SELECT date, risk_level, risk_score
    FROM market_risk
    WHERE date <= ?
      AND date >= COALESCE((SELECT MAX(date) FROM market_risk WHERE date <= ?), ?)
    ORDER BY date ASC`).bind(wanted.at(-1), wanted[0], wanted[0]).all<Row>()).results ?? [])
    .filter((row) => row.date).map((row) => ({ date: String(row.date), risk_level: row.risk_level, risk_score: row.risk_score }))
    .sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0))
  for (const date of wanted) {
    let index = -1
    for (let lo = 0, hi = rows.length; lo < hi;) {
      const mid = (lo + hi) >> 1
      if (rows[mid].date <= date) { index = mid; lo = mid + 1 } else hi = mid
    }
    out.set(date, index >= 0 ? { level: rows[index].risk_level ?? null, score: rows[index].risk_score ?? null } : null)
  }
  return out
}

/** Rows with corrected stamps; only market_risk_level and market_risk_score can differ. */
export function restampRows(rows: Row[], risk: Map<string, Risk | null>) {
  let scoreRows = 0, levelRows = 0, changedRows = 0, unverifiedStampedRows = 0
  const out = rows.map((row) => {
    if (!('market_risk_level' in row) || !('market_risk_score' in row)) fail('row_columns_missing')
    // The verifier stamps only the rows it verifies; an unverified row keeps whatever it has.
    if (row.verified_at == null) {
      if (row.market_risk_level != null) unverifiedStampedRows++
      return row
    }
    const asOf = risk.get(riskDate(row))
    if (asOf === undefined) fail('risk_date_unresolved')
    const level = asOf?.level ?? null, score = asOf?.score ?? null
    const levelChanged = row.market_risk_level !== level, scoreChanged = row.market_risk_score !== score
    if (!levelChanged && !scoreChanged) return row
    changedRows++
    if (levelChanged) levelRows++
    if (scoreChanged) scoreRows++
    // Spread keeps every key in place, so the row's column order is unchanged.
    return { ...row, market_risk_level: level, market_risk_score: score }
  })
  return { rows: out, changedRows, scoreRows, levelRows, unverifiedStampedRows }
}

function bucket(level: unknown): 'low' | 'high' | null {
  return level === 'green' || level === 'yellow' ? 'low' : level === 'red' || level === 'black' ? 'high' : null
}

/** prediction_cold_stats_v1 change when `before` is replaced by `after` (the d_low_* / d_high_* columns). */
export function coldStatsDelta(before: Row[], after: Row[]): StatsDelta[] {
  if (before.length !== after.length) fail('stats_rows_mismatch')
  const deltas = new Map<string, StatsDelta>()
  before.forEach((old, index) => {
    const now = after[index]
    if (old.id !== now.id || old.stock_id !== now.stock_id || old.model_name !== now.model_name) fail('stats_rows_mismatch')
    const correct = old.direction_correct
    if (correct !== 0 && correct !== 1) return // SQL: direction_correct IN (0,1)
    const from = bucket(old.market_risk_level), to = bucket(now.market_risk_level)
    if (from === to) return
    const key = JSON.stringify([old.stock_id, old.model_name])
    const delta = deltas.get(key) ?? { stock_id: Number(old.stock_id), model_name: String(old.model_name),
      d_low_total: 0, d_low_correct: 0, d_high_total: 0, d_high_correct: 0 }
    if (from) { delta[`d_${from}_total`] -= 1; delta[`d_${from}_correct`] -= correct }
    if (to) { delta[`d_${to}_total`] += 1; delta[`d_${to}_correct`] += correct }
    deltas.set(key, delta)
  })
  return [...deltas.values()].filter((delta) => STATS.some((name) => delta[name] !== 0))
}

type Chunk = { raw: string; body: Record<string, any>; rows: Row[] }

/** The released chunk, verified end to end; throws on any mismatch. */
async function readChunk(store: ArtifactStore, manifest: Manifest): Promise<Chunk> {
  if (!(manifest.byte_size > 0 && manifest.byte_size <= MAX_ARCHIVE_BYTES)) fail('archive_size_invalid')
  const object = await store.get(manifest.r2_key)
  if (!object) fail('archive_missing')
  if (object.size != null && object.size !== manifest.byte_size) fail('archive_size_mismatch')
  const raw = await object.text()
  if (await sha256Text(raw) !== manifest.checksum) fail('checksum_mismatch')
  const body = JSON.parse(raw)
  const payload = body?.payload
  if (body?.domain !== DOMAIN || body.schema_version !== SCHEMA || body.business_date !== manifest.business_date
      || payload?.schema_version !== SCHEMA || payload.dataset_id !== 'predictions' || payload.source_domain !== 'learning'
      || payload.policy_id !== POLICY_ID || !Array.isArray(payload.rows) || payload.rows.length !== manifest.row_count)
    fail('payload_mismatch')
  if (await sha256Text(JSON.stringify(payload.rows)) !== payload.row_checksum) fail('row_checksum_mismatch')
  // A body this code cannot re-serialize byte for byte could change in more than the two stamps.
  if (JSON.stringify(body) !== raw) fail('body_not_canonical')
  return { raw, body, rows: payload.rows as Row[] }
}

/** The drain's content address (writeEvidenceArtifact) with the new digest, derived from the old one. */
function contentAddress(manifest: Manifest, checksum: string) {
  const digest = checksum.replace(/^sha256:/, '').slice(0, 24)
  const old = manifest.checksum.replace(/^sha256:/, '').slice(0, 24)
  const prefix = `evidence/class=ten_year_cold_archive/domain=${DOMAIN}/business_date=${manifest.business_date}/chunk=`
  if (!/^\d{4}-\d{2}-\d{2}$/.test(manifest.business_date) || manifest.r2_key !== `${prefix}${old}.json`
      || manifest.artifact_id !== `artifact:${DOMAIN}:${manifest.business_date}:${old}`)
    fail('manifest_address_unexpected')
  return { artifactId: `artifact:${DOMAIN}:${manifest.business_date}:${digest}`, r2Key: `${prefix}${digest}.json` }
}

async function putVerified(store: ArtifactStore, key: string, body: string, checksum: string): Promise<void> {
  let stored = await store.get(key)
  if (!stored) {
    try {
      await store.put(key, body, {
        httpMetadata: { contentType: 'application/json; charset=utf-8' },
        customMetadata: { checksum, schema_version: SCHEMA },
        onlyIf: { etagDoesNotMatch: '*' },
      })
    } catch (error) {
      // An identical concurrent create may win the race; the bytes are verified below either way.
      if (!(await store.get(key))) throw error
    }
    stored = await store.get(key)
  }
  if (!stored) fail(`r2_readback_missing:${key}`)
  if (await sha256Text(await stored.text()) !== checksum) fail(`r2_readback_checksum_mismatch:${key}`)
}

type ReleaseIdentity = { artifact_id: string; checksum: string; row_count: number }

/** True when the learning receipt of this chunk exists (and matches it). */
async function learningReceipt(learning: D1Database, manifest: ReleaseIdentity): Promise<boolean> {
  const receipt = await learning.prepare(`SELECT checksum,dataset_id,row_count FROM learning_retention_releases_v1 WHERE artifact_id=?`)
    .bind(manifest.artifact_id).first<{ checksum: string; dataset_id: string; row_count: number }>()
  if (receipt && (receipt.checksum !== manifest.checksum || receipt.dataset_id !== 'predictions'
      || receipt.row_count !== manifest.row_count)) fail('receipt_conflict')
  return receipt != null
}

/** Learning step: receipt of the new chunk plus the cold stats delta, once (the receipt is the marker). */
async function releaseLearning(learning: D1Database, manifest: ReleaseIdentity, delta: StatsDelta[]): Promise<void> {
  if (await learningReceipt(learning, manifest)) return
  const keys = JSON.stringify(delta.map((item) => [item.stock_id, item.model_name]))
  if (delta.length) {
    const present = await learning.prepare(`SELECT COUNT(*) n FROM prediction_cold_stats_v1 s, json_each(?) k
      WHERE s.stock_id=json_extract(k.value,'$[0]') AND s.model_name=json_extract(k.value,'$[1]')`).bind(keys).first<{ n: number }>()
    if (Number(present?.n) !== delta.length) fail('cold_stats_rows_missing')
  }
  await learning.batch([
    ...delta.map((item) => learning.prepare(`UPDATE prediction_cold_stats_v1 SET
        d_low_total=d_low_total+?, d_low_correct=d_low_correct+?, d_high_total=d_high_total+?, d_high_correct=d_high_correct+?,
        updated_at=CURRENT_TIMESTAMP
      WHERE stock_id=? AND model_name=?`)
      .bind(item.d_low_total, item.d_low_correct, item.d_high_total, item.d_high_correct, item.stock_id, item.model_name)),
    // row_count fails its CHECK (and rolls the delta back) unless every touched total is still consistent.
    learning.prepare(`INSERT INTO learning_retention_releases_v1(artifact_id,checksum,dataset_id,row_count)
      VALUES(?,?,'predictions',CASE WHEN (SELECT COUNT(*) FROM prediction_cold_stats_v1 s, json_each(?) k
        WHERE s.stock_id=json_extract(k.value,'$[0]') AND s.model_name=json_extract(k.value,'$[1]')
          AND s.d_low_correct BETWEEN 0 AND s.d_low_total AND s.d_high_correct BETWEEN 0 AND s.d_high_total)=? THEN ? ELSE -1 END)`)
      .bind(manifest.artifact_id, manifest.checksum, keys, delta.length, manifest.row_count),
  ])
}

async function releaseProof(ops: D1Database, artifactId: string): Promise<Manifest | null> {
  return ops.prepare(`SELECT ${MANIFEST_COLUMNS} FROM run_artifacts a WHERE a.artifact_id=?`).bind(artifactId).first<Manifest>()
}

async function restampChunk(env: RetentionColdRestampEnv, manifest: Manifest, execute: boolean, now: string): Promise<ChunkOutcome> {
  const store = env.ARTIFACTS as unknown as ArtifactStore
  const ops = databaseForDataDomain(env, 'ops'), learning = databaseForDataDomain(env, 'learning')
  const base = { artifact_id: manifest.artifact_id, rows: manifest.row_count, changed_rows: 0, score_rows: 0, level_rows: 0,
    unverified_stamped_rows: 0 }
  // Only a released chunk (ops release item present) is re-stamped. An unreleased orphan's rows are
  // still hot, and one whose ops item is still missing belongs to reconcileRetentionReleases first.
  if (!manifest.release_verified_at) return { ...base, status: 'release_unverified' }
  const chunk = await readChunk(store, manifest)

  // A chunk this tool wrote is complete once its learning receipt exists. An interrupted run left
  // only the ops half: finish the learning half from the superseded chunk first, and stop here.
  // Re-stamping it again before that would supersede it and lose its cold stats delta for good.
  const previous = metadataOf(manifest).market_risk_restamp
  if (previous && !await learningReceipt(learning, manifest)) {
    const old = await releaseProof(ops, String(previous.supersedes_artifact_id ?? ''))
    if (!old || old.checksum !== previous.supersedes_checksum || !old.release_verified_at) fail('superseded_chunk_missing')
    const delta = coldStatsDelta((await readChunk(store, old)).rows, chunk.rows)
    if (execute) await releaseLearning(learning, manifest, delta)
    return { ...base, status: execute ? 'completed_learning' : 'would_complete_learning', cold_stats_delta: delta }
  }

  const dates = chunk.rows.filter((row) => row.verified_at != null).map(riskDate)
  const stamped = restampRows(chunk.rows, await loadMarketRiskAsOf(databaseForDataDomain(env, 'core'), dates))
  const counts = { changed_rows: stamped.changedRows, score_rows: stamped.scoreRows, level_rows: stamped.levelRows,
    unverified_stamped_rows: stamped.unverifiedStampedRows }
  if (!stamped.changedRows) return { ...base, ...counts, status: 'unchanged' }

  const rowChecksum = await sha256Text(JSON.stringify(stamped.rows))
  const body = JSON.stringify({ ...chunk.body, payload: { ...chunk.body.payload, row_checksum: rowChecksum, rows: stamped.rows } })
  const checksum = await sha256Text(body)
  const { artifactId, r2Key } = contentAddress(manifest, checksum)
  const byteSize = new TextEncoder().encode(body).length
  if (byteSize > MAX_ARCHIVE_BYTES) fail('archive_size_invalid')
  const delta = coldStatsDelta(chunk.rows, stamped.rows)
  const outcome = { ...base, ...counts, new_artifact_id: artifactId, new_r2_key: r2Key, new_checksum: checksum,
    new_byte_size: byteSize, cold_stats_delta: delta }
  if (!execute) return { ...outcome, status: 'would_restamp' }

  const claim = await ops.prepare(`SELECT status FROM artifact_deletion_claims_v1 WHERE artifact_id=? OR r2_key=?`)
    .bind(artifactId, r2Key).first()
  if (claim) fail('artifact_delete_in_progress_or_done')
  try {
    await putVerified(store, r2Key, body, checksum)

    const metadata = { ...metadataOf(manifest), market_risk_restamp: {
      schema_version: RETENTION_COLD_RESTAMP_SCHEMA, supersedes_artifact_id: manifest.artifact_id,
      supersedes_checksum: manifest.checksum, ...counts, restamped_at: now } }
    const runId = `retention-cold-restamp-market-risk:${artifactId}`
    const evidence = { schema_version: SCHEMA, restamp_schema_version: RETENTION_COLD_RESTAMP_SCHEMA,
      artifact_id: artifactId, checksum, r2_key: r2Key, checksum_verified_at: now,
      supersedes_artifact_id: manifest.artifact_id, supersedes_checksum: manifest.checksum,
      // Release proof for readers (deleted_rows = row_count); the rows left hot with the original chunk.
      restamp_only: true, deleted_now: 0, archive_before_delete: true, ...counts }
    await ops.batch([
      ops.prepare(`UPDATE run_artifacts SET retention_class='superseded_run',
          metadata_json=json_set(CASE WHEN json_valid(metadata_json) THEN metadata_json ELSE '{}' END,
            '$.superseded_by',?,'$.superseded_reason',?),
          updated_at=CURRENT_TIMESTAMP
        WHERE artifact_id=? AND checksum=? AND retention_class='ten_year_cold_archive' AND status='ready'
          AND payload_deleted_at IS NULL`)
        .bind(artifactId, RETENTION_COLD_RESTAMP_SCHEMA, manifest.artifact_id, manifest.checksum),
      // status fails its CHECK (rolling the batch back) unless the statement above retired the old chunk.
      ops.prepare(`INSERT INTO run_artifacts (
          artifact_id, retention_class, status, domain, business_date, producer_run_id, canonical_run_id, r2_key,
          checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold,
          hard_ref_count, checksum_verified_at, metadata_json, updated_at
        ) VALUES (?, 'ten_year_cold_archive', CASE WHEN changes()=1 THEN 'ready' ELSE 'superseded_chunk_not_retired' END,
          ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, CURRENT_TIMESTAMP)`)
        .bind(artifactId, DOMAIN, manifest.business_date, `${manifest.producer_run_id}:market-risk-restamp`,
          manifest.canonical_run_id ?? null, r2Key, checksum, SCHEMA, manifest.row_count, byteSize, now,
          manifest.retain_until ?? null, now, JSON.stringify(metadata)),
      ops.prepare(`INSERT OR IGNORE INTO data_retention_runs(run_id,policy_id,business_date,status,completed_at)
        VALUES(?,?,?,'success',CURRENT_TIMESTAMP)`).bind(runId, POLICY_ID, now.slice(0, 10)),
      ops.prepare(`INSERT OR IGNORE INTO data_retention_run_items(run_id,dataset_id,status,archived_rows,
          deleted_rows,archived_bytes,backlog_remaining,evidence_json)
        VALUES(?,?,'success',?,?,?,0,?)`)
        .bind(runId, ITEM_DATASET, manifest.row_count, manifest.row_count, byteSize, JSON.stringify(evidence)),
    ])
    await releaseLearning(learning, { artifact_id: artifactId, checksum, row_count: manifest.row_count }, delta)
  } catch (caught) {
    // Once R2 holds the new generation its ops batch may have committed (making it the ready chunk)
    // even if a later step failed; the runner keeps its cursor below it so the next pass revisits it.
    throw Object.assign(caught instanceof Error ? caught : new Error(String(caught)), { newArtifactId: artifactId })
  }
  return { ...outcome, status: 'restamped' }
}

/**
 * One bounded pass over released predictions chunks in artifact order, starting after `cursor`.
 * Dry run unless `execute`. Stops at the first failing chunk, and after a chunk whose learning half it
 * finished; `next_cursor` resumes after the last chunk that is done (or just below a new generation
 * that a failed step may have left ready), and re-running a finished chunk finds it unchanged.
 */
export async function runRetentionColdRestamp(env: RetentionColdRestampEnv, options: {
  execute?: boolean
  limit?: number
  cursor?: string | null
  now?: string
} = {}) {
  if (!env.ARTIFACTS) fail('r2_binding_missing')
  const execute = options.execute === true
  const limit = Math.max(1, Math.min(25, Math.floor(options.limit ?? 10)))
  const now = options.now ?? new Date().toISOString()
  const ops = databaseForDataDomain(env, 'ops')
  const manifests = (await ops.prepare(`SELECT ${MANIFEST_COLUMNS}
    FROM run_artifacts a
    WHERE a.domain=? AND a.schema_version=? AND a.retention_class='ten_year_cold_archive' AND a.status='ready'
      AND a.payload_deleted_at IS NULL AND a.artifact_id>?
    ORDER BY a.artifact_id LIMIT ?`).bind(DOMAIN, SCHEMA, options.cursor ?? '', limit).all<Manifest>()).results ?? []
  const chunks: ChunkOutcome[] = []
  let cursor = options.cursor ?? null
  let error: string | null = null
  let revisit = false
  for (const manifest of manifests) {
    try {
      const outcome = await restampChunk(env, manifest, execute, now)
      chunks.push(outcome)
      // A chunk whose learning half was just finished is re-checked on the next pass, not skipped.
      if (outcome.status === 'completed_learning') { revisit = true; break }
      cursor = manifest.artifact_id
    } catch (caught) {
      error = caught instanceof Error ? caught.message : String(caught)
      const newArtifactId = (caught as { newArtifactId?: unknown })?.newArtifactId
      // A new generation can sort before the cursor (same business date): resume just below it.
      if (typeof newArtifactId === 'string' && cursor != null && newArtifactId <= cursor) cursor = newArtifactId.slice(0, -1)
      chunks.push({ artifact_id: manifest.artifact_id, status: 'error', rows: manifest.row_count,
        changed_rows: 0, score_rows: 0, level_rows: 0, unverified_stamped_rows: 0,
        ...(typeof newArtifactId === 'string' ? { new_artifact_id: newArtifactId } : {}), error })
      break
    }
  }
  const count = (status: ChunkOutcome['status']) => chunks.filter((chunk) => chunk.status === status).length
  const sum = (field: 'changed_rows' | 'score_rows' | 'level_rows' | 'unverified_stamped_rows') => chunks.reduce((total, chunk) => total + chunk[field], 0)
  return {
    schema_version: RETENTION_COLD_RESTAMP_SCHEMA,
    status: error ? 'error' as const : execute ? 'success' as const : 'dry_run' as const,
    dry_run: !execute,
    scanned: chunks.length,
    restamped: count('restamped') + count('would_restamp'),
    completed_learning: count('completed_learning') + count('would_complete_learning'),
    unchanged: count('unchanged'),
    release_unverified: count('release_unverified'),
    changed_rows: sum('changed_rows'),
    score_rows: sum('score_rows'),
    level_rows: sum('level_rows'),
    unverified_stamped_rows: sum('unverified_stamped_rows'),
    cold_stats_delta_keys: chunks.reduce((total, chunk) => total + (chunk.cold_stats_delta?.length ?? 0), 0),
    next_cursor: cursor,
    done: !error && !revisit && manifests.length < limit,
    chunks,
    ...(error ? { error } : {}),
  }
}

export function summarizeRetentionColdRestamp(result: Awaited<ReturnType<typeof runRetentionColdRestamp>>): string {
  return [
    `retention_cold_restamp_market_risk status=${result.status}`,
    `dry_run=${result.dry_run}`,
    `scanned=${result.scanned}`,
    `restamped=${result.restamped}`,
    `completed_learning=${result.completed_learning}`,
    `unchanged=${result.unchanged}`,
    `release_unverified=${result.release_unverified}`,
    `changed_rows=${result.changed_rows}`,
    `score_rows=${result.score_rows}`,
    `level_rows=${result.level_rows}`,
    `unverified_stamped_rows=${result.unverified_stamped_rows}`,
    `cold_stats_delta_keys=${result.cold_stats_delta_keys}`,
    `next_cursor=${result.next_cursor ?? ''}`,
    `done=${result.done}`,
    // Per-chunk plan (new key, rows, cold stats delta) for the operator reviewing a dry run.
    `chunks=${JSON.stringify(result.chunks)}`,
  ].join(' ')
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL & concurrency lock contracts (D1 runtime untouched).
//
// Cross-Batch Lock Alignment (CRITICAL — byte-for-byte match with PR #930 / 954-b2):
// 1. `learning:decision_log_released_floor`: shared 64-bit advisory lock across ALL writers/guards
//    to `learning.learning_retention_releases_v1` and `learning.prediction_cold_stats_v1`:
//      - worker/src/lib/strategyLearning.ts (954-b2, PR #930): STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL
//      - worker/src/lib/learningReleasedDateFloor.ts (954-b6): released-date floor writer/reader
//      - worker/src/lib/retentionColdRestamp.ts (956-b3): updatePredictionColdStats + insertLearningRetentionRelease
//      - worker/src/lib/retentionPredictionColdStats.ts (954-b3): prediction_cold_stats_v1 writer
//      - worker/src/lib/retentionSourceRelease.ts (954-wait): learning_retention_releases_v1 writer
//    Every PG transaction executing `releaseLearning` MUST run BEFORE writes:
//      a. `RETENTION_COLD_RESTAMP_LEARNING_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//      b. `RETENTION_COLD_RESTAMP_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL`
//      c. `RETENTION_COLD_RESTAMP_COLD_STATS_ROW_LOCK_PG_SQL` (`FOR UPDATE` in deterministic PK order)
//
// 2. `ops:retention_cold_restamp:<old_artifact_id>`: serializes the 4-statement ops chunk-supersede
//    transaction (`retireOldColdArchiveManifest` + `insertRestampedColdArchiveManifest` +
//    `insertColdRestampRun` + `insertColdRestampRunItem`) with standalone `FOR UPDATE` on the old manifest.
//    PG replaces SQLite's `changes()=1` check with a single-parse JSONB containment check verifying
//    the exact superseded manifest retired to `$1` (`new_artifact_id`) in the same transaction.
export const RETENTION_COLD_RESTAMP_LEARNING_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const RETENTION_COLD_RESTAMP_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))"
export const RETENTION_COLD_RESTAMP_COLD_STATS_ROW_LOCK_PG_SQL = `SELECT s.stock_id, s.model_name
  FROM learning.prediction_cold_stats_v1 AS s
  JOIN jsonb_array_elements($1::text::jsonb) AS k(value)
    ON s.stock_id = (k.value ->> 0)::bigint
   AND s.model_name = (k.value ->> 1)
 ORDER BY s.stock_id ASC, s.model_name ASC
 FOR UPDATE`

export const RETENTION_COLD_RESTAMP_OPS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const RETENTION_COLD_RESTAMP_OPS_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:retention_cold_restamp:' || $1::text, 0))"
export const RETENTION_COLD_RESTAMP_OPS_MANIFEST_ROW_LOCK_PG_SQL = `SELECT artifact_id
  FROM ops.run_artifacts
 WHERE artifact_id = $1
 FOR UPDATE`

const RELEASE_VERIFIED_AT_PG = `(
  SELECT MAX(i.completed_at)
    FROM ops.data_retention_run_items AS i
   WHERE i.status = 'success'
     AND i.deleted_rows = a.row_count
     AND CASE
           WHEN sv_compat.json_valid(i.evidence_json)
           THEN i.evidence_json::jsonb @> jsonb_build_object('artifact_id', a.artifact_id, 'checksum', a.checksum)
           ELSE FALSE
         END
)`
const MANIFEST_COLUMNS_PG = `a.artifact_id, a.domain, a.business_date, a.producer_run_id, a.canonical_run_id, a.r2_key, a.checksum,
       a.schema_version, a.row_count, a.byte_size, a.retain_until, a.metadata_json, ${RELEASE_VERIFIED_AT_PG} AS release_verified_at`

export const RETENTION_COLD_RESTAMP_PG_SQL = {
  loadMarketRiskAsOf: {
    statementKey: 'core:read:afd2b35600b8e879',
    pgSql: `SELECT date, risk_level, risk_score
  FROM core.market_risk
 WHERE date <= $1
   AND date >= COALESCE((SELECT MAX(date) FROM core.market_risk WHERE date <= $2), $3)
 ORDER BY date ASC`,
  },
  readLearningRetentionReceipt: {
    statementKey: 'learning:read:5b40beb1975778a2',
    pgSql: `SELECT checksum, dataset_id, row_count
  FROM learning.learning_retention_releases_v1
 WHERE artifact_id = $1`,
  },
  countPresentColdStatsRows: {
    statementKey: 'learning:read:d3a473f8ed2f622a',
    pgSql: `SELECT COUNT(*) AS n
  FROM learning.prediction_cold_stats_v1 AS s
  JOIN jsonb_array_elements($1::text::jsonb) AS k(value)
    ON s.stock_id = (k.value ->> 0)::bigint
   AND s.model_name = (k.value ->> 1)`,
  },
  updatePredictionColdStats: {
    statementKey: 'learning:write:61efc774415171ad',
    pgSql: `UPDATE learning.prediction_cold_stats_v1
   SET d_low_total = d_low_total + $1,
       d_low_correct = d_low_correct + $2,
       d_high_total = d_high_total + $3,
       d_high_correct = d_high_correct + $4,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE stock_id = $5
   AND model_name = $6`,
  },
  insertLearningRetentionRelease: {
    statementKey: 'learning:write:bad6eb1a464ac18a',
    pgSql: `INSERT INTO learning.learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)
VALUES (
  $1,
  $2,
  'predictions',
  CASE WHEN (
    SELECT COUNT(*)
      FROM learning.prediction_cold_stats_v1 AS s
      JOIN jsonb_array_elements($3::text::jsonb) AS k(value)
        ON s.stock_id = (k.value ->> 0)::bigint
       AND s.model_name = (k.value ->> 1)
     WHERE s.d_low_correct BETWEEN 0 AND s.d_low_total
       AND s.d_high_correct BETWEEN 0 AND s.d_high_total
  ) = $4 THEN $5 ELSE -1 END
)`,
  },
  readReleaseProofManifest: {
    statementKey: 'ops:read:be55619b15e97572',
    pgSql: `SELECT ${MANIFEST_COLUMNS_PG}
  FROM ops.run_artifacts AS a
 WHERE a.artifact_id = $1`,
  },
  readArtifactDeletionClaim: {
    statementKey: 'ops:read:41935295434be524',
    pgSql: `SELECT status
  FROM ops.artifact_deletion_claims_v1
 WHERE artifact_id = $1 OR r2_key = $2
 ORDER BY CASE WHEN artifact_id = $1 THEN 0 ELSE 1 END ASC, legacy_rowid ASC`,
  },
  retireOldColdArchiveManifest: {
    statementKey: 'ops:write:def788a461e0dda9',
    pgSql: `UPDATE ops.run_artifacts
   SET retention_class = 'superseded_run',
       metadata_json = ((CASE WHEN sv_compat.json_valid(metadata_json) THEN metadata_json::jsonb ELSE '{}'::jsonb END)
         || jsonb_build_object('superseded_by', to_jsonb($1::text), 'superseded_reason', to_jsonb($2::text)))::text,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $3
   AND checksum = $4
   AND retention_class = 'ten_year_cold_archive'
   AND status = 'ready'
   AND payload_deleted_at IS NULL`,
  },
  insertRestampedColdArchiveManifest: {
    statementKey: 'ops:write:41003c103c681fc8',
    pgSql: `INSERT INTO ops.run_artifacts (
  artifact_id, retention_class, status, domain, business_date, producer_run_id, canonical_run_id, r2_key,
  checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold,
  hard_ref_count, checksum_verified_at, metadata_json, updated_at
) VALUES (
  $1,
  'ten_year_cold_archive',
  CASE WHEN (
    SELECT COUNT(*)
      FROM ops.run_artifacts AS prev
     WHERE prev.retention_class = 'superseded_run'
       AND prev.status = 'ready'
       AND prev.payload_deleted_at IS NULL
       AND CASE
             WHEN sv_compat.json_valid(prev.metadata_json)
             THEN prev.metadata_json::jsonb @> jsonb_build_object(
               'superseded_by', $1::text,
               'superseded_reason', '${RETENTION_COLD_RESTAMP_SCHEMA}'
             )
             ELSE FALSE
           END
  ) = 1 THEN 'ready' ELSE 'superseded_chunk_not_retired' END,
  $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 0, 0, 0, $13, $14,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)`,
  },
  insertColdRestampRun: {
    statementKey: 'ops:write:9f895a4612a909bf',
    pgSql: `INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, completed_at)
VALUES ($1, $2, $3, 'success', to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT (run_id) DO NOTHING`,
  },
  insertColdRestampRunItem: {
    statementKey: 'ops:write:8010437b648e73fd',
    pgSql: `INSERT INTO ops.data_retention_run_items (
  run_id, dataset_id, status, archived_rows, deleted_rows, archived_bytes, backlog_remaining, evidence_json
)
VALUES ($1, $2, 'success', $3, $4, $5, 0, $6)
ON CONFLICT (run_id, dataset_id) DO NOTHING`,
  },
  listColdArchiveManifests: {
    statementKey: 'ops:read:c614bfc5b0b38672',
    pgSql: `SELECT ${MANIFEST_COLUMNS_PG}
  FROM ops.run_artifacts AS a
 WHERE a.domain = $1
   AND a.schema_version = $2
   AND a.retention_class = 'ten_year_cold_archive'
   AND a.status = 'ready'
   AND a.payload_deleted_at IS NULL
   AND a.artifact_id > $3
 ORDER BY a.artifact_id ASC
 LIMIT $4`,
  },
} as const
