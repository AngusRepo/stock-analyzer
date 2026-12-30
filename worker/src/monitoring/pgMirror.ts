/**
 * Monitoring Worker read-only endpoint `/v1/pg-mirror/learning` (#800-B2, board#808, SPEC §2.1 & §6).
 *
 * Reads:
 * - OPS_DB `pg_mirror_outbox_v1` (strictly indexed via `idx_pg_mirror_outbox_v1_state_created`,
 *   0 full-table SCANs, graceful `not_enabled` when table 0035 is not yet applied).
 * - KV `db:routing:v1:learning` (fail-safe missing -> d1_only/not_enabled; corrupt/unsupported -> unknown).
 * - KV `pg_mirror:parity:v1:daily` and `pg_mirror:parity:v1:weekly` (fail-closed schema v1 aligned
 *   with PR #750 CR F5; missing/corrupt/invalid/stale -> unknown).
 *
 * Never logs or returns DSNs, tokens, secrets, SQL payloads, or raw exception messages.
 */
import { isoStamp } from './chain'
import { isMissingTableError } from '../lib/d1ErrorClassification'
import { isIsoDate, monitoringPgMirrorOutboxDb, type MonitoringEnv } from './env'

export const PG_MIRROR_DOMAIN = 'learning' as const
export const PG_MIRROR_ROUTING_LEARNING_KEY = 'db:routing:v1:learning' as const
export const PG_MIRROR_PARITY_DAILY_KEY = 'pg_mirror:parity:v1:daily' as const
export const PG_MIRROR_PARITY_WEEKLY_KEY = 'pg_mirror:parity:v1:weekly' as const

export const PG_MIRROR_PARITY_SCHEMA_VERSION = 1 as const
export const PG_MIRROR_PARITY_DAILY_FRESHNESS_MS = 26 * 3600 * 1000 // 26h (#750 F5)
export const PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS = (7 * 24 + 6) * 3600 * 1000 // 7d + 6h (#750 F5)
export const PG_MIRROR_PARITY_MAX_DIFF_TABLES = 20

export type PgMirrorRoutingMode = 'd1_only' | 'dual_write_read_d1' | 'unknown'
export type PgMirrorRoutingStatus = 'not_enabled' | 'd1_only' | 'dual_write_read_d1' | 'unknown'
export type PgMirrorOutboxStatus = 'not_enabled' | 'ok' | 'warn' | 'alert' | 'unknown'
export type PgMirrorParityMode = 'daily' | 'weekly'
export type PgMirrorParityStatus = 'ok' | 'diff' | 'error' | 'stopped'
export type PgMirrorParityState = PgMirrorParityStatus | 'unknown'
export type PgMirrorWeeklyDiffDirection = 'pg_extra' | 'pg_missing' | 'mixed' | 'checksum_only'
export type PgMirrorOverallStatus = 'not_enabled' | 'd1_only' | 'ok' | 'warn' | 'alert' | 'unknown'

const ALLOWED_ROUTING_MODES = new Set<'d1_only' | 'dual_write_read_d1'>(['d1_only', 'dual_write_read_d1'])
const VALID_PARITY_MODES = new Set<PgMirrorParityMode>(['daily', 'weekly'])
const VALID_PARITY_STATUSES = new Set<PgMirrorParityStatus>(['ok', 'diff', 'error', 'stopped'])
const VALID_WEEKLY_DIRECTIONS = new Set<PgMirrorWeeklyDiffDirection>(['pg_extra', 'pg_missing', 'mixed', 'checksum_only'])

const SAFE_SHA_RE = /^[0-9a-fA-F]{7,40}$/
const SAFE_ERROR_CLASS_RE = /^[a-z0-9_]{1,64}$/
const SAFE_TABLE_NAME_RE = /^[a-z0-9_]{1,64}$/
const SAFE_RUN_ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/

/**
 * Strictly indexed by `idx_pg_mirror_outbox_v1_state_created(state, created_at)` (0 SCAN, 0 TEMP B-TREE).
 * Never uses `GROUP BY state` and never touches resolved (`applied`, `reconciled`, `dirty_recorded`) rows.
 */
export const OUTBOX_ACTIVE_COUNTS_SQL = `SELECT
  COALESCE(SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END), 0) AS pending,
  COALESCE(SUM(CASE WHEN state = 'poison' THEN 1 ELSE 0 END), 0) AS poison,
  COALESCE(SUM(CASE WHEN state = 'quarantined_unknown_table' THEN 1 ELSE 0 END), 0) AS quarantined_unknown_table,
  COALESCE(SUM(CASE WHEN state = 'pending' AND kind = 'payload' THEN 1 ELSE 0 END), 0) AS pending_payload,
  COALESCE(SUM(CASE WHEN state = 'pending' AND kind = 'table_dirty' THEN 1 ELSE 0 END), 0) AS pending_table_dirty,
  COALESCE(SUM(CASE WHEN state = 'pending' AND kind = 'key_dirty' THEN 1 ELSE 0 END), 0) AS pending_key_dirty,
  COALESCE(SUM(CASE WHEN kind = 'payload' THEN 1 ELSE 0 END), 0) AS total_payload,
  COALESCE(SUM(CASE WHEN kind = 'table_dirty' THEN 1 ELSE 0 END), 0) AS total_table_dirty,
  COALESCE(SUM(CASE WHEN kind = 'key_dirty' THEN 1 ELSE 0 END), 0) AS total_key_dirty
FROM pg_mirror_outbox_v1
WHERE state IN ('pending', 'poison', 'quarantined_unknown_table')`

/**
 * Covering index lookup on `idx_pg_mirror_outbox_v1_state_created(state, created_at)` (0 SCAN, 0 TEMP B-TREE, <=1 row read).
 */
export const OUTBOX_OLDEST_PENDING_SQL = `SELECT created_at
FROM pg_mirror_outbox_v1
WHERE state = 'pending'
ORDER BY created_at ASC
LIMIT 1`

export interface PgMirrorRoutingReport {
  key: typeof PG_MIRROR_ROUTING_LEARNING_KEY
  mode: PgMirrorRoutingMode
  status: PgMirrorRoutingStatus
  configured: boolean
  updated_at: string | null
  release_ref: string | null
  reason: string | null
}

export interface PgMirrorOutboxKindCounts {
  payload: number
  table_dirty: number
  key_dirty: number
}

export interface PgMirrorOutboxReport {
  status: PgMirrorOutboxStatus
  table_present: boolean
  pending: number
  poison: number
  quarantined_unknown_table: number
  by_kind: PgMirrorOutboxKindCounts
  pending_by_kind: PgMirrorOutboxKindCounts
  oldest_pending_at: string | null
  oldest_pending_age_min: number | null
  reason: string | null
}

export interface PgMirrorParityReport {
  key: typeof PG_MIRROR_PARITY_DAILY_KEY | typeof PG_MIRROR_PARITY_WEEKLY_KEY
  mode: PgMirrorParityMode
  state: PgMirrorParityState
  reason: string | null
  run_id: string | null
  run_date: string | null
  finished_at: string | null
  age_hours: number | null
  error_class: string | null
  tables_checked: number | null
  tables_skipped: number | null
  tables_with_diff: number | null
  diff_count: number | null
  reconcile_enqueued: number | null
  rows_read: number | null
  diff_tables: string[]
  diff_tables_truncated: number
  skipped_tables: string[]
  skipped_tables_truncated: number
  weekly_diff_direction: PgMirrorWeeklyDiffDirection | null
}

export interface PgMirrorLearningReport extends Record<string, unknown> {
  domain: typeof PG_MIRROR_DOMAIN
  enabled: boolean
  status: PgMirrorOverallStatus
  routing: PgMirrorRoutingReport
  outbox: PgMirrorOutboxReport
  parity: {
    daily: PgMirrorParityReport
    weekly: PgMirrorParityReport
  }
}

function isStrictNonNegativeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0
}

function safeNonNegativeInt(value: unknown): number {
  if (typeof value === 'boolean' || value === null || value === undefined) return 0
  const n = typeof value === 'number' ? value : Number(value)
  if (!Number.isFinite(n) || n < 0) return 0
  return Math.floor(n)
}

function sanitizeOptionalTimestamp(raw: unknown): string | null {
  if (typeof raw !== 'string' || !raw.trim()) return null
  const normalized = isoStamp(raw.trim())
  if (typeof normalized !== 'string') return null
  const ms = Date.parse(normalized)
  return Number.isFinite(ms) ? new Date(ms).toISOString() : null
}

function sanitizeTableNameList(
  rawList: unknown,
  explicitTruncated?: unknown,
): { items: string[]; truncated: number } {
  if (!Array.isArray(rawList)) {
    return { items: [], truncated: safeNonNegativeInt(explicitTruncated) }
  }
  const seen = new Set<string>()
  const valid: string[] = []
  for (const entry of rawList) {
    if (typeof entry !== 'string') continue
    const name = entry.trim().toLowerCase()
    if (!SAFE_TABLE_NAME_RE.test(name) || seen.has(name)) continue
    seen.add(name)
    valid.push(name)
  }
  const capped = valid.slice(0, PG_MIRROR_PARITY_MAX_DIFF_TABLES)
  const droppedHere = Math.max(0, valid.length - capped.length)
  return {
    items: capped,
    truncated: droppedHere + safeNonNegativeInt(explicitTruncated),
  }
}

function sanitizeDirection(raw: unknown): PgMirrorWeeklyDiffDirection | null {
  if (typeof raw !== 'string') return null
  const norm = raw.trim().toLowerCase()
  return VALID_WEEKLY_DIRECTIONS.has(norm as PgMirrorWeeklyDiffDirection)
    ? (norm as PgMirrorWeeklyDiffDirection)
    : null
}

export function parseRoutingValue(raw: string | null | undefined): PgMirrorRoutingReport {
  if (raw === null || raw === undefined || (typeof raw === 'string' && !raw.trim())) {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'd1_only',
      status: 'not_enabled',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'missing',
    }
  }
  if (typeof raw !== 'string') {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'unknown',
      status: 'unknown',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'invalid_shape',
    }
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'unknown',
      status: 'unknown',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'invalid_json',
    }
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'unknown',
      status: 'unknown',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'invalid_shape',
    }
  }
  const obj = parsed as Record<string, unknown>
  const rawMode = obj.mode
  if (typeof rawMode !== 'string' || !ALLOWED_ROUTING_MODES.has(rawMode as 'd1_only' | 'dual_write_read_d1')) {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'unknown',
      status: 'unknown',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'invalid_mode',
    }
  }
  const mode = rawMode as 'd1_only' | 'dual_write_read_d1'
  const rawRef = typeof obj.release_ref === 'string' ? obj.release_ref.trim() : ''
  const release_ref = SAFE_SHA_RE.test(rawRef) ? rawRef.toLowerCase() : null
  return {
    key: PG_MIRROR_ROUTING_LEARNING_KEY,
    mode,
    status: mode,
    configured: true,
    updated_at: sanitizeOptionalTimestamp(obj.updated_at),
    release_ref,
    reason: null,
  }
}

function unknownParity(mode: PgMirrorParityMode, reason: string): PgMirrorParityReport {
  return {
    key: mode === 'weekly' ? PG_MIRROR_PARITY_WEEKLY_KEY : PG_MIRROR_PARITY_DAILY_KEY,
    mode,
    state: 'unknown',
    reason,
    run_id: null,
    run_date: null,
    finished_at: null,
    age_hours: null,
    error_class: null,
    tables_checked: null,
    tables_skipped: null,
    tables_with_diff: null,
    diff_count: null,
    reconcile_enqueued: null,
    rows_read: null,
    diff_tables: [],
    diff_tables_truncated: 0,
    skipped_tables: [],
    skipped_tables_truncated: 0,
    weekly_diff_direction: null,
  }
}

/**
 * Fail-closed parser for `pg_mirror:parity:v1:<daily|weekly>` aligned with PR #750 CR F5.
 * Any missing, corrupt, wrong-schema, invalid-status, or stale entry returns `state: 'unknown'`.
 */
export function parseParitySummary(
  raw: string | null | undefined,
  expectedMode: PgMirrorParityMode,
  nowMs: number,
): PgMirrorParityReport {
  if (typeof raw !== 'string' || !raw.trim()) {
    return unknownParity(expectedMode, 'missing')
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    return unknownParity(expectedMode, 'invalid_json')
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return unknownParity(expectedMode, 'invalid_shape')
  }
  const obj = parsed as Record<string, unknown>
  if (obj.schema_version !== PG_MIRROR_PARITY_SCHEMA_VERSION) {
    return unknownParity(expectedMode, 'invalid_schema_version')
  }
  if (typeof obj.mode !== 'string' || !VALID_PARITY_MODES.has(obj.mode as PgMirrorParityMode) || obj.mode !== expectedMode) {
    return unknownParity(expectedMode, 'mode_mismatch')
  }
  if (typeof obj.status !== 'string' || !VALID_PARITY_STATUSES.has(obj.status as PgMirrorParityStatus)) {
    return unknownParity(expectedMode, 'invalid_status')
  }
  if (typeof obj.run_id !== 'string' || !SAFE_RUN_ID_RE.test(obj.run_id)) {
    return unknownParity(expectedMode, 'invalid_run_id')
  }
  if (typeof obj.run_date !== 'string' || !isIsoDate(obj.run_date)) {
    return unknownParity(expectedMode, 'invalid_run_date')
  }
  if (typeof obj.finished_at !== 'string' || !obj.finished_at.trim()) {
    return unknownParity(expectedMode, 'missing_finished_at')
  }
  const finishedMs = Date.parse(obj.finished_at)
  if (!Number.isFinite(finishedMs)) {
    return unknownParity(expectedMode, 'invalid_finished_at')
  }
  const maxAgeMs = expectedMode === 'weekly'
    ? PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS
    : PG_MIRROR_PARITY_DAILY_FRESHNESS_MS
  if (nowMs - finishedMs > maxAgeMs) {
    return unknownParity(expectedMode, 'stale')
  }
  if (obj.error_class !== null && (typeof obj.error_class !== 'string' || !SAFE_ERROR_CLASS_RE.test(obj.error_class))) {
    return unknownParity(expectedMode, 'invalid_error_class')
  }
  const countFields = [
    'tables_checked',
    'tables_skipped',
    'tables_with_diff',
    'diff_count',
    'reconcile_enqueued',
    'rows_read',
    'diff_tables_truncated',
  ] as const
  for (const field of countFields) {
    if (!isStrictNonNegativeInt(obj[field])) {
      return unknownParity(expectedMode, `invalid_${field}`)
    }
  }
  if (!Array.isArray(obj.diff_tables) || obj.diff_tables.length > PG_MIRROR_PARITY_MAX_DIFF_TABLES) {
    return unknownParity(expectedMode, 'invalid_diff_tables')
  }
  for (const tbl of obj.diff_tables) {
    if (typeof tbl !== 'string' || !SAFE_TABLE_NAME_RE.test(tbl)) {
      return unknownParity(expectedMode, 'invalid_diff_tables_entry')
    }
  }

  const skippedList = sanitizeTableNameList(obj.skipped_tables, obj.skipped_tables_truncated)
  const ageHours = Math.max(0, Math.round(((nowMs - finishedMs) / 3600_000) * 10) / 10)

  return {
    key: expectedMode === 'weekly' ? PG_MIRROR_PARITY_WEEKLY_KEY : PG_MIRROR_PARITY_DAILY_KEY,
    mode: expectedMode,
    state: obj.status as PgMirrorParityStatus,
    reason: null,
    run_id: obj.run_id,
    run_date: obj.run_date,
    finished_at: new Date(finishedMs).toISOString(),
    age_hours: ageHours,
    error_class: obj.error_class as string | null,
    tables_checked: obj.tables_checked as number,
    tables_skipped: obj.tables_skipped as number,
    tables_with_diff: obj.tables_with_diff as number,
    diff_count: obj.diff_count as number,
    reconcile_enqueued: obj.reconcile_enqueued as number,
    rows_read: obj.rows_read as number,
    diff_tables: obj.diff_tables as string[],
    diff_tables_truncated: obj.diff_tables_truncated as number,
    skipped_tables: skippedList.items,
    skipped_tables_truncated: skippedList.truncated,
    weekly_diff_direction: expectedMode === 'weekly' ? sanitizeDirection(obj.weekly_diff_direction) : null,
  }
}

async function readRoutingKv(kv: KVNamespace | undefined): Promise<PgMirrorRoutingReport> {
  if (!kv || typeof kv.get !== 'function') {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'unknown',
      status: 'unknown',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'kv_binding_missing',
    }
  }
  try {
    const raw = await kv.get(PG_MIRROR_ROUTING_LEARNING_KEY)
    return parseRoutingValue(raw)
  } catch {
    return {
      key: PG_MIRROR_ROUTING_LEARNING_KEY,
      mode: 'unknown',
      status: 'unknown',
      configured: false,
      updated_at: null,
      release_ref: null,
      reason: 'kv_read_failed',
    }
  }
}

async function readParityKv(
  kv: KVNamespace | undefined,
  mode: PgMirrorParityMode,
  nowMs: number,
): Promise<PgMirrorParityReport> {
  if (!kv || typeof kv.get !== 'function') {
    return unknownParity(mode, 'kv_binding_missing')
  }
  const key = mode === 'weekly' ? PG_MIRROR_PARITY_WEEKLY_KEY : PG_MIRROR_PARITY_DAILY_KEY
  try {
    const raw = await kv.get(key)
    return parseParitySummary(raw, mode, nowMs)
  } catch {
    return unknownParity(mode, 'kv_read_failed')
  }
}

function isMissingOutboxTableError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err ?? '')
  return /no such table\s*:\s*pg_mirror_outbox_v1/i.test(msg) || isMissingTableError(err)
}

function emptyOutbox(status: 'not_enabled' | 'unknown', reason: string): PgMirrorOutboxReport {
  return {
    status,
    table_present: false,
    pending: 0,
    poison: 0,
    quarantined_unknown_table: 0,
    by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
    pending_by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
    oldest_pending_at: null,
    oldest_pending_age_min: null,
    reason,
  }
}

type OutboxCountsRow = {
  pending: number | null
  poison: number | null
  quarantined_unknown_table: number | null
  pending_payload: number | null
  pending_table_dirty: number | null
  pending_key_dirty: number | null
  total_payload: number | null
  total_table_dirty: number | null
  total_key_dirty: number | null
}

async function readOutboxState(db: D1Database | undefined, nowMs: number): Promise<PgMirrorOutboxReport> {
  if (!db) return emptyOutbox('unknown', 'ops_db_binding_missing')
  try {
    const row = await db.prepare(OUTBOX_ACTIVE_COUNTS_SQL).first<OutboxCountsRow>()
    const pending = safeNonNegativeInt(row?.pending)
    const poison = safeNonNegativeInt(row?.poison)
    const quarantined = safeNonNegativeInt(row?.quarantined_unknown_table)
    let oldestPendingAt: string | null = null
    let oldestPendingAgeMin: number | null = null
    if (pending > 0) {
      const oldest = await db.prepare(OUTBOX_OLDEST_PENDING_SQL).first<{ created_at: string | null }>()
      oldestPendingAt = sanitizeOptionalTimestamp(oldest?.created_at)
      if (oldestPendingAt) {
        const oldestMs = Date.parse(oldestPendingAt)
        if (Number.isFinite(oldestMs)) {
          oldestPendingAgeMin = Math.max(0, Math.round(((nowMs - oldestMs) / 60_000) * 10) / 10)
        }
      }
    }
    const status: PgMirrorOutboxStatus = (poison > 0 || quarantined > 0)
      ? 'alert'
      : pending > 0
        ? 'warn'
        : 'ok'
    return {
      status,
      table_present: true,
      pending,
      poison,
      quarantined_unknown_table: quarantined,
      by_kind: {
        payload: safeNonNegativeInt(row?.total_payload),
        table_dirty: safeNonNegativeInt(row?.total_table_dirty),
        key_dirty: safeNonNegativeInt(row?.total_key_dirty),
      },
      pending_by_kind: {
        payload: safeNonNegativeInt(row?.pending_payload),
        table_dirty: safeNonNegativeInt(row?.pending_table_dirty),
        key_dirty: safeNonNegativeInt(row?.pending_key_dirty),
      },
      oldest_pending_at: oldestPendingAt,
      oldest_pending_age_min: oldestPendingAgeMin,
      reason: null,
    }
  } catch (err) {
    if (isMissingOutboxTableError(err)) {
      return emptyOutbox('not_enabled', 'table_not_created')
    }
    return emptyOutbox('unknown', 'ops_db_read_failed')
  }
}

function deriveOverallStatus(
  routing: PgMirrorRoutingReport,
  outbox: PgMirrorOutboxReport,
  daily: PgMirrorParityReport,
  weekly: PgMirrorParityReport,
): PgMirrorOverallStatus {
  if (!outbox.table_present && routing.status === 'not_enabled') return 'not_enabled'
  if (routing.status === 'unknown' || outbox.status === 'unknown') return 'unknown'
  if (!outbox.table_present) return 'not_enabled'
  if (routing.status === 'not_enabled') return 'not_enabled'
  if (routing.status === 'd1_only') return 'd1_only'
  if (
    outbox.status === 'alert'
    || daily.state === 'error'
    || daily.state === 'diff'
    || weekly.state === 'error'
    || weekly.state === 'diff'
  ) {
    return 'alert'
  }
  if (
    outbox.status === 'warn'
    || daily.state === 'unknown'
    || daily.state === 'stopped'
    || weekly.state === 'unknown'
    || weekly.state === 'stopped'
  ) {
    return 'warn'
  }
  return 'ok'
}

export async function pgMirrorLearningReport(
  env: Pick<MonitoringEnv, 'OPS_DB' | 'KV'>,
  nowMs: number,
): Promise<PgMirrorLearningReport> {
  const [routing, outbox, daily, weekly] = await Promise.all([
    readRoutingKv(env.KV),
    readOutboxState(monitoringPgMirrorOutboxDb(env), nowMs),
    readParityKv(env.KV, 'daily', nowMs),
    readParityKv(env.KV, 'weekly', nowMs),
  ])
  const enabled = outbox.table_present && routing.status === 'dual_write_read_d1'
  const status = deriveOverallStatus(routing, outbox, daily, weekly)
  return {
    domain: PG_MIRROR_DOMAIN,
    enabled,
    status,
    routing,
    outbox,
    parity: { daily, weekly },
  }
}
