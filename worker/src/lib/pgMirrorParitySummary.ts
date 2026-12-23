/**
 * Cloud SQL Stage 1 (S1-5, board#789 / #581, CR r1 F4/F5 & CR r2 N2/S2):
 * Worker-side KV parity summary writer and fail-closed parser/reader (for board#808
 * monitoring Worker), invoked directly from `#748` `runPgMirrorParityTask`.
 *
 * Security & scope invariants (CR r1 F5, SECURITY_REVIEW §10-8 & S-F):
 * - Keys: `pg_mirror:parity:v1:daily` (TTL 36h = 129600s) and
 *   `pg_mirror:parity:v1:weekly` (TTL 8d = 691200s). Strictly outside `pg_mirror:lost:*`.
 * - Strictly allowlisted JSON schema (v1): NEVER stores SQL, PK values, DSNs, hostnames,
 *   secrets, tokens, or raw error strings.
 * - Written on EVERY terminal outcome (`ok`, `diff`, `error`, `stopped`, including HTTP
 *   errors, budget_exhausted, & timeouts) so stale `ok` never lingers until TTL expiry.
 * - KV write failure logs a sanitized warning only and NEVER alters task return/throw.
 * - Fail-closed reader returns `state: 'unknown'` on missing key, corrupt JSON, wrong
 *   `schema_version`, invalid status/error_class, or stale `finished_at`
 *   (daily > 26h; weekly > 7d + 6h).
 */

export type PgMirrorParityMode = 'daily' | 'weekly'
export type PgMirrorParitySummaryStatus = 'ok' | 'diff' | 'vacuous' | 'error' | 'stopped' | 'skipped_routing_off'
export type PgMirrorWeeklyDiffDirection = 'pg_extra' | 'pg_missing' | 'mixed' | 'checksum_only'

export const PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION = 1 as const
export const PG_MIRROR_PARITY_SUMMARY_DAILY_KEY = 'pg_mirror:parity:v1:daily'
export const PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY = 'pg_mirror:parity:v1:weekly'
export const PG_MIRROR_PARITY_DAILY_TTL_SECONDS = 129_600 // 36h
export const PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS = 691_200 // 8d
export const PG_MIRROR_PARITY_DAILY_FRESHNESS_MS = 26 * 3600 * 1000 // 26h
export const PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS = (7 * 24 + 6) * 3600 * 1000 // 7d + 6h
export const PG_MIRROR_PARITY_MAX_DIFF_TABLES = 20

const SAFE_ERROR_CLASS_RE = /^[a-z0-9_]{1,64}$/
const SAFE_REASON_KEY_RE = /^[a-z0-9_:-]{1,64}$/
const SAFE_TABLE_NAME_RE = /^[a-z0-9_]{1,64}$/
const SAFE_RUN_ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/
const VALID_MODES = new Set<PgMirrorParityMode>(['daily', 'weekly'])
const VALID_STATUSES = new Set<PgMirrorParitySummaryStatus>(['ok', 'diff', 'vacuous', 'error', 'stopped', 'skipped_routing_off'])
const VALID_DIRECTIONS = new Set<PgMirrorWeeklyDiffDirection>(['pg_extra', 'pg_missing', 'mixed', 'checksum_only'])

export interface PgMirrorReloadPendingSummary {
  active: true
  marker_run_id: string | null
  enable_at: string | null
  needs_weekend_reload_tables: string[]
  needs_weekend_reload_truncated: number
  read_error: string | null
}

export interface PgMirrorParitySummaryV1 {
  schema_version: 1
  mode: PgMirrorParityMode
  run_id: string
  run_date: string
  finished_at: string
  status: PgMirrorParitySummaryStatus
  error_class: string | null
  tables_checked: number
  tables_vacuous: number
  tables_skipped: number
  tables_with_diff: number
  diff_count: number
  reconcile_enqueued: number
  rows_read: number
  diff_tables: string[]
  diff_tables_truncated: number
  vacuous_tables: string[]
  vacuous_tables_truncated: number
  unexpected_vacuous_tables: string[]
  unexpected_vacuous_tables_truncated: number
  expected_empty_tables: string[]
  expected_empty_tables_truncated: number
  vacuous_reason_counts: Record<string, number>
  skipped_tables: string[]
  skipped_tables_truncated: number
  skipped_reason_counts: Record<string, number>
  missing_tables: string[]
  missing_tables_truncated: number
  weekly_diff_direction: PgMirrorWeeklyDiffDirection | null
  reload_pending: PgMirrorReloadPendingSummary | null
  acceptance: boolean
}

export interface PgMirrorParitySummaryInput {
  mode: PgMirrorParityMode
  run_id?: string | null
  run_date?: string | null
  finished_at?: string | null
  nowMs?: number
  status: string | null | undefined
  error_class?: unknown
  tables_checked?: unknown
  tables_vacuous?: unknown
  tables_skipped?: unknown
  tables_with_diff?: unknown
  diff_count?: unknown
  reconcile_enqueued?: unknown
  rows_read?: unknown
  diff_tables?: unknown
  diff_tables_truncated?: unknown
  vacuous_tables?: unknown
  vacuous_tables_truncated?: unknown
  unexpected_vacuous_tables?: unknown
  unexpected_vacuous_tables_truncated?: unknown
  expected_empty_tables?: unknown
  expected_empty_tables_truncated?: unknown
  vacuous_reason_counts?: unknown
  skipped_tables?: unknown
  skipped_tables_truncated?: unknown
  skipped_reason_counts?: unknown
  missing_tables?: unknown
  missing_tables_truncated?: unknown
  weekly_diff_direction?: unknown
  reload_pending?: unknown
  acceptance?: unknown
}

export type PgMirrorParityReadResult =
  | { state: PgMirrorParitySummaryStatus; reason: null; summary: PgMirrorParitySummaryV1 }
  | { state: 'unknown'; reason: string; summary: null }

export function pgMirrorParitySummaryKey(mode: PgMirrorParityMode): string {
  return mode === 'weekly' ? PG_MIRROR_PARITY_SUMMARY_WEEKLY_KEY : PG_MIRROR_PARITY_SUMMARY_DAILY_KEY
}

export function pgMirrorParitySummaryTtlSeconds(mode: PgMirrorParityMode): number {
  return mode === 'weekly' ? PG_MIRROR_PARITY_WEEKLY_TTL_SECONDS : PG_MIRROR_PARITY_DAILY_TTL_SECONDS
}

export function pgMirrorParityFreshnessMs(mode: PgMirrorParityMode): number {
  return mode === 'weekly' ? PG_MIRROR_PARITY_WEEKLY_FRESHNESS_MS : PG_MIRROR_PARITY_DAILY_FRESHNESS_MS
}

export function formatTaipeiDate(nowMs: number = Date.now()): string {
  // Asia/Taipei is fixed UTC+8 (no DST).
  const tw = new Date(nowMs + 8 * 3600 * 1000)
  return tw.toISOString().slice(0, 10)
}

function safeNonNegativeInt(value: unknown, fallback = 0): number {
  if (typeof value === 'boolean' || value === null || value === undefined) return fallback
  const n = typeof value === 'number' ? value : Number(value)
  if (!Number.isFinite(n) || n < 0) return fallback
  return Math.floor(n)
}

export function sanitizeParityErrorClass(raw: unknown): string | null {
  if (raw === null || raw === undefined) return null
  if (typeof raw !== 'string') return 'unknown_error'
  const trimmed = raw.trim().toLowerCase()
  if (!trimmed || trimmed === 'none') return null
  if (SAFE_ERROR_CLASS_RE.test(trimmed)) return trimmed
  // Never pass arbitrary exception strings, URLs, tokens, or SQL fragments into KV.
  return 'unknown_error'
}

function sanitizeTableNameList(
  rawList: unknown,
  explicitTruncated?: unknown,
): { items: string[]; truncated: number } {
  if (!Array.isArray(rawList)) {
    return { items: [], truncated: safeNonNegativeInt(explicitTruncated, 0) }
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
    truncated: droppedHere + safeNonNegativeInt(explicitTruncated, 0),
  }
}

function sanitizeStatus(raw: string | null | undefined): PgMirrorParitySummaryStatus {
  const norm = typeof raw === 'string' ? raw.trim().toLowerCase() : ''
  if (VALID_STATUSES.has(norm as PgMirrorParitySummaryStatus)) {
    return norm as PgMirrorParitySummaryStatus
  }
  return 'error'
}

export function sanitizeWeeklyDiffDirection(raw: unknown): PgMirrorWeeklyDiffDirection | null {
  if (typeof raw !== 'string') return null
  const norm = raw.trim().toLowerCase()
  return VALID_DIRECTIONS.has(norm as PgMirrorWeeklyDiffDirection)
    ? (norm as PgMirrorWeeklyDiffDirection)
    : null
}

export function mergeWeeklyDiffDirection(
  prev: PgMirrorWeeklyDiffDirection | null | undefined,
  nextRaw: unknown,
): PgMirrorWeeklyDiffDirection | null {
  const p = prev ? sanitizeWeeklyDiffDirection(prev) : null
  const n = sanitizeWeeklyDiffDirection(nextRaw)
  if (!p) return n
  if (!n) return p
  return p === n ? p : 'mixed'
}

export function sanitizeReloadPending(raw: unknown): PgMirrorReloadPendingSummary | null {
  if (raw === null || raw === undefined || raw === false) return null
  if (raw === true || typeof raw !== 'object' || Array.isArray(raw)) {
    // Fail-closed: any non-null truthy/malformed reload_pending blocks acceptance.
    return {
      active: true,
      marker_run_id: null,
      enable_at: null,
      needs_weekend_reload_tables: [],
      needs_weekend_reload_truncated: 0,
      read_error: 'reload_pending_malformed',
    }
  }
  const obj = raw as Record<string, unknown>
  const markerRunId = typeof obj.marker_run_id === 'string' && SAFE_RUN_ID_RE.test(obj.marker_run_id.trim())
    ? obj.marker_run_id.trim()
    : null
  const enableRaw = typeof obj.enable_at === 'string' ? obj.enable_at.trim() : ''
  const enableMs = enableRaw ? Date.parse(enableRaw) : Number.NaN
  const enableAt = Number.isFinite(enableMs) ? new Date(enableMs).toISOString() : null
  const weekendList = sanitizeTableNameList(
    obj.needs_weekend_reload_tables,
    obj.needs_weekend_reload_truncated,
  )
  const readError = sanitizeParityErrorClass(obj.read_error)
  if (
    obj.active === false
    && markerRunId === null
    && weekendList.items.length === 0
    && weekendList.truncated === 0
    && readError === null
  ) {
    return null
  }
  return {
    active: true,
    marker_run_id: markerRunId,
    enable_at: enableAt,
    needs_weekend_reload_tables: weekendList.items,
    needs_weekend_reload_truncated: weekendList.truncated,
    read_error: readError,
  }
}

export function mergeReloadPending(
  prev: PgMirrorReloadPendingSummary | null | undefined,
  nextRaw: unknown,
): PgMirrorReloadPendingSummary | null {
  const p = prev ? sanitizeReloadPending(prev) : null
  const n = sanitizeReloadPending(nextRaw)
  if (!p) return n
  if (!n) return p
  const mergedTables = sanitizeTableNameList(
    [...p.needs_weekend_reload_tables, ...n.needs_weekend_reload_tables],
    p.needs_weekend_reload_truncated + n.needs_weekend_reload_truncated,
  )
  return {
    active: true,
    marker_run_id: n.marker_run_id ?? p.marker_run_id,
    enable_at: n.enable_at ?? p.enable_at,
    needs_weekend_reload_tables: mergedTables.items,
    needs_weekend_reload_truncated: mergedTables.truncated,
    read_error: p.read_error ?? n.read_error,
  }
}

export function sanitizeReasonCounts(raw: unknown): Record<string, number> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  const out: Record<string, number> = {}
  let added = 0
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (added >= 50) break
    const key = k.trim().toLowerCase()
    if (!SAFE_REASON_KEY_RE.test(key)) continue
    const count = safeNonNegativeInt(v, 0)
    if (count > 0) {
      out[key] = count
      added += 1
    }
  }
  return out
}

export function mergeReasonCounts(
  prev: Record<string, number> | null | undefined,
  nextRaw: unknown,
): Record<string, number> {
  const out: Record<string, number> = { ...sanitizeReasonCounts(prev) }
  for (const [k, v] of Object.entries(sanitizeReasonCounts(nextRaw))) {
    out[k] = (out[k] ?? 0) + v
  }
  return out
}

/**
 * Construct a strictly allowlisted v1 parity summary object safe for KV storage.
 */
export function buildPgMirrorParitySummary(input: PgMirrorParitySummaryInput): PgMirrorParitySummaryV1 {
  const nowMs = input.nowMs ?? Date.now()
  const mode: PgMirrorParityMode = input.mode === 'weekly' ? 'weekly' : 'daily'
  const status = sanitizeStatus(input.status)
  const runDateRaw = typeof input.run_date === 'string' ? input.run_date.trim() : ''
  const run_date = ISO_DATE_RE.test(runDateRaw) ? runDateRaw : formatTaipeiDate(nowMs)
  const rawRunId = typeof input.run_id === 'string' ? input.run_id.trim() : ''
  const run_id = SAFE_RUN_ID_RE.test(rawRunId) ? rawRunId : `parity-${mode}-${run_date}`
  const finishedRaw = typeof input.finished_at === 'string' ? input.finished_at.trim() : ''
  const finishedMs = finishedRaw ? Date.parse(finishedRaw) : Number.NaN
  const finished_at = Number.isFinite(finishedMs)
    ? new Date(finishedMs).toISOString()
    : new Date(nowMs).toISOString()

  let error_class = sanitizeParityErrorClass(input.error_class)
  if ((status === 'error' || status === 'stopped') && error_class === null) {
    error_class = 'unknown_error'
  }
  if (status === 'vacuous' && error_class === null) {
    error_class = 'vacuous_window'
  }
  if (status === 'ok' || status === 'skipped_routing_off') {
    error_class = null
  }

  const tables_checked = safeNonNegativeInt(input.tables_checked)
  const tables_vacuous = safeNonNegativeInt(input.tables_vacuous)
  const diff_count = safeNonNegativeInt(input.diff_count)
  const diffList = sanitizeTableNameList(input.diff_tables, input.diff_tables_truncated)
  const vacuousList = sanitizeTableNameList(input.vacuous_tables, input.vacuous_tables_truncated)
  const unexpectedVacuousList = sanitizeTableNameList(
    input.unexpected_vacuous_tables,
    input.unexpected_vacuous_tables_truncated,
  )
  const expectedEmptyList = sanitizeTableNameList(
    input.expected_empty_tables,
    input.expected_empty_tables_truncated,
  )
  const vacuousReasonCounts = sanitizeReasonCounts(input.vacuous_reason_counts)
  const skippedList = sanitizeTableNameList(input.skipped_tables, input.skipped_tables_truncated)
  const skippedReasonCounts = sanitizeReasonCounts(input.skipped_reason_counts)
  const missingList = sanitizeTableNameList(input.missing_tables, input.missing_tables_truncated)
  const reload_pending = sanitizeReloadPending(input.reload_pending)

  // CR r4 F3 & F4 (SPEC §14-5, §14-7) & CR r6 F1: fail-closed acceptance gate (vacuous NEVER passes).
  const acceptance = status === 'ok'
    && diff_count === 0
    && tables_checked > 0
    && unexpectedVacuousList.items.length === 0
    && unexpectedVacuousList.truncated === 0
    && missingList.items.length === 0
    && missingList.truncated === 0
    && reload_pending === null
    && input.acceptance !== false

  return {
    schema_version: PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION,
    mode,
    run_id,
    run_date,
    finished_at,
    status,
    error_class,
    tables_checked,
    tables_vacuous,
    tables_skipped: safeNonNegativeInt(input.tables_skipped),
    tables_with_diff: safeNonNegativeInt(input.tables_with_diff),
    diff_count,
    reconcile_enqueued: safeNonNegativeInt(input.reconcile_enqueued),
    rows_read: safeNonNegativeInt(input.rows_read),
    diff_tables: diffList.items,
    diff_tables_truncated: diffList.truncated,
    vacuous_tables: vacuousList.items,
    vacuous_tables_truncated: vacuousList.truncated,
    unexpected_vacuous_tables: unexpectedVacuousList.items,
    unexpected_vacuous_tables_truncated: unexpectedVacuousList.truncated,
    expected_empty_tables: expectedEmptyList.items,
    expected_empty_tables_truncated: expectedEmptyList.truncated,
    vacuous_reason_counts: vacuousReasonCounts,
    skipped_tables: skippedList.items,
    skipped_tables_truncated: skippedList.truncated,
    skipped_reason_counts: skippedReasonCounts,
    missing_tables: missingList.items,
    missing_tables_truncated: missingList.truncated,
    weekly_diff_direction: mode === 'weekly' ? sanitizeWeeklyDiffDirection(input.weekly_diff_direction) : null,
    reload_pending,
    acceptance,
  }
}

/**
 * Write parity summary to KV (`pg_mirror:parity:v1:<mode>`) with mode-specific TTL.
 * Never throws: KV write failure logs a sanitized warning and returns false so the
 * caller's task result/error semantics remain completely unchanged (CR r1 F5).
 */
export async function writePgMirrorParitySummary(
  kv: Pick<KVNamespace, 'put'> | null | undefined,
  input: PgMirrorParitySummaryInput,
): Promise<{ written: boolean; key: string; summary: PgMirrorParitySummaryV1 }> {
  const summary = buildPgMirrorParitySummary(input)
  const key = pgMirrorParitySummaryKey(summary.mode)
  const ttl = pgMirrorParitySummaryTtlSeconds(summary.mode)
  if (!kv || typeof kv.put !== 'function') {
    console.warn(`[pgMirrorParitySummary] kv_binding_missing key=${key} mode=${summary.mode} status=${summary.status}`)
    return { written: false, key, summary }
  }
  try {
    await kv.put(key, JSON.stringify(summary), { expirationTtl: ttl })
    return { written: true, key, summary }
  } catch {
    // S-F: never log raw KV exception message or body.
    console.warn(`[pgMirrorParitySummary] kv_put_failed key=${key} mode=${summary.mode} status=${summary.status}`)
    return { written: false, key, summary }
  }
}

function isStrictNonNegativeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0
}

/**
 * Fail-closed parser for `pg_mirror:parity:v1:<mode>` (for monitoring Worker / board#808).
 * Any missing, malformed, wrong-schema, invalid-status, or stale entry returns `state: 'unknown'`.
 */
export function parsePgMirrorParitySummary(
  raw: string | null | undefined,
  expectedMode: PgMirrorParityMode,
  options: { nowMs?: number } = {},
): PgMirrorParityReadResult {
  if (typeof raw !== 'string' || !raw.trim()) {
    return { state: 'unknown', reason: 'missing', summary: null }
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    return { state: 'unknown', reason: 'invalid_json', summary: null }
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return { state: 'unknown', reason: 'invalid_shape', summary: null }
  }
  const obj = parsed as Record<string, unknown>
  if (obj.schema_version !== PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION) {
    return { state: 'unknown', reason: 'invalid_schema_version', summary: null }
  }
  if (typeof obj.mode !== 'string' || !VALID_MODES.has(obj.mode as PgMirrorParityMode) || obj.mode !== expectedMode) {
    return { state: 'unknown', reason: 'mode_mismatch', summary: null }
  }
  if (typeof obj.status !== 'string' || !VALID_STATUSES.has(obj.status as PgMirrorParitySummaryStatus)) {
    return { state: 'unknown', reason: 'invalid_status', summary: null }
  }
  if (typeof obj.run_id !== 'string' || !SAFE_RUN_ID_RE.test(obj.run_id)) {
    return { state: 'unknown', reason: 'invalid_run_id', summary: null }
  }
  if (typeof obj.run_date !== 'string' || !ISO_DATE_RE.test(obj.run_date)) {
    return { state: 'unknown', reason: 'invalid_run_date', summary: null }
  }
  if (typeof obj.finished_at !== 'string') {
    return { state: 'unknown', reason: 'missing_finished_at', summary: null }
  }
  const finishedMs = Date.parse(obj.finished_at)
  if (!Number.isFinite(finishedMs)) {
    return { state: 'unknown', reason: 'invalid_finished_at', summary: null }
  }
  const nowMs = options.nowMs ?? Date.now()
  const maxAgeMs = pgMirrorParityFreshnessMs(expectedMode)
  if (nowMs - finishedMs > maxAgeMs) {
    return { state: 'unknown', reason: 'stale', summary: null }
  }
  if (obj.error_class !== null && (typeof obj.error_class !== 'string' || !SAFE_ERROR_CLASS_RE.test(obj.error_class))) {
    return { state: 'unknown', reason: 'invalid_error_class', summary: null }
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
      return { state: 'unknown', reason: `invalid_${field}`, summary: null }
    }
  }
  if (!Array.isArray(obj.diff_tables) || obj.diff_tables.length > PG_MIRROR_PARITY_MAX_DIFF_TABLES) {
    return { state: 'unknown', reason: 'invalid_diff_tables', summary: null }
  }
  for (const tbl of obj.diff_tables) {
    if (typeof tbl !== 'string' || !SAFE_TABLE_NAME_RE.test(tbl)) {
      return { state: 'unknown', reason: 'invalid_diff_tables_entry', summary: null }
    }
  }

  if (obj.tables_vacuous !== undefined && !isStrictNonNegativeInt(obj.tables_vacuous)) {
    return { state: 'unknown', reason: 'invalid_tables_vacuous', summary: null }
  }
  const tablesVacuous = obj.tables_vacuous !== undefined ? (obj.tables_vacuous as number) : 0
  const vacuousList = sanitizeTableNameList(obj.vacuous_tables, obj.vacuous_tables_truncated)
  const unexpectedVacuousList = sanitizeTableNameList(
    obj.unexpected_vacuous_tables,
    obj.unexpected_vacuous_tables_truncated,
  )
  const expectedEmptyList = sanitizeTableNameList(
    obj.expected_empty_tables,
    obj.expected_empty_tables_truncated,
  )
  const vacuousReasonCounts = sanitizeReasonCounts(obj.vacuous_reason_counts)
  const skippedList = sanitizeTableNameList(obj.skipped_tables, obj.skipped_tables_truncated)
  const skippedReasonCounts = sanitizeReasonCounts(obj.skipped_reason_counts)
  const missingList = sanitizeTableNameList(obj.missing_tables, obj.missing_tables_truncated)
  const reloadPending = 'reload_pending' in obj ? sanitizeReloadPending(obj.reload_pending) : null
  const rawAcceptance = typeof obj.acceptance === 'boolean' ? obj.acceptance : true
  const status = obj.status as PgMirrorParitySummaryStatus
  const acceptance = status === 'ok'
    && (obj.diff_count as number) === 0
    && (obj.tables_checked as number) > 0
    && unexpectedVacuousList.items.length === 0
    && unexpectedVacuousList.truncated === 0
    && missingList.items.length === 0
    && missingList.truncated === 0
    && reloadPending === null
    && rawAcceptance
  const summary: PgMirrorParitySummaryV1 = {
    schema_version: 1,
    mode: expectedMode,
    run_id: obj.run_id,
    run_date: obj.run_date,
    finished_at: new Date(finishedMs).toISOString(),
    status,
    error_class: obj.error_class as string | null,
    tables_checked: obj.tables_checked as number,
    tables_vacuous: tablesVacuous,
    tables_skipped: obj.tables_skipped as number,
    tables_with_diff: obj.tables_with_diff as number,
    diff_count: obj.diff_count as number,
    reconcile_enqueued: obj.reconcile_enqueued as number,
    rows_read: obj.rows_read as number,
    diff_tables: obj.diff_tables as string[],
    diff_tables_truncated: obj.diff_tables_truncated as number,
    vacuous_tables: vacuousList.items,
    vacuous_tables_truncated: vacuousList.truncated,
    unexpected_vacuous_tables: unexpectedVacuousList.items,
    unexpected_vacuous_tables_truncated: unexpectedVacuousList.truncated,
    expected_empty_tables: expectedEmptyList.items,
    expected_empty_tables_truncated: expectedEmptyList.truncated,
    vacuous_reason_counts: vacuousReasonCounts,
    skipped_tables: skippedList.items,
    skipped_tables_truncated: skippedList.truncated,
    skipped_reason_counts: skippedReasonCounts,
    missing_tables: missingList.items,
    missing_tables_truncated: missingList.truncated,
    weekly_diff_direction: sanitizeWeeklyDiffDirection(obj.weekly_diff_direction),
    reload_pending: reloadPending,
    acceptance,
  }
  return { state: summary.status, reason: null, summary }
}

/**
 * Read and validate parity summary from KV fail-closed.
 */
export async function readPgMirrorParitySummary(
  kv: Pick<KVNamespace, 'get'> | null | undefined,
  expectedMode: PgMirrorParityMode,
  options: { nowMs?: number } = {},
): Promise<PgMirrorParityReadResult> {
  if (!kv || typeof kv.get !== 'function') {
    return { state: 'unknown', reason: 'kv_binding_missing', summary: null }
  }
  try {
    const raw = await kv.get(pgMirrorParitySummaryKey(expectedMode))
    return parsePgMirrorParitySummary(raw, expectedMode, options)
  } catch {
    return { state: 'unknown', reason: 'kv_read_failed', summary: null }
  }
}
