/**
 * Cloud SQL Stage 1 (S1-5, board#789 / #581, CR r1 F4 & F5):
 * Worker-side KV parity summary writer, fail-closed parser/reader (for board#808
 * monitoring Worker), and segmented continuation runner.
 *
 * Security & scope invariants (CR r1 F5, SECURITY_REVIEW §10-8 & S-F):
 * - Keys: `pg_mirror:parity:v1:daily` (TTL 36h = 129600s) and
 *   `pg_mirror:parity:v1:weekly` (TTL 8d = 691200s). Strictly outside `pg_mirror:lost:*`.
 * - Strictly allowlisted JSON schema (v1): NEVER stores SQL, PK values, DSNs, hostnames,
 *   secrets, tokens, or raw error strings.
 * - Written on EVERY outcome (`ok`, `diff`, `error`, `stopped`, including HTTP errors &
 *   timeouts) so stale `ok` never lingers until TTL expiry.
 * - KV write failure logs a sanitized warning only and NEVER alters task return/throw.
 * - Fail-closed reader returns `state: 'unknown'` on missing key, corrupt JSON, wrong
 *   `schema_version`, invalid status/error_class, or stale `finished_at`
 *   (daily > 26h; weekly > 7d + 6h).
 */

export type PgMirrorParityMode = 'daily' | 'weekly'
export type PgMirrorParitySummaryStatus = 'ok' | 'diff' | 'error' | 'stopped'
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
const SAFE_TABLE_NAME_RE = /^[a-z0-9_]{1,64}$/
const SAFE_RUN_ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/
const VALID_MODES = new Set<PgMirrorParityMode>(['daily', 'weekly'])
const VALID_STATUSES = new Set<PgMirrorParitySummaryStatus>(['ok', 'diff', 'error', 'stopped'])
const VALID_DIRECTIONS = new Set<PgMirrorWeeklyDiffDirection>(['pg_extra', 'pg_missing', 'mixed', 'checksum_only'])

export interface PgMirrorParitySummaryV1 {
  schema_version: 1
  mode: PgMirrorParityMode
  run_id: string
  run_date: string
  finished_at: string
  status: PgMirrorParitySummaryStatus
  error_class: string | null
  tables_checked: number
  tables_skipped: number
  tables_with_diff: number
  diff_count: number
  reconcile_enqueued: number
  rows_read: number
  diff_tables: string[]
  diff_tables_truncated: number
  skipped_tables: string[]
  skipped_tables_truncated: number
  weekly_diff_direction: PgMirrorWeeklyDiffDirection | null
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
  tables_skipped?: unknown
  tables_with_diff?: unknown
  diff_count?: unknown
  reconcile_enqueued?: unknown
  rows_read?: unknown
  diff_tables?: unknown
  diff_tables_truncated?: unknown
  skipped_tables?: unknown
  skipped_tables_truncated?: unknown
  weekly_diff_direction?: unknown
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

function sanitizeDirection(raw: unknown): PgMirrorWeeklyDiffDirection | null {
  if (typeof raw !== 'string') return null
  const norm = raw.trim().toLowerCase()
  return VALID_DIRECTIONS.has(norm as PgMirrorWeeklyDiffDirection)
    ? (norm as PgMirrorWeeklyDiffDirection)
    : null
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
  if (status === 'ok') {
    error_class = null
  }

  const diffList = sanitizeTableNameList(input.diff_tables, input.diff_tables_truncated)
  const skippedList = sanitizeTableNameList(input.skipped_tables, input.skipped_tables_truncated)

  return {
    schema_version: PG_MIRROR_PARITY_SUMMARY_SCHEMA_VERSION,
    mode,
    run_id,
    run_date,
    finished_at,
    status,
    error_class,
    tables_checked: safeNonNegativeInt(input.tables_checked),
    tables_skipped: safeNonNegativeInt(input.tables_skipped),
    tables_with_diff: safeNonNegativeInt(input.tables_with_diff),
    diff_count: safeNonNegativeInt(input.diff_count),
    reconcile_enqueued: safeNonNegativeInt(input.reconcile_enqueued),
    rows_read: safeNonNegativeInt(input.rows_read),
    diff_tables: diffList.items,
    diff_tables_truncated: diffList.truncated,
    skipped_tables: skippedList.items,
    skipped_tables_truncated: skippedList.truncated,
    weekly_diff_direction: mode === 'weekly' ? sanitizeDirection(input.weekly_diff_direction) : null,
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

  const skippedList = sanitizeTableNameList(obj.skipped_tables, obj.skipped_tables_truncated)
  const summary: PgMirrorParitySummaryV1 = {
    schema_version: 1,
    mode: expectedMode,
    run_id: obj.run_id,
    run_date: obj.run_date,
    finished_at: new Date(finishedMs).toISOString(),
    status: obj.status as PgMirrorParitySummaryStatus,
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
    weekly_diff_direction: sanitizeDirection(obj.weekly_diff_direction),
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

export interface ParitySegmentCallResponse {
  statusCode: number
  ok: boolean
  parsed: Record<string, unknown> | null
}

/**
 * Execute segmented parity calls (`cursor` -> `next_cursor` -> `complete: true`)
 * so every HTTP request stays well within CF Worker / edge timeouts (CR r1 F4),
 * and ALWAYS persist the aggregated KV parity summary in `finally` (CR r1 F5).
 */
export async function runPgMirrorParitySegmentsWithSummary(params: {
  kv: Pick<KVNamespace, 'put'> | null | undefined
  mode: PgMirrorParityMode
  runId: string
  runDate?: string
  timeBudgetSecPerSegment?: number
  maxSegments?: number
  nowMs?: () => number
  callSegment: (segmentPayload: Record<string, unknown>, segmentIndex: number) => Promise<ParitySegmentCallResponse>
}): Promise<{ summary: PgMirrorParitySummaryV1; segmentsExecuted: number; complete: boolean; lastHttpStatus: number }> {
  const nowFn = params.nowMs ?? (() => Date.now())
  const maxSegments = Math.max(1, Math.min(params.maxSegments ?? 30, 100))
  const timeBudget = params.timeBudgetSecPerSegment ?? 45

  let cursor: string | undefined
  let complete = false
  let segmentsExecuted = 0
  let lastHttpStatus = 200

  let aggStatus: PgMirrorParitySummaryStatus = 'ok'
  let aggErrorClass: string | null = null
  let tablesChecked = 0
  let tablesSkipped = 0
  let tablesWithDiff = 0
  let diffCount = 0
  let reconcileEnqueued = 0
  let rowsRead = 0
  const diffTables: string[] = []
  let diffTablesTruncated = 0
  const skippedTables: string[] = []
  let skippedTablesTruncated = 0
  const directions = new Set<PgMirrorWeeklyDiffDirection>()

  let finalSummary: PgMirrorParitySummaryV1 | null = null

  try {
    while (segmentsExecuted < maxSegments) {
      const segPayload: Record<string, unknown> = {
        trigger_id: params.runId,
        domain: 'learning',
        mode: params.mode,
        time_budget_sec: timeBudget,
        ...(params.runDate ? { run_date: params.runDate } : {}),
        ...(cursor ? { cursor } : {}),
      }
      let resp: ParitySegmentCallResponse
      try {
        resp = await params.callSegment(segPayload, segmentsExecuted)
      } catch (err) {
        lastHttpStatus = 0
        aggStatus = 'error'
        const isTimeout = err instanceof Error && (err.name === 'TimeoutError' || /timeout/i.test(err.message))
        aggErrorClass = isTimeout ? 'timeout' : 'network_error'
        break
      }

      segmentsExecuted += 1
      lastHttpStatus = resp.statusCode
      const parsed = resp.parsed

      tablesChecked += safeNonNegativeInt(parsed?.tables_checked)
      tablesSkipped += safeNonNegativeInt(parsed?.tables_skipped)
      tablesWithDiff += safeNonNegativeInt(parsed?.tables_with_diff)
      diffCount += safeNonNegativeInt(parsed?.diff_count)
      reconcileEnqueued += safeNonNegativeInt(parsed?.reconcile_enqueued)
      rowsRead += safeNonNegativeInt(parsed?.rows_read)

      if (Array.isArray(parsed?.diff_tables)) {
        for (const t of parsed.diff_tables) {
          if (typeof t === 'string') diffTables.push(t)
        }
      }
      diffTablesTruncated += safeNonNegativeInt(parsed?.diff_tables_truncated)

      if (Array.isArray(parsed?.skipped_tables)) {
        for (const t of parsed.skipped_tables) {
          if (typeof t === 'string') skippedTables.push(t)
        }
      }
      skippedTablesTruncated += safeNonNegativeInt(parsed?.skipped_tables_truncated)

      const segDir = sanitizeDirection(parsed?.weekly_diff_direction)
      if (segDir) directions.add(segDir)

      const segStatusRaw = typeof parsed?.status === 'string' ? parsed.status.trim().toLowerCase() : ''
      const segErr = sanitizeParityErrorClass(parsed?.error_class)

      if (!resp.ok) {
        aggStatus = 'error'
        aggErrorClass = segErr ?? `http_${resp.statusCode}`
        break
      }
      if (segStatusRaw === 'stopped') {
        aggStatus = 'stopped'
        aggErrorClass = segErr ?? 'stopped'
        break
      }
      if (segStatusRaw === 'error' || segStatusRaw === 'failed') {
        aggStatus = 'error'
        aggErrorClass = segErr ?? 'controller_error'
        break
      }
      if (segStatusRaw === 'diff' || safeNonNegativeInt(parsed?.diff_count) > 0) {
        aggStatus = 'diff'
        aggErrorClass = segErr ?? 'parity_diff_detected'
      }

      const segComplete = parsed?.complete !== false
      const nextCur = typeof parsed?.next_cursor === 'string' ? parsed.next_cursor.trim() : ''
      if (segComplete || !nextCur) {
        complete = true
        break
      }
      cursor = nextCur
    }

    if (!complete && aggStatus === 'ok') {
      aggStatus = 'stopped'
      aggErrorClass = 'max_segments_exceeded'
    }
  } finally {
    let aggDirection: PgMirrorWeeklyDiffDirection | null = null
    if (directions.size === 1) {
      aggDirection = Array.from(directions)[0]
    } else if (directions.size > 1) {
      aggDirection = 'mixed'
    }
    const { summary } = await writePgMirrorParitySummary(params.kv, {
      mode: params.mode,
      run_id: params.runId,
      run_date: params.runDate,
      nowMs: nowFn(),
      status: aggStatus,
      error_class: aggErrorClass,
      tables_checked: tablesChecked,
      tables_skipped: tablesSkipped,
      tables_with_diff: tablesWithDiff,
      diff_count: diffCount,
      reconcile_enqueued: reconcileEnqueued,
      rows_read: rowsRead,
      diff_tables: diffTables,
      diff_tables_truncated: diffTablesTruncated,
      skipped_tables: skippedTables,
      skipped_tables_truncated: skippedTablesTruncated,
      weekly_diff_direction: aggDirection,
    })
    finalSummary = summary
  }

  return {
    summary: finalSummary!,
    segmentsExecuted,
    complete,
    lastHttpStatus,
  }
}
