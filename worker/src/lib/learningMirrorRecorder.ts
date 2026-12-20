/**
 * Cloud SQL Stage 1 (S1-2, board#786 / #581):
 * Learning D1 write recorder, D1Database proxy, Worker HTTP apply sink,
 * ops D1 outbox writer, KV lost fallback marker, waitUntil budget protection,
 * circuit breaker, and Atomic detection-mode proxy.
 *
 * Contracts aligned with:
 * - SPEC §3.1–§3.7, §3.9b, §3.10, §5, §8 S1-2
 * - SECURITY_REVIEW §10-2, §10-3, §10-7, S-A, S-F
 * - S1-3 (`ml-controller/pg_mirror/mac.py`, `apply.py`, `routers/pg_mirror_ops.py`)
 * - S1-4 (`worker/src/lib/pgMirrorSign.ts`, `worker/domain-migrations/ops/0035_pg_mirror_outbox.sql`)
 *
 * Merge-order alignment (`S1-4 -> S1-2`):
 * The HMAC request signing, outbox `payload_mac`, and KV lost-key helpers below
 * implement the exact byte-for-byte wire contract of S1-4 `worker/src/lib/pgMirrorSign.ts`
 * so this PR compiles and passes CI independently on `main` prior to S1-4 merge.
 * Once S1-4 merges to `main`, replace the local signing section with direct imports
 * from `./pgMirrorSign` (zero API or wire-format change).
 */

import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  resolveLearningMirrorRouting,
  WORKER_LEARNING_WRITE_TABLES,
  type LearningMirrorEnv,
} from './learningMirrorRouting'

// ── Wire contract constants (exact match to S1-4 pgMirrorSign.ts & S1-3 mac.py) ──

export const PG_MIRROR_SIG_HEADER = 'X-PG-Mirror-Sig'
export const PG_MIRROR_TS_HEADER = 'X-PG-Mirror-Ts'
export const PG_MIRROR_FLUSH_ID_HEADER = 'X-PG-Mirror-Flush-Id'
export const PG_MIRROR_SIG_VERSION = 'v1'

export const PG_MIRROR_LOST_KEY_PREFIX = 'pg_mirror:lost:'
export const PG_MIRROR_LOST_TTL_SECONDS = 35 * 86_400

export const DEFAULT_BUFFER_MAX_ENTRIES = 200
export const DEFAULT_BUFFER_MAX_BYTES = 2 * 1024 * 1024 // 2 MiB (SPEC §3.2 #3)
export const APPLY_REQUEST_MAX_BYTES = 4 * 1024 * 1024 // 4 MiB (SPEC §3.4)
export const OUTBOX_MAX_PART_BYTES = 512 * 1024 // 512 KiB (SPEC §3.6)
export const OUTBOX_MAX_INVOCATION_PAYLOAD_BYTES = 8 * 1024 * 1024 // 8 MiB (SPEC §3.6)
export const OUTBOX_GLOBAL_PENDING_CAP_BYTES = 200 * 1024 * 1024 // 200 MiB (SPEC §3.6)

export const DEFAULT_HTTP_TIMEOUT_MS = 5_000 // 5 s per attempt (SPEC §5 C1)
export const DEFAULT_HTTP_RETRY_DELAY_MS = 2_000 // 2 s before 1 retry (SPEC §3.5)
export const DEFAULT_INVOCATION_BUDGET_MS = 15_000 // 15 s total mirror budget (SPEC §3.2 #5)
export const DEFAULT_CIRCUIT_BREAKER_THRESHOLD = 3 // 3 consecutive failures (SPEC §3.2 #5)
export const DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MS = 5 * 60_000 // 5 min open (SPEC §3.2 #5)

const VALID_IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
const VALID_FLUSH_ID_RE = /^[A-Za-z0-9:._-]{1,128}$/
const HEX_64_RE = /^[0-9a-f]{64}$/
const textEncoder = new TextEncoder()

// ── Byte-exact S1-4 pgMirrorSign.ts compatible helpers ────────────────────────

function toUtf8Bytes(input: string | Uint8Array): Uint8Array<ArrayBuffer> {
  if (typeof input === 'string') return textEncoder.encode(input)
  const copy = new Uint8Array(input.byteLength)
  copy.set(input)
  return copy
}

function bytesToLowerHex(bytes: Uint8Array): string {
  let out = ''
  for (let i = 0; i < bytes.length; i += 1) {
    out += bytes[i].toString(16).padStart(2, '0')
  }
  return out
}

export function utf8ByteLength(value: string): number {
  return textEncoder.encode(value).byteLength
}

export async function sha256Hex(data: string | Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', toUtf8Bytes(data))
  return bytesToLowerHex(new Uint8Array(digest))
}

export async function hmacSha256Hex(key: string, message: string | Uint8Array): Promise<string> {
  if (!key) throw new Error('pg_mirror_hmac_key_missing')
  const cryptoKey = await crypto.subtle.importKey(
    'raw',
    textEncoder.encode(key),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign'],
  )
  const sig = await crypto.subtle.sign('HMAC', cryptoKey, toUtf8Bytes(message))
  return bytesToLowerHex(new Uint8Array(sig))
}

export function buildPgMirrorCanonicalRequestMessage(
  ts: number | string,
  flushId: string,
  bodySha256: string,
): string {
  const tsStr = String(ts).trim()
  if (!/^\d{1,16}$/.test(tsStr)) throw new Error('pg_mirror_invalid_ts')
  if (!flushId || !VALID_FLUSH_ID_RE.test(flushId)) throw new Error('pg_mirror_invalid_flush_id')
  if (!HEX_64_RE.test(bodySha256)) throw new Error('pg_mirror_invalid_body_sha256')
  return `${PG_MIRROR_SIG_VERSION}\n${tsStr}\n${flushId}\n${bodySha256}`
}

export async function buildPgMirrorRequestHeaders(params: {
  key: string
  flushId: string
  body: string | Uint8Array
  ts?: number
  extraHeaders?: Record<string, string>
}): Promise<Record<string, string>> {
  const ts = String(Math.floor(params.ts ?? Date.now() / 1000))
  const bodySha256 = await sha256Hex(params.body)
  const canonical = buildPgMirrorCanonicalRequestMessage(ts, params.flushId, bodySha256)
  const sigHex = await hmacSha256Hex(params.key, canonical)
  return {
    'Content-Type': 'application/json',
    ...(params.extraHeaders ?? {}),
    [PG_MIRROR_SIG_HEADER]: `${PG_MIRROR_SIG_VERSION}=${sigHex}`,
    [PG_MIRROR_TS_HEADER]: ts,
    [PG_MIRROR_FLUSH_ID_HEADER]: params.flushId,
  }
}

export async function computePgMirrorPayloadMac(
  key: string,
  flushId: string,
  parts: readonly string[],
): Promise<string> {
  if (!key) throw new Error('pg_mirror_hmac_key_missing')
  if (!flushId || !VALID_FLUSH_ID_RE.test(flushId)) throw new Error('pg_mirror_invalid_flush_id')
  const canonical = `${PG_MIRROR_SIG_VERSION}\n${flushId}\n${parts.join('')}`
  const hex = await hmacSha256Hex(key, canonical)
  return `${PG_MIRROR_SIG_VERSION}=${hex}`
}

export function sanitizePgMirrorTableNames(tables: readonly unknown[]): string[] {
  const seen = new Set<string>()
  for (const item of tables) {
    if (typeof item !== 'string') continue
    const trimmed = item.trim()
    if (VALID_IDENTIFIER_RE.test(trimmed)) seen.add(trimmed)
  }
  return [...seen].sort()
}

export function buildPgMirrorLostKvKey(
  dateYyyymmdd: string,
  uuid = crypto.randomUUID().replaceAll('-', ''),
): string {
  if (!/^\d{8}$/.test(dateYyyymmdd)) throw new Error('pg_mirror_invalid_lost_date')
  if (!/^[A-Za-z0-9_-]{8,64}$/.test(uuid)) throw new Error('pg_mirror_invalid_lost_uuid')
  return `${PG_MIRROR_LOST_KEY_PREFIX}${dateYyyymmdd}:${uuid}`
}

export function serializePgMirrorLostValue(tables: readonly string[]): string {
  return JSON.stringify(sanitizePgMirrorTableNames(tables))
}

export function utcNowSqlTimestamp(nowMs = Date.now()): string {
  const iso = new Date(nowMs).toISOString()
  return `${iso.slice(0, 10)} ${iso.slice(11, 19)}`
}

export function utcDateCompact(nowMs = Date.now()): string {
  return new Date(nowMs).toISOString().slice(0, 10).replaceAll('-', '')
}

function generateFlushId(prefix: string): string {
  const cleanPrefix = prefix.replace(/[^A-Za-z0-9:._-]/g, '_').slice(0, 48) || 'flush'
  const id = crypto.randomUUID().replaceAll('-', '')
  return `${cleanPrefix}:${id}`.slice(0, 128)
}

// ── SQL classification & parameter normalization ──────────────────────────────

export type LearningSqlKind = 'read' | 'write' | 'ddl'

const DML_VERBS = new Set(['insert', 'update', 'delete', 'replace'])
const DDL_VERBS = new Set(['create', 'alter', 'drop'])

function stripLeadingSqlComments(sql: string): string {
  let i = 0
  const n = sql.length
  while (i < n) {
    const ch = sql[i]
    if (ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r' || ch === '\f') {
      i += 1
      continue
    }
    if (ch === '-' && sql[i + 1] === '-') {
      const nl = sql.indexOf('\n', i + 2)
      i = nl < 0 ? n : nl + 1
      continue
    }
    if (ch === '/' && sql[i + 1] === '*') {
      const end = sql.indexOf('*/', i + 2)
      if (end < 0) return ''
      i = end + 2
      continue
    }
    break
  }
  return sql.slice(i)
}

/**
 * Determine whether a SQL statement is a DML write, DDL, or read using its
 * first effective SQL token (supporting `WITH ... INSERT/UPDATE/DELETE/REPLACE`).
 */
export function classifyLearningSql(sql: string): LearningSqlKind {
  if (typeof sql !== 'string') return 'read'
  const stripped = stripLeadingSqlComments(sql)
  if (!stripped) return 'read'
  const firstMatch = /^[A-Za-z_][A-Za-z0-9_]*/.exec(stripped)
  if (!firstMatch) return 'read'
  const first = firstMatch[0].toLowerCase()
  if (DML_VERBS.has(first)) return 'write'
  if (DDL_VERBS.has(first)) return 'ddl'
  if (first !== 'with') return 'read'

  // Scan past top-level CTE definitions to locate the main statement verb.
  let depth = 0
  let inSingle = false
  let inDouble = false
  let inBacktick = false
  let inBracket = false
  let i = first.length
  const n = stripped.length

  while (i < n) {
    const ch = stripped[i]
    if (inSingle) {
      if (ch === "'") {
        if (stripped[i + 1] === "'") { i += 2; continue }
        inSingle = false
      }
      i += 1
      continue
    }
    if (inDouble) {
      if (ch === '"') {
        if (stripped[i + 1] === '"') { i += 2; continue }
        inDouble = false
      }
      i += 1
      continue
    }
    if (inBacktick) {
      if (ch === '`') {
        if (stripped[i + 1] === '`') { i += 2; continue }
        inBacktick = false
      }
      i += 1
      continue
    }
    if (inBracket) {
      if (ch === ']') inBracket = false
      i += 1
      continue
    }
    if (ch === "'") { inSingle = true; i += 1; continue }
    if (ch === '"') { inDouble = true; i += 1; continue }
    if (ch === '`') { inBacktick = true; i += 1; continue }
    if (ch === '[') { inBracket = true; i += 1; continue }
    if (ch === '-' && stripped[i + 1] === '-') {
      const nl = stripped.indexOf('\n', i + 2)
      i = nl < 0 ? n : nl + 1
      continue
    }
    if (ch === '/' && stripped[i + 1] === '*') {
      const end = stripped.indexOf('*/', i + 2)
      i = end < 0 ? n : end + 2
      continue
    }
    if (ch === '(') { depth += 1; i += 1; continue }
    if (ch === ')') { depth = Math.max(0, depth - 1); i += 1; continue }
    if (depth === 0 && /[A-Za-z_]/.test(ch)) {
      const m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(stripped.slice(i))
      if (m) {
        const word = m[0].toLowerCase()
        if (DML_VERBS.has(word)) return 'write'
        if (word === 'select') return 'read'
        i += word.length
        continue
      }
    }
    i += 1
  }
  return 'read'
}

const DML_TABLE_HINT_RE =
  /\b(?:INSERT(?:\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK))?|DELETE\s+FROM)\s+["`[]?([A-Za-z_][A-Za-z0-9_]*)["`\]]?/gi

const DDL_TABLE_HINT_RE =
  /\b(?:CREATE\s+(?:TEMP(?:ORARY)?\s+)?(?:TABLE|UNIQUE\s+INDEX|INDEX)(?:\s+IF\s+NOT\s+EXISTS)?|ALTER\s+TABLE|DROP\s+(?:TABLE|INDEX)(?:\s+IF\s+EXISTS)?)\s+["`[]?([A-Za-z_][A-Za-z0-9_]*)["`\]]?(?:\s+ON\s+["`[]?([A-Za-z_][A-Za-z0-9_]*)["`\]]?)?/gi

export function extractLearningTableHints(sql: string): string[] {
  if (typeof sql !== 'string' || !sql) return []
  const stripped = stripLeadingSqlComments(sql)
  const found: string[] = []
  const add = (candidate: string | undefined): void => {
    if (!candidate) return
    if (!VALID_IDENTIFIER_RE.test(candidate)) return
    if (!found.includes(candidate)) found.push(candidate)
  }

  DML_TABLE_HINT_RE.lastIndex = 0
  let match: RegExpExecArray | null
  while ((match = DML_TABLE_HINT_RE.exec(stripped)) !== null) {
    add(match[1])
  }
  if (found.length === 0) {
    DDL_TABLE_HINT_RE.lastIndex = 0
    while ((match = DDL_TABLE_HINT_RE.exec(stripped)) !== null) {
      add(match[2] ?? match[1])
    }
  }
  return found
}

function uint8ArrayToBase64(bytes: Uint8Array): string {
  if (typeof Buffer !== 'undefined') {
    return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64')
  }
  let binary = ''
  const chunkSize = 0x8000
  for (let i = 0; i < bytes.length; i += chunkSize) {
    const chunk = bytes.subarray(i, Math.min(i + chunkSize, bytes.length))
    binary += String.fromCharCode(...chunk)
  }
  return btoa(binary)
}

/**
 * Normalize JS bind parameter to JSON-safe representation matching D1 binding
 * behavior (SPEC §3.3) and S1-3 `ml-controller/pg_mirror/apply.py:normalize_param`.
 */
export function normalizeLearningMirrorParam(value: unknown): unknown {
  if (value === null || value === undefined) return null
  if (typeof value === 'boolean') return value ? 1 : 0
  if (typeof value === 'number') {
    if (Number.isNaN(value)) return null
    if (value === Infinity) return { __pg_mirror_type__: 'float', value: 'Infinity' }
    if (value === -Infinity) return { __pg_mirror_type__: 'float', value: '-Infinity' }
    return value
  }
  if (typeof value === 'bigint') {
    return { __pg_mirror_type__: 'bigint', value: value.toString() }
  }
  if (value instanceof Uint8Array) {
    return { __pg_mirror_type__: 'bytes', base64: uint8ArrayToBase64(value) }
  }
  if (value instanceof ArrayBuffer) {
    return { __pg_mirror_type__: 'bytes', base64: uint8ArrayToBase64(new Uint8Array(value)) }
  }
  if (ArrayBuffer.isView(value)) {
    return {
      __pg_mirror_type__: 'bytes',
      base64: uint8ArrayToBase64(new Uint8Array(value.buffer, value.byteOffset, value.byteLength)),
    }
  }
  if (typeof value === 'string') return value
  return String(value)
}

export function normalizeLearningMirrorParams(params: readonly unknown[]): unknown[] {
  return params.map((v) => normalizeLearningMirrorParam(v))
}

// ── Recorded entry & flush payload types ─────────────────────────────────────

export interface LearningMirrorD1Meta {
  changes: number | null
  last_row_id: number | null
}

export interface LearningMirrorEntry {
  seq: number
  group: number
  sql: string
  params: unknown[]
  d1_meta: LearningMirrorD1Meta
}

export interface LearningMirrorFlushPayload {
  flush_id: string
  source: string
  entries: LearningMirrorEntry[]
}

export interface LearningMirrorSinkResult {
  ok: boolean
  status?: 'applied' | 'duplicate' | 'spooled' | 'outbox' | 'failed'
  errorClass?: string | null
  /** True when the sink already durably persisted an outbox/KV fallback record. */
  alreadyPersisted?: boolean
}

export interface LearningMirrorSink {
  sendFlush(
    payload: LearningMirrorFlushPayload,
    context: { tables: string[]; useBudgetMarker: boolean },
  ): Promise<LearningMirrorSinkResult>
  onDdlSeen?(tables: string[]): Promise<void>
  onUnmirroredContext?(methodName: string, tables: string[]): Promise<void>
}

export interface LearningMirrorLogger {
  info?: (msg: string) => void
  warn: (msg: string) => void
  error: (msg: string) => void
}

export interface LearningMirrorMetrics {
  recordedWrites: number
  recordedBatches: number
  flushedBatches: number
  appliedFlushes: number
  duplicateFlushes: number
  httpRetries: number
  outboxWrites: number
  outboxTableDirtyWrites: number
  kvLostMarkerWrites: number
  kvLostMarkerFailures: number
  ddlSeenCount: number
  unmirroredContextCount: number
  breakerSkippedFlushes: number
  budgetMarkersWritten: number
  budgetMarkersResolved: number
  budgetExceededFlushes: number
  waitUntilFlushesScheduled: number
}

export function createEmptyLearningMirrorMetrics(): LearningMirrorMetrics {
  return {
    recordedWrites: 0,
    recordedBatches: 0,
    flushedBatches: 0,
    appliedFlushes: 0,
    duplicateFlushes: 0,
    httpRetries: 0,
    outboxWrites: 0,
    outboxTableDirtyWrites: 0,
    kvLostMarkerWrites: 0,
    kvLostMarkerFailures: 0,
    ddlSeenCount: 0,
    unmirroredContextCount: 0,
    breakerSkippedFlushes: 0,
    budgetMarkersWritten: 0,
    budgetMarkersResolved: 0,
    budgetExceededFlushes: 0,
    waitUntilFlushesScheduled: 0,
  }
}

// ── UTF-8 safe part splitter (SPEC §3.6: ≤ 512 KiB per part) ──────────────────

export function splitUtf8Parts(text: string, maxPartBytes = OUTBOX_MAX_PART_BYTES): string[] {
  if (utf8ByteLength(text) <= maxPartBytes) return [text]
  const parts: string[] = []
  let chunk = ''
  let chunkBytes = 0
  for (const ch of text) {
    const chBytes = utf8ByteLength(ch)
    if (chunkBytes + chBytes > maxPartBytes && chunk.length > 0) {
      parts.push(chunk)
      chunk = ch
      chunkBytes = chBytes
    } else {
      chunk += ch
      chunkBytes += chBytes
    }
  }
  if (chunk.length > 0) parts.push(chunk)
  return parts
}

// ── Ops D1 outbox writer & KV fallback marker (SPEC §3.2 #6, §3.6, §10-7) ────

export interface WriteOutboxInput {
  flushId: string
  source: string
  kind: 'payload' | 'table_dirty' | 'key_dirty'
  tables: readonly string[]
  entryCount: number
  errorClass: string
  payload?: LearningMirrorFlushPayload | null
  keys?: readonly Record<string, unknown>[] | null
}

export interface OpsOutboxWriterOptions {
  opsDb?: D1Database | null
  kv?: KVNamespace | null
  hmacKey?: string | null
  maxPartBytes?: number
  maxInvocationPayloadBytes?: number
  globalPendingCapBytes?: number
  now?: () => number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
  /** Tracks cumulative payload bytes written in this invocation for the 8 MiB cap. */
  invocationPayloadBytesCounter?: { total: number }
}

async function writeKvLostFallbackMarker(
  kv: KVNamespace | null | undefined,
  tables: readonly string[],
  context: { flushId: string; source: string; errorClass: string },
  options: { now?: () => number; logger?: LearningMirrorLogger; metrics?: LearningMirrorMetrics },
): Promise<boolean> {
  const logger = options.logger ?? console
  const nowMs = (options.now ?? Date.now)()
  const cleanTables = sanitizePgMirrorTableNames(tables)
  const effectiveTables = cleanTables.length > 0 ? cleanTables : ['__unknown_learning__']

  if (!kv || typeof kv.put !== 'function') {
    if (options.metrics) options.metrics.kvLostMarkerFailures += 1
    logger.error(
      `[pg_mirror] kv_lost_marker_failed flush_id=${context.flushId} source=${context.source} ` +
      `error_class=${context.errorClass} reason=kv_missing table_count=${effectiveTables.length}`,
    )
    return false
  }

  const kvKey = buildPgMirrorLostKvKey(utcDateCompact(nowMs))
  const kvVal = serializePgMirrorLostValue(effectiveTables)
  try {
    await kv.put(kvKey, kvVal, { expirationTtl: PG_MIRROR_LOST_TTL_SECONDS })
    if (options.metrics) options.metrics.kvLostMarkerWrites += 1
    logger.warn(
      `[pg_mirror] kv_lost_marker_written key=${kvKey} flush_id=${context.flushId} ` +
      `source=${context.source} error_class=${context.errorClass} table_count=${effectiveTables.length}`,
    )
    return true
  } catch {
    if (options.metrics) options.metrics.kvLostMarkerFailures += 1
    logger.error(
      `[pg_mirror] kv_lost_marker_failed flush_id=${context.flushId} source=${context.source} ` +
      `error_class=${context.errorClass} reason=kv_put_error table_count=${effectiveTables.length}`,
    )
    return false
  }
}

async function estimateGlobalPendingOutboxBytes(opsDb: D1Database): Promise<number | null> {
  try {
    const row = await opsDb.prepare(
      `SELECT COALESCE(SUM(LENGTH(CAST(p.payload_text AS BLOB))), 0) AS total_bytes
         FROM pg_mirror_outbox_parts_v1 p
         JOIN pg_mirror_outbox_v1 o ON o.flush_id = p.flush_id
        WHERE o.state = 'pending'`,
    ).first<{ total_bytes?: number | string | null }>()
    const total = Number(row?.total_bytes ?? 0)
    return Number.isFinite(total) ? total : 0
  } catch {
    return null
  }
}

/**
 * Persist an outbox row (and signed parts when `kind='payload'`) to ops D1.
 * On ANY ops D1 failure, immediately falls back to KV `pg_mirror:lost:*` marker
 * without retrying D1 or throwing (SPEC §3.2 #6, SECURITY_REVIEW §10-7).
 */
export async function writeOpsOutboxRecord(
  input: WriteOutboxInput,
  options: OpsOutboxWriterOptions,
): Promise<{ persistedToOutbox: boolean; persistedToKv: boolean; effectiveKind: WriteOutboxInput['kind'] }> {
  const logger = options.logger ?? console
  const nowMs = (options.now ?? Date.now)()
  const maxPartBytes = options.maxPartBytes ?? OUTBOX_MAX_PART_BYTES
  const maxInvPayloadBytes = options.maxInvocationPayloadBytes ?? OUTBOX_MAX_INVOCATION_PAYLOAD_BYTES
  const globalPendingCapBytes = options.globalPendingCapBytes ?? OUTBOX_GLOBAL_PENDING_CAP_BYTES

  const cleanTables = sanitizePgMirrorTableNames(input.tables)
  const effectiveTables = cleanTables.length > 0 ? cleanTables : ['__unknown_learning__']
  let effectiveKind: WriteOutboxInput['kind'] = input.kind
  let parts: string[] = []
  let payloadMac: string | null = null

  if (effectiveKind === 'payload') {
    const key = (options.hmacKey ?? '').trim()
    if (!input.payload || !key) {
      // Never persist an unsigned payload (catch-up would mark poison).
      effectiveKind = 'table_dirty'
    } else {
      const serialized = JSON.stringify(input.payload)
      const payloadBytes = utf8ByteLength(serialized)
      const invUsed = options.invocationPayloadBytesCounter?.total ?? 0
      if (payloadBytes > maxInvPayloadBytes || invUsed + payloadBytes > maxInvPayloadBytes) {
        effectiveKind = 'table_dirty'
      } else {
        const pendingBytes = options.opsDb ? await estimateGlobalPendingOutboxBytes(options.opsDb) : null
        if (pendingBytes !== null && pendingBytes + payloadBytes > globalPendingCapBytes) {
          effectiveKind = 'table_dirty'
        } else {
          parts = splitUtf8Parts(serialized, maxPartBytes)
          payloadMac = await computePgMirrorPayloadMac(key, input.flushId, parts)
          if (options.invocationPayloadBytesCounter) {
            options.invocationPayloadBytesCounter.total += payloadBytes
          }
        }
      }
    }
  }

  const keysJson =
    effectiveKind === 'key_dirty' && input.keys && input.keys.length > 0
      ? JSON.stringify(input.keys.slice(0, 500))
      : null
  const createdAt = utcNowSqlTimestamp(nowMs)
  const tablesJson = JSON.stringify(effectiveTables)

  const opsDb = options.opsDb
  if (!opsDb || typeof opsDb.prepare !== 'function') {
    const kvOk = await writeKvLostFallbackMarker(
      options.kv,
      effectiveTables,
      { flushId: input.flushId, source: input.source, errorClass: input.errorClass },
      { now: options.now, logger, metrics: options.metrics },
    )
    return { persistedToOutbox: false, persistedToKv: kvOk, effectiveKind }
  }

  try {
    const headerStmt = opsDb.prepare(
      `INSERT OR IGNORE INTO pg_mirror_outbox_v1
        (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
         payload_parts, payload_mac, error_class, state, attempts, created_at)
       VALUES (?, 'learning', ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?)`,
    ).bind(
      input.flushId,
      input.source,
      effectiveKind,
      tablesJson,
      keysJson,
      Math.max(0, Math.floor(input.entryCount)),
      parts.length,
      payloadMac,
      input.errorClass,
      createdAt,
    )

    if (parts.length > 0 && typeof opsDb.batch === 'function') {
      const partStmts = parts.map((partText, idx) =>
        opsDb.prepare(
          `INSERT OR IGNORE INTO pg_mirror_outbox_parts_v1
            (flush_id, part_no, payload_text)
           VALUES (?, ?, ?)`,
        ).bind(input.flushId, idx, partText),
      )
      await opsDb.batch([headerStmt, ...partStmts])
    } else {
      await headerStmt.run()
      for (let idx = 0; idx < parts.length; idx += 1) {
        await opsDb.prepare(
          `INSERT OR IGNORE INTO pg_mirror_outbox_parts_v1
            (flush_id, part_no, payload_text)
           VALUES (?, ?, ?)`,
        ).bind(input.flushId, idx, parts[idx]).run()
      }
    }

    if (options.metrics) {
      options.metrics.outboxWrites += 1
      if (effectiveKind === 'table_dirty') options.metrics.outboxTableDirtyWrites += 1
    }
    return { persistedToOutbox: true, persistedToKv: false, effectiveKind }
  } catch {
    logger.error(
      `[pg_mirror] outbox_write_failed flush_id=${input.flushId} source=${input.source} ` +
      `kind=${effectiveKind} error_class=${input.errorClass} table_count=${effectiveTables.length}`,
    )
    const kvOk = await writeKvLostFallbackMarker(
      options.kv,
      effectiveTables,
      { flushId: input.flushId, source: input.source, errorClass: input.errorClass },
      { now: options.now, logger, metrics: options.metrics },
    )
    return { persistedToOutbox: false, persistedToKv: kvOk, effectiveKind }
  }
}

export async function markOpsOutboxState(
  opsDb: D1Database | null | undefined,
  flushId: string,
  state: 'applied' | 'reconciled' | 'poison' = 'applied',
  options: { now?: () => number; logger?: LearningMirrorLogger } = {},
): Promise<boolean> {
  if (!opsDb || typeof opsDb.prepare !== 'function') return false
  const nowMs = (options.now ?? Date.now)()
  try {
    await opsDb.prepare(
      `UPDATE pg_mirror_outbox_v1
          SET state = ?, resolved_at = ?
        WHERE flush_id = ? AND state = 'pending'`,
    ).bind(state, utcNowSqlTimestamp(nowMs), flushId).run()
    return true
  } catch {
    ;(options.logger ?? console).warn(
      `[pg_mirror] outbox_mark_failed flush_id=${flushId} target_state=${state}`,
    )
    return false
  }
}

// ── Isolate-local circuit breaker (SPEC §3.2 #5) ─────────────────────────────

export class MirrorCircuitBreaker {
  private consecutiveFailures = 0
  private openUntilMs = 0

  constructor(
    private readonly threshold = DEFAULT_CIRCUIT_BREAKER_THRESHOLD,
    private readonly cooldownMs = DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MS,
    private readonly now: () => number = Date.now,
  ) {}

  isOpen(): boolean {
    const current = this.now()
    if (this.openUntilMs > 0 && current < this.openUntilMs) return true
    if (this.openUntilMs > 0 && current >= this.openUntilMs) {
      this.openUntilMs = 0
      this.consecutiveFailures = 0
    }
    return false
  }

  recordSuccess(): void {
    this.consecutiveFailures = 0
    this.openUntilMs = 0
  }

  recordFailure(): boolean {
    this.consecutiveFailures += 1
    if (this.consecutiveFailures >= this.threshold) {
      this.openUntilMs = this.now() + this.cooldownMs
      return true
    }
    return false
  }

  reset(): void {
    this.consecutiveFailures = 0
    this.openUntilMs = 0
  }
}

export const defaultWorkerCircuitBreaker = new MirrorCircuitBreaker()

// ── Worker HTTP Apply Sink (SPEC §3.2, §3.3, §3.4, §3.5, S-A, S-F) ───────────

export interface WorkerHttpMirrorSinkOptions {
  env: LearningMirrorEnv
  opsDb?: D1Database | null
  source?: string
  contextTables?: readonly string[]
  fetchImpl?: typeof fetch
  breaker?: MirrorCircuitBreaker
  httpTimeoutMs?: number
  retryDelayMs?: number
  invocationBudgetMs?: number
  maxPartBytes?: number
  maxInvocationPayloadBytes?: number
  globalPendingCapBytes?: number
  now?: () => number
  sleep?: (ms: number) => Promise<void>
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
  onAlert?: (event: string, summary: string) => void | Promise<void>
}

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function resolveOpsDbSafe(env: LearningMirrorEnv): D1Database | null {
  try {
    return databaseForDataDomain(env as Pick<Bindings, 'DB'> & Partial<Bindings>, 'ops')
  } catch {
    return env.OPS_DB ?? null
  }
}

function isRetryableHttpError(errorClass: string): boolean {
  if (errorClass === 'timeout' || errorClass === 'connect') return true
  if (errorClass.startsWith('http_5')) return true
  if (errorClass === 'http_429') return true
  return false
}

export function createWorkerHttpMirrorSink(options: WorkerHttpMirrorSinkOptions): LearningMirrorSink {
  const source = options.source ?? 'worker'
  const opsDb = options.opsDb !== undefined ? options.opsDb : resolveOpsDbSafe(options.env)
  const kv = options.env.KV ?? null
  const hmacKey = (options.env.PG_MIRROR_HMAC_KEY ?? '').trim()
  let controllerUrl = (options.env.ML_CONTROLLER_URL ?? '').trim()
  while (controllerUrl.endsWith('/')) controllerUrl = controllerUrl.slice(0, -1)
  const fetchImpl = options.fetchImpl ?? globalThis.fetch
  const breaker = options.breaker ?? defaultWorkerCircuitBreaker
  const httpTimeoutMs = options.httpTimeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS
  const retryDelayMs = options.retryDelayMs ?? DEFAULT_HTTP_RETRY_DELAY_MS
  const invocationBudgetMs = options.invocationBudgetMs ?? DEFAULT_INVOCATION_BUDGET_MS
  const now = options.now ?? Date.now
  const sleep = options.sleep ?? defaultSleep
  const logger = options.logger ?? console
  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const contextTables = options.contextTables ?? WORKER_LEARNING_WRITE_TABLES

  const invocationPayloadBytesCounter = { total: 0 }
  let invocationDegradedToOutbox = false
  let invocationMirrorElapsedMs = 0
  const breakerMarkedTablesThisInvocation = new Set<string>()
  const unmirroredMarkedThisInvocation = new Set<string>()

  const outboxWriterOpts: OpsOutboxWriterOptions = {
    opsDb,
    kv,
    hmacKey,
    maxPartBytes: options.maxPartBytes,
    maxInvocationPayloadBytes: options.maxInvocationPayloadBytes,
    globalPendingCapBytes: options.globalPendingCapBytes,
    now,
    logger,
    metrics,
    invocationPayloadBytesCounter,
  }

  async function emitAlert(event: string, safeSummary: string): Promise<void> {
    try {
      await options.onAlert?.(event, safeSummary)
    } catch {
      // Alerting must never disrupt mirror or business flow.
    }
  }

  async function postOnce(
    endpoint: string,
    flushId: string,
    bodyText: string,
    timeoutMs: number,
  ): Promise<{ ok: boolean; status?: 'applied' | 'duplicate'; errorClass: string | null }> {
    const controller = new AbortController()
    let timedOut = false
    const timer = setTimeout(() => {
      timedOut = true
      controller.abort()
    }, Math.max(1, timeoutMs))

    try {
      // Fresh timestamp on every attempt (SPEC §3.5: retry MUST re-sign with new ts & same flush_id).
      const headers = await buildPgMirrorRequestHeaders({
        key: hmacKey,
        flushId,
        body: bodyText,
        ts: Math.floor(now() / 1000),
      })
      const response = await fetchImpl(endpoint, {
        method: 'POST',
        headers,
        body: bodyText,
        signal: controller.signal,
      })

      // SECURITY_REVIEW S-A / SPEC §3.3: NEVER log apply response body text.
      if (response.status >= 200 && response.status < 300) {
        let parsedStatus: 'applied' | 'duplicate' = 'applied'
        try {
          const parsed = (await response.json()) as { status?: unknown } | null
          if (parsed && parsed.status === 'duplicate') parsedStatus = 'duplicate'
        } catch {
          // Body already consumed or empty; treat 2xx as applied without logging raw body.
        }
        return { ok: true, status: parsedStatus, errorClass: null }
      }

      // Drain/cancel body without reading or logging its contents.
      await response.body?.cancel?.().catch(() => undefined)
      return { ok: false, errorClass: `http_${response.status}` }
    } catch {
      return { ok: false, errorClass: timedOut ? 'timeout' : 'connect' }
    } finally {
      clearTimeout(timer)
    }
  }

  async function persistFallbackOutbox(
    payload: LearningMirrorFlushPayload,
    tables: readonly string[],
    errorClass: string,
    kind: 'payload' | 'table_dirty',
  ): Promise<LearningMirrorSinkResult> {
    const res = await writeOpsOutboxRecord(
      {
        flushId: payload.flush_id,
        source,
        kind,
        tables,
        entryCount: payload.entries.length,
        errorClass,
        payload: kind === 'payload' ? payload : null,
      },
      outboxWriterOpts,
    )
    const persisted = res.persistedToOutbox || res.persistedToKv
    logger.warn(
      `[pg_mirror] flush_fallback_outbox flush_id=${payload.flush_id} source=${source} ` +
      `kind=${res.effectiveKind} error_class=${errorClass} entry_count=${payload.entries.length} ` +
      `persisted=${persisted}`,
    )
    await emitAlert(
      'outbox_fallback',
      `flush_id=${payload.flush_id} source=${source} kind=${res.effectiveKind} error_class=${errorClass} entry_count=${payload.entries.length}`,
    )
    return {
      ok: false,
      status: 'outbox',
      errorClass,
      alreadyPersisted: persisted,
    }
  }

  return {
    async sendFlush(payload, context): Promise<LearningMirrorSinkResult> {
      const tables = sanitizePgMirrorTableNames(context.tables)
      const effectiveTables = tables.length > 0 ? tables : ['__unknown_learning__']

      // SPEC §3.3 (M5 waitUntil 30s budget): write-ahead budget marker before starting flush.
      let budgetMarkerFlushId: string | null = null
      let budgetMarkerInOutbox = false
      if (context.useBudgetMarker) {
        budgetMarkerFlushId = generateFlushId(`budget:${source}`)
        const markerRes = await writeOpsOutboxRecord(
          {
            flushId: budgetMarkerFlushId,
            source,
            kind: 'table_dirty',
            tables: effectiveTables,
            entryCount: payload.entries.length,
            errorClass: 'budget',
            payload: null,
          },
          outboxWriterOpts,
        )
        budgetMarkerInOutbox = markerRes.persistedToOutbox
        metrics.budgetMarkersWritten += 1
      }

      const resolveBudgetMarkerIfNeeded = async (durablyHandled: boolean): Promise<void> => {
        if (!budgetMarkerFlushId || !budgetMarkerInOutbox || !durablyHandled) return
        const marked = await markOpsOutboxState(opsDb, budgetMarkerFlushId, 'applied', { now, logger })
        if (marked) metrics.budgetMarkersResolved += 1
      }

      // 1. Circuit breaker open -> skip HTTP, write deduplicated table_dirty per table per invocation.
      if (breaker.isOpen()) {
        metrics.breakerSkippedFlushes += 1
        invocationDegradedToOutbox = true
        const unmarkedTables = effectiveTables.filter((t) => !breakerMarkedTablesThisInvocation.has(t))
        if (unmarkedTables.length === 0) {
          await resolveBudgetMarkerIfNeeded(true)
          return { ok: false, status: 'outbox', errorClass: 'breaker_open', alreadyPersisted: true }
        }
        let allPersisted = true
        for (const table of unmarkedTables) {
          const tableFlushId = generateFlushId(`breaker:${source}:${table}`)
          const res = await writeOpsOutboxRecord(
            {
              flushId: tableFlushId,
              source,
              kind: 'table_dirty',
              tables: [table],
              entryCount: payload.entries.length,
              errorClass: 'breaker_open',
              payload: null,
            },
            outboxWriterOpts,
          )
          if (res.persistedToOutbox || res.persistedToKv) {
            breakerMarkedTablesThisInvocation.add(table)
          } else {
            allPersisted = false
          }
        }
        await resolveBudgetMarkerIfNeeded(allPersisted)
        return { ok: false, status: 'outbox', errorClass: 'breaker_open', alreadyPersisted: allPersisted }
      }

      // 2. Invocation already degraded after an earlier failure -> preserve order via outbox.
      if (invocationDegradedToOutbox) {
        const res = await persistFallbackOutbox(payload, effectiveTables, 'prior_flush_failed', 'payload')
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      // 3. Per-invocation 15s mirror budget exceeded -> write outbox directly.
      if (invocationMirrorElapsedMs >= invocationBudgetMs) {
        metrics.budgetExceededFlushes += 1
        invocationDegradedToOutbox = true
        const res = await persistFallbackOutbox(payload, effectiveTables, 'budget', 'payload')
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      // 4. Config / request size pre-checks.
      if (!controllerUrl) {
        invocationDegradedToOutbox = true
        const res = await persistFallbackOutbox(payload, effectiveTables, 'controller_url_missing', 'payload')
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }
      if (!hmacKey) {
        invocationDegradedToOutbox = true
        const res = await persistFallbackOutbox(payload, effectiveTables, 'hmac_key_missing', 'table_dirty')
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      const bodyText = JSON.stringify(payload)
      const bodyBytes = utf8ByteLength(bodyText)
      if (bodyBytes > APPLY_REQUEST_MAX_BYTES) {
        invocationDegradedToOutbox = true
        const res = await persistFallbackOutbox(payload, effectiveTables, 'payload_too_large', 'payload')
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      // 5. POST /internal/pg-mirror/learning/apply with 1 re-signed retry (SPEC §3.5, §5 C1).
      const endpoint = `${controllerUrl}/internal/pg-mirror/learning/apply`
      const attemptStartedAt = now()
      const remainingBeforeAttempt1 = Math.max(1, invocationBudgetMs - invocationMirrorElapsedMs)
      let attemptRes = await postOnce(
        endpoint,
        payload.flush_id,
        bodyText,
        Math.min(httpTimeoutMs, remainingBeforeAttempt1),
      )
      invocationMirrorElapsedMs += Math.max(0, now() - attemptStartedAt)

      if (!attemptRes.ok && attemptRes.errorClass && isRetryableHttpError(attemptRes.errorClass)) {
        const remainingBeforeRetry = invocationBudgetMs - invocationMirrorElapsedMs
        if (remainingBeforeRetry > retryDelayMs) {
          const retryWaitStart = now()
          await sleep(retryDelayMs)
          invocationMirrorElapsedMs += Math.max(0, now() - retryWaitStart)
          const remainingForAttempt2 = invocationBudgetMs - invocationMirrorElapsedMs
          if (remainingForAttempt2 > 0) {
            metrics.httpRetries += 1
            const attempt2Start = now()
            attemptRes = await postOnce(
              endpoint,
              payload.flush_id,
              bodyText,
              Math.min(httpTimeoutMs, remainingForAttempt2),
            )
            invocationMirrorElapsedMs += Math.max(0, now() - attempt2Start)
          }
        }
      }

      if (attemptRes.ok) {
        breaker.recordSuccess()
        if (attemptRes.status === 'duplicate') metrics.duplicateFlushes += 1
        else metrics.appliedFlushes += 1
        await resolveBudgetMarkerIfNeeded(true)
        return { ok: true, status: attemptRes.status ?? 'applied', errorClass: null }
      }

      const finalErrorClass = attemptRes.errorClass ?? 'connect'
      breaker.recordFailure()
      invocationDegradedToOutbox = true
      const fallbackRes = await persistFallbackOutbox(payload, effectiveTables, finalErrorClass, 'payload')
      await resolveBudgetMarkerIfNeeded(Boolean(fallbackRes.alreadyPersisted))
      return fallbackRes
    },

    async onDdlSeen(tables): Promise<void> {
      metrics.ddlSeenCount += 1
      const effectiveTables = tables.length > 0 ? tables : ['__ddl_learning__']
      const flushId = generateFlushId(`ddl:${source}`)
      await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effectiveTables,
          entryCount: 1,
          errorClass: 'ddl_seen',
          payload: null,
        },
        outboxWriterOpts,
      )
      logger.warn(
        `[pg_mirror] ddl_seen flush_id=${flushId} source=${source} tables=${JSON.stringify(effectiveTables)}`,
      )
      await emitAlert('ddl_seen', `flush_id=${flushId} source=${source} tables=${effectiveTables.join(',')}`)
    },

    async onUnmirroredContext(methodName, tables): Promise<void> {
      metrics.unmirroredContextCount += 1
      const cleanMethod = String(methodName || 'unknown').replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 48)
      if (unmirroredMarkedThisInvocation.has(cleanMethod)) return
      unmirroredMarkedThisInvocation.add(cleanMethod)
      const effectiveTables = tables.length > 0 ? tables : contextTables
      const flushId = generateFlushId(`unmirrored:${source}:${cleanMethod}`)
      await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effectiveTables,
          entryCount: 0,
          errorClass: 'unmirrored_context',
          payload: null,
        },
        outboxWriterOpts,
      )
      logger.warn(
        `[pg_mirror] unmirrored_context flush_id=${flushId} source=${source} ` +
        `method=${cleanMethod} table_count=${effectiveTables.length}`,
      )
      await emitAlert(
        'unmirrored_context',
        `flush_id=${flushId} source=${source} method=${cleanMethod} table_count=${effectiveTables.length}`,
      )
    },
  }
}

// ── Recorder (buffering, auto-flush, waitUntil scheduling) ───────────────────

export interface LearningMirrorRecorderOptions {
  source: string
  sink: LearningMirrorSink
  contextTables?: readonly string[]
  executionCtx?: Pick<ExecutionContext, 'waitUntil'> | null
  maxBufferEntries?: number
  maxBufferBytes?: number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
}

export class LearningMirrorRecorder {
  private readonly source: string
  private readonly sink: LearningMirrorSink
  private readonly contextTables: readonly string[]
  private readonly executionCtx: Pick<ExecutionContext, 'waitUntil'> | null
  private readonly maxBufferEntries: number
  private readonly maxBufferBytes: number
  private readonly logger: LearningMirrorLogger
  readonly metrics: LearningMirrorMetrics

  private seq = 0
  private group = 0
  private buffer: LearningMirrorEntry[] = []
  private bufferBytes = 0
  private bufferTables = new Set<string>()
  private flushChain: Promise<void> = Promise.resolve()
  private invocationFinished = false
  private backgroundFlushScheduled = false

  constructor(options: LearningMirrorRecorderOptions) {
    this.source = options.source
    this.sink = options.sink
    this.contextTables = options.contextTables ?? WORKER_LEARNING_WRITE_TABLES
    this.executionCtx = options.executionCtx ?? null
    this.maxBufferEntries = Math.max(1, options.maxBufferEntries ?? DEFAULT_BUFFER_MAX_ENTRIES)
    this.maxBufferBytes = Math.max(256, options.maxBufferBytes ?? DEFAULT_BUFFER_MAX_BYTES)
    this.logger = options.logger ?? console
    this.metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  }

  getContextTables(): readonly string[] {
    return this.contextTables
  }

  private scheduleBackgroundWork(promise: Promise<unknown>): void {
    const safePromise = promise.catch(() => {
      this.logger.error(`[pg_mirror] background_task_error source=${this.source}`)
    })
    if (this.executionCtx && typeof this.executionCtx.waitUntil === 'function') {
      try {
        this.executionCtx.waitUntil(safePromise)
      } catch {
        // Ignore executionCtx rejection outside active Worker lifecycle.
      }
    }
  }

  private enqueueEntry(sql: string, params: readonly unknown[], d1Meta: LearningMirrorD1Meta, groupId: number): void {
    const normParams = normalizeLearningMirrorParams(params)
    const entry: LearningMirrorEntry = {
      seq: ++this.seq,
      group: groupId,
      sql,
      params: normParams,
      d1_meta: d1Meta,
    }
    const approxBytes = utf8ByteLength(JSON.stringify(entry))
    this.buffer.push(entry)
    this.bufferBytes += approxBytes
    this.metrics.recordedWrites += 1
    for (const table of extractLearningTableHints(sql)) {
      this.bufferTables.add(table)
    }
  }

  private maybeTriggerFlush(): void {
    if (this.buffer.length === 0) return

    if (this.invocationFinished) {
      // SPEC §3.3: writes occurring inside waitUntil after main invocation ended
      // schedule a ctx.waitUntil(flush) with budget marker protection.
      if (!this.backgroundFlushScheduled) {
        this.backgroundFlushScheduled = true
        this.metrics.waitUntilFlushesScheduled += 1
        const task = Promise.resolve().then(async () => {
          this.backgroundFlushScheduled = false
          await this.flush({ useBudgetMarker: true })
        })
        this.scheduleBackgroundWork(task)
      }
      return
    }

    if (this.buffer.length >= this.maxBufferEntries || this.bufferBytes >= this.maxBufferBytes) {
      this.scheduleBackgroundWork(this.flush({ useBudgetMarker: false }))
    }
  }

  recordSingle(sql: string, params: readonly unknown[], d1Meta: LearningMirrorD1Meta): void {
    const kind = classifyLearningSql(sql)
    if (kind === 'read') return
    if (kind === 'ddl') {
      const tables = extractLearningTableHints(sql)
      if (this.sink.onDdlSeen) {
        const p = this.flushChain.then(() => this.sink.onDdlSeen!(tables))
        this.flushChain = p.catch(() => undefined)
        this.scheduleBackgroundWork(this.flushChain)
      }
      return
    }
    const groupId = ++this.group
    this.enqueueEntry(sql, params, d1Meta, groupId)
    this.maybeTriggerFlush()
  }

  recordBatch(items: ReadonlyArray<{ sql: string; params: readonly unknown[]; d1Meta: LearningMirrorD1Meta }>): void {
    const groupId = ++this.group
    let addedWrite = false
    const ddlTables: string[] = []

    for (const item of items) {
      const kind = classifyLearningSql(item.sql)
      if (kind === 'read') continue
      if (kind === 'ddl') {
        for (const t of extractLearningTableHints(item.sql)) {
          if (!ddlTables.includes(t)) ddlTables.push(t)
        }
        continue
      }
      this.enqueueEntry(item.sql, item.params, item.d1Meta, groupId)
      addedWrite = true
    }

    if (ddlTables.length > 0 && this.sink.onDdlSeen) {
      const p = this.flushChain.then(() => this.sink.onDdlSeen!(ddlTables))
      this.flushChain = p.catch(() => undefined)
      this.scheduleBackgroundWork(this.flushChain)
    }

    if (addedWrite) {
      this.metrics.recordedBatches += 1
      this.maybeTriggerFlush()
    }
  }

  recordUnmirroredContext(methodName: string): void {
    if (!this.sink.onUnmirroredContext) return
    const p = this.flushChain.then(() =>
      this.sink.onUnmirroredContext!(methodName, [...this.contextTables]),
    )
    this.flushChain = p.catch(() => undefined)
    this.scheduleBackgroundWork(this.flushChain)
  }

  async flush(options: { useBudgetMarker?: boolean } = {}): Promise<void> {
    const useBudgetMarker = options.useBudgetMarker ?? false
    const run = async (): Promise<void> => {
      while (this.buffer.length > 0) {
        const entries = this.buffer
        const tables = [...this.bufferTables]
        this.buffer = []
        this.bufferBytes = 0
        this.bufferTables = new Set<string>()

        const payload: LearningMirrorFlushPayload = {
          flush_id: generateFlushId(this.source),
          source: this.source,
          entries,
        }
        this.metrics.flushedBatches += 1
        try {
          await this.sink.sendFlush(payload, { tables, useBudgetMarker })
        } catch {
          this.logger.error(
            `[pg_mirror] sink_send_unexpected_error flush_id=${payload.flush_id} source=${this.source} entry_count=${entries.length}`,
          )
        }
      }
    }

    this.flushChain = this.flushChain.then(run, run)
    await this.flushChain
  }

  async finishInvocation(): Promise<void> {
    this.invocationFinished = true
    await this.flush({ useBudgetMarker: false })
  }
}

// ── D1Database / D1DatabaseSession / D1PreparedStatement Proxy (SPEC §3.3, §10-2) ──

const INNER_STATEMENT = Symbol('learningMirrorInnerStatement')

interface WrappedStatementState {
  statement: D1PreparedStatement
  sql: string
  params: unknown[]
}

type MirrorWrappedStatement = D1PreparedStatement & {
  [INNER_STATEMENT]: WrappedStatementState
}

function extractD1Meta(result: unknown): LearningMirrorD1Meta {
  if (!result || typeof result !== 'object') {
    return { changes: null, last_row_id: null }
  }
  const meta = (result as { meta?: Record<string, unknown> }).meta
  if (!meta || typeof meta !== 'object') {
    return { changes: null, last_row_id: null }
  }
  const rawChanges = meta.changes
  const rawLastRowId = meta.last_row_id
  return {
    changes: typeof rawChanges === 'number' && Number.isFinite(rawChanges) ? rawChanges : null,
    last_row_id: typeof rawLastRowId === 'number' && Number.isFinite(rawLastRowId) ? rawLastRowId : null,
  }
}

function wrapPreparedStatement(
  statement: D1PreparedStatement,
  sql: string,
  params: unknown[],
  recorder: LearningMirrorRecorder,
): MirrorWrappedStatement {
  const state: WrappedStatementState = { statement, sql, params }
  const sqlKind = classifyLearningSql(sql)

  return new Proxy(statement as MirrorWrappedStatement, {
    get(target, prop, receiver) {
      if (prop === INNER_STATEMENT) return state
      if (prop === 'bind') {
        return (...values: unknown[]) => {
          const bound = target.bind(...values)
          return wrapPreparedStatement(bound, sql, [...values], recorder)
        }
      }
      if (prop === 'run') {
        return async <T = Record<string, unknown>>() => {
          const result = await target.run<T>()
          if (sqlKind !== 'read') {
            try {
              recorder.recordSingle(sql, params, extractD1Meta(result))
            } catch {
              // Mirror failure must never affect D1 return value.
            }
          }
          return result
        }
      }
      if (prop === 'all') {
        return async <T = Record<string, unknown>>() => {
          const result = await target.all<T>()
          if (sqlKind !== 'read') {
            try {
              recorder.recordSingle(sql, params, extractD1Meta(result))
            } catch {
              // Mirror failure must never affect D1 return value.
            }
          }
          return result
        }
      }
      if (prop === 'first') {
        return async <T = unknown>(colName?: string) => {
          const result =
            colName !== undefined
              ? await (target.first as (col: string) => Promise<T | null>)(colName)
              : await (target.first as () => Promise<T | null>)()
          if (sqlKind !== 'read') {
            try {
              recorder.recordSingle(sql, params, { changes: null, last_row_id: null })
            } catch {
              // Mirror failure must never affect D1 return value.
            }
          }
          return result
        }
      }
      if (prop === 'raw') {
        return async <T = unknown[]>(options?: { columnNames?: boolean }) => {
          const result =
            options !== undefined
              ? await (target.raw as (opts: { columnNames?: boolean }) => Promise<T[]>)(options)
              : await (target.raw as () => Promise<T[]>)()
          if (sqlKind !== 'read') {
            try {
              recorder.recordSingle(sql, params, { changes: null, last_row_id: null })
            } catch {
              // Mirror failure must never affect D1 return value.
            }
          }
          return result
        }
      }

      const value = Reflect.get(target, prop, target)
      if (typeof value === 'function') {
        return (...args: unknown[]) => {
          if (typeof prop === 'string') {
            try {
              recorder.recordUnmirroredContext(`stmt.${prop}`)
            } catch {
              // Never interfere with D1 behavior.
            }
          }
          return value.apply(target, args)
        }
      }
      return value === target ? receiver : value
    },
  })
}

function wrapBatchCall(
  target: Pick<D1Database, 'batch'>,
  statements: D1PreparedStatement[],
  recorder: LearningMirrorRecorder,
): Promise<D1Result<any>[]> {
  const states: Array<WrappedStatementState | null> = []
  const unwrapped: D1PreparedStatement[] = []
  let sawUnwrapped = false

  for (const stmt of statements) {
    const inner = (stmt as MirrorWrappedStatement | null | undefined)?.[INNER_STATEMENT]
    if (inner) {
      states.push(inner)
      unwrapped.push(inner.statement)
    } else {
      sawUnwrapped = true
      states.push(null)
      unwrapped.push(stmt)
    }
  }

  return target.batch(unwrapped).then((results) => {
    try {
      if (sawUnwrapped) {
        recorder.recordUnmirroredContext('batch_unwrapped_statement')
      }
      const batchItems: Array<{ sql: string; params: readonly unknown[]; d1Meta: LearningMirrorD1Meta }> = []
      for (let i = 0; i < states.length; i += 1) {
        const st = states[i]
        if (!st) continue
        batchItems.push({
          sql: st.sql,
          params: st.params,
          d1Meta: extractD1Meta(results[i]),
        })
      }
      if (batchItems.length > 0) {
        recorder.recordBatch(batchItems)
      }
    } catch {
      // Mirror failure must never alter D1 batch result.
    }
    return results
  })
}

const SAFE_NON_METHOD_PROPS = new Set<PropertyKey>([
  'then',
  'catch',
  'finally',
  'constructor',
  'toString',
  'valueOf',
  'toJSON',
  Symbol.toStringTag,
  Symbol.toPrimitive,
  Symbol.iterator,
  Symbol.asyncIterator,
])

function wrapD1Session<TSession extends object>(
  session: TSession,
  recorder: LearningMirrorRecorder,
): TSession {
  return new Proxy(session, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          const stmt = (target as unknown as D1Database).prepare(sql)
          return wrapPreparedStatement(stmt, sql, [], recorder)
        }
      }
      if (prop === 'batch') {
        return <T = unknown>(statements: D1PreparedStatement[]) =>
          wrapBatchCall(target as unknown as D1Database, statements, recorder) as Promise<D1Result<T>[]>
      }
      if (prop === 'getBookmark') {
        const fn = Reflect.get(target, prop, target)
        return typeof fn === 'function' ? fn.bind(target) : fn
      }

      const value = Reflect.get(target, prop, target)
      if (SAFE_NON_METHOD_PROPS.has(prop) || typeof prop === 'symbol') {
        return typeof value === 'function' ? value.bind(target) : value
      }
      if (typeof value === 'function') {
        return (...args: unknown[]) => {
          // SECURITY_REVIEW §10-2: pass through unrecognized session method AND mark unmirrored_context.
          try {
            recorder.recordUnmirroredContext(`session.${String(prop)}`)
          } catch {
            // Never affect D1 behavior.
          }
          return value.apply(target, args)
        }
      }
      return value
    },
  })
}

export interface CreateLearningMirrorD1Context {
  source?: string
  contextTables?: readonly string[]
  executionCtx?: Pick<ExecutionContext, 'waitUntil'> | null
  maxBufferEntries?: number
  maxBufferBytes?: number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
}

/**
 * Create a bit-for-bit transparent `D1Database` proxy that records learning
 * writes after D1 succeeds (SPEC §3.3, SECURITY_REVIEW §10-2).
 *
 * Accepts either an existing `LearningMirrorRecorder` or `(sink, ctx)`.
 */
export function createLearningMirrorD1(
  db: D1Database,
  sinkOrRecorder: LearningMirrorSink | LearningMirrorRecorder,
  ctx?: CreateLearningMirrorD1Context,
): D1Database {
  const recorder =
    sinkOrRecorder instanceof LearningMirrorRecorder
      ? sinkOrRecorder
      : new LearningMirrorRecorder({
          source: ctx?.source ?? 'worker',
          sink: sinkOrRecorder,
          contextTables: ctx?.contextTables,
          executionCtx: ctx?.executionCtx,
          maxBufferEntries: ctx?.maxBufferEntries,
          maxBufferBytes: ctx?.maxBufferBytes,
          logger: ctx?.logger,
          metrics: ctx?.metrics,
        })

  return new Proxy(db, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          const stmt = target.prepare(sql)
          return wrapPreparedStatement(stmt, sql, [], recorder)
        }
      }
      if (prop === 'batch') {
        return <T = unknown>(statements: D1PreparedStatement[]) =>
          wrapBatchCall(target, statements, recorder) as Promise<D1Result<T>[]>
      }
      if (prop === 'withSession') {
        const withSessionFn = Reflect.get(target, prop, target)
        if (typeof withSessionFn !== 'function') return withSessionFn
        return (...args: unknown[]) => {
          const session = withSessionFn.apply(target, args)
          if (session && typeof session === 'object') {
            return wrapD1Session(session, recorder)
          }
          return session
        }
      }

      const value = Reflect.get(target, prop, target)
      if (SAFE_NON_METHOD_PROPS.has(prop) || typeof prop === 'symbol') {
        return typeof value === 'function' ? value.bind(target) : value
      }
      if (typeof value === 'function') {
        return (...args: unknown[]) => {
          // SECURITY_REVIEW §10-2: pass through exec/dump/unknown method AND mark unmirrored_context.
          try {
            recorder.recordUnmirroredContext(String(prop))
          } catch {
            // Never alter D1 behavior.
          }
          return value.apply(target, args)
        }
      }
      return value
    },
  })
}

// ── Worker W1 entrypoint wrapper (SPEC §3.3, §3.7) ───────────────────────────

export interface WorkerLearningMirrorRunOptions {
  fetchImpl?: typeof fetch
  breaker?: MirrorCircuitBreaker
  httpTimeoutMs?: number
  retryDelayMs?: number
  invocationBudgetMs?: number
  now?: () => number
  sleep?: (ms: number) => Promise<void>
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
  onAlert?: (event: string, summary: string) => void | Promise<void>
}

/**
 * Wrap a Worker entrypoint (`fetch` / `scheduled` / `queue`) before `withOpsRuntimeScope`.
 * - Reads KV `db:routing:v1:learning` once at invocation start.
 * - When mode !== `dual_write_read_d1` (or `LEARNING_DB` absent): returns `fn(env)` directly
 *   with zero proxy allocation and zero side effects.
 * - When enabled: shallow-copies `env` with proxied `LEARNING_DB`, executes `fn(mirroredEnv)`,
 *   and awaits `recorder.finishInvocation()` in `finally` without ever throwing mirror errors.
 */
export async function withWorkerLearningMirror<TEnv extends LearningMirrorEnv, TResult>(
  env: TEnv,
  ctx: Pick<ExecutionContext, 'waitUntil'> | null | undefined,
  fn: (effectiveEnv: TEnv) => Promise<TResult> | TResult,
  options: WorkerLearningMirrorRunOptions = {},
): Promise<TResult> {
  const routing = await resolveLearningMirrorRouting(env, { logger: options.logger })
  if (!routing.enabled || !env?.LEARNING_DB) {
    return await fn(env)
  }

  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const sink = createWorkerHttpMirrorSink({
    env,
    source: 'worker',
    contextTables: WORKER_LEARNING_WRITE_TABLES,
    fetchImpl: options.fetchImpl,
    breaker: options.breaker,
    httpTimeoutMs: options.httpTimeoutMs,
    retryDelayMs: options.retryDelayMs,
    invocationBudgetMs: options.invocationBudgetMs,
    now: options.now,
    sleep: options.sleep,
    logger: options.logger,
    metrics,
    onAlert: options.onAlert,
  })

  const recorder = new LearningMirrorRecorder({
    source: 'worker',
    sink,
    contextTables: WORKER_LEARNING_WRITE_TABLES,
    executionCtx: ctx ?? null,
    logger: options.logger,
    metrics,
  })

  const mirroredEnv: TEnv = {
    ...env,
    LEARNING_DB: createLearningMirrorD1(env.LEARNING_DB, recorder),
  }

  try {
    return await fn(mirroredEnv)
  } finally {
    try {
      await recorder.finishInvocation()
    } catch {
      ;(options.logger ?? console).error('[pg_mirror] worker_finally_flush_error source=worker')
    }
  }
}

// ── W3 Atomic detection mode (SPEC §3.3, SECURITY_REVIEW §10-3: ZERO spool) ──

export interface AtomicLearningDetectionOptions {
  source?: string
  kv?: KVNamespace | null
  now?: () => number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
  onAlert?: (safeLine: string) => void | Promise<void>
}

export interface AtomicLearningDetectionHandle {
  db: D1Database
  metrics: LearningMirrorMetrics
  flushPendingMarkers: () => Promise<void>
}

/**
 * Detection-only proxy for `atomicPopulationJobMain.ts` (SPEC §3.3, SECURITY_REVIEW §10-3):
 * - NEVER spools to disk (zero filesystem I/O, ignores `PG_MIRROR_SPOOL`).
 * - Reads pass through untouched.
 * - Any unexpected learning write (DML, DDL, or unknown method) executes on D1 unchanged
 *   and immediately writes an ops outbox `table_dirty` (`error_class='unmirrored_context'`,
 *   NO payload, NO payload_mac) via `opsDb` (with KV lost fallback if ops fails) + safe alert.
 */
export function createAtomicLearningDetectionD1(
  learningDb: D1Database,
  opsDb: D1Database | null | undefined,
  options: AtomicLearningDetectionOptions = {},
): AtomicLearningDetectionHandle {
  const source = options.source ?? 'node:atomic'
  const logger = options.logger ?? console
  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const now = options.now ?? Date.now
  const outboxOpts: OpsOutboxWriterOptions = {
    opsDb: opsDb ?? null,
    kv: options.kv ?? null,
    hmacKey: null, // Atomic node never holds HMAC key and never writes payloads.
    now,
    logger,
    metrics,
  }

  const recordUnexpectedWrite = async (
    reason: string,
    tables: readonly string[],
    entryCount: number,
  ): Promise<void> => {
    metrics.unmirroredContextCount += 1
    const cleanTables = sanitizePgMirrorTableNames(tables)
    const effectiveTables = cleanTables.length > 0 ? cleanTables : ['__atomic_unexpected_learning__']
    const flushId = generateFlushId(`atomic:${reason}`)
    await writeOpsOutboxRecord(
      {
        flushId,
        source,
        kind: 'table_dirty',
        tables: effectiveTables,
        entryCount,
        errorClass: 'unmirrored_context',
        payload: null,
      },
      outboxOpts,
    )
    const alertLine =
      `[pg_mirror] atomic_unexpected_learning_write flush_id=${flushId} source=${source} ` +
      `reason=${reason} entry_count=${entryCount} tables=${JSON.stringify(effectiveTables)}`
    logger.error(alertLine)
    try {
      await options.onAlert?.(alertLine)
    } catch {
      // Alert failure must never disrupt atomic replay.
    }
  }

  const sink: LearningMirrorSink = {
    async sendFlush(payload, context): Promise<LearningMirrorSinkResult> {
      await recordUnexpectedWrite('write', context.tables, payload.entries.length)
      return { ok: true, status: 'outbox', errorClass: 'unmirrored_context', alreadyPersisted: true }
    },
    async onDdlSeen(tables): Promise<void> {
      metrics.ddlSeenCount += 1
      await recordUnexpectedWrite('ddl', tables, 1)
    },
    async onUnmirroredContext(methodName, tables): Promise<void> {
      const cleanMethod = String(methodName || 'unknown').replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 40)
      await recordUnexpectedWrite(`method_${cleanMethod}`, tables, 0)
    },
  }

  const recorder = new LearningMirrorRecorder({
    source,
    sink,
    contextTables: ['__atomic_unexpected_learning__'],
    // Flush immediately on the very first unexpected write so detection never buffers silently.
    maxBufferEntries: 1,
    maxBufferBytes: 1,
    logger,
    metrics,
  })

  return {
    db: createLearningMirrorD1(learningDb, recorder),
    metrics,
    flushPendingMarkers: async () => {
      await recorder.finishInvocation()
    },
  }
}
