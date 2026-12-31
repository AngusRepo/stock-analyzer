/**
 * Cloud SQL Stage 1 (S1-2, board#786 / #581):
 * Learning D1 write recorder, D1Database proxy, Worker HTTP apply sink,
 * ops D1 outbox writer, KV lost fallback marker, waitUntil budget protection,
 * circuit breaker, and fail-closed Atomic read-only detection guard.
 *
 * Contracts aligned with:
 * - SPEC §3.1–§3.7, §3.9b, §3.10, §5, §8 S1-2
 * - SECURITY_REVIEW §10-2, §10-3, §10-7, S-A, S-F
 * - S1-3 (`ml-controller/pg_mirror/mac.py`, `apply.py`, `routers/pg_mirror_ops.py`)
 * - S1-4 (`worker/src/lib/pgMirrorSign.ts` — single owner of HMAC signing,
 *   outbox `payload_mac`, KV lost-marker key/value helpers, and table sanitizer)
 */

import type { Bindings } from '../types'
import d1CommitOutcomeRulesJson from '../../../scripts/cloudsql/d1_commit_outcome_rules.json'
import { d1MirrorOutboxDatabase } from './dataDomainRegistry'
import {
  NODE_ATOMIC_LEARNING_WRITE_TABLES,
  resolveLearningMirrorRouting,
  WORKER_LEARNING_WRITE_TABLES,
  type LearningMirrorEnv,
} from './learningMirrorRouting'
import {
  buildPgMirrorLostKvKey,
  buildPgMirrorRequestHeaders,
  computePgMirrorPayloadMac,
  PG_MIRROR_LOST_TTL_SECONDS,
  sanitizePgMirrorTableNames,
  serializePgMirrorLostValue,
} from './pgMirrorSign'

// ── Recorder & transport budget constants (SPEC §3.2–§3.6, §5 C1) ────────────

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

/** Canonical SPEC §3.6 & 12/23 appendix `error_class` values (SA ruling: never invent unlisted values in code). */
export type CanonicalOutboxErrorClass =
  | 'connect'
  | 'timeout'
  | `http_${number}`
  | `pg_${string}`
  | 'translate_unsupported'
  | 'ddl_seen'
  | 'budget'
  | 'breaker_open'
  | 'unmirrored_context'
  | 'inflight'
  | 'mac_mismatch'
  | 'kv_lost'
  | 'd1_commit_unknown'

const VALID_IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
const textEncoder = new TextEncoder()

export function utf8ByteLength(value: string): number {
  return textEncoder.encode(value).byteLength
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

// ── SQL classification & first-verb target table extraction (CR r1 F2) ───────

export type LearningSqlKind = 'read' | 'write' | 'ddl'

const DML_VERBS = new Set(['insert', 'update', 'delete', 'replace'])
const DDL_VERBS = new Set(['create', 'alter', 'drop'])

function skipSqlWhitespaceAndComments(sql: string, start: number): number {
  let i = start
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
      if (end < 0) return n
      i = end + 2
      continue
    }
    break
  }
  return i
}

interface MainSqlVerbLocation {
  kind: LearningSqlKind
  verb: string
  /** Slice of `sql` strictly after the main statement verb. */
  afterVerb: string
}

/**
 * Locate the single effective main statement verb (skipping leading comments and
 * top-level `WITH ...` CTE definitions) without ever scanning into `ON CONFLICT
 * DO UPDATE SET`, `SELECT ... FROM`, or string literals / trigger bodies.
 */
function locateMainSqlVerb(sql: string): MainSqlVerbLocation {
  if (typeof sql !== 'string') return { kind: 'read', verb: '', afterVerb: '' }
  const start = skipSqlWhitespaceAndComments(sql, 0)
  if (start >= sql.length) return { kind: 'read', verb: '', afterVerb: '' }

  const firstMatch = /^[A-Za-z_][A-Za-z0-9_]*/.exec(sql.slice(start))
  if (!firstMatch) return { kind: 'read', verb: '', afterVerb: '' }

  const first = firstMatch[0].toLowerCase()
  const afterFirst = sql.slice(start + first.length)
  if (DML_VERBS.has(first)) return { kind: 'write', verb: first, afterVerb: afterFirst }
  if (DDL_VERBS.has(first)) return { kind: 'ddl', verb: first, afterVerb: afterFirst }
  if (first !== 'with') return { kind: 'read', verb: first, afterVerb: afterFirst }

  // Scan past top-level CTE definitions to find the single main verb at depth 0.
  let depth = 0
  let inSingle = false
  let inDouble = false
  let inBacktick = false
  let inBracket = false
  let i = start + first.length
  const n = sql.length

  while (i < n) {
    const ch = sql[i]
    if (inSingle) {
      if (ch === "'") {
        if (sql[i + 1] === "'") { i += 2; continue }
        inSingle = false
      }
      i += 1
      continue
    }
    if (inDouble) {
      if (ch === '"') {
        if (sql[i + 1] === '"') { i += 2; continue }
        inDouble = false
      }
      i += 1
      continue
    }
    if (inBacktick) {
      if (ch === '`') {
        if (sql[i + 1] === '`') { i += 2; continue }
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
    if (ch === '-' && sql[i + 1] === '-') {
      const nl = sql.indexOf('\n', i + 2)
      i = nl < 0 ? n : nl + 1
      continue
    }
    if (ch === '/' && sql[i + 1] === '*') {
      const end = sql.indexOf('*/', i + 2)
      i = end < 0 ? n : end + 2
      continue
    }
    if (ch === '(') { depth += 1; i += 1; continue }
    if (ch === ')') { depth = Math.max(0, depth - 1); i += 1; continue }
    if (depth === 0 && /[A-Za-z_]/.test(ch)) {
      const m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(sql.slice(i))
      if (m) {
        const word = m[0].toLowerCase()
        if (DML_VERBS.has(word)) {
          return { kind: 'write', verb: word, afterVerb: sql.slice(i + word.length) }
        }
        if (word === 'select') {
          return { kind: 'read', verb: word, afterVerb: sql.slice(i + word.length) }
        }
        i += word.length
        continue
      }
    }
    i += 1
  }
  return { kind: 'read', verb: 'with', afterVerb: '' }
}

/**
 * Determine whether a SQL statement is a DML write, DDL, or read using its
 * first effective SQL token (supporting `WITH ... INSERT/UPDATE/DELETE/REPLACE`).
 */
export function classifyLearningSql(sql: string): LearningSqlKind {
  return locateMainSqlVerb(sql).kind
}

interface SqlToken {
  text: string
  quoted: boolean
  end: number
}

function readNextSqlToken(sql: string, start: number): SqlToken | null {
  const i = skipSqlWhitespaceAndComments(sql, start)
  if (i >= sql.length) return null
  const ch = sql[i]
  if (ch === '"' || ch === '`') {
    let j = i + 1
    let out = ''
    while (j < sql.length) {
      if (sql[j] === ch) {
        if (sql[j + 1] === ch) {
          out += ch
          j += 2
          continue
        }
        return { text: out, quoted: true, end: j + 1 }
      }
      out += sql[j]
      j += 1
    }
    return null
  }
  if (ch === '[') {
    const close = sql.indexOf(']', i + 1)
    if (close < 0) return null
    return { text: sql.slice(i + 1, close), quoted: true, end: close + 1 }
  }
  if (/[A-Za-z_]/.test(ch)) {
    const m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(sql.slice(i))
    if (!m) return null
    return { text: m[0], quoted: false, end: i + m[0].length }
  }
  return { text: ch, quoted: false, end: i + 1 }
}

/** Read `<ident>` or `<schema>.<ident>`, returning the unqualified table identifier. */
function readTableIdentifier(sql: string, start: number): { name: string; end: number } | null {
  const first = readNextSqlToken(sql, start)
  if (!first || !VALID_IDENTIFIER_RE.test(first.text)) return null
  const dotPos = skipSqlWhitespaceAndComments(sql, first.end)
  if (sql[dotPos] === '.') {
    const second = readNextSqlToken(sql, dotPos + 1)
    if (!second || !VALID_IDENTIFIER_RE.test(second.text)) return null
    return { name: second.text, end: second.end }
  }
  return { name: first.text, end: first.end }
}

/**
 * Extract the target table name strictly from the position immediately following
 * the first effective statement verb (CR r1 F2):
 * - Never scans past the target identifier, so `ON CONFLICT ... DO UPDATE SET`,
 *   `INSERT ... SELECT ... FROM other`, string literals, and trigger bodies can
 *   never produce false table names such as `"SET"`.
 * - When `allowedTables` is supplied, intersects with the allowlist so only
 *   known learning tables in that context are returned.
 */
export function extractLearningTableHints(
  sql: string,
  allowedTables?: ReadonlySet<string> | readonly string[],
): string[] {
  const loc = locateMainSqlVerb(sql)
  if (loc.kind === 'read' || !loc.afterVerb) return []

  const rest = loc.afterVerb
  let pos = 0
  let extracted: string | null = null

  if (loc.verb === 'insert') {
    const tok = readNextSqlToken(rest, pos)
    if (!tok) return []
    const lower = tok.text.toLowerCase()
    if (!tok.quoted && lower === 'or') {
      const action = readNextSqlToken(rest, tok.end)
      if (!action) return []
      const intoTok = readNextSqlToken(rest, action.end)
      if (!intoTok || intoTok.quoted || intoTok.text.toLowerCase() !== 'into') return []
      pos = intoTok.end
    } else if (!tok.quoted && lower === 'into') {
      pos = tok.end
    } else {
      return []
    }
    extracted = readTableIdentifier(rest, pos)?.name ?? null
  } else if (loc.verb === 'replace') {
    const intoTok = readNextSqlToken(rest, pos)
    if (!intoTok || intoTok.quoted || intoTok.text.toLowerCase() !== 'into') return []
    extracted = readTableIdentifier(rest, intoTok.end)?.name ?? null
  } else if (loc.verb === 'update') {
    const tok = readNextSqlToken(rest, pos)
    if (!tok) return []
    if (!tok.quoted && tok.text.toLowerCase() === 'or') {
      const action = readNextSqlToken(rest, tok.end)
      if (!action) return []
      extracted = readTableIdentifier(rest, action.end)?.name ?? null
    } else {
      extracted = readTableIdentifier(rest, pos)?.name ?? null
    }
  } else if (loc.verb === 'delete') {
    const fromTok = readNextSqlToken(rest, pos)
    if (!fromTok || fromTok.quoted || fromTok.text.toLowerCase() !== 'from') return []
    extracted = readTableIdentifier(rest, fromTok.end)?.name ?? null
  } else if (loc.verb === 'alter') {
    const tableTok = readNextSqlToken(rest, pos)
    if (!tableTok || tableTok.quoted || tableTok.text.toLowerCase() !== 'table') return []
    extracted = readTableIdentifier(rest, tableTok.end)?.name ?? null
  } else if (loc.verb === 'create') {
    let tok = readNextSqlToken(rest, pos)
    if (tok && !tok.quoted && (tok.text.toLowerCase() === 'temp' || tok.text.toLowerCase() === 'temporary' || tok.text.toLowerCase() === 'unique')) {
      pos = tok.end
      tok = readNextSqlToken(rest, pos)
    }
    if (!tok || tok.quoted) return []
    const objType = tok.text.toLowerCase()
    pos = tok.end
    // Optional IF NOT EXISTS
    const maybeIf = readNextSqlToken(rest, pos)
    if (maybeIf && !maybeIf.quoted && maybeIf.text.toLowerCase() === 'if') {
      const maybeNot = readNextSqlToken(rest, maybeIf.end)
      const maybeExists = maybeNot ? readNextSqlToken(rest, maybeNot.end) : null
      if (maybeNot && maybeExists && maybeNot.text.toLowerCase() === 'not' && maybeExists.text.toLowerCase() === 'exists') {
        pos = maybeExists.end
      }
    }
    if (objType === 'table') {
      extracted = readTableIdentifier(rest, pos)?.name ?? null
    } else if (objType === 'index') {
      const idxName = readTableIdentifier(rest, pos)
      if (idxName) {
        const onTok = readNextSqlToken(rest, idxName.end)
        if (onTok && !onTok.quoted && onTok.text.toLowerCase() === 'on') {
          extracted = readTableIdentifier(rest, onTok.end)?.name ?? null
        }
      }
    }
  } else if (loc.verb === 'drop') {
    const objTok = readNextSqlToken(rest, pos)
    if (!objTok || objTok.quoted) return []
    const objType = objTok.text.toLowerCase()
    if (objType !== 'table' && objType !== 'index') return []
    pos = objTok.end
    const maybeIf = readNextSqlToken(rest, pos)
    if (maybeIf && !maybeIf.quoted && maybeIf.text.toLowerCase() === 'if') {
      const maybeExists = readNextSqlToken(rest, maybeIf.end)
      if (maybeExists && !maybeExists.quoted && maybeExists.text.toLowerCase() === 'exists') {
        pos = maybeExists.end
      }
    }
    extracted = readTableIdentifier(rest, pos)?.name ?? null
  }

  if (!extracted || !VALID_IDENTIFIER_RE.test(extracted)) return []

  if (allowedTables) {
    const allowSet =
      allowedTables instanceof Set ? allowedTables : new Set<string>(allowedTables)
    return allowSet.has(extracted) ? [extracted] : []
  }
  return [extracted]
}

function resolveEffectiveMarkerTables(
  candidateTables: readonly string[],
  fallbackContextTables: readonly string[],
  allowEmpty = false,
): string[] {
  const allowSet =
    fallbackContextTables.length > 0 ? new Set(sanitizePgMirrorTableNames(fallbackContextTables)) : null
  const cleanCandidates = sanitizePgMirrorTableNames(candidateTables)
  if (allowSet && allowSet.size > 0) {
    const matched = cleanCandidates.filter((t) => allowSet.has(t))
    if (matched.length > 0) return matched
    return [...allowSet].sort()
  }
  if (cleanCandidates.length > 0) return cleanCandidates
  return allowEmpty ? [] : ['__unknown_learning__']
}

// ── D1 write error outcome classifier (SPEC 12/23 補 & 補二, shared JSON) ────

export type D1WriteErrorOutcome = 'deterministic_rejected' | 'commit_unknown'

export interface D1CommitOutcomeRules {
  schema_version: number
  marker_policy: {
    max_attempts: number
    max_total_timeout_seconds: number
    error_class: string
    kind: string
  }
  unknown_substrings: readonly string[]
  unknown_d1_error_codes: readonly number[]
  capacity_substrings: readonly string[]
  preflight_prefixes: readonly string[]
  definite_http_statuses: readonly number[]
  http_400_requires_concrete_sql_or_capacity: boolean
  unknown_http_statuses: readonly number[]
  definite_sql_substrings: readonly string[]
  forbidden_definite_substrings: readonly string[]
}

/** Single-owner shared rules loaded from `scripts/cloudsql/d1_commit_outcome_rules.json` (Card #925 / F4). */
export const D1_COMMIT_OUTCOME_RULES: D1CommitOutcomeRules = {
  schema_version: d1CommitOutcomeRulesJson.schema_version,
  marker_policy: { ...d1CommitOutcomeRulesJson.marker_policy },
  unknown_substrings: d1CommitOutcomeRulesJson.unknown_substrings.map((s) => s.toLowerCase()),
  unknown_d1_error_codes: [...d1CommitOutcomeRulesJson.unknown_d1_error_codes],
  capacity_substrings: d1CommitOutcomeRulesJson.capacity_substrings.map((s) => s.toLowerCase()),
  preflight_prefixes: d1CommitOutcomeRulesJson.preflight_prefixes.map((s) => s.toLowerCase()),
  definite_http_statuses: [...d1CommitOutcomeRulesJson.definite_http_statuses],
  http_400_requires_concrete_sql_or_capacity: d1CommitOutcomeRulesJson.http_400_requires_concrete_sql_or_capacity,
  unknown_http_statuses: [...d1CommitOutcomeRulesJson.unknown_http_statuses],
  definite_sql_substrings: d1CommitOutcomeRulesJson.definite_sql_substrings.map((s) => s.toLowerCase()),
  forbidden_definite_substrings: d1CommitOutcomeRulesJson.forbidden_definite_substrings.map((s) => s.toLowerCase()),
}

/** SPEC 12/23 補二 #4 & 補三 #5: single 15s total cap split as 10s max ops D1 + 5s reserved KV fallback. */
export const D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS =
  Math.max(1, Number(D1_COMMIT_OUTCOME_RULES.marker_policy.max_total_timeout_seconds || 15)) * 1000
export const MARKER_OPS_D1_TIMEOUT_SHARE = 10 / 15

export function computeMarkerOpsTimeoutMs(totalTimeoutMs: number): number {
  const bounded = Math.max(1, Math.floor(totalTimeoutMs))
  if (bounded <= 1) return 1
  return Math.max(1, Math.min(bounded - 1, Math.floor(bounded * MARKER_OPS_D1_TIMEOUT_SHARE)))
}

/**
 * Shared per-invocation outbox/marker budget state (SPEC 12/23 補三 #5–#7 / CR r5 F2):
 * - S1: ops D1 gets at most 10s (2/3 of totalTimeoutMs), reserving 5s (1/3) for KV fallback.
 * - S2: budget is per-invocation; once ops D1 or KV times out, subsequent marker/outbox writes
 *   in the same invocation do not block again — they coalesce tables & counts into one summary.
 * - S3: shared across BOTH `d1_commit_unknown` markers AND controller-failure outbox writes.
 */
export interface InvocationOutboxBudget {
  totalTimeoutMs: number
  opsTimeoutMs: number
  /** Cumulative ops D1 time (capped at opsTimeoutMs). */
  opsElapsedMs: number
  /** Cumulative failed/timed-out KV fallback time (capped at the totalTimeoutMs - opsTimeoutMs reserve). */
  kvElapsedMs: number
  /** When true (background waitUntil / long-running node jobs), only failed/timed-out ops D1 calls deduct opsElapsedMs (SPEC 12/24 補六). */
  opsFailuresOnly: boolean
  opsTimedOut: boolean
  budgetExhausted: boolean
  coalescedTables: Set<string>
  coalescedCount: number
  coalescedEntryCount: number
  coalescedErrorClass: CanonicalOutboxErrorClass | null
}

/** KV reserve left in this invocation; ops D1 time never eats into it (SPEC 12/23 補三 #5). */
function remainingKvReserveMs(budget: InvocationOutboxBudget): number {
  return Math.max(0, budget.totalTimeoutMs - budget.opsTimeoutMs - budget.kvElapsedMs)
}

export function createInvocationOutboxBudget(
  totalTimeoutMs = D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS,
  options: { opsFailuresOnly?: boolean } = {},
): InvocationOutboxBudget {
  const total = Math.max(1, Math.floor(totalTimeoutMs))
  return {
    totalTimeoutMs: total,
    opsTimeoutMs: computeMarkerOpsTimeoutMs(total),
    opsElapsedMs: 0,
    kvElapsedMs: 0,
    opsFailuresOnly: options.opsFailuresOnly === true,
    opsTimedOut: false,
    budgetExhausted: false,
    coalescedTables: new Set<string>(),
    coalescedCount: 0,
    coalescedEntryCount: 0,
    coalescedErrorClass: null,
  }
}

const DEFINITE_HTTP_STATUS_SET = new Set<number>(D1_COMMIT_OUTCOME_RULES.definite_http_statuses)
const UNKNOWN_D1_ERROR_CODE_RE = new RegExp(
  `['"]?code['"]?\\s*[:=]\\s*(?:${D1_COMMIT_OUTCOME_RULES.unknown_d1_error_codes.join('|')})\\b`,
  'i',
)
const D1_HTTP_STATUS_MSG_RE = /\bD1(?:\s+REST)?\s+HTTP\s+(\d{3})\s*:\s*([\s\S]*)$/i
const D1_UNSUCCESSFUL_MSG_RE = /\bD1\s+(?:REST|raw\s+query)\s+unsuccessful\s*:\s*([\s\S]*)$/i
const TRANSPORT_ERROR_CODES = new Set([
  'ETIMEDOUT',
  'ECONNRESET',
  'ECONNREFUSED',
  'ECONNCLOSED',
  'EPIPE',
  'EHOSTUNREACH',
  'ENOTFOUND',
  'ENETUNREACH',
])

/**
 * Classify a D1 write error message + optional HTTP status using the exact shared rule table
 * (`scripts/cloudsql/d1_commit_outcome_rules.json`) and fixed classification order
 * (SPEC 12/23 補二 #7, 1:1 parity with `ml-controller/pg_mirror/hook.py:classify_d1_error_message`).
 */
export function classifyD1ErrorMessage(options: {
  message: string
  httpStatus?: number | null
  priorAttemptUnknown?: boolean
}): D1WriteErrorOutcome {
  if (options.priorAttemptUnknown === true) return 'commit_unknown'

  const text = options.message ?? ''
  const lowered = text.toLowerCase()
  const strippedLower = lowered.trim()

  // 1. Unknown list ALWAYS checked BEFORE definite SQL / capacity / HTTP status (SPEC 補二 #7).
  for (const sub of D1_COMMIT_OUTCOME_RULES.unknown_substrings) {
    if (lowered.includes(sub)) return 'commit_unknown'
  }
  if (UNKNOWN_D1_ERROR_CODE_RE.test(text)) return 'commit_unknown'

  // 2. Explicit D1 storage capacity exhaustion (even wrapped in HTTP 500) -> definite no-commit.
  for (const sub of D1_COMMIT_OUTCOME_RULES.capacity_substrings) {
    if (lowered.includes(sub)) return 'deterministic_rejected'
  }

  // 3. Local pre-flight errors before any HTTP request left the process -> definite no-commit.
  for (const prefix of D1_COMMIT_OUTCOME_RULES.preflight_prefixes) {
    if (strippedLower.startsWith(prefix)) return 'deterministic_rejected'
  }

  const hasConcreteSqlError = (): boolean => {
    for (const sub of D1_COMMIT_OUTCOME_RULES.definite_sql_substrings) {
      if (lowered.includes(sub)) return true
    }
    return false
  }

  // 4. HTTP status rules.
  const httpStatus = options.httpStatus
  if (httpStatus !== null && httpStatus !== undefined) {
    if (DEFINITE_HTTP_STATUS_SET.has(httpStatus)) return 'deterministic_rejected'
    if (httpStatus === 400) {
      return hasConcreteSqlError() ? 'deterministic_rejected' : 'commit_unknown'
    }
    if (httpStatus !== 200) return 'commit_unknown'
  }

  // 5. Concrete SQL error (for status null/undefined or 200).
  if (hasConcreteSqlError()) return 'deterministic_rejected'

  // 6. SPEC 12/23 rule #3: when uncertain, treat as unknown outcome.
  return 'commit_unknown'
}

function collectErrorCauseChain(error: unknown): unknown[] {
  const chain: unknown[] = []
  const seen = new Set<unknown>()
  let cur: unknown = error
  for (let depth = 0; depth < 4 && cur !== null && cur !== undefined; depth += 1) {
    if (seen.has(cur)) break
    seen.add(cur)
    chain.push(cur)
    if (typeof cur === 'object') {
      cur = (cur as Record<string, unknown>).cause
    } else {
      break
    }
  }
  return chain
}

/**
 * Classify a D1 learning-write error per SPEC appendices `12/23 補` & `12/23 補二`:
 * 1. `d1PriorAttemptUnknown` (from `fetchWithRetry` / `RestD1Database.batch` chunking) wins unconditionally.
 * 2. Transport / timeout / `SyntaxError` / socket error codes -> `'commit_unknown'`.
 * 3. Shared `unknown_substrings` & `unknown_d1_error_codes` across explicit cause chain win BEFORE definite rules.
 * 4. Structured HTTP / D1 unsuccessful / plain messages evaluated via `classifyD1ErrorMessage`.
 * 5. Ambiguous / unrecognized errors default to `'commit_unknown'`.
 *
 * Diagnostic text is inspected strictly in memory and NEVER logged (S-F).
 */
export function classifyD1WriteErrorOutcome(error: unknown): D1WriteErrorOutcome {
  if (error === null || error === undefined) return 'commit_unknown'
  const chain = collectErrorCauseChain(error)

  // 1. CR r4 F1 / S2: any prior retried attempt or prior committed batch chunk with unknown outcome wins.
  for (const item of chain) {
    if (typeof item === 'object' && item !== null) {
      const rec = item as Record<string, unknown>
      if (rec.d1PriorAttemptUnknown === true || rec.d1_prior_attempt_unknown === true) {
        return 'commit_unknown'
      }
    }
  }

  // 2. Explicit transport / timeout / JSON parse exceptions are always unknown outcome.
  for (const item of chain) {
    if (item instanceof SyntaxError) return 'commit_unknown'
    if (typeof item === 'object' && item !== null) {
      const rec = item as Record<string, unknown>
      const name = typeof rec.name === 'string' ? rec.name : ''
      if (name === 'SyntaxError' || name === 'AbortError' || name === 'TimeoutError') {
        return 'commit_unknown'
      }
      const code = typeof rec.code === 'string' ? rec.code.toUpperCase() : ''
      if (code && (TRANSPORT_ERROR_CODES.has(code) || code.startsWith('UND_ERR_'))) {
        return 'commit_unknown'
      }
    }
  }

  // 3. SPEC 補二 #7: unknown substrings / D1 unknown codes across entire explicit cause chain win first.
  for (const item of chain) {
    const msg =
      typeof item === 'string'
        ? item
        : typeof item === 'object' && item !== null && typeof (item as Record<string, unknown>).message === 'string'
          ? String((item as Record<string, unknown>).message)
          : String(item)
    const lowered = msg.toLowerCase()
    for (const sub of D1_COMMIT_OUTCOME_RULES.unknown_substrings) {
      if (lowered.includes(sub)) return 'commit_unknown'
    }
    if (UNKNOWN_D1_ERROR_CODE_RE.test(msg)) return 'commit_unknown'
  }

  // 4. Evaluate structured HTTP / D1 unsuccessful / direct messages against shared rule table.
  for (const item of chain) {
    const rec = typeof item === 'object' && item !== null ? (item as Record<string, unknown>) : null
    const msg =
      typeof item === 'string'
        ? item
        : rec && typeof rec.message === 'string'
          ? rec.message
          : String(item)
    const explicitStatus =
      rec && typeof rec.status === 'number'
        ? rec.status
        : rec && typeof rec.statusCode === 'number'
          ? rec.statusCode
          : null

    const mHttp = D1_HTTP_STATUS_MSG_RE.exec(msg)
    if (mHttp) {
      return classifyD1ErrorMessage({
        message: mHttp[2],
        httpStatus: Number(mHttp[1]),
        priorAttemptUnknown: false,
      })
    }
    const mUnsuc = D1_UNSUCCESSFUL_MSG_RE.exec(msg)
    if (mUnsuc) {
      return classifyD1ErrorMessage({
        message: mUnsuc[1],
        httpStatus: explicitStatus ?? 200,
        priorAttemptUnknown: false,
      })
    }
    if (explicitStatus !== null) {
      return classifyD1ErrorMessage({
        message: msg,
        httpStatus: explicitStatus,
        priorAttemptUnknown: false,
      })
    }
    if (
      classifyD1ErrorMessage({
        message: msg,
        httpStatus: null,
        priorAttemptUnknown: false,
      }) === 'deterministic_rejected'
    ) {
      return 'deterministic_rejected'
    }
  }

  return 'commit_unknown'
}

export async function raceWithMarkerTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  label: string,
): Promise<T> {
  const boundedMs = Math.max(1, Math.floor(timeoutMs))
  let timer: ReturnType<typeof setTimeout> | null = null
  const timeoutPromise = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const err = new Error(`pg_mirror_marker_timeout:${label}`)
      err.name = 'TimeoutError'
      reject(err)
    }, boundedMs)
    if (typeof (timer as { unref?: () => void }).unref === 'function') {
      ;(timer as { unref: () => void }).unref()
    }
  })
  try {
    return await Promise.race([promise, timeoutPromise])
  } finally {
    if (timer !== null) clearTimeout(timer)
  }
}

export function applyMarkerBudgetClient<T>(client: T, timeoutMs: number): T {
  if (client && typeof client === 'object') {
    const candidate = client as unknown as { withMarkerBudget?: (ms: number) => T }
    if (typeof candidate.withMarkerBudget === 'function') {
      return candidate.withMarkerBudget(timeoutMs)
    }
  }
  return client
}

// ── Parameter normalization (SPEC §3.3, S1-3 apply.py) ───────────────────────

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

export type RowImageWriteOp = 'insert' | 'update' | 'delete'

export interface RowImageMirrorSpec {
  readonly op: RowImageWriteOp
  readonly table: string
  readonly pk: readonly string[]
  /** For 'insert': all columns; for 'update': modified columns; for 'delete': []. */
  readonly columns: readonly string[]
  /** Optional non-PK UNIQUE conflict key columns for 'insert' ON CONFLICT(...) DO UPDATE (CR r1 F2). */
  readonly conflictKeys?: readonly string[]
  /**
   * Optional extra columns to include in `RETURNING` (e.g. keyrange `date` for outbox replay
   * window checks on `strategy_decision_log` UPDATE) without adding them to PG `UPDATE SET`.
   */
  readonly extraReturningColumns?: readonly string[]
}

export interface LearningMirrorD1Meta {
  changes: number | null
  last_row_id: number | null
}

export interface LearningMirrorSqlEntry {
  seq: number
  group: number
  type?: 'sql'
  sql: string
  params: unknown[]
  d1_meta: LearningMirrorD1Meta
}

export interface LearningMirrorRowImageEntry {
  seq: number
  group: number
  type: 'row_image'
  op: RowImageWriteOp
  table: string
  pk: string[]
  columns: string[]
  conflict_keys?: string[]
  rows: Record<string, unknown>[]
  d1_meta: LearningMirrorD1Meta
}

export type LearningMirrorEntry = LearningMirrorSqlEntry | LearningMirrorRowImageEntry

export interface LearningMirrorFlushPayload {
  flush_id: string
  source: string
  entries: LearningMirrorEntry[]
}

export interface LearningMirrorSinkResult {
  ok: boolean
  status?: 'applied' | 'duplicate' | 'spooled' | 'outbox' | 'failed'
  errorClass?: CanonicalOutboxErrorClass | null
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
  onD1CommitUnknown?(tables: string[]): Promise<void>
  onRowImageOversized?(table: string, rowBytes: number, maxBytes: number): Promise<void>
  onRowImageChangesMismatch?(info: {
    table: string
    op: RowImageWriteOp
    d1Changes: number
    returnedRows: number
  }): Promise<void>
  onOversizedGroupSplit?(info: {
    group: number
    entryCount: number
    groupBytes: number
    maxEntries: number
    maxBytes: number
    tables: string[]
  }): Promise<void>
  flushCoalescedTimeoutMarker?(): Promise<void>
  /** Signals transition from foreground invocation to background waitUntil phase (SPEC 12/24 補六). */
  enterBackgroundPhase?(): void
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
  d1CommitUnknownCount: number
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
    d1CommitUnknownCount: 0,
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
  errorClass: CanonicalOutboxErrorClass
  payload?: LearningMirrorFlushPayload | null
  keys?: readonly Record<string, unknown>[] | null
}

export interface OpsOutboxWriterOptions {
  opsDb?: D1Database | null
  kv?: KVNamespace | null
  hmacKey?: string | null
  fallbackContextTables?: readonly string[]
  /** Allow an empty `tables_json = '[]'` when a context's S1-0 inventory has 0 learning tables (SPEC §11-11). */
  allowEmptyTables?: boolean
  maxPartBytes?: number
  maxInvocationPayloadBytes?: number
  globalPendingCapBytes?: number
  now?: () => number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
  /** Tracks cumulative payload bytes written in this invocation for the 8 MiB cap. */
  invocationPayloadBytesCounter?: { total: number }
  /** Per-invocation cached global pending payload byte estimate (CR r1 S1). */
  invocationPendingBytesCache?: { fetched: boolean; bytes: number | null }
  /** Single total deadline across ops D1 (max 10s) + KV fallback (5s reserve) (SPEC 12/23 補三 #5–#7). */
  totalTimeoutMs?: number
  /** Shared per-invocation timeout & coalescing state (SPEC 12/23 補三 #6–#7 / CR r5 F2 S2/S3). */
  invocationBudget?: InvocationOutboxBudget
  /** Override whether ops D1 elapsed budget only counts failed/timed-out calls (SPEC 12/24 補六). */
  opsFailuresOnly?: boolean
}

async function writeKvLostFallbackMarker(
  kv: KVNamespace | null | undefined,
  tables: readonly string[],
  context: { flushId: string; source: string; errorClass: CanonicalOutboxErrorClass },
  options: {
    now?: () => number
    logger?: LearningMirrorLogger
    metrics?: LearningMirrorMetrics
    allowEmptyTables?: boolean
    timeoutMs?: number | null
  },
): Promise<{ ok: boolean; timedOut: boolean }> {
  const logger = options.logger ?? console
  const nowMs = (options.now ?? Date.now)()
  const cleanTables = sanitizePgMirrorTableNames(tables)
  const effectiveTables =
    cleanTables.length > 0 ? cleanTables : options.allowEmptyTables ? [] : ['__unknown_learning__']

  if (options.timeoutMs !== undefined && options.timeoutMs !== null && options.timeoutMs <= 0) {
    if (options.metrics) options.metrics.kvLostMarkerFailures += 1
    logger.error(
      `[pg_mirror] kv_lost_marker_failed flush_id=${context.flushId} source=${context.source} ` +
      `error_class=${context.errorClass} reason=marker_timeout table_count=${effectiveTables.length}`,
    )
    return { ok: false, timedOut: true }
  }

  if (!kv || typeof kv.put !== 'function') {
    if (options.metrics) options.metrics.kvLostMarkerFailures += 1
    logger.error(
      `[pg_mirror] kv_lost_marker_failed flush_id=${context.flushId} source=${context.source} ` +
      `error_class=${context.errorClass} reason=kv_missing table_count=${effectiveTables.length}`,
    )
    return { ok: false, timedOut: false }
  }

  const kvKey = buildPgMirrorLostKvKey(utcDateCompact(nowMs))
  const kvVal = serializePgMirrorLostValue(effectiveTables)
  try {
    const putPromise = kv.put(kvKey, kvVal, { expirationTtl: PG_MIRROR_LOST_TTL_SECONDS })
    if (options.timeoutMs !== undefined && options.timeoutMs !== null) {
      await raceWithMarkerTimeout(putPromise, options.timeoutMs, 'kv_lost')
    } else {
      await putPromise
    }
    if (options.metrics) options.metrics.kvLostMarkerWrites += 1
    logger.warn(
      `[pg_mirror] kv_lost_marker_written key=${kvKey} flush_id=${context.flushId} ` +
      `source=${context.source} error_class=${context.errorClass} table_count=${effectiveTables.length}`,
    )
    return { ok: true, timedOut: false }
  } catch (err) {
    if (options.metrics) options.metrics.kvLostMarkerFailures += 1
    const timedOut = err instanceof Error && err.name === 'TimeoutError'
    const reason = timedOut ? 'marker_timeout' : 'kv_put_error'
    logger.error(
      `[pg_mirror] kv_lost_marker_failed flush_id=${context.flushId} source=${context.source} ` +
      `error_class=${context.errorClass} reason=${reason} table_count=${effectiveTables.length}`,
    )
    return { ok: false, timedOut }
  }
}

async function estimateGlobalPendingOutboxBytes(
  opsDb: D1Database,
  cache?: { fetched: boolean; bytes: number | null },
  timeoutMs?: number | null,
): Promise<{ bytes: number | null; timedOut: boolean; fromCache: boolean }> {
  if (cache?.fetched) return { bytes: cache.bytes, timedOut: false, fromCache: true }
  let result: number | null = null
  let timedOut = false
  try {
    const queryPromise = opsDb.prepare(
      `SELECT COALESCE(SUM(LENGTH(CAST(p.payload_text AS BLOB))), 0) AS total_bytes
         FROM pg_mirror_outbox_parts_v1 p
         JOIN pg_mirror_outbox_v1 o ON o.flush_id = p.flush_id
        WHERE o.state = 'pending'`,
    ).first<{ total_bytes?: number | string | null }>()
    const row =
      timeoutMs !== undefined && timeoutMs !== null
        ? await raceWithMarkerTimeout(queryPromise, timeoutMs, 'ops_d1_pending_estimate')
        : await queryPromise
    const total = Number(row?.total_bytes ?? 0)
    result = Number.isFinite(total) ? total : null
  } catch (err) {
    timedOut = err instanceof Error && err.name === 'TimeoutError'
    result = null
  }
  if (cache) {
    cache.fetched = true
    cache.bytes = result
  }
  return { bytes: result, timedOut, fromCache: false }
}

/**
 * Flush a single coalesced KV marker (and/or safe ERROR summary) at end of invocation
 * when earlier ops D1 timeout caused subsequent marker/outbox writes to be coalesced
 * (SPEC 12/23 補三 #6 / CR r5 F2 S2).
 */
export async function flushCoalescedOutboxBudget(
  budget: InvocationOutboxBudget | undefined,
  options: {
    source: string
    kv?: KVNamespace | null
    now?: () => number
    logger?: LearningMirrorLogger
    metrics?: LearningMirrorMetrics
    allowEmptyTables?: boolean
  },
): Promise<boolean> {
  if (!budget || budget.coalescedCount <= 0) return false
  const logger = options.logger ?? console
  const nowFn = options.now ?? Date.now
  const tables = sanitizePgMirrorTableNames([...budget.coalescedTables])
  const count = budget.coalescedCount
  const entryCount = budget.coalescedEntryCount
  const errorClass: CanonicalOutboxErrorClass = budget.coalescedErrorClass ?? 'd1_commit_unknown'
  budget.coalescedTables.clear()
  budget.coalescedCount = 0
  budget.coalescedEntryCount = 0
  budget.coalescedErrorClass = null

  const flushId = generateFlushId(`coalesced:${options.source}`)
  const remaining = remainingKvReserveMs(budget)
  let persisted = false
  if (!budget.budgetExhausted && remaining > 0) {
    const startMs = nowFn()
    const kvRes = await writeKvLostFallbackMarker(
      options.kv,
      tables,
      { flushId, source: options.source, errorClass },
      {
        now: nowFn,
        logger,
        metrics: options.metrics,
        allowEmptyTables: options.allowEmptyTables,
        timeoutMs: remaining,
      },
    )
    persisted = kvRes.ok
    // SPEC 12/24 補六 #1: only failed or timed-out KV puts deduct from the 5s reserve.
    if (!persisted) budget.kvElapsedMs += Math.max(0, nowFn() - startMs)
    if (kvRes.timedOut) {
      budget.budgetExhausted = true
    }
  }
  logger.error(
    `[pg_mirror] coalesced_marker_after_timeout flush_id=${flushId} source=${options.source} ` +
    `error_class=${errorClass} coalesced_writes=${count} entry_count=${entryCount} ` +
    `table_count=${tables.length} persisted=${persisted}`,
  )
  return persisted
}

/**
 * Persist an outbox row (and signed parts when `kind='payload'`) to ops D1.
 * - Uses S1-4 `pgMirrorSign.ts` for `payload_mac`, table sanitization, and KV lost keys (F1).
 * - Global pending bytes scan is cached once per invocation and fails closed to `table_dirty`
 *   if the estimate fails (CR r1 S1).
 * - On ANY ops D1 failure, immediately falls back to KV `pg_mirror:lost:*` without retrying D1.
 */
export async function writeOpsOutboxRecord(
  input: WriteOutboxInput,
  options: OpsOutboxWriterOptions,
): Promise<{ persistedToOutbox: boolean; persistedToKv: boolean; effectiveKind: WriteOutboxInput['kind'] }> {
  const logger = options.logger ?? console
  const nowFn = options.now ?? Date.now
  const callStartMs = nowFn()
  const budget = options.invocationBudget
  // SPEC 12/23 補三 #5 & 12/24 補六: ops D1 shares 10s; KV keeps its own 5s (failures-only).
  const totalMs =
    options.totalTimeoutMs !== undefined && options.totalTimeoutMs > 0 ? options.totalTimeoutMs : null
  const localBudget =
    budget ?? (totalMs !== null ? createInvocationOutboxBudget(totalMs, { opsFailuresOnly: options.opsFailuresOnly }) : null)
  const onlyCountOpsFailures = options.opsFailuresOnly ?? localBudget?.opsFailuresOnly ?? false
  const remainingOpsMs = (): number | null =>
    localBudget === null ? null : Math.max(0, localBudget.opsTimeoutMs - localBudget.opsElapsedMs)
  const remainingKvMs = (): number | null => (localBudget === null ? null : remainingKvReserveMs(localBudget))
  const maxPartBytes = options.maxPartBytes ?? OUTBOX_MAX_PART_BYTES
  const maxInvPayloadBytes = options.maxInvocationPayloadBytes ?? OUTBOX_MAX_INVOCATION_PAYLOAD_BYTES
  const globalPendingCapBytes = options.globalPendingCapBytes ?? OUTBOX_GLOBAL_PENDING_CAP_BYTES

  const effectiveTables = resolveEffectiveMarkerTables(
    input.tables,
    options.fallbackContextTables ?? [],
    options.allowEmptyTables === true,
  )

  // SPEC 12/23 補三 #6 (CR r5 S2): once ops D1 or KV timed out (or ops budget reached 10s) in this invocation,
  // coalesce subsequent marker/outbox writes immediately without waiting another 10-15s per write.
  if (budget && (budget.budgetExhausted || budget.opsTimedOut || remainingOpsMs() === 0)) {
    for (const t of effectiveTables) budget.coalescedTables.add(t)
    budget.coalescedCount += 1
    budget.coalescedEntryCount += Math.max(1, Math.floor(input.entryCount))
    budget.coalescedErrorClass ??= input.errorClass
    logger.error(
      `[pg_mirror] outbox_coalesced_after_timeout flush_id=${input.flushId} source=${input.source} ` +
      `error_class=${input.errorClass} coalesced_writes=${budget.coalescedCount} table_count=${effectiveTables.length}`,
    )
    return { persistedToOutbox: false, persistedToKv: false, effectiveKind: 'table_dirty' }
  }

  let effectiveKind: WriteOutboxInput['kind'] = input.kind
  let parts: string[] = []
  let payloadMac: string | null = null
  let opsTimedOutDuringEstimate = false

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
        const estTimeout = remainingOpsMs()
        const estStartMs = nowFn()
        const estRes = options.opsDb
          ? await estimateGlobalPendingOutboxBytes(
              options.opsDb,
              options.invocationPendingBytesCache,
              estTimeout,
            )
          : { bytes: null, timedOut: false, fromCache: true }
        const estFailed = !estRes.fromCache && (estRes.timedOut || estRes.bytes === null)
        if (localBudget && (!onlyCountOpsFailures || estFailed)) {
          localBudget.opsElapsedMs += Math.max(0, nowFn() - estStartMs)
        }
        opsTimedOutDuringEstimate = estRes.timedOut
        if (opsTimedOutDuringEstimate && budget) {
          budget.opsTimedOut = true
        }
        // CR r1 S1: fail-closed when pending bytes cannot be estimated (treat as over 200 MiB cap).
        if (estRes.bytes === null || estRes.bytes + payloadBytes > globalPendingCapBytes) {
          effectiveKind = 'table_dirty'
        } else {
          parts = splitUtf8Parts(serialized, maxPartBytes)
          payloadMac = await computePgMirrorPayloadMac(key, input.flushId, parts)
          if (options.invocationPayloadBytesCounter) {
            options.invocationPayloadBytesCounter.total += payloadBytes
          }
          if (options.invocationPendingBytesCache && options.invocationPendingBytesCache.bytes !== null) {
            options.invocationPendingBytesCache.bytes += payloadBytes
          }
        }
      }
    }
  }

  const keysJson =
    effectiveKind === 'key_dirty' && input.keys && input.keys.length > 0
      ? JSON.stringify(input.keys.slice(0, 500))
      : null
  const createdAt = utcNowSqlTimestamp(callStartMs)
  const tablesJson = JSON.stringify(effectiveTables)

  const opsDb = options.opsDb
  if (!opsDb || typeof opsDb.prepare !== 'function' || opsTimedOutDuringEstimate) {
    if (opsTimedOutDuringEstimate) {
      logger.error(
        `[pg_mirror] outbox_write_failed flush_id=${input.flushId} source=${input.source} ` +
        `kind=${effectiveKind} error_class=${input.errorClass} reason=marker_timeout table_count=${effectiveTables.length}`,
      )
    }
    const kvStartMs = nowFn()
    const kvTimeout = remainingKvMs()
    const kvRes = await writeKvLostFallbackMarker(
      options.kv,
      effectiveTables,
      { flushId: input.flushId, source: input.source, errorClass: input.errorClass },
      {
        now: nowFn,
        logger,
        metrics: options.metrics,
        allowEmptyTables: options.allowEmptyTables,
        timeoutMs: kvTimeout,
      },
    )
    if (localBudget) {
      // SPEC 12/24 補六 #1: only failed or timed-out KV puts deduct from the 5s reserve.
      if (!kvRes.ok) localBudget.kvElapsedMs += Math.max(0, nowFn() - kvStartMs)
      if (kvRes.timedOut) localBudget.budgetExhausted = true
    }
    return { persistedToOutbox: false, persistedToKv: kvRes.ok, effectiveKind }
  }

  const opsStartMs = nowFn()
  try {
    const opsWriteTask = async (): Promise<void> => {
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
    }

    const boundedOpsTimeout = remainingOpsMs()
    if (boundedOpsTimeout !== null) {
      if (boundedOpsTimeout <= 0) {
        const timeoutErr = new Error('pg_mirror_marker_timeout:ops_d1')
        timeoutErr.name = 'TimeoutError'
        throw timeoutErr
      }
      await raceWithMarkerTimeout(opsWriteTask(), boundedOpsTimeout, 'ops_d1')
    } else {
      await opsWriteTask()
    }
    if (localBudget && !onlyCountOpsFailures) {
      localBudget.opsElapsedMs += Math.max(0, nowFn() - opsStartMs)
    }

    if (options.metrics) {
      options.metrics.outboxWrites += 1
      if (effectiveKind === 'table_dirty') options.metrics.outboxTableDirtyWrites += 1
    }
    return { persistedToOutbox: true, persistedToKv: false, effectiveKind }
  } catch (err) {
    if (localBudget) localBudget.opsElapsedMs += Math.max(0, nowFn() - opsStartMs)
    const isOpsTimeout = err instanceof Error && err.name === 'TimeoutError'
    if (isOpsTimeout && budget) {
      budget.opsTimedOut = true
    }
    const reasonTag = isOpsTimeout ? ' reason=marker_timeout' : ''
    logger.error(
      `[pg_mirror] outbox_write_failed flush_id=${input.flushId} source=${input.source} ` +
      `kind=${effectiveKind} error_class=${input.errorClass}${reasonTag} table_count=${effectiveTables.length}`,
    )
    const kvStartMs = nowFn()
    const kvTimeout = remainingKvMs()
    const kvRes = await writeKvLostFallbackMarker(
      options.kv,
      effectiveTables,
      { flushId: input.flushId, source: input.source, errorClass: input.errorClass },
      {
        now: nowFn,
        logger,
        metrics: options.metrics,
        allowEmptyTables: options.allowEmptyTables,
        timeoutMs: kvTimeout,
      },
    )
    if (localBudget) {
      // SPEC 12/24 補六 #1: only failed or timed-out KV puts deduct from the 5s reserve.
      if (!kvRes.ok) localBudget.kvElapsedMs += Math.max(0, nowFn() - kvStartMs)
      if (kvRes.timedOut) localBudget.budgetExhausted = true
    }
    return { persistedToOutbox: false, persistedToKv: kvRes.ok, effectiveKind }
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
  markerTimeoutMs?: number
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
  // SPEC §8.1 #6 / Card #1044 SA #1: pg_mirror_outbox_v1 stays on OPS D1 permanently,
  // even after the `ops` domain routes to PostgreSQL (`pg_only`). Never route through PgD1Adapter.
  return d1MirrorOutboxDatabase(env as Partial<Bindings>) ?? null
}

function isRetryableHttpError(errorClass: CanonicalOutboxErrorClass): boolean {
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
  const markerTimeoutMs = options.markerTimeoutMs ?? D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS
  const now = options.now ?? Date.now
  const sleep = options.sleep ?? defaultSleep
  const logger = options.logger ?? console
  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const contextTables = options.contextTables ?? WORKER_LEARNING_WRITE_TABLES

  const invocationPayloadBytesCounter = { total: 0 }
  const invocationPendingBytesCache = { fetched: false, bytes: null as number | null }
  const invocationOutboxBudget = createInvocationOutboxBudget(markerTimeoutMs)
  let backgroundPhase = false
  let invocationDegradedErrorClass: CanonicalOutboxErrorClass | null = null
  let invocationMirrorElapsedMs = 0
  const breakerMarkedTablesThisInvocation = new Set<string>()
  const unmirroredMarkedThisInvocation = new Set<string>()

  // SPEC 12/23 補三 #5–#7 (CR r5 F2 S1/S2/S3): ALL Worker outbox & marker writes share one
  // 15s per-invocation budget (ops D1 max 10s, 5s reserved for KV fallback).
  const outboxWriterOpts: OpsOutboxWriterOptions = {
    opsDb,
    kv,
    hmacKey,
    fallbackContextTables: contextTables,
    maxPartBytes: options.maxPartBytes,
    maxInvocationPayloadBytes: options.maxInvocationPayloadBytes,
    globalPendingCapBytes: options.globalPendingCapBytes,
    totalTimeoutMs: markerTimeoutMs,
    invocationBudget: invocationOutboxBudget,
    now,
    logger,
    metrics,
    invocationPayloadBytesCounter,
    invocationPendingBytesCache,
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
  ): Promise<{ ok: boolean; status?: 'applied' | 'duplicate'; errorClass: CanonicalOutboxErrorClass | null }> {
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
      return { ok: false, errorClass: `http_${response.status}` as CanonicalOutboxErrorClass }
    } catch {
      return { ok: false, errorClass: timedOut ? 'timeout' : 'connect' }
    } finally {
      clearTimeout(timer)
    }
  }

  async function persistFallbackOutbox(
    payload: LearningMirrorFlushPayload,
    tables: readonly string[],
    errorClass: CanonicalOutboxErrorClass,
    kind: 'payload' | 'table_dirty',
    reasonTag?: string,
    writerOpts: OpsOutboxWriterOptions = outboxWriterOpts,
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
      writerOpts,
    )
    const persisted = res.persistedToOutbox || res.persistedToKv
    const reasonPart = reasonTag ? ` reason=${reasonTag}` : ''
    logger.warn(
      `[pg_mirror] flush_fallback_outbox flush_id=${payload.flush_id} source=${source} ` +
      `kind=${res.effectiveKind} error_class=${errorClass}${reasonPart} entry_count=${payload.entries.length} ` +
      `persisted=${persisted}`,
    )
    await emitAlert(
      'outbox_fallback',
      `flush_id=${payload.flush_id} source=${source} kind=${res.effectiveKind} error_class=${errorClass}${reasonPart} entry_count=${payload.entries.length}`,
    )
    return {
      ok: false,
      status: 'outbox',
      errorClass,
      alreadyPersisted: persisted,
    }
  }

  return {
    enterBackgroundPhase(): void {
      backgroundPhase = true
      invocationOutboxBudget.opsFailuresOnly = true
    },

    async sendFlush(payload, context): Promise<LearningMirrorSinkResult> {
      const effectiveTables = resolveEffectiveMarkerTables(context.tables, contextTables)
      // SPEC 12/24 補六 #2: after finishInvocation() (waitUntil background phase), HTTP 15s and
      // ops D1 10s budgets only deduct failed or timed-out calls; foreground keeps r7 accounting.
      const isBackground = backgroundPhase || context.useBudgetMarker
      const flushOutboxOpts: OpsOutboxWriterOptions = isBackground
        ? { ...outboxWriterOpts, opsFailuresOnly: true }
        : outboxWriterOpts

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
          flushOutboxOpts,
        )
        budgetMarkerInOutbox = markerRes.persistedToOutbox
        metrics.budgetMarkersWritten += 1
      }

      const resolveBudgetMarkerIfNeeded = async (durablyHandled: boolean): Promise<void> => {
        if (!budgetMarkerFlushId || !budgetMarkerInOutbox || !durablyHandled) return
        // CR r6 F3: a hanging ops UPDATE must not block flushChain; an unresolved marker stays pending (safe).
        const left = invocationOutboxBudget.opsTimeoutMs - invocationOutboxBudget.opsElapsedMs
        if (invocationOutboxBudget.opsTimedOut || left <= 0) return
        const startMs = now()
        let failed = false
        try {
          const marked = await raceWithMarkerTimeout(
            markOpsOutboxState(opsDb, budgetMarkerFlushId, 'applied', { now, logger }),
            left,
            'ops_d1_mark_applied',
          )
          if (marked) metrics.budgetMarkersResolved += 1
          else failed = true
        } catch {
          failed = true
          invocationOutboxBudget.opsTimedOut = true
          logger.error(
            `[pg_mirror] budget_marker_resolve_timeout flush_id=${budgetMarkerFlushId} source=${source}`,
          )
        } finally {
          if (!isBackground || failed) {
            invocationOutboxBudget.opsElapsedMs += Math.max(0, now() - startMs)
          }
        }
      }

      // 1. Circuit breaker open -> skip HTTP, write deduplicated table_dirty per table per invocation.
      if (breaker.isOpen()) {
        metrics.breakerSkippedFlushes += 1
        invocationDegradedErrorClass ??= 'breaker_open'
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
            flushOutboxOpts,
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

      // 2. Invocation already degraded after an earlier failure -> preserve order via outbox
      //    reusing the canonical SPEC §3.6 error_class of the triggering failure (SA ruling).
      if (invocationDegradedErrorClass !== null) {
        const res = await persistFallbackOutbox(
          payload,
          effectiveTables,
          invocationDegradedErrorClass,
          'payload',
          'order_preserved',
          flushOutboxOpts,
        )
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      // 3. Per-invocation 15s mirror budget exceeded -> write outbox directly.
      if (invocationMirrorElapsedMs >= invocationBudgetMs) {
        metrics.budgetExceededFlushes += 1
        invocationDegradedErrorClass = 'budget'
        const res = await persistFallbackOutbox(
          payload,
          effectiveTables,
          'budget',
          'payload',
          'invocation_budget',
          flushOutboxOpts,
        )
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      // 4. Config / request size pre-checks (canonical SPEC §3.6 & §11-10 error_class values only).
      // Missing configuration (controller URL or HMAC key) maps to `unmirrored_context`;
      // `mac_mismatch` is strictly reserved for HMAC verification failure (SPEC §11-10).
      if (!controllerUrl) {
        invocationDegradedErrorClass = 'unmirrored_context'
        const res = await persistFallbackOutbox(
          payload,
          effectiveTables,
          'unmirrored_context',
          'payload',
          'controller_url_missing',
          flushOutboxOpts,
        )
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }
      if (!hmacKey) {
        invocationDegradedErrorClass = 'unmirrored_context'
        const res = await persistFallbackOutbox(
          payload,
          effectiveTables,
          'unmirrored_context',
          'table_dirty',
          'hmac_key_missing',
          flushOutboxOpts,
        )
        await resolveBudgetMarkerIfNeeded(Boolean(res.alreadyPersisted))
        return res
      }

      const bodyText = JSON.stringify(payload)
      const bodyBytes = utf8ByteLength(bodyText)
      if (bodyBytes > APPLY_REQUEST_MAX_BYTES) {
        invocationDegradedErrorClass = 'budget'
        const res = await persistFallbackOutbox(
          payload,
          effectiveTables,
          'budget',
          'payload',
          'payload_too_large',
          flushOutboxOpts,
        )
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
      if (!isBackground || !attemptRes.ok) {
        invocationMirrorElapsedMs += Math.max(0, now() - attemptStartedAt)
      }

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
            if (!isBackground || !attemptRes.ok) {
              invocationMirrorElapsedMs += Math.max(0, now() - attempt2Start)
            }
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

      const finalErrorClass: CanonicalOutboxErrorClass = attemptRes.errorClass ?? 'connect'
      breaker.recordFailure()
      invocationDegradedErrorClass = finalErrorClass
      const fallbackRes = await persistFallbackOutbox(
        payload,
        effectiveTables,
        finalErrorClass,
        'payload',
        undefined,
        flushOutboxOpts,
      )
      await resolveBudgetMarkerIfNeeded(Boolean(fallbackRes.alreadyPersisted))
      return fallbackRes
    },

    async onDdlSeen(tables): Promise<void> {
      metrics.ddlSeenCount += 1
      const effectiveTables = resolveEffectiveMarkerTables(tables, contextTables)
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
        `[pg_mirror] ddl_seen flush_id=${flushId} source=${source} table_count=${effectiveTables.length}`,
      )
      await emitAlert('ddl_seen', `flush_id=${flushId} source=${source} table_count=${effectiveTables.length}`)
    },

    async onUnmirroredContext(methodName, tables): Promise<void> {
      metrics.unmirroredContextCount += 1
      const cleanMethod = String(methodName || 'unknown').replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 48)
      if (unmirroredMarkedThisInvocation.has(cleanMethod)) return
      unmirroredMarkedThisInvocation.add(cleanMethod)
      const effectiveTables = resolveEffectiveMarkerTables(tables, contextTables)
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

    async onD1CommitUnknown(tables): Promise<void> {
      metrics.d1CommitUnknownCount += 1
      const effectiveTables = resolveEffectiveMarkerTables(tables, contextTables)
      const flushId = generateFlushId(`d1unknown:${source}`)
      const res = await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effectiveTables,
          entryCount: 1,
          errorClass: 'd1_commit_unknown',
          payload: null,
        },
        {
          ...outboxWriterOpts,
          totalTimeoutMs: markerTimeoutMs,
        },
      )
      const persisted = res.persistedToOutbox || res.persistedToKv
      logger.error(
        `[pg_mirror] d1_commit_unknown flush_id=${flushId} source=${source} ` +
        `error_class=d1_commit_unknown table_count=${effectiveTables.length} persisted=${persisted}`,
      )
      await emitAlert(
        'd1_commit_unknown',
        `flush_id=${flushId} source=${source} error_class=d1_commit_unknown table_count=${effectiveTables.length} persisted=${persisted}`,
      )
    },

    async onRowImageOversized(table, rowBytes, maxBytes): Promise<void> {
      const effectiveTables = resolveEffectiveMarkerTables([table], contextTables)
      const flushId = generateFlushId(`rowimg_oversize:${source}`)
      const res = await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effectiveTables,
          entryCount: 1,
          errorClass: 'budget',
          payload: null,
        },
        backgroundPhase ? { ...outboxWriterOpts, opsFailuresOnly: true } : outboxWriterOpts,
      )
      const persisted = res.persistedToOutbox || res.persistedToKv
      logger.warn(
        `[pg_mirror] row_image_oversized flush_id=${flushId} source=${source} ` +
        `table=${table} row_bytes=${rowBytes} max_bytes=${maxBytes} persisted=${persisted}`,
      )
      await emitAlert(
        'row_image_oversized',
        `flush_id=${flushId} source=${source} table=${table} row_bytes=${rowBytes} max_bytes=${maxBytes} persisted=${persisted}`,
      )
    },

    async onRowImageChangesMismatch({ table, op, d1Changes, returnedRows }): Promise<void> {
      const effectiveTables = resolveEffectiveMarkerTables([table], contextTables)
      const flushId = generateFlushId(`rowimg_mismatch:${source}`)
      const res = await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effectiveTables,
          entryCount: 1,
          errorClass: 'unmirrored_context',
          payload: null,
        },
        backgroundPhase ? { ...outboxWriterOpts, opsFailuresOnly: true } : outboxWriterOpts,
      )
      const persisted = res.persistedToOutbox || res.persistedToKv
      const summary =
        `flush_id=${flushId} source=${source} table=${table} op=${op} ` +
        `d1_changes=${d1Changes} returned_rows=${returnedRows} persisted=${persisted}`
      logger.warn(`[pg_mirror] row_image_changes_mismatch ${summary}`)
      await emitAlert('row_image_changes_mismatch', summary)
    },

    async onOversizedGroupSplit({ group, entryCount, groupBytes, maxEntries, maxBytes, tables }): Promise<void> {
      const effectiveTables = resolveEffectiveMarkerTables(tables, contextTables)
      const summary =
        `source=${source} group=${group} entry_count=${entryCount} group_bytes=${groupBytes} ` +
        `max_entries=${maxEntries} max_bytes=${maxBytes} table_count=${effectiveTables.length}`
      logger.warn(`[pg_mirror] batch_group_split_exceeded_cap ${summary}`)
      await emitAlert('batch_group_split_exceeded_cap', summary)
    },

    async flushCoalescedTimeoutMarker(): Promise<void> {
      await flushCoalescedOutboxBudget(invocationOutboxBudget, {
        source,
        kv,
        now,
        logger,
        metrics,
      })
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
  markerTimeoutMs?: number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
}

export class LearningMirrorRecorder {
  private readonly source: string
  private readonly sink: LearningMirrorSink
  private readonly contextTables: readonly string[]
  private readonly contextTableSet: ReadonlySet<string>
  private readonly executionCtx: Pick<ExecutionContext, 'waitUntil'> | null
  private readonly maxBufferEntries: number
  private readonly maxBufferBytes: number
  private readonly markerTimeoutMs: number
  private readonly logger: LearningMirrorLogger
  readonly metrics: LearningMirrorMetrics

  private seq = 0
  private group = 0
  private buffer: LearningMirrorEntry[] = []
  private bufferEntryBytes: number[] = []
  private bufferBytes = 0
  private bufferTables = new Set<string>()
  private bufferHasUnmatchedTable = false
  private flushChain: Promise<void> = Promise.resolve()
  private invocationFinished = false
  private backgroundFlushScheduled = false

  constructor(options: LearningMirrorRecorderOptions) {
    this.source = options.source
    this.sink = options.sink
    this.contextTables = options.contextTables ?? WORKER_LEARNING_WRITE_TABLES
    this.contextTableSet = new Set(sanitizePgMirrorTableNames(this.contextTables))
    this.executionCtx = options.executionCtx ?? null
    this.maxBufferEntries = Math.max(1, options.maxBufferEntries ?? DEFAULT_BUFFER_MAX_ENTRIES)
    this.maxBufferBytes = Math.max(256, options.maxBufferBytes ?? DEFAULT_BUFFER_MAX_BYTES)
    this.markerTimeoutMs = Math.max(1, options.markerTimeoutMs ?? D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS)
    this.logger = options.logger ?? console
    this.metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  }

  getContextTables(): readonly string[] {
    return this.contextTables
  }

  /** Writes inside waitUntil run after finishInvocation(): settle their coalesced markers here (CR r6 F1). */
  private async settleCoalescedMarkers(): Promise<void> {
    if (!this.sink.flushCoalescedTimeoutMarker) return
    try {
      await this.sink.flushCoalescedTimeoutMarker()
    } catch {
      this.logger.error(`[pg_mirror] coalesced_marker_flush_error source=${this.source}`)
    }
  }

  private scheduleBackgroundWork(work: Promise<unknown>): void {
    const promise = this.invocationFinished ? work.finally(() => this.settleCoalescedMarkers()) : work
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
    const entry: LearningMirrorSqlEntry = {
      seq: ++this.seq,
      group: groupId,
      sql,
      params: normParams,
      d1_meta: d1Meta,
    }
    const approxBytes = utf8ByteLength(JSON.stringify(entry))
    this.buffer.push(entry)
    this.bufferEntryBytes.push(approxBytes)
    this.bufferBytes += approxBytes
    this.metrics.recordedWrites += 1
    const matched = extractLearningTableHints(sql, this.contextTableSet)
    if (matched.length === 0) {
      // CR r1 F2: unparseable or out-of-allowlist write falls back to full context table list.
      this.bufferHasUnmatchedTable = true
    } else {
      for (const table of matched) {
        this.bufferTables.add(table)
      }
    }
  }

  private scheduleOversizedRowFallback(table: string, rowBytes: number): void {
    this.logger.warn(
      `[pg_mirror] row_image_oversized_single_row source=${this.source} table=${table} ` +
      `row_bytes=${rowBytes} max_bytes=${this.maxBufferBytes}`,
    )
    if (this.sink.onRowImageOversized) {
      const p = this.flushChain.then(() =>
        this.sink.onRowImageOversized!(table, rowBytes, this.maxBufferBytes),
      )
      this.flushChain = p.catch(() => undefined)
      this.scheduleBackgroundWork(this.flushChain)
    }
  }

  private enqueueRowImageEntry(
    spec: RowImageMirrorSpec,
    rows: readonly Record<string, unknown>[],
    groupId: number,
    allocateGroupPerChunk = false,
  ): void {
    const table = spec.table
    const pk = [...spec.pk]
    const columns = [...spec.columns]
    const conflictKeys = spec.conflictKeys && spec.conflictKeys.length > 0 ? [...spec.conflictKeys] : undefined
    const matched = this.contextTableSet.size === 0 || this.contextTableSet.has(table)

    let chunkIdx = 0
    const pushChunk = (chunkRows: Record<string, unknown>[]): void => {
      const entryGroupId = allocateGroupPerChunk && chunkIdx > 0 ? ++this.group : groupId
      chunkIdx += 1
      const entry: LearningMirrorRowImageEntry = {
        seq: ++this.seq,
        group: entryGroupId,
        type: 'row_image',
        op: spec.op,
        table,
        pk,
        columns,
        ...(conflictKeys ? { conflict_keys: conflictKeys } : {}),
        rows: chunkRows,
        d1_meta: { changes: chunkRows.length, last_row_id: null },
      }
      const approxBytes = utf8ByteLength(JSON.stringify(entry))
      this.buffer.push(entry)
      this.bufferEntryBytes.push(approxBytes)
      this.bufferBytes += approxBytes
      this.metrics.recordedWrites += 1
      if (matched) this.bufferTables.add(table)
      else this.bufferHasUnmatchedTable = true
    }

    if (rows.length === 0) {
      pushChunk([])
      return
    }

    // SPEC 12/25 #7: keep every row_image chunk within `maxBufferBytes` (default 2 MiB);
    // if a single row exceeds the cap, degrade that table cleanly to fallback + alert.
    const overhead = utf8ByteLength(
      JSON.stringify({
        seq: this.seq + 1,
        group: groupId,
        type: 'row_image',
        op: spec.op,
        table,
        pk,
        columns,
        rows: [],
        d1_meta: { changes: 0, last_row_id: null },
      }),
    )
    const maxEntryBytes = Math.max(overhead + 64, this.maxBufferBytes)
    let currentRows: Record<string, unknown>[] = []
    let currentBytes = overhead
    let sawOversized = false

    for (const row of rows) {
      const rowBytes = utf8ByteLength(JSON.stringify(row)) + 1
      if (overhead + rowBytes > maxEntryBytes) {
        if (!sawOversized) {
          sawOversized = true
          this.scheduleOversizedRowFallback(table, rowBytes)
        }
        continue
      }
      if (currentRows.length > 0 && currentBytes + rowBytes > maxEntryBytes) {
        pushChunk(currentRows)
        currentRows = []
        currentBytes = overhead
      }
      currentRows.push(row)
      currentBytes += rowBytes
    }
    if (currentRows.length > 0) {
      pushChunk(currentRows)
    }
  }

  recordSingleRowImage(spec: RowImageMirrorSpec, rows: readonly Record<string, unknown>[]): void {
    const groupId = ++this.group
    // A single-statement row_image split into multiple <=maxBufferBytes chunks has no
    // cross-statement changes() dependency; allocate distinct group IDs per chunk so normal
    // multi-chunk single-statement row_image flushes never trigger oversized-batch-split alerts.
    this.enqueueRowImageEntry(spec, rows, groupId, true)
    this.maybeTriggerFlush()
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
      const tables = resolveEffectiveMarkerTables(
        extractLearningTableHints(sql, this.contextTableSet),
        this.contextTables,
      )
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

  recordBatch(
    items: ReadonlyArray<
      | { sql: string; params: readonly unknown[]; d1Meta: LearningMirrorD1Meta; rowImage?: undefined }
      | {
          sql: string
          params: readonly unknown[]
          d1Meta: LearningMirrorD1Meta
          rowImage: { spec: RowImageMirrorSpec; rows: readonly Record<string, unknown>[] }
        }
    >,
  ): void {
    const groupId = ++this.group
    let addedWrite = false
    const ddlTables: string[] = []
    let sawUnmatchedDdl = false

    for (const item of items) {
      if (item.rowImage) {
        this.enqueueRowImageEntry(item.rowImage.spec, item.rowImage.rows, groupId)
        addedWrite = true
        continue
      }
      const kind = classifyLearningSql(item.sql)
      if (kind === 'read') continue
      if (kind === 'ddl') {
        const hints = extractLearningTableHints(item.sql, this.contextTableSet)
        if (hints.length === 0) {
          sawUnmatchedDdl = true
        } else {
          for (const t of hints) {
            if (!ddlTables.includes(t)) ddlTables.push(t)
          }
        }
        continue
      }
      this.enqueueEntry(item.sql, item.params, item.d1Meta, groupId)
      addedWrite = true
    }

    if ((ddlTables.length > 0 || sawUnmatchedDdl) && this.sink.onDdlSeen) {
      const resolvedDdlTables = sawUnmatchedDdl
        ? [...this.contextTables]
        : resolveEffectiveMarkerTables(ddlTables, this.contextTables)
      const p = this.flushChain.then(() => this.sink.onDdlSeen!(resolvedDdlTables))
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

  /** CR r1 F1: emit S-F safe warning + unmirrored_context table_dirty if markRowImageStatement failed to attach while dual-write is active. */
  recordRowImageMarkerUnattached(table: string, op: string): void {
    this.logger.warn(
      `[pg_mirror] row_image_marker_unattached source=${this.source} table=${table} op=${op}`,
    )
    if (!this.sink.onUnmirroredContext) return
    const targetTables =
      table && (this.contextTableSet.size === 0 || this.contextTableSet.has(table))
        ? [table]
        : [...this.contextTables]
    const p = this.flushChain.then(() =>
      this.sink.onUnmirroredContext!(`row_image_marker_unattached:${table}`, targetTables),
    )
    this.flushChain = p.catch(() => undefined)
    this.scheduleBackgroundWork(this.flushChain)
  }

  /** Card #961 #3: record table_dirty + S-F safe alert when D1 `meta.changes` != `RETURNING` row count. */
  recordRowImageChangesMismatch(
    spec: RowImageMirrorSpec,
    d1Changes: number,
    returnedRows: number,
  ): void {
    const table = spec.table
    this.logger.warn(
      `[pg_mirror] row_image_changes_mismatch source=${this.source} table=${table} op=${spec.op} ` +
      `d1_changes=${d1Changes} returned_rows=${returnedRows}`,
    )
    if (this.sink.onRowImageChangesMismatch) {
      const p = this.flushChain.then(() =>
        this.sink.onRowImageChangesMismatch!({
          table,
          op: spec.op,
          d1Changes,
          returnedRows,
        }),
      )
      this.flushChain = p.catch(() => undefined)
      this.scheduleBackgroundWork(this.flushChain)
      return
    }
    if (!this.sink.onUnmirroredContext) return
    const targetTables =
      table && (this.contextTableSet.size === 0 || this.contextTableSet.has(table))
        ? [table]
        : [...this.contextTables]
    const p = this.flushChain.then(() =>
      this.sink.onUnmirroredContext!(`row_image_changes_mismatch:${table}`, targetTables),
    )
    this.flushChain = p.catch(() => undefined)
    this.scheduleBackgroundWork(this.flushChain)
  }

  /**
   * Handle a failed D1 learning write per SPEC appendix `12/23 補「D1 結果不明」`.
   * Awaits writing `table_dirty (error_class='d1_commit_unknown')` before the caller
   * rethrows the original D1 error, and NEVER throws so the original error is never masked.
   */
  async recordD1WriteError(
    sqls: readonly string[],
    error: unknown,
    forceAllContextTables = false,
  ): Promise<void> {
    if (classifyD1WriteErrorOutcome(error) !== 'commit_unknown') return
    if (!this.sink.onD1CommitUnknown) return

    let tables: string[]
    if (forceAllContextTables || sqls.length === 0) {
      tables = [...this.contextTables]
    } else {
      const extracted: string[] = []
      let sawUnmatched = false
      for (const sql of sqls) {
        const hints = extractLearningTableHints(sql, this.contextTableSet)
        if (hints.length === 0) {
          sawUnmatched = true
          break
        }
        for (const t of hints) {
          if (!extracted.includes(t)) extracted.push(t)
        }
      }
      tables = sawUnmatched
        ? [...this.contextTables]
        : resolveEffectiveMarkerTables(extracted, this.contextTables)
    }

    try {
      await raceWithMarkerTimeout(
        this.sink.onD1CommitUnknown(tables),
        this.markerTimeoutMs + 50,
        'd1_commit_unknown',
      )
    } catch (err) {
      const reason = err instanceof Error && err.name === 'TimeoutError' ? 'marker_timeout' : 'sink_error'
      this.logger.error(
        `[pg_mirror] d1_commit_unknown_marker_failed source=${this.source} reason=${reason} table_count=${tables.length}`,
      )
    }
    if (this.invocationFinished) await this.settleCoalescedMarkers()
  }

  async flush(options: { useBudgetMarker?: boolean } = {}): Promise<void> {
    const useBudgetMarker = options.useBudgetMarker ?? false
    const run = async (): Promise<void> => {
      while (this.buffer.length > 0) {
        const allEntries = this.buffer
        const allEntryBytes = this.bufferEntryBytes
        this.buffer = []
        this.bufferEntryBytes = []
        this.bufferBytes = 0
        this.bufferTables = new Set<string>()
        this.bufferHasUnmatchedTable = false

        // Card #961 #1 / SPEC 12/25 #7: plan ordered flush chunks strictly at `group`
        // (D1 batch) boundaries so a single D1 batch (e.g. DELETE + learning_retention_releases_v1
        // receipt using changes()) is NEVER cut across two HTTP flush payloads.
        // Only split mid-group if a single group by itself exceeds maxBufferEntries / maxBufferBytes,
        // and emit an explicit warning + alert when that happens.
        const groups: Array<{
          groupId: number
          start: number
          end: number
          count: number
          bytes: number
        }> = []
        let gStart = 0
        while (gStart < allEntries.length) {
          const gId = allEntries[gStart].group
          let gEnd = gStart
          let gBytes = 0
          while (gEnd < allEntries.length && allEntries[gEnd].group === gId) {
            gBytes += allEntryBytes[gEnd] ?? utf8ByteLength(JSON.stringify(allEntries[gEnd]))
            gEnd += 1
          }
          groups.push({ groupId: gId, start: gStart, end: gEnd, count: gEnd - gStart, bytes: gBytes })
          gStart = gEnd
        }

        const collectEntryTables = (
          entry: LearningMirrorEntry,
          targetSet: Set<string>,
        ): boolean => {
          if (entry.type === 'row_image') {
            if (this.contextTableSet.size === 0 || this.contextTableSet.has(entry.table)) {
              targetSet.add(entry.table)
              return false
            }
            return true
          }
          const matched = extractLearningTableHints(entry.sql, this.contextTableSet)
          if (matched.length === 0) return true
          for (const tbl of matched) targetSet.add(tbl)
          return false
        }

        interface PlannedChunk {
          entries: LearningMirrorEntry[]
          tables: string[]
          oversizedAlert?: {
            group: number
            entryCount: number
            groupBytes: number
            maxEntries: number
            maxBytes: number
            tables: string[]
          }
        }

        const plannedChunks: PlannedChunk[] = []
        let chunkEntries: LearningMirrorEntry[] = []
        let chunkTables = new Set<string>()
        let chunkHasUnmatched = false
        let chunkBytes = 128

        const appendEntryToChunk = (entry: LearningMirrorEntry, entryBytes: number): void => {
          chunkEntries.push(entry)
          chunkBytes += entryBytes
          if (collectEntryTables(entry, chunkTables)) {
            chunkHasUnmatched = true
          }
        }

        const sealCurrentChunk = (
          oversizedAlert?: PlannedChunk['oversizedAlert'],
        ): void => {
          if (chunkEntries.length === 0) return
          const tables = chunkHasUnmatched
            ? [...this.contextTables]
            : resolveEffectiveMarkerTables([...chunkTables], this.contextTables)
          plannedChunks.push({
            entries: chunkEntries,
            tables,
            ...(oversizedAlert ? { oversizedAlert } : {}),
          })
          chunkEntries = []
          chunkTables = new Set<string>()
          chunkHasUnmatched = false
          chunkBytes = 128
        }

        for (const grp of groups) {
          // Card #961 CR r1 F2: keep any single group (D1 batch) intact in ONE chunk as long
          // as its byte size is <= maxBufferBytes (2 MiB), even if grp.count > maxBufferEntries
          // (e.g. normal 250-statement batches in strategyLearning.ts). Between DIFFERENT groups,
          // still respect both maxBufferEntries (200) and maxBufferBytes (2 MiB).
          const fitsSingleChunk = 128 + grp.bytes <= this.maxBufferBytes
          if (fitsSingleChunk) {
            if (
              chunkEntries.length > 0 &&
              (chunkEntries.length + grp.count > this.maxBufferEntries ||
                chunkBytes + grp.bytes > this.maxBufferBytes)
            ) {
              sealCurrentChunk()
            }
            for (let i = grp.start; i < grp.end; i += 1) {
              const entry = allEntries[i]
              const entryBytes = allEntryBytes[i] ?? utf8ByteLength(JSON.stringify(entry))
              appendEntryToChunk(entry, entryBytes)
            }
            continue
          }

          // Oversized single group (> maxBufferBytes): flush any preceding groups cleanly first.
          sealCurrentChunk()

          let pendingAlert: PlannedChunk['oversizedAlert']
          if (grp.count > 1) {
            const grpTables = new Set<string>()
            let grpUnmatched = false
            for (let i = grp.start; i < grp.end; i += 1) {
              if (collectEntryTables(allEntries[i], grpTables)) grpUnmatched = true
            }
            const resolvedGrpTables = grpUnmatched
              ? [...this.contextTables]
              : resolveEffectiveMarkerTables([...grpTables], this.contextTables)
            pendingAlert = {
              group: grp.groupId,
              entryCount: grp.count,
              groupBytes: grp.bytes,
              maxEntries: this.maxBufferEntries,
              maxBytes: this.maxBufferBytes,
              tables: resolvedGrpTables,
            }
          }

          for (let i = grp.start; i < grp.end; i += 1) {
            const entry = allEntries[i]
            const entryBytes = allEntryBytes[i] ?? utf8ByteLength(JSON.stringify(entry))
            if (chunkEntries.length > 0 && chunkBytes + entryBytes > this.maxBufferBytes) {
              sealCurrentChunk(pendingAlert)
              pendingAlert = undefined
            }
            appendEntryToChunk(entry, entryBytes)
          }
          sealCurrentChunk(pendingAlert)
        }

        sealCurrentChunk()

        for (const chunk of plannedChunks) {
          if (chunk.oversizedAlert) {
            const info = chunk.oversizedAlert
            this.logger.warn(
              `[pg_mirror] batch_group_split_exceeded_cap source=${this.source} group=${info.group} ` +
              `entry_count=${info.entryCount} group_bytes=${info.groupBytes} max_entries=${info.maxEntries} ` +
              `max_bytes=${info.maxBytes} table_count=${info.tables.length}`,
            )
            if (this.sink.onOversizedGroupSplit) {
              try {
                await this.sink.onOversizedGroupSplit(info)
              } catch {
                // Alert error must never abort flush.
              }
            }
          }
          const payload: LearningMirrorFlushPayload = {
            flush_id: generateFlushId(this.source),
            source: this.source,
            entries: chunk.entries,
          }
          this.metrics.flushedBatches += 1
          try {
            await this.sink.sendFlush(payload, { tables: chunk.tables, useBudgetMarker })
          } catch {
            this.logger.error(
              `[pg_mirror] sink_send_unexpected_error flush_id=${payload.flush_id} source=${this.source} entry_count=${chunk.entries.length}`,
            )
          }
        }
      }
    }

    this.flushChain = this.flushChain.then(run, run)
    await this.flushChain
  }

  async finishInvocation(): Promise<void> {
    ACTIVE_DUAL_WRITE_RECORDERS.delete(this)
    this.invocationFinished = true
    await this.flush({ useBudgetMarker: false })
    await this.settleCoalescedMarkers()
    this.sink.enterBackgroundPhase?.()
  }
}

// ── D1Database / D1DatabaseSession / D1PreparedStatement Proxy (SPEC §3.3, §10-2) ──

export const LEARNING_MIRROR_INNER_STATEMENT_SYMBOL = Symbol.for('stockvision.learning_mirror.inner_statement')
const INNER_STATEMENT = LEARNING_MIRROR_INNER_STATEMENT_SYMBOL
const ACTIVE_DUAL_WRITE_RECORDERS = new Set<LearningMirrorRecorder>()
const REST_D1_PRIOR_UNKNOWN_STATE = new WeakMap<object, { epoch: number }>()

/**
 * CR r1 F4 (node-runner RestD1Database): observe `postJsonWithOutcome`'s exact
 * `priorAttemptUnknown` flag on a `RestD1Database` instance when dual-write is ON,
 * without modifying `cloudflareRestBindings.ts` (preserving `identity=reuse`).
 */
function attachRestD1PriorUnknownObserver(db: unknown): void {
  if (!db || typeof db !== 'object') return
  if (REST_D1_PRIOR_UNKNOWN_STATE.has(db)) return
  const candidate = db as {
    baseUrl?: unknown
    postJsonWithOutcome?: (url: string, body: Record<string, unknown>) => Promise<{ data?: unknown; priorAttemptUnknown?: boolean }>
  }
  if (typeof candidate.baseUrl !== 'string' || typeof candidate.postJsonWithOutcome !== 'function') return
  const state = { epoch: 0 }
  REST_D1_PRIOR_UNKNOWN_STATE.set(db, state)
  const original = candidate.postJsonWithOutcome.bind(db)
  candidate.postJsonWithOutcome = async (url: string, body: Record<string, unknown>) => {
    const res = await original(url, body)
    if (res && res.priorAttemptUnknown === true) {
      state.epoch += 1
    }
    return res
  }
}

function readRestD1PriorUnknownEpoch(db: unknown): number {
  if (!db || typeof db !== 'object') return 0
  return REST_D1_PRIOR_UNKNOWN_STATE.get(db)?.epoch ?? 0
}

const FORBIDDEN_ROW_IMAGE_PREFIXES = ['pg_', 'sqlite_', '_cf_'] as const

function isSafeRowImageIdent(name: string, allowSystemPrefix = false): boolean {
  if (typeof name !== 'string' || !VALID_IDENTIFIER_RE.test(name)) return false
  if (!allowSystemPrefix) {
    const lower = name.toLowerCase()
    for (const prefix of FORBIDDEN_ROW_IMAGE_PREFIXES) {
      if (lower.startsWith(prefix)) return false
    }
  }
  return true
}

function validateRowImageSpec(spec: RowImageMirrorSpec): RowImageMirrorSpec {
  if (spec.op !== 'insert' && spec.op !== 'update' && spec.op !== 'delete') {
    throw new Error(`Unsupported row_image op: ${String(spec.op)}`)
  }
  if (!isSafeRowImageIdent(spec.table, false)) {
    throw new Error(`Unsafe row_image table identifier: ${String(spec.table)}`)
  }
  if (!Array.isArray(spec.pk) || spec.pk.length === 0) {
    throw new Error('row_image spec requires non-empty pk columns')
  }
  for (const col of spec.pk) {
    if (!isSafeRowImageIdent(col, true)) {
      throw new Error(`Unsafe row_image pk identifier: ${String(col)}`)
    }
  }
  if (!Array.isArray(spec.columns)) {
    throw new Error('row_image spec requires columns array')
  }
  for (const col of spec.columns) {
    if (!isSafeRowImageIdent(col, true)) {
      throw new Error(`Unsafe row_image column identifier: ${String(col)}`)
    }
  }
  if (spec.op === 'delete' && spec.columns.length > 0) {
    throw new Error('row_image delete spec must have empty columns')
  }
  if ((spec.op === 'insert' || spec.op === 'update') && spec.columns.length === 0) {
    throw new Error(`row_image ${spec.op} spec requires non-empty columns`)
  }
  let normalizedConflictKeys: string[] | undefined
  if (spec.conflictKeys !== undefined) {
    if (spec.op !== 'insert') {
      throw new Error('row_image conflictKeys is only valid for op=insert')
    }
    if (!Array.isArray(spec.conflictKeys) || spec.conflictKeys.length === 0) {
      throw new Error('row_image conflictKeys must be a non-empty array when provided')
    }
    const available = new Set([...spec.pk, ...spec.columns])
    for (const col of spec.conflictKeys) {
      if (!isSafeRowImageIdent(col, true)) {
        throw new Error(`Unsafe row_image conflictKey identifier: ${String(col)}`)
      }
      if (!available.has(col)) {
        throw new Error(`row_image conflictKey ${col} must be included in pk or columns`)
      }
    }
    normalizedConflictKeys = [...spec.conflictKeys]
  }
  let normalizedExtraReturningColumns: string[] | undefined
  if (spec.extraReturningColumns !== undefined) {
    if (!Array.isArray(spec.extraReturningColumns)) {
      throw new Error('row_image extraReturningColumns must be an array when provided')
    }
    for (const col of spec.extraReturningColumns) {
      if (!isSafeRowImageIdent(col, true)) {
        throw new Error(`Unsafe row_image extraReturningColumn identifier: ${String(col)}`)
      }
    }
    if (spec.extraReturningColumns.length > 0) {
      normalizedExtraReturningColumns = [...spec.extraReturningColumns]
    }
  }
  return {
    op: spec.op,
    table: spec.table,
    pk: [...spec.pk],
    columns: [...spec.columns],
    ...(normalizedConflictKeys ? { conflictKeys: normalizedConflictKeys } : {}),
    ...(normalizedExtraReturningColumns
      ? { extraReturningColumns: normalizedExtraReturningColumns }
      : {}),
  }
}

export function buildRowImageReturningSql(sql: string, spec: RowImageMirrorSpec): string {
  const valid = validateRowImageSpec(spec)
  let base = sql.trimEnd()
  if (base.endsWith(';')) base = base.slice(0, -1).trimEnd()
  if (/\bRETURNING\b/i.test(base)) return base
  const retCols =
    valid.op === 'delete'
      ? Array.from(new Set([...valid.pk, ...(valid.extraReturningColumns ?? [])]))
      : Array.from(
          new Set([
            ...valid.pk,
            ...(valid.conflictKeys ?? []),
            ...valid.columns,
            ...(valid.extraReturningColumns ?? []),
          ]),
        )
  const quoted = retCols.map((c) => `"${c}"`).join(', ')
  return `${base} RETURNING ${quoted}`
}

function normalizeRowImageRows(rawResults: unknown): Record<string, unknown>[] {
  if (!Array.isArray(rawResults)) return []
  const out: Record<string, unknown>[] = []
  for (const item of rawResults) {
    if (!item || typeof item !== 'object' || Array.isArray(item)) continue
    const rec: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(item as Record<string, unknown>)) {
      rec[k] = normalizeLearningMirrorParam(v)
    }
    out.push(rec)
  }
  return out
}

function sanitizeReturningCallerResult<T>(
  result: D1Result<T>,
  capturedCount: number,
  originalHadReturning: boolean,
): D1Result<T> {
  const metaRec =
    result && typeof result === 'object' && result.meta && typeof result.meta === 'object'
      ? (result.meta as Record<string, unknown>)
      : {}
  const rawChanges = metaRec.changes
  const effectiveChanges =
    typeof rawChanges === 'number' && Number.isFinite(rawChanges) && rawChanges > 0
      ? rawChanges
      : capturedCount
  if (originalHadReturning) {
    return result
  }
  return {
    ...result,
    results: [] as T[],
    meta: {
      ...metaRec,
      changes: effectiveChanges,
      changed_db: Boolean(metaRec.changed_db) || capturedCount > 0,
    } as D1Result<T>['meta'],
  }
}

interface WrappedStatementState {
  statement: D1PreparedStatement
  rawDb: Pick<D1Database, 'prepare'>
  sql: string
  params: unknown[]
  recorder: LearningMirrorRecorder
  rowImageSpec: RowImageMirrorSpec | null
}

type MirrorWrappedStatement = D1PreparedStatement & {
  [INNER_STATEMENT]: WrappedStatementState
}

/**
 * Mark a prepared statement for same-time `RETURNING` row-image dual-write (SPEC 12/25).
 *
 * CRITICAL INVARIANT:
 * - When dual-write is OFF (`db` is not wrapped by `createLearningMirrorD1`), this function
 *   returns `stmt` completely untouched — zero proxy, zero SQL modification.
 * - When dual-write is ON, mutates `inner.rowImageSpec` IN PLACE and returns the exact caller
 *   `stmt` unchanged so outer wrappers (`createPacedLearningD1`, `postVerifyTaskCheckpoint` Proxy)
 *   remain 100% intact (CR r1 F1).
 * - If dual-write is active (`ACTIVE_DUAL_WRITE_RECORDERS.size > 0`) yet `INNER_STATEMENT` is
 *   missing (e.g., an uninstrumented D1 wrapper stripped it), logs a safe warning and marks
 *   `unmirrored_context` instead of silently dropping the marker.
 */
export function markRowImageStatement<T extends D1PreparedStatement>(
  stmt: T,
  spec: RowImageMirrorSpec,
): T {
  const inner = (stmt as unknown as MirrorWrappedStatement | null | undefined)?.[INNER_STATEMENT]
  if (!inner) {
    if (ACTIVE_DUAL_WRITE_RECORDERS.size > 0) {
      const safeTable = isSafeRowImageIdent(String(spec?.table ?? ''), false) ? String(spec.table) : 'unknown'
      const safeOp = spec?.op === 'insert' || spec?.op === 'update' || spec?.op === 'delete' ? spec.op : 'unknown'
      for (const active of ACTIVE_DUAL_WRITE_RECORDERS) {
        try {
          active.recordRowImageMarkerUnattached(safeTable, safeOp)
        } catch {
          // Never affect D1 behavior.
        }
      }
    }
    return stmt
  }
  inner.rowImageSpec = validateRowImageSpec(spec)
  return stmt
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

function detectRowImageChangesMismatch(
  result: unknown,
  returnedRowCount: number,
): { mismatch: boolean; d1Changes: number | null } {
  const rawMeta = extractD1Meta(result)
  if (rawMeta.changes !== null && rawMeta.changes !== returnedRowCount) {
    return { mismatch: true, d1Changes: rawMeta.changes }
  }
  return { mismatch: false, d1Changes: rawMeta.changes }
}

function isD1ResultFailure(result: unknown): {
  failed: boolean
  error: unknown
  priorAttemptUnknown: boolean
} {
  if (!result || typeof result !== 'object') {
    return { failed: false, error: undefined, priorAttemptUnknown: false }
  }
  const rec = result as {
    success?: unknown
    error?: unknown
    d1PriorAttemptUnknown?: unknown
    d1_prior_attempt_unknown?: unknown
  }
  const priorAttemptUnknown =
    rec.d1PriorAttemptUnknown === true || rec.d1_prior_attempt_unknown === true
  if (rec.success === false) {
    return { failed: true, error: rec.error, priorAttemptUnknown }
  }
  return { failed: false, error: undefined, priorAttemptUnknown }
}

function buildD1ResultFailureError(failure: { error: unknown; priorAttemptUnknown: boolean }): unknown {
  const base = failure.error ?? 'd1_result_unsuccessful'
  if (!failure.priorAttemptUnknown) return base
  if (base && typeof base === 'object') {
    return Object.assign(Object.create(Object.getPrototypeOf(base)), base, { d1PriorAttemptUnknown: true })
  }
  return Object.assign(new Error(String(base)), { d1PriorAttemptUnknown: true })
}

function buildExecutableStatement(state: WrappedStatementState): {
  execStmt: D1PreparedStatement
  usedRowImageReturning: boolean
  originalHadReturning: boolean
} {
  if (!state.rowImageSpec) {
    return { execStmt: state.statement, usedRowImageReturning: false, originalHadReturning: false }
  }
  const originalHadReturning = /\bRETURNING\b/i.test(state.sql)
  const returningSql = buildRowImageReturningSql(state.sql, state.rowImageSpec)
  let execStmt = state.rawDb.prepare(returningSql)
  if (state.params.length > 0) {
    execStmt = execStmt.bind(...state.params)
  }
  return { execStmt, usedRowImageReturning: true, originalHadReturning }
}

function wrapPreparedStatement(
  statement: D1PreparedStatement,
  rawDb: Pick<D1Database, 'prepare'>,
  sql: string,
  params: unknown[],
  recorder: LearningMirrorRecorder,
  rowImageSpec: RowImageMirrorSpec | null = null,
): MirrorWrappedStatement {
  const state: WrappedStatementState = { statement, rawDb, sql, params, recorder, rowImageSpec }
  const sqlKind = classifyLearningSql(sql)

  return new Proxy(statement as MirrorWrappedStatement, {
    get(target, prop, receiver) {
      if (prop === INNER_STATEMENT) return state
      if (prop === 'bind') {
        return (...values: unknown[]) => {
          const bound = target.bind(...values)
          return wrapPreparedStatement(bound, rawDb, sql, [...values], recorder, state.rowImageSpec)
        }
      }
      if (prop === 'run') {
        return async <T = Record<string, unknown>>() => {
          const { execStmt, usedRowImageReturning, originalHadReturning } = buildExecutableStatement(state)
          const priorEpochBefore = usedRowImageReturning ? readRestD1PriorUnknownEpoch(state.rawDb) : 0
          let result: D1Result<T>
          try {
            result = await execStmt.run<T>()
          } catch (err) {
            if (sqlKind !== 'read') {
              await recorder.recordD1WriteError([sql], err)
            }
            throw err
          }
          if (sqlKind !== 'read') {
            const failure = isD1ResultFailure(result)
            const restRetriedAfterUnknown =
              usedRowImageReturning && readRestD1PriorUnknownEpoch(state.rawDb) > priorEpochBefore
            if (failure.failed) {
              await recorder.recordD1WriteError([sql], buildD1ResultFailureError(failure))
            } else if (usedRowImageReturning && state.rowImageSpec) {
              const rows = normalizeRowImageRows(result?.results)
              const changesCheck = detectRowImageChangesMismatch(result, rows.length)
              try {
                recorder.recordSingleRowImage(state.rowImageSpec, rows)
                if (changesCheck.mismatch && changesCheck.d1Changes !== null) {
                  recorder.recordRowImageChangesMismatch(state.rowImageSpec, changesCheck.d1Changes, rows.length)
                }
              } catch {
                // Mirror failure must never affect D1 return value.
              }
              if (failure.priorAttemptUnknown || restRetriedAfterUnknown) {
                // CR r1 F4: an earlier retry attempt had unknown commit outcome (e.g. DELETE
                // committed then disconnected, retry succeeded returning 0 rows) -> mark table_dirty.
                await recorder.recordD1WriteError(
                  [sql],
                  Object.assign(new Error('d1_row_image_prior_attempt_unknown'), { d1PriorAttemptUnknown: true }),
                )
              }
              return sanitizeReturningCallerResult(result, rows.length, originalHadReturning)
            } else {
              try {
                recorder.recordSingle(sql, params, extractD1Meta(result))
              } catch {
                // Mirror failure must never affect D1 return value.
              }
            }
          }
          return result
        }
      }
      if (prop === 'all') {
        return async <T = Record<string, unknown>>() => {
          const { execStmt, usedRowImageReturning, originalHadReturning } = buildExecutableStatement(state)
          const priorEpochBefore = usedRowImageReturning ? readRestD1PriorUnknownEpoch(state.rawDb) : 0
          let result: D1Result<T>
          try {
            result = await execStmt.all<T>()
          } catch (err) {
            if (sqlKind !== 'read') {
              await recorder.recordD1WriteError([sql], err)
            }
            throw err
          }
          if (sqlKind !== 'read') {
            const failure = isD1ResultFailure(result)
            const restRetriedAfterUnknown =
              usedRowImageReturning && readRestD1PriorUnknownEpoch(state.rawDb) > priorEpochBefore
            if (failure.failed) {
              await recorder.recordD1WriteError([sql], buildD1ResultFailureError(failure))
            } else if (usedRowImageReturning && state.rowImageSpec) {
              const rows = normalizeRowImageRows(result?.results)
              const changesCheck = detectRowImageChangesMismatch(result, rows.length)
              try {
                recorder.recordSingleRowImage(state.rowImageSpec, rows)
                if (changesCheck.mismatch && changesCheck.d1Changes !== null) {
                  recorder.recordRowImageChangesMismatch(state.rowImageSpec, changesCheck.d1Changes, rows.length)
                }
              } catch {
                // Mirror failure must never affect D1 return value.
              }
              if (failure.priorAttemptUnknown || restRetriedAfterUnknown) {
                await recorder.recordD1WriteError(
                  [sql],
                  Object.assign(new Error('d1_row_image_prior_attempt_unknown'), { d1PriorAttemptUnknown: true }),
                )
              }
              return sanitizeReturningCallerResult(result, rows.length, originalHadReturning)
            } else {
              try {
                recorder.recordSingle(sql, params, extractD1Meta(result))
              } catch {
                // Mirror failure must never affect D1 return value.
              }
            }
          }
          return result
        }
      }
      if (prop === 'first') {
        return async <T = unknown>(colName?: string) => {
          let result: T | null
          try {
            result =
              colName !== undefined
                ? await (target.first as (col: string) => Promise<T | null>)(colName)
                : await (target.first as () => Promise<T | null>)()
          } catch (err) {
            if (sqlKind !== 'read') {
              await recorder.recordD1WriteError([sql], err)
            }
            throw err
          }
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
          let result: T[]
          try {
            result =
              options !== undefined
                ? await (target.raw as (opts: { columnNames?: boolean }) => Promise<T[]>)(options)
                : await (target.raw as () => Promise<T[]>)()
          } catch (err) {
            if (sqlKind !== 'read') {
              await recorder.recordD1WriteError([sql], err)
            }
            throw err
          }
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

async function wrapBatchCall(
  target: Pick<D1Database, 'batch'>,
  statements: D1PreparedStatement[],
  recorder: LearningMirrorRecorder,
): Promise<D1Result<any>[]> {
  const states: Array<WrappedStatementState | null> = []
  const execMeta: Array<{ usedRowImageReturning: boolean; originalHadReturning: boolean }> = []
  const unwrapped: D1PreparedStatement[] = []
  let sawUnwrapped = false

  for (const stmt of statements) {
    const inner = (stmt as MirrorWrappedStatement | null | undefined)?.[INNER_STATEMENT]
    if (inner) {
      const built = buildExecutableStatement(inner)
      states.push(inner)
      execMeta.push({
        usedRowImageReturning: built.usedRowImageReturning,
        originalHadReturning: built.originalHadReturning,
      })
      unwrapped.push(built.execStmt)
    } else {
      sawUnwrapped = true
      states.push(null)
      execMeta.push({ usedRowImageReturning: false, originalHadReturning: false })
      unwrapped.push(stmt)
    }
  }

  const batchHasRowImage = execMeta.some((m) => m.usedRowImageReturning)
  const priorEpochBefore = batchHasRowImage ? readRestD1PriorUnknownEpoch(target) : 0
  let results: D1Result<any>[]
  try {
    results = await target.batch(unwrapped)
  } catch (err) {
    const writeSqls = states
      .filter((st): st is WrappedStatementState => st !== null && classifyLearningSql(st.sql) !== 'read')
      .map((st) => st.sql)
    if (writeSqls.length > 0 || sawUnwrapped) {
      await recorder.recordD1WriteError(writeSqls, err, sawUnwrapped)
    }
    throw err
  }

  const callerResults: D1Result<any>[] = Array.isArray(results) ? [...results] : []
  const unknownFailedWriteSqls: string[] = []
  try {
    if (sawUnwrapped) {
      recorder.recordUnmirroredContext('batch_unwrapped_statement')
    }
    const batchItems: Array<
      | { sql: string; params: readonly unknown[]; d1Meta: LearningMirrorD1Meta; rowImage?: undefined }
      | {
          sql: string
          params: readonly unknown[]
          d1Meta: LearningMirrorD1Meta
          rowImage: { spec: RowImageMirrorSpec; rows: readonly Record<string, unknown>[] }
        }
    > = []
    for (let i = 0; i < states.length; i += 1) {
      const st = states[i]
      if (!st) continue
      const failure = isD1ResultFailure(results[i])
      if (failure.failed) {
        if (
          classifyLearningSql(st.sql) !== 'read' &&
          classifyD1WriteErrorOutcome(buildD1ResultFailureError(failure)) === 'commit_unknown'
        ) {
          unknownFailedWriteSqls.push(st.sql)
        }
        continue
      }
      if (execMeta[i]?.usedRowImageReturning && st.rowImageSpec) {
        const rows = normalizeRowImageRows(results[i]?.results)
        const changesCheck = detectRowImageChangesMismatch(results[i], rows.length)
        callerResults[i] = sanitizeReturningCallerResult(
          results[i],
          rows.length,
          execMeta[i].originalHadReturning,
        )
        batchItems.push({
          sql: st.sql,
          params: st.params,
          d1Meta: { changes: rows.length, last_row_id: null },
          rowImage: { spec: st.rowImageSpec, rows },
        })
        if (changesCheck.mismatch && changesCheck.d1Changes !== null) {
          recorder.recordRowImageChangesMismatch(st.rowImageSpec, changesCheck.d1Changes, rows.length)
        }
        if (failure.priorAttemptUnknown || (batchHasRowImage && readRestD1PriorUnknownEpoch(target) > priorEpochBefore)) {
          // CR r1 F4: retry succeeded after an unknown-outcome attempt -> also mark table_dirty.
          unknownFailedWriteSqls.push(st.sql)
        }
        continue
      }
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

  if (unknownFailedWriteSqls.length > 0) {
    await recorder.recordD1WriteError(
      unknownFailedWriteSqls,
      Object.assign(new Error('d1_batch_item_unknown_failure'), { d1PriorAttemptUnknown: true }),
    )
  }

  return callerResults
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
          const rawSession = target as unknown as D1Database
          const stmt = rawSession.prepare(sql)
          return wrapPreparedStatement(stmt, rawSession, sql, [], recorder)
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

  ACTIVE_DUAL_WRITE_RECORDERS.add(recorder)
  attachRestD1PriorUnknownObserver(db)

  return new Proxy(db, {
    get(target, prop) {
      if (prop === 'prepare') {
        return (sql: string) => {
          const stmt = target.prepare(sql)
          return wrapPreparedStatement(stmt, target, sql, [], recorder)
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
  markerTimeoutMs?: number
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
    markerTimeoutMs: options.markerTimeoutMs,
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
    markerTimeoutMs: options.markerTimeoutMs,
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

// ── W3 Atomic fail-closed read-only detection guard (CR r1 F3 / SA ruling) ───

export interface AtomicReadOnlyDetectionOptions {
  source?: string
  /** Required OPS D1 over direct REST for outbox markers (SPEC §8.1 #6). */
  outboxDb: D1Database
  kv?: KVNamespace | null
  markerTimeoutMs?: number
  now?: () => number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
  onAlert?: (safeLine: string) => void | Promise<void>
}

export interface AtomicReadOnlyDetectionHandle {
  db: D1Database
  metrics: LearningMirrorMetrics
  recordViolation: (reason: string, sql?: string) => void
  flushPendingMarkers: () => Promise<void>
}

/**
 * Fail-closed read-only detection guard for `atomicPopulationJobMain.ts`
 * (SPEC §3.3, SECURITY_REVIEW §10-3, CR r1 F3 SA ruling):
 * - Preserves `atomic_population_read_only` (`binds_learning_db = false`,
 *   `is_read_only_on_learning = true`): NEVER binds `LEARNING_DB` and NEVER
 *   executes any write on D1.
 * - ZERO filesystem spooling.
 * - Any non-SELECT `prepare(sql)` or disallowed method (`batch`, `exec`, `dump`,
 *   etc.) schedules an ops D1 outbox `table_dirty` (`error_class='unmirrored_context'`,
 *   `source='node:atomic'`, no payload, `payload_mac=NULL`) + safe stderr alert,
 *   and synchronously throws `Error('atomic_population_read_only')`.
 */
export function createAtomicReadOnlyDetectionD1(
  opsDb: D1Database,
  options: AtomicReadOnlyDetectionOptions,
): AtomicReadOnlyDetectionHandle {
  if (!options?.outboxDb) {
    throw new Error('pg_mirror_outbox_db_required')
  }
  const source = options.source ?? 'node:atomic'
  const logger = options.logger ?? console
  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const now = options.now ?? Date.now
  const markerTimeoutMs = options.markerTimeoutMs ?? D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS
  const opsMarkerTimeoutMs = computeMarkerOpsTimeoutMs(markerTimeoutMs)
  const invocationOutboxBudget = createInvocationOutboxBudget(markerTimeoutMs)
  const pendingMarkers: Promise<void>[] = []

  const outboxOpts: OpsOutboxWriterOptions = {
    opsDb: applyMarkerBudgetClient(options.outboxDb, opsMarkerTimeoutMs),
    kv: applyMarkerBudgetClient(options.kv ?? null, Math.max(1, markerTimeoutMs - opsMarkerTimeoutMs)),
    hmacKey: null, // Atomic node never holds HMAC key and never writes payloads.
    fallbackContextTables: NODE_ATOMIC_LEARNING_WRITE_TABLES, // SPEC §11-11: S1-0 inventory (atomic = 0 tables)
    allowEmptyTables: true,
    totalTimeoutMs: markerTimeoutMs,
    invocationBudget: invocationOutboxBudget,
    now,
    logger,
    metrics,
  }

  const recordViolation = (reason: string, sql?: string): void => {
    metrics.unmirroredContextCount += 1
    // SPEC §11-11: if SQL explicitly targets a known learning table, record that table;
    // otherwise use S1-0 atomic inventory (`NODE_ATOMIC_LEARNING_WRITE_TABLES` = []) so
    // non-learning/ops violations never trigger spurious 80-table learning reconciles.
    const extracted = sql ? extractLearningTableHints(sql, WORKER_LEARNING_WRITE_TABLES) : []
    const effectiveTables =
      extracted.length > 0 ? extracted : [...NODE_ATOMIC_LEARNING_WRITE_TABLES]
    const flushId = generateFlushId(`atomic:${reason}`)
    const alertLine =
      `[pg_mirror] atomic_read_only_violation flush_id=${flushId} source=${source} ` +
      `reason=${reason} table_count=${effectiveTables.length}`
    logger.error(alertLine)

    const task = (async () => {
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
        outboxOpts,
      )
      try {
        await options.onAlert?.(alertLine)
      } catch {
        // Alert failure must never mask atomic_population_read_only.
      }
    })().catch(() => undefined)
    pendingMarkers.push(task)
  }

  const guardTarget = {
    prepare(sql: string) {
      if (!/^\s*SELECT\b/i.test(sql)) {
        recordViolation('non_select_prepare', sql)
        throw new Error('atomic_population_read_only')
      }
      return opsDb.prepare(sql)
    },
  }

  const db = new Proxy(guardTarget as unknown as D1Database, {
    get(target, prop) {
      if (prop === 'prepare') return target.prepare
      if (SAFE_NON_METHOD_PROPS.has(prop) || typeof prop === 'symbol') {
        return Reflect.get(target, prop, target)
      }
      const cleanMethod = String(prop).replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 40)
      return () => {
        recordViolation(`method_${cleanMethod}`)
        throw new Error('atomic_population_read_only')
      }
    },
  })

  return {
    db,
    metrics,
    recordViolation,
    flushPendingMarkers: async () => {
      if (pendingMarkers.length === 0) return
      const snapshot = pendingMarkers.splice(0, pendingMarkers.length)
      await Promise.allSettled(snapshot)
    },
  }
}

// Card #956 (P3 ops 956-b2, CR r1 S4): Additive PG-native SQL constants (D1 runtime untouched).
// - `octet_length(p.payload_text)` matches SQLite `LENGTH(CAST(p.payload_text AS BLOB))` UTF-8 byte count.
// - PG `last_row_id` contract: `extractD1Meta()` in this module preserves `result.meta.last_row_id`
//   on D1 writes; when wiring PG execution, any INSERT whose caller consumes `meta.last_row_id`
//   MUST include `RETURNING id` in its PG SQL (PostgreSQL does not expose `last_row_id` implicitly).
//   None of this module's own 4 `ops.pg_mirror_outbox_*` writes have an autoincrement `id` column
//   or read `last_row_id` (they key on TEXT `flush_id` / `(flush_id, part_no)`), and no other
//   INSERT in `956-b2` reads `meta.last_row_id` / `cursor.lastrowid`.
export const LEARNING_MIRROR_RECORDER_PG_SQL = {
  estimateGlobalPendingOutboxBytes: {
    statementKey: 'ops:read:678d510f1bb37108',
    pgSql: `SELECT COALESCE(SUM(octet_length(p.payload_text)), 0)::bigint AS total_bytes
  FROM ops.pg_mirror_outbox_parts_v1 p
  JOIN ops.pg_mirror_outbox_v1 o ON o.flush_id = p.flush_id
 WHERE o.state = 'pending'`,
  },
  insertOutboxHeader: {
    statementKey: 'ops:write:0a847f25c6d029da',
    pgSql: `INSERT INTO ops.pg_mirror_outbox_v1
  (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
   payload_parts, payload_mac, error_class, state, attempts, created_at)
VALUES ($1, 'learning', $2, $3, $4, $5, $6, $7, $8, $9, 'pending', 0, $10)
ON CONFLICT (flush_id) DO NOTHING`,
  },
  insertOutboxPartBatch: {
    statementKey: 'ops:write:0b8e4f66d2d9e9ad',
    pgSql: `INSERT INTO ops.pg_mirror_outbox_parts_v1
  (flush_id, part_no, payload_text)
VALUES ($1, $2, $3)
ON CONFLICT (flush_id, part_no) DO NOTHING`,
  },
  insertOutboxPartSequential: {
    statementKey: 'ops:write:f0f31f0486077258',
    pgSql: `INSERT INTO ops.pg_mirror_outbox_parts_v1
  (flush_id, part_no, payload_text)
VALUES ($1, $2, $3)
ON CONFLICT (flush_id, part_no) DO NOTHING`,
  },
  markOpsOutboxState: {
    statementKey: 'ops:write:8e33439d843ce47c',
    pgSql: `UPDATE ops.pg_mirror_outbox_v1
   SET state = $1, resolved_at = $2
 WHERE flush_id = $3 AND state = 'pending'`,
  },
} as const
