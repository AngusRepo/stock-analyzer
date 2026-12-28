/**
 * Shared in-process D1 / KV / R2 test harness backed by Node 22 built-in `node:sqlite` (`DatabaseSync`).
 *
 * Why this exists (board#776):
 * Spawning Miniflare + workerd solely to borrow SQLite D1 / KV / R2 opens hundreds of loopback
 * TCP connections per test file (every `.prepare()`, `.bind`, `.run()`, `.all()`, `.first()`
 * crosses Miniflare's HTTP proxy and `SynchronousFetcher` worker thread), exhausting the host
 * ephemeral port table (`EADDRNOTAVAIL` -> `TypeError: fetch failed`) and triggering
 * `assert(message?.id === id)` / timeout hangs under `--test-concurrency=8`.
 *
 * Guidelines for new tests:
 * - Default to `createLocalBindings(...)` from this harness for D1 / KV / R2 unit & route tests.
 * - When real workerd D1 (`meta.rows_read` billing counts or workerd `EXPLAIN QUERY PLAN`) is
 *   required, use `createWorkerdBindings(...)` (`workerdD1.testSupport.ts`, async `dispatchFetch`)
 *   and NEVER call `mf.getD1Database(...)` / `mf.getKVNamespace(...)` / `mf.getR2Bucket(...)`
 *   in Node (board#67: Miniflare's `SynchronousFetcher` proxy trips `assert(message?.id === id)`
 *   under CI CPU contention). Always wrap setup in `try / catch { await wb.dispose(); throw err }`.
 */
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'

const MAX_D1_BOUND_PARAMS = 100
const MAX_D1_LIKE_GLOB_PATTERN_BYTES = 50

/**
 * Exact set of SQLite scalar/aggregate/window functions allowed by Cloudflare D1 / Miniflare
 * (verified by `sqliteTestHarness.test.ts` against real Miniflare `pragma_function_list`).
 * Any function exposed by `node:sqlite` outside this allowlist is rejected to match D1's authorizer.
 */
export const D1_ALLOWED_SQL_FUNCTIONS: ReadonlySet<string> = new Set([
  '->',
  '->>',
  'abs',
  'acos',
  'acosh',
  'asin',
  'asinh',
  'atan',
  'atan2',
  'atanh',
  'avg',
  'bm25',
  'ceil',
  'changes',
  'char',
  'coalesce',
  'concat',
  'concat_ws',
  'cos',
  'cosh',
  'count',
  'cume_dist',
  'current_date',
  'current_time',
  'current_timestamp',
  'date',
  'datetime',
  'degrees',
  'dense_rank',
  'exp',
  'first_value',
  'floor',
  'format',
  'glob',
  'group_concat',
  'hex',
  'highlight',
  'ifnull',
  'iif',
  'instr',
  'json',
  'json_array',
  'json_array_length',
  'json_extract',
  'json_group_array',
  'json_group_object',
  'json_insert',
  'json_object',
  'json_patch',
  'json_quote',
  'json_remove',
  'json_replace',
  'json_set',
  'json_type',
  'json_valid',
  'jsonb',
  'jsonb_array',
  'jsonb_extract',
  'jsonb_group_array',
  'jsonb_group_object',
  'jsonb_insert',
  'jsonb_object',
  'jsonb_patch',
  'jsonb_remove',
  'jsonb_replace',
  'jsonb_set',
  'julianday',
  'lag',
  'last_insert_rowid',
  'last_value',
  'lead',
  'length',
  'like',
  'likelihood',
  'likely',
  'ln',
  'log',
  'log2',
  'lower',
  'ltrim',
  'match',
  'max',
  'min',
  'mod',
  'nth_value',
  'ntile',
  'nullif',
  'octet_length',
  'percent_rank',
  'pi',
  'pow',
  'printf',
  'quote',
  'radians',
  'random',
  'randomblob',
  'rank',
  'replace',
  'round',
  'row_number',
  'rtrim',
  'sign',
  'sin',
  'sinh',
  'snippet',
  'sqrt',
  'strftime',
  'string_agg',
  'substr',
  'substring',
  'sum',
  'tan',
  'tanh',
  'time',
  'timediff',
  'total',
  'total_changes',
  'trim',
  'trunc',
  'typeof',
  'unhex',
  'unicode',
  'unixepoch',
  'unlikely',
  'upper',
  'zeroblob',
])

const EXTRA_KNOWN_DISALLOWED_SQL_FUNCTIONS = [
  'load_extension',
  'fts3_tokenizer',
  'sqlite_log',
  'sqlite_offset',
  'icu_load_collation',
]

let cachedNodeSqliteKnownFunctions: ReadonlySet<string> | null = null

function getNodeSqliteKnownFunctions(): ReadonlySet<string> {
  if (cachedNodeSqliteKnownFunctions) return cachedNodeSqliteKnownFunctions
  const known = new Set<string>(EXTRA_KNOWN_DISALLOWED_SQL_FUNCTIONS)
  const probe = new DatabaseSync(':memory:')
  try {
    const rows = probe
      .prepare("SELECT DISTINCT lower(name) AS name FROM pragma_function_list WHERE type IN ('s', 'a', 'w')")
      .all() as Array<{ name: string }>
    for (const row of rows) {
      if (row.name) known.add(row.name.toLowerCase())
    }
  } finally {
    probe.close()
  }
  cachedNodeSqliteKnownFunctions = known
  return known
}

const SQL_FUNCTION_CALL_RE =
  /(?:"((?:[^"]|"")+)"|`((?:[^`]|``)+)`|\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*))\s*\(/g
const DDL_TARGET_KEYWORDS = new Set(['table', 'into', 'references', 'view', 'trigger'])

function stripSqlCommentsAndStrings(sql: string): string {
  let out = ''
  let i = 0
  while (i < sql.length) {
    const ch = sql[i]
    if (ch === '-' && sql[i + 1] === '-') {
      const nl = sql.indexOf('\n', i + 2)
      i = nl < 0 ? sql.length : nl + 1
      out += ' '
      continue
    }
    if (ch === '/' && sql[i + 1] === '*') {
      const end = sql.indexOf('*/', i + 2)
      i = end < 0 ? sql.length : end + 2
      out += ' '
      continue
    }
    if (ch === "'") {
      i++
      while (i < sql.length) {
        if (sql[i] === "'" && sql[i + 1] === "'") {
          i += 2
          continue
        }
        if (sql[i] === "'") {
          i++
          break
        }
        i++
      }
      out += "''"
      continue
    }
    out += ch
    i++
  }
  return out
}

function assertD1AuthorizedFunctions(sql: string): void {
  const cleaned = stripSqlCommentsAndStrings(sql)
  const known = getNodeSqliteKnownFunctions()
  SQL_FUNCTION_CALL_RE.lastIndex = 0
  let match: RegExpExecArray | null
  while ((match = SQL_FUNCTION_CALL_RE.exec(cleaned)) !== null) {
    const rawName =
      match[1] !== undefined
        ? match[1].replace(/""/g, '"')
        : match[2] !== undefined
          ? match[2].replace(/``/g, '`')
          : match[3] !== undefined
            ? match[3]
            : match[4]
    if (!rawName) continue
    const fn = rawName.toLowerCase()
    if (!known.has(fn) || D1_ALLOWED_SQL_FUNCTIONS.has(fn)) continue
    const before = cleaned.slice(0, match.index).trimEnd()
    const prevWord = /([A-Za-z_][A-Za-z0-9_]*)$/.exec(before)?.[1]?.toLowerCase()
    if (prevWord && DDL_TARGET_KEYWORDS.has(prevWord)) continue
    throw new Error(`D1_ERROR: not authorized to use function: ${fn}: SQLITE_ERROR`)
  }
}

function toAsciiLower(s: string): string {
  return s.replace(/[A-Z]/g, (ch) => String.fromCharCode(ch.charCodeAt(0) + 32))
}

function escapeRegexChar(ch: string): string {
  return ch.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

function matchSqliteLike(patternRaw: unknown, subjectRaw: unknown, escapeRaw?: unknown): number | null {
  if (patternRaw === null || patternRaw === undefined || subjectRaw === null || subjectRaw === undefined) {
    return null
  }
  const pattern = String(patternRaw)
  if (Buffer.byteLength(pattern, 'utf8') > MAX_D1_LIKE_GLOB_PATTERN_BYTES) {
    throw new Error('D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR')
  }
  let escChar: string | null = null
  if (escapeRaw !== undefined) {
    if (escapeRaw === null) return null
    const escStr = String(escapeRaw)
    if ([...escStr].length !== 1) {
      throw new Error('D1_ERROR: ESCAPE expression must be a single character: SQLITE_ERROR')
    }
    escChar = toAsciiLower(escStr)
  }

  const patChars = Array.from(toAsciiLower(pattern))
  const subjLower = toAsciiLower(String(subjectRaw))
  let re = '^'
  for (let i = 0; i < patChars.length; i++) {
    const ch = patChars[i]
    if (escChar !== null && ch === escChar) {
      if (i + 1 < patChars.length) {
        re += escapeRegexChar(patChars[++i])
      } else {
        re += escapeRegexChar(ch)
      }
    } else if (ch === '%') {
      re += '[\\s\\S]*'
    } else if (ch === '_') {
      re += '[\\s\\S]'
    } else {
      re += escapeRegexChar(ch)
    }
  }
  re += '$'
  return new RegExp(re, 'u').test(subjLower) ? 1 : 0
}

function matchSqliteGlob(patternRaw: unknown, subjectRaw: unknown): number | null {
  if (patternRaw === null || patternRaw === undefined || subjectRaw === null || subjectRaw === undefined) {
    return null
  }
  const pattern = String(patternRaw)
  if (Buffer.byteLength(pattern, 'utf8') > MAX_D1_LIKE_GLOB_PATTERN_BYTES) {
    throw new Error('D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR')
  }
  const patChars = Array.from(pattern)
  const subject = String(subjectRaw)
  let re = '^'
  for (let i = 0; i < patChars.length; i++) {
    const ch = patChars[i]
    if (ch === '*') {
      re += '[\\s\\S]*'
    } else if (ch === '?') {
      re += '[\\s\\S]'
    } else if (ch === '[') {
      let j = i + 1
      let body = ''
      if (j < patChars.length && patChars[j] === '^') {
        body += '^'
        j++
      }
      if (j < patChars.length && patChars[j] === ']') {
        body += '\\]'
        j++
      }
      while (j < patChars.length && patChars[j] !== ']') {
        const c = patChars[j]
        body += c === '\\' ? '\\\\' : c
        j++
      }
      if (j < patChars.length && patChars[j] === ']') {
        re += `[${body}]`
        i = j
      } else {
        re += '\\['
      }
    } else {
      re += escapeRegexChar(ch)
    }
  }
  re += '$'
  return new RegExp(re, 'u').test(subject) ? 1 : 0
}

function installD1SqlGuards(db: DatabaseSync): void {
  db.function('like', { deterministic: true, varargs: true }, (...args: SQLInputValue[]) => {
    if (args.length === 2) return matchSqliteLike(args[0], args[1])
    if (args.length === 3) return matchSqliteLike(args[0], args[1], args[2])
    throw new Error(`D1_ERROR: wrong number of arguments to function like(): SQLITE_ERROR`)
  })
  db.function('glob', { deterministic: true }, (pattern: SQLInputValue, subject: SQLInputValue) =>
    matchSqliteGlob(pattern, subject),
  )
}

function normalizeD1Param(value: unknown): SQLInputValue {
  if (value === undefined) {
    throw new Error("D1_TYPE_ERROR: Type 'undefined' not supported for value 'undefined'")
  }
  if (value === null) return null
  if (typeof value === 'boolean') return value ? 1 : 0
  if (typeof value === 'number' || typeof value === 'string' || typeof value === 'bigint') {
    return value
  }
  if (value instanceof Uint8Array) return value
  if (value instanceof ArrayBuffer) return new Uint8Array(value)
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
  }
  throw new Error(`D1_TYPE_ERROR: Type '${typeof value}' not supported`)
}

function toPlainRow<T>(row: T): T {
  return row && typeof row === 'object' ? ({ ...(row as Record<string, unknown>) } as T) : row
}

function wrapSqliteError(err: unknown): Error {
  if (
    err instanceof Error &&
    (err.message.startsWith('D1_ERROR:') ||
      err.message.startsWith('D1_TYPE_ERROR:') ||
      err.message.startsWith('D1_COLUMN_NOTFOUND:'))
  ) {
    return err
  }
  const msg = err instanceof Error ? err.message : String(err)
  if (msg.includes('D1_ERROR:')) {
    return new Error(msg.slice(msg.indexOf('D1_ERROR:')), { cause: err })
  }
  return new Error(`D1_ERROR: ${msg}`, { cause: err })
}

type InternalStatement = {
  __sql: string
  __params: unknown[]
  bind(...values: unknown[]): D1PreparedStatement
  first<T = unknown>(colName?: string): Promise<T | null>
  run<T = Record<string, unknown>>(): Promise<D1Result<T>>
  all<T = Record<string, unknown>>(): Promise<D1Result<T>>
  raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]>
}

function isSelectLike(sql: string): boolean {
  const head = sql.replace(/^(?:\s|--[^\n]*\n|\/\*[\s\S]*?\*\/)+/g, '').trimStart()
  return /^(?:SELECT|PRAGMA|EXPLAIN|VALUES)\b/i.test(head) ||
    (/^WITH\b/i.test(head) && !/\b(?:INSERT|UPDATE|DELETE)\b/i.test(head))
}

function hasReturning(sql: string): boolean {
  return /\bRETURNING\b/i.test(sql)
}

export interface LocalTestD1PreparedStatement {
  bind(...values: unknown[]): LocalTestD1PreparedStatement
  first<T = Record<string, any>>(colName?: string): Promise<T | null>
  run<T = Record<string, any>>(): Promise<D1Result<T>>
  all<T = Record<string, any>>(): Promise<D1Result<T>>
  raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]>
}

export interface LocalTestD1Database extends Omit<D1Database, 'prepare' | 'batch'> {
  prepare(query: string): LocalTestD1PreparedStatement
  batch<T = Record<string, any>>(statements: Array<D1PreparedStatement | LocalTestD1PreparedStatement>): Promise<D1Result<T>[]>
  exec(query: string): Promise<D1ExecResult>
  dump(): Promise<ArrayBuffer>
}

export interface LocalTestKVNamespace extends KVNamespace {
  getWithMetadata<T = unknown, M = unknown>(
    key: string,
    options?: string | { type?: string },
  ): Promise<{ value: T | null; metadata: M | null; cacheStatus: string | null }>
}

export interface LocalTestR2ObjectHead {
  key: string
  size: number
  etag: string
  httpEtag: string
  uploaded: Date
  httpMetadata: Record<string, string>
  customMetadata: Record<string, string>
}

export interface LocalTestR2ObjectBody extends LocalTestR2ObjectHead {
  body: ReadableStream
  bodyUsed: boolean
  text(): Promise<string>
  json<T = unknown>(): Promise<T>
  arrayBuffer(): Promise<ArrayBuffer>
  bytes(): Promise<Uint8Array>
  blob(): Promise<Blob>
}

export interface LocalTestR2Bucket {
  put(
    key: string,
    value: string | ArrayBuffer | ArrayBufferView | Blob | ReadableStream | null,
    options?: { httpMetadata?: Record<string, string>; customMetadata?: Record<string, string> },
  ): Promise<LocalTestR2ObjectHead>
  get(key: string): Promise<LocalTestR2ObjectBody | null>
  head(key: string): Promise<LocalTestR2ObjectHead | null>
  delete(keys: string | string[]): Promise<void>
  list(options?: { prefix?: string; limit?: number; cursor?: string }): Promise<{
    objects: LocalTestR2ObjectHead[]
    truncated: boolean
    cursor?: string
    delimitedPrefixes: string[]
  }>
}

export function createSqliteD1(db: DatabaseSync): LocalTestD1Database {
  installD1SqlGuards(db)
  let savepointSeq = 0

  const executeStatement = (sql: string, rawParams: unknown[], mode: 'all' | 'run' | 'first' | 'raw', colName?: string, rawOpts?: { columnNames?: boolean }) => {
    assertD1AuthorizedFunctions(sql)
    const params = rawParams.map(normalizeD1Param)
    if (params.length > MAX_D1_BOUND_PARAMS) {
      throw new Error(`D1_ERROR: too many SQL variables (${params.length} > ${MAX_D1_BOUND_PARAMS}): SQLITE_ERROR`)
    }
    try {
      const stmt = db.prepare(sql)
      if (mode === 'raw') {
        const rows = stmt.all(...params) as Array<Record<string, unknown>>
        const colNames = stmt.columns().map((c) => c.name)
        const tuples = rows.map((row) => colNames.map((name) => row[name]))
        return rawOpts?.columnNames ? [colNames, ...tuples] : tuples
      }
      if (mode === 'first') {
        const row = stmt.get(...params) as Record<string, unknown> | undefined
        if (!row) return null
        if (colName !== undefined) {
          if (!(colName in row)) {
            throw new Error(`D1_COLUMN_NOTFOUND: Column not found (${colName})`)
          }
          return row[colName] ?? null
        }
        return toPlainRow(row)
      }
      if (mode === 'run') {
        if (hasReturning(sql)) {
          const rows = (stmt.all(...params) as Array<Record<string, unknown>>).map(toPlainRow)
          return {
            success: true,
            results: rows,
            meta: {
              served_by: 'sqlite-test-harness',
              duration: 0,
              changes: rows.length,
              last_row_id: 0,
              changed_db: rows.length > 0,
              size_after: 0,
              rows_read: rows.length,
              rows_written: rows.length,
            },
          }
        }
        const info = stmt.run(...params)
        const changes = Number(info.changes ?? 0)
        return {
          success: true,
          results: [],
          meta: {
            served_by: 'sqlite-test-harness',
            duration: 0,
            changes,
            last_row_id: Number(info.lastInsertRowid ?? 0),
            changed_db: changes > 0,
            size_after: 0,
            rows_read: 0,
            rows_written: changes,
          },
        }
      }
      // mode === 'all'
      if (isSelectLike(sql) || hasReturning(sql)) {
        const rows = (stmt.all(...params) as Array<Record<string, unknown>>).map(toPlainRow)
        const isReturningWrite = hasReturning(sql)
        return {
          success: true,
          results: rows,
          meta: {
            served_by: 'sqlite-test-harness',
            duration: 0,
            changes: isReturningWrite ? rows.length : 0,
            last_row_id: 0,
            changed_db: isReturningWrite ? rows.length > 0 : false,
            size_after: 0,
            rows_read: rows.length,
            rows_written: isReturningWrite ? rows.length : 0,
          },
        }
      }
      const info = stmt.run(...params)
      const changes = Number(info.changes ?? 0)
      return {
        success: true,
        results: [],
        meta: {
          served_by: 'sqlite-test-harness',
          duration: 0,
          changes,
          last_row_id: Number(info.lastInsertRowid ?? 0),
          changed_db: changes > 0,
          size_after: 0,
          rows_read: 0,
          rows_written: changes,
        },
      }
    } catch (err) {
      throw wrapSqliteError(err)
    }
  }

  const makeStatement = (sql: string, params: unknown[] = []): InternalStatement => {
    const stmt: InternalStatement = {
      __sql: sql,
      __params: params,
      bind(...values: unknown[]) {
        // Validate eagerly so bind(undefined) fails immediately like D1
        values.forEach(normalizeD1Param)
        return makeStatement(sql, values) as unknown as D1PreparedStatement
      },
      async first<T = unknown>(colName?: string): Promise<T | null> {
        return executeStatement(sql, params, 'first', colName) as T | null
      },
      async run<T = Record<string, unknown>>(): Promise<D1Result<T>> {
        return executeStatement(sql, params, 'run') as D1Result<T>
      },
      async all<T = Record<string, unknown>>(): Promise<D1Result<T>> {
        return executeStatement(sql, params, 'all') as D1Result<T>
      },
      async raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]> {
        return executeStatement(sql, params, 'raw', undefined, options) as T[]
      },
    }
    return stmt
  }

  return {
    prepare(query: string) {
      return makeStatement(query) as unknown as D1PreparedStatement
    },
    async batch<T = unknown>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      if (statements.length === 0) return []
      const sp = `d1_batch_${++savepointSeq}`
      db.exec(`SAVEPOINT ${sp}`)
      try {
        const results: D1Result<T>[] = []
        for (const rawStmt of statements) {
          const s = rawStmt as unknown as InternalStatement
          if (typeof s.__sql === 'string') {
            results.push(executeStatement(s.__sql, s.__params ?? [], 'all') as D1Result<T>)
          } else {
            results.push(await rawStmt.all<T>())
          }
        }
        db.exec(`RELEASE ${sp}`)
        return results
      } catch (err) {
        try {
          db.exec(`ROLLBACK TO ${sp}; RELEASE ${sp}`)
        } catch {
          // ignore secondary rollback failure
        }
        throw wrapSqliteError(err)
      }
    },
    async exec(query: string): Promise<D1ExecResult> {
      try {
        assertD1AuthorizedFunctions(query)
        db.exec(query)
        return { count: 1, duration: 0 }
      } catch (err) {
        throw wrapSqliteError(err)
      }
    },
    async dump(): Promise<ArrayBuffer> {
      throw new Error('D1_ERROR: dump() is not supported by sqliteTestHarness')
    },
  } as unknown as LocalTestD1Database
}

type KvEntry = {
  value: Uint8Array
  metadata: unknown | null
  expiration?: number
}

export function createMemoryKV(): LocalTestKVNamespace {
  const store = new Map<string, KvEntry>()
  const encoder = new TextEncoder()
  const decoder = new TextDecoder()

  const readEntry = (key: string): KvEntry | null => {
    const entry = store.get(key)
    if (!entry) return null
    if (entry.expiration !== undefined && Date.now() / 1000 >= entry.expiration) {
      store.delete(key)
      return null
    }
    return entry
  }

  const decodeValue = (bytes: Uint8Array, type: string): unknown => {
    if (type === 'arrayBuffer') {
      return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)
    }
    if (type === 'stream') {
      return new ReadableStream({
        start(controller) {
          controller.enqueue(bytes)
          controller.close()
        },
      })
    }
    const text = decoder.decode(bytes)
    if (type === 'json') return JSON.parse(text)
    return text
  }

  return {
    async get(key: string | string[], options?: string | { type?: string }) {
      const type = typeof options === 'string' ? options : (options?.type ?? 'text')
      if (Array.isArray(key)) {
        const out = new Map<string, unknown>()
        for (const k of key) {
          const entry = readEntry(k)
          out.set(k, entry ? decodeValue(entry.value, type) : null)
        }
        return out
      }
      const entry = readEntry(key)
      if (!entry) return null
      return decodeValue(entry.value, type)
    },
    async getWithMetadata(key: string, options?: string | { type?: string }) {
      const type = typeof options === 'string' ? options : (options?.type ?? 'text')
      const entry = readEntry(key)
      if (!entry) return { value: null, metadata: null, cacheStatus: null }
      return { value: decodeValue(entry.value, type), metadata: entry.metadata, cacheStatus: null }
    },
    async put(
      key: string,
      value: string | ArrayBuffer | ArrayBufferView | ReadableStream,
      options?: { expiration?: number; expirationTtl?: number; metadata?: unknown },
    ) {
      let bytes: Uint8Array
      if (typeof value === 'string') {
        bytes = encoder.encode(value)
      } else if (value instanceof ArrayBuffer) {
        bytes = new Uint8Array(value.slice(0))
      } else if (ArrayBuffer.isView(value)) {
        bytes = new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength))
      } else {
        const chunks: Uint8Array[] = []
        const reader = value.getReader()
        for (;;) {
          const { done, value: chunk } = await reader.read()
          if (done) break
          chunks.push(chunk instanceof Uint8Array ? chunk : encoder.encode(String(chunk)))
        }
        const total = chunks.reduce((sum, c) => sum + c.byteLength, 0)
        bytes = new Uint8Array(total)
        let offset = 0
        for (const c of chunks) {
          bytes.set(c, offset)
          offset += c.byteLength
        }
      }
      const expiration =
        options?.expiration !== undefined
          ? options.expiration
          : options?.expirationTtl !== undefined
            ? Date.now() / 1000 + options.expirationTtl
            : undefined
      store.set(key, { value: bytes, metadata: options?.metadata ?? null, expiration })
    },
    async delete(key: string) {
      store.delete(key)
    },
    async list(options?: { prefix?: string; limit?: number; cursor?: string }) {
      const prefix = options?.prefix ?? ''
      const limit = options?.limit ?? 1000
      const matching = [...store.keys()]
        .filter((k) => k.startsWith(prefix) && readEntry(k) !== null)
        .sort()
      const start = options?.cursor ? Number(options.cursor) || 0 : 0
      const slice = matching.slice(start, start + limit)
      const list_complete = start + slice.length >= matching.length
      return {
        keys: slice.map((name) => {
          const entry = store.get(name)!
          return {
            name,
            ...(entry.expiration !== undefined ? { expiration: Math.floor(entry.expiration) } : {}),
            ...(entry.metadata !== null ? { metadata: entry.metadata } : {}),
          }
        }),
        list_complete,
        ...(list_complete ? {} : { cursor: String(start + slice.length) }),
        cacheStatus: null,
      }
    },
  } as unknown as LocalTestKVNamespace
}

type R2Entry = {
  body: Uint8Array
  httpMetadata?: Record<string, string>
  customMetadata?: Record<string, string>
  uploaded: Date
}

export function createMemoryR2(): LocalTestR2Bucket {
  const store = new Map<string, R2Entry>()
  const encoder = new TextEncoder()
  const decoder = new TextDecoder()

  const toHead = (key: string, entry: R2Entry) => ({
    key,
    size: entry.body.byteLength,
    etag: `etag-${entry.body.byteLength}`,
    httpEtag: `"etag-${entry.body.byteLength}"`,
    uploaded: entry.uploaded,
    httpMetadata: entry.httpMetadata ?? {},
    customMetadata: entry.customMetadata ?? {},
  })

  return {
    async put(key: string, value: string | ArrayBuffer | ArrayBufferView | Blob | ReadableStream | null, options?: { httpMetadata?: Record<string, string>; customMetadata?: Record<string, string> }) {
      let bytes: Uint8Array
      if (value === null) {
        bytes = new Uint8Array(0)
      } else if (typeof value === 'string') {
        bytes = encoder.encode(value)
      } else if (value instanceof ArrayBuffer) {
        bytes = new Uint8Array(value.slice(0))
      } else if (ArrayBuffer.isView(value)) {
        bytes = new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength))
      } else if (typeof (value as Blob).arrayBuffer === 'function') {
        bytes = new Uint8Array(await (value as Blob).arrayBuffer())
      } else {
        const chunks: Uint8Array[] = []
        const reader = (value as ReadableStream).getReader()
        for (;;) {
          const { done, value: chunk } = await reader.read()
          if (done) break
          chunks.push(chunk instanceof Uint8Array ? chunk : encoder.encode(String(chunk)))
        }
        const total = chunks.reduce((sum, c) => sum + c.byteLength, 0)
        bytes = new Uint8Array(total)
        let offset = 0
        for (const c of chunks) {
          bytes.set(c, offset)
          offset += c.byteLength
        }
      }
      const entry: R2Entry = {
        body: bytes,
        httpMetadata: options?.httpMetadata,
        customMetadata: options?.customMetadata,
        uploaded: new Date(),
      }
      store.set(key, entry)
      return toHead(key, entry)
    },
    async get(key: string) {
      const entry = store.get(key)
      if (!entry) return null
      return {
        ...toHead(key, entry),
        body: new ReadableStream({
          start(controller) {
            controller.enqueue(entry.body)
            controller.close()
          },
        }),
        bodyUsed: false,
        async text() {
          return decoder.decode(entry.body)
        },
        async json<T = unknown>() {
          return JSON.parse(decoder.decode(entry.body)) as T
        },
        async arrayBuffer() {
          return entry.body.buffer.slice(entry.body.byteOffset, entry.body.byteOffset + entry.body.byteLength)
        },
        async bytes() {
          return new Uint8Array(entry.body)
        },
        async blob() {
          return new Blob([entry.body.buffer.slice(entry.body.byteOffset, entry.body.byteOffset + entry.body.byteLength) as ArrayBuffer])
        },
      }
    },
    async head(key: string) {
      const entry = store.get(key)
      return entry ? toHead(key, entry) : null
    },
    async delete(keys: string | string[]) {
      for (const k of Array.isArray(keys) ? keys : [keys]) store.delete(k)
    },
    async list(options?: { prefix?: string; limit?: number; cursor?: string }) {
      const prefix = options?.prefix ?? ''
      const limit = options?.limit ?? 1000
      const matching = [...store.keys()].filter((k) => k.startsWith(prefix)).sort()
      const start = options?.cursor ? Number(options.cursor) || 0 : 0
      const slice = matching.slice(start, start + limit)
      const truncated = start + slice.length < matching.length
      return {
        objects: slice.map((k) => toHead(k, store.get(k)!)),
        truncated,
        ...(truncated ? { cursor: String(start + slice.length) } : {}),
        delimitedPrefixes: [],
      }
    },
  } as unknown as LocalTestR2Bucket
}

/** Collapses DDL statements into single-line `;\n`-delimited SQL for D1 `exec()` without mangling `--` inside strings. */
export function toSingleLineExecSql(statements: readonly string[]): string {
  return statements
    .map((stmt) => {
      let out = ''
      let i = 0
      while (i < stmt.length) {
        const ch = stmt[i]
        if (ch === "'") {
          const start = i++
          while (i < stmt.length) {
            if (stmt[i] === "'" && stmt[i + 1] === "'") { i += 2; continue }
            if (stmt[i] === "'") { i++; break }
            i++
          }
          out += stmt.slice(start, i)
          continue
        }
        if (ch === '-' && stmt[i + 1] === '-') {
          const nl = stmt.indexOf('\n', i + 2)
          i = nl < 0 ? stmt.length : nl + 1
          out += ' '
          continue
        }
        out += ch === '\r' || ch === '\n' ? ' ' : ch
        i++
      }
      return out.trim().replace(/;$/, '')
    })
    .filter(Boolean)
    .join(';\n')
}

export interface LocalBindingsOptions {
  d1Databases?: readonly string[] | Record<string, string>
  kvNamespaces?: readonly string[] | Record<string, string>
  r2Buckets?: readonly string[] | Record<string, string>
}

export interface LocalBindings {
  getD1Database(name: string): Promise<LocalTestD1Database>
  getKVNamespace(name: string): Promise<LocalTestKVNamespace>
  getR2Bucket(name: string): Promise<LocalTestR2Bucket>
  dispose(): Promise<void>
}

function bindingNames(spec?: readonly string[] | Record<string, string>): string[] {
  if (!spec) return []
  return Array.isArray(spec) ? [...spec] : Object.keys(spec)
}

/**
 * Drop-in replacement for dummy-script `new Miniflare({ d1Databases, kvNamespaces, r2Buckets })`
 * in unit tests that do not exercise `workerd` runtime APIs or real D1 `meta.rows_read`.
 */
export function createLocalBindings(options: LocalBindingsOptions): LocalBindings {
  const sqls = new Map<string, DatabaseSync>()
  const d1s = new Map<string, LocalTestD1Database>()
  const kvs = new Map<string, LocalTestKVNamespace>()
  const r2s = new Map<string, LocalTestR2Bucket>()

  for (const name of bindingNames(options.d1Databases)) {
    const db = new DatabaseSync(':memory:')
    sqls.set(name, db)
    d1s.set(name, createSqliteD1(db))
  }
  for (const name of bindingNames(options.kvNamespaces)) {
    kvs.set(name, createMemoryKV())
  }
  for (const name of bindingNames(options.r2Buckets)) {
    r2s.set(name, createMemoryR2())
  }

  return {
    async getD1Database(name: string) {
      const db = d1s.get(name)
      if (!db) throw new Error(`D1 binding '${name}' not configured in createLocalBindings`)
      return db
    },
    async getKVNamespace(name: string) {
      const kv = kvs.get(name)
      if (!kv) throw new Error(`KV binding '${name}' not configured in createLocalBindings`)
      return kv
    },
    async getR2Bucket(name: string) {
      const r2 = r2s.get(name)
      if (!r2) throw new Error(`R2 binding '${name}' not configured in createLocalBindings`)
      return r2
    },
    async dispose() {
      for (const db of sqls.values()) {
        try {
          db.close()
        } catch {
          // already closed
        }
      }
      sqls.clear()
    },
  }
}
