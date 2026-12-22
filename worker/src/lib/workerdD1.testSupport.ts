/**
 * Async `mf.dispatchFetch` D1 adapter for tests that require real workerd D1
 * (`meta.rows_read` billing counts or `EXPLAIN QUERY PLAN` against workerd SQLite).
 *
 * Why this exists (board#67):
 * Calling `mf.getD1Database(...)` / `mf.getKVNamespace(...)` / `mf.getR2Bucket(...)` returns
 * Miniflare's `ProxyStubHandler`, which routes every property lookup and first method call
 * through `SynchronousFetcher.fetch` (`miniflare/src/plugins/core/proxy/fetch-sync.ts:147`),
 * blocking the Node main thread in `Atomics.wait` on a `worker_threads` channel. Under CI CPU
 * contention, mismatched worker replies trip `assert(message?.id === id)` and fail the job.
 *
 * This adapter avoids `getD1Database` completely: `prepare()` and `bind()` stay pure JS in
 * Node, and terminal methods (`first`, `all`, `run`, `raw`, `batch`, `exec`, `dump`) execute
 * inside workerd via async `mf.dispatchFetch('http://localhost/__d1/<binding>', ...)`.
 *
 * Guidelines:
 * - Default to `createLocalBindings(...)` (`sqliteTestHarness.testSupport.ts`) when real D1
 *   `meta.rows_read` / workerd `EXPLAIN QUERY PLAN` is NOT needed.
 * - Use `createWorkerdBindings(...)` when real workerd D1 execution is required.
 * - Never call `mf.getD1Database(...)`, `mf.getKVNamespace(...)`, or `mf.getR2Bucket(...)`.
 */
import { Miniflare } from 'miniflare'
import { createMemoryKV, type LocalTestKVNamespace } from './sqliteTestHarness.testSupport'

export interface WorkerdBindingsOptions {
  d1Databases?: readonly string[] | Record<string, string>
  kvNamespaces?: readonly string[] | Record<string, string>
  compatibilityDate?: string
  compatibilityFlags?: string[]
}

export interface WorkerdBindings {
  mf: Miniflare
  getD1(name: string): D1Database
  getKV(name: string): LocalTestKVNamespace
  dispose(): Promise<void>
}

interface EncodedBytesParam {
  __d1_bytes: string
}

type WireParam = null | number | string | EncodedBytesParam

const WORKERD_STMT = Symbol('workerdD1Statement')

interface WorkerdStatementMeta {
  binding: string
  sql: string
  params: WireParam[]
}

interface WorkerdPreparedStatement extends D1PreparedStatement {
  [WORKERD_STMT]: WorkerdStatementMeta
}

interface WorkerdRpcResponse<T> {
  ok: boolean
  result?: T
  error?: string
}

const WORKERD_D1_SCRIPT = `
function jsonResponse(payload, status = 200) {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

function decodeParam(value) {
  if (value && typeof value === 'object' && typeof value.__d1_bytes === 'string') {
    const bin = atob(value.__d1_bytes);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  }
  return value;
}

function encodeBase64(arrayBuffer) {
  const bytes = new Uint8Array(arrayBuffer);
  let bin = '';
  const chunk = 0x8000;
  for (let i = 0; i < bytes.length; i += chunk) {
    bin += String.fromCharCode(...bytes.subarray(i, i + chunk));
  }
  return btoa(bin);
}

function buildStatement(db, sql, params) {
  const stmt = db.prepare(sql);
  if (Array.isArray(params) && params.length > 0) {
    return stmt.bind(...params.map(decodeParam));
  }
  return stmt;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.method !== 'POST' || !url.pathname.startsWith('/__d1/')) {
      return new Response(null, { status: 404 });
    }
    const binding = decodeURIComponent(url.pathname.slice('/__d1/'.length));
    const db = env[binding];
    if (!db) {
      return jsonResponse({ ok: false, error: \`D1_ERROR: D1 binding '\${binding}' not found in workerd env\` }, 404);
    }
    try {
      const body = await request.json();
      const op = body.op;
      if (op === 'first') {
        const stmt = buildStatement(db, body.sql, body.params);
        const result = body.colName !== undefined ? await stmt.first(body.colName) : await stmt.first();
        return jsonResponse({ ok: true, result });
      }
      if (op === 'all') {
        const stmt = buildStatement(db, body.sql, body.params);
        const result = await stmt.all();
        return jsonResponse({ ok: true, result });
      }
      if (op === 'run') {
        const stmt = buildStatement(db, body.sql, body.params);
        const result = await stmt.run();
        return jsonResponse({ ok: true, result });
      }
      if (op === 'raw') {
        const stmt = buildStatement(db, body.sql, body.params);
        const result = body.rawOptions !== undefined ? await stmt.raw(body.rawOptions) : await stmt.raw();
        return jsonResponse({ ok: true, result });
      }
      if (op === 'exec') {
        const result = await db.exec(body.sql);
        return jsonResponse({ ok: true, result });
      }
      if (op === 'batch') {
        const stmts = (body.statements || []).map((item) => buildStatement(db, item.sql, item.params));
        const result = await db.batch(stmts);
        return jsonResponse({ ok: true, result });
      }
      if (op === 'dump') {
        const buf = await db.dump();
        return jsonResponse({ ok: true, result: encodeBase64(buf) });
      }
      return jsonResponse({ ok: false, error: \`D1_ERROR: unsupported op '\${String(op)}'\` }, 400);
    } catch (err) {
      const message = err && typeof err === 'object' && 'message' in err ? String(err.message) : String(err);
      const causeMessage = err && typeof err === 'object' && err.cause && typeof err.cause === 'object' && 'message' in err.cause
        ? String(err.cause.message)
        : undefined;
      const fullMessage = causeMessage && !message.includes(causeMessage) ? \`\${message}: \${causeMessage}\` : message;
      return jsonResponse({ ok: false, error: fullMessage }, 400);
    }
  },
};
`

function bindingNames(spec?: readonly string[] | Record<string, string>): string[] {
  if (!spec) return []
  return Array.isArray(spec) ? [...spec] : Object.keys(spec)
}

function encodeD1Param(value: unknown): WireParam {
  if (value === undefined) {
    throw new Error("D1_TYPE_ERROR: Type 'undefined' not supported for value 'undefined'")
  }
  if (value === null) return null
  if (typeof value === 'boolean') return value ? 1 : 0
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new Error(`D1_TYPE_ERROR: Type 'number' not supported for value '${value}'`)
    }
    return value
  }
  if (typeof value === 'string') return value
  if (value instanceof Uint8Array) {
    return { __d1_bytes: Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64') }
  }
  if (value instanceof ArrayBuffer) {
    return { __d1_bytes: Buffer.from(value).toString('base64') }
  }
  if (ArrayBuffer.isView(value)) {
    return { __d1_bytes: Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('base64') }
  }
  throw new Error(`D1_TYPE_ERROR: Type '${typeof value}' not supported`)
}

function createWorkerdD1Adapter(mf: Miniflare, binding: string): D1Database {
  const endpoint = `http://localhost/__d1/${encodeURIComponent(binding)}`

  const rpc = async <T>(payload: Record<string, unknown>): Promise<T> => {
    const response = await mf.dispatchFetch(endpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(payload),
    })
    const data = (await response.json()) as WorkerdRpcResponse<T>
    if (!data.ok) {
      throw new Error(data.error ?? 'D1_ERROR: unknown workerd RPC error')
    }
    return data.result as T
  }

  const makeStatement = (sql: string, params: WireParam[] = []): WorkerdPreparedStatement => {
    const stmt = {
      [WORKERD_STMT]: { binding, sql, params },
      bind(...values: unknown[]): D1PreparedStatement {
        const encoded = values.map(encodeD1Param)
        return makeStatement(sql, encoded)
      },
      async first<T = Record<string, unknown>>(colName?: string): Promise<T | null> {
        const payload: Record<string, unknown> = { op: 'first', sql, params }
        if (colName !== undefined) payload.colName = colName
        const result = await rpc<T | null | undefined>(payload)
        return result === undefined ? null : result
      },
      async all<T = Record<string, unknown>>(): Promise<D1Result<T>> {
        return rpc<D1Result<T>>({ op: 'all', sql, params })
      },
      async run<T = Record<string, unknown>>(): Promise<D1Result<T>> {
        return rpc<D1Result<T>>({ op: 'run', sql, params })
      },
      async raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]> {
        const payload: Record<string, unknown> = { op: 'raw', sql, params }
        if (options !== undefined) payload.rawOptions = options
        return rpc<T[]>(payload)
      },
    }
    return stmt as unknown as WorkerdPreparedStatement
  }

  const adapter = {
    prepare(query: string): D1PreparedStatement {
      return makeStatement(query)
    },
    async batch<T = Record<string, unknown>>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      if (statements.length === 0) return []
      const wireStatements = statements.map((stmt) => {
        const meta = (stmt as Partial<WorkerdPreparedStatement>)[WORKERD_STMT]
        if (!meta) {
          throw new Error(`D1_ERROR: batch() only accepts statements prepared by workerdD1 adapter '${binding}'`)
        }
        if (meta.binding !== binding) {
          throw new Error(`D1_ERROR: batch() statement belongs to '${meta.binding}', expected '${binding}'`)
        }
        return { sql: meta.sql, params: meta.params }
      })
      return rpc<D1Result<T>[]>({ op: 'batch', statements: wireStatements })
    },
    async exec(query: string): Promise<D1ExecResult> {
      return rpc<D1ExecResult>({ op: 'exec', sql: query })
    },
    async dump(): Promise<ArrayBuffer> {
      const b64 = await rpc<string>({ op: 'dump' })
      const buf = Buffer.from(b64, 'base64')
      return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength)
    },
  }
  return adapter as unknown as D1Database
}

export function createWorkerdBindings(options: WorkerdBindingsOptions): WorkerdBindings {
  const d1Names = bindingNames(options.d1Databases)
  const kvNames = bindingNames(options.kvNamespaces)
  const d1Config = options.d1Databases
    ? Array.isArray(options.d1Databases)
      ? [...options.d1Databases]
      : { ...options.d1Databases }
    : undefined

  const mf = new Miniflare({
    modules: true,
    script: WORKERD_D1_SCRIPT,
    ...(options.compatibilityDate ? { compatibilityDate: options.compatibilityDate } : {}),
    ...(options.compatibilityFlags ? { compatibilityFlags: options.compatibilityFlags } : {}),
    ...(d1Config ? { d1Databases: d1Config } : {}),
  })

  try {
    const d1s = new Map<string, D1Database>()
    for (const name of d1Names) {
      d1s.set(name, createWorkerdD1Adapter(mf, name))
    }
    const kvs = new Map<string, LocalTestKVNamespace>()
    for (const name of kvNames) {
      kvs.set(name, createMemoryKV())
    }
    return {
      mf,
      getD1(name: string): D1Database {
        const db = d1s.get(name)
        if (!db) throw new Error(`D1 binding '${name}' not configured in createWorkerdBindings`)
        return db
      },
      getKV(name: string): LocalTestKVNamespace {
        const kv = kvs.get(name)
        if (!kv) throw new Error(`KV binding '${name}' not configured in createWorkerdBindings`)
        return kv
      },
      dispose: () => mf.dispose(),
    }
  } catch (error) {
    void mf.dispose()
    throw error
  }
}
