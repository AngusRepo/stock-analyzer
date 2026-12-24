import { allocatorContractGuardEnabled } from './allocatorContractGuard'
import type {
  EvidenceArtifactManifest,
  EvidenceArtifactReader,
  EvidenceArtifactWriteInput,
  EvidenceArtifactWriter,
} from '../lib/evidenceArtifactContract'
import { sha256Text } from '../lib/datasetSnapshots'

type D1RestResponse = {
  success?: boolean
  result?: Array<{
    success?: boolean
    results?: any[] | { columns?: string[]; rows?: any[][] }
    meta?: Record<string, unknown>
    error?: string
  }>
  errors?: unknown
}

type D1RestConfig = {
  accountId: string
  databaseId: string
  apiToken: string
  maxRetries: number
  /** `undefined` uses `CLOUDFLARE_API_RATE_LIMIT_POLICY`; `null` disables 429 waiting (marker budget). */
  rateLimitPolicy?: RateLimitRetryPolicy | null
  rateLimitProcessDeadline?: RateLimitProcessDeadline
  /** Optional per-request AbortController timeout in ms (used by marker budget clients). */
  requestTimeoutMs?: number
}

type KVRestConfig = {
  accountId: string
  namespaceId: string
  apiToken: string
  maxRetries: number
  /** `undefined` uses `CLOUDFLARE_API_RATE_LIMIT_POLICY`; `null` disables 429 waiting (marker budget). */
  rateLimitPolicy?: RateLimitRetryPolicy | null
  rateLimitProcessDeadline?: RateLimitProcessDeadline
  /** Optional per-request AbortController timeout in ms (used by marker budget clients). */
  requestTimeoutMs?: number
}

export type FetchRetryOutcome = {
  /** True when at least one earlier retried attempt failed with unknown commit outcome (disconnect/timeout/5xx/408; NEVER 429). */
  priorAttemptUnknown: boolean
}

function attachPriorAttemptUnknown<T>(error: T, priorAttemptUnknown: boolean): T {
  if (priorAttemptUnknown && error && typeof error === 'object') {
    ;(error as { d1PriorAttemptUnknown?: boolean }).d1PriorAttemptUnknown = true
  }
  return error
}

function attachNonEnumerablePriorAttemptUnknown<T extends object>(target: T, priorAttemptUnknown: boolean): T {
  if (priorAttemptUnknown) {
    Object.defineProperty(target, 'd1PriorAttemptUnknown', {
      value: true,
      enumerable: false,
      configurable: true,
      writable: true,
    })
  }
  return target
}

/** 429 handling for the Cloudflare REST API (D1 / KV); 5xx keep the maxRetries backoff. */
export type RateLimitRetryPolicy = {
  /** Total sleep allowed across all 429 retries of one request. */
  budgetMs: number
  /** Cap for a single sleep, also when Retry-After asks for longer. */
  maxDelayMs: number
  /** Backoff start; a sleep is max(backoff, Retry-After) plus jitter. */
  baseDelayMs: number
  /** Upper bound of the random jitter added to every sleep. */
  jitterMs: number
  /** Hard cap on 429 retries of one request. */
  maxAttempts: number
}

/**
 * Wall-clock window for 429 waiting in the whole process, shared by every D1 / KV REST binding in it.
 * The first 429 opens it (deadlineMs = now + windowMs); afterwards a 429 only gets the short retries.
 */
export type RateLimitProcessDeadline = { windowMs: number; deadlineMs: number | null }

export function createRateLimitProcessDeadline(windowMs: number): RateLimitProcessDeadline {
  return { windowMs: Math.max(0, windowMs), deadlineMs: null }
}

type EvidenceArtifactWriterConfig = {
  workerUrl: string
  serviceToken: string
  maxRetries: number
}

const RETRYABLE_STATUS = new Set([429, 500, 502, 503, 504])
const SCREENER_ARTIFACT_DIRECT_WRITE_MAX_BYTES = 2 * 1024 * 1024
const SCREENER_ARTIFACT_CHUNK_TARGET_BYTES = 1536 * 1024
const SCREENER_ARTIFACT_CHUNK_MAX_ROWS = 5000
const SCREENER_ARTIFACT_CHUNK_SCHEMA = 'screener-funnel-evidence-chunk-v1'
const SCREENER_ARTIFACT_INDEX_SCHEMA = 'screener-funnel-evidence-index-v1'
const SCREENER_ARTIFACT_CHUNK_DOMAIN = 'screener_funnel_chunk'
const SCREENER_ARTIFACT_LOGICAL_SCHEMAS = new Set([
  'screener-funnel-evidence-v2',
  'screener-funnel-evidence-v3',
])

function utf8ByteLength(value: string): number {
  return new TextEncoder().encode(value).byteLength
}

function requiredEnv(name: string): string {
  const value = process.env[name]?.trim()
  if (!value) throw new Error(`Missing required env var: ${name}`)
  return value
}

function optionalIntEnv(name: string, fallback: number): number {
  const parsed = Number.parseInt(process.env[name] ?? '', 10)
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback
}

function requiredWorkerUrl(name: string): string {
  const raw = requiredEnv(name)
  const parsed = new URL(raw)
  const local = parsed.hostname === 'localhost' || parsed.hostname === '127.0.0.1'
  if (parsed.protocol !== 'https:' && !(local && parsed.protocol === 'http:')) {
    throw new Error(`${name} must use HTTPS outside localhost`)
  }
  parsed.pathname = parsed.pathname.replace(/\/+$/, '')
  parsed.search = ''
  parsed.hash = ''
  return parsed.toString().replace(/\/$/, '')
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function retryDelayMs(attempt: number): number {
  return Math.min(500 * (2 ** attempt), 4000) + Math.floor(Math.random() * 250)
}

// The Cloudflare API limits a token per 5-minute window and blocks it for the rest of the window once
// exceeded; a 429 is rejected before the SQL runs, so replaying a write is safe. One request may wait out
// one full window plus slack, which maxRetries=3 (~3.5 s) never did (11/10-11/12 similarity artifact miss).
export const CLOUDFLARE_API_RATE_LIMIT_POLICY: RateLimitRetryPolicy = {
  budgetMs: 330_000,
  maxDelayMs: 120_000,
  baseDelayMs: 2_000,
  jitterMs: 1_000,
  maxAttempts: 30,
}

// ml-controller/screener_job_main.py kills the node runner at SCREENER_JOB_TIMEOUT_SECONDS (default 5400 s,
// job --max-retries=0), and a normal screener run takes 358-839 s (audits/perf-evening-20261028). 429
// waiting is therefore confined to one wall-clock window of 900 s per process, opened by the first 429:
// three full 5-minute API windows however many requests wait concurrently, and the slowest observed run
// plus the whole window stays under 1800 s. After the deadline a 429 gets the former short maxRetries
// handling again, so the callers' own fail-soft paths degrade instead of the run being killed.
// s12StructureBatchJobMain (21600 s timeout) and atomicPopulationJobMain share the same per-process window.
// The window is one-shot: it never reopens, so a later storm in a long-lived process gets only short retries.
export const CLOUDFLARE_API_RATE_LIMIT_PROCESS_WINDOW_MS = 900_000
const cloudflareApiRateLimitProcessDeadline = createRateLimitProcessDeadline(CLOUDFLARE_API_RATE_LIMIT_PROCESS_WINDOW_MS)

/**
 * Retry-After as delta-seconds or IMF-fixdate (RFC 9110 10.2.3). Absent, signed, listed, unparsable,
 * zero and past values return null, so the caller falls back to its own backoff.
 */
export function parseRetryAfterMs(value: string | null | undefined, nowMs: number): number | null {
  const trimmed = value?.trim()
  if (!trimmed) return null
  let delayMs: number
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    delayMs = Math.round(Number(trimmed) * 1000)
  } else if (/^[A-Za-z]{3}, \d{2} [A-Za-z]{3} \d{4} \d{2}:\d{2}:\d{2} GMT$/.test(trimmed)) {
    delayMs = Date.parse(trimmed) - nowMs
  } else {
    return null
  }
  return Number.isFinite(delayMs) && delayMs > 0 ? delayMs : null
}

function rateLimitDelayMs(
  policy: RateLimitRetryPolicy,
  retryAfter: string | null,
  attempt: number,
  nowMs: number,
  random: () => number,
): number {
  // Same shape as ml-controller/services/d1_client.py: a tiny Retry-After cannot undercut the backoff,
  // and the jitter spreads concurrent callers released by the same window.
  const backoffMs = policy.baseDelayMs * (2 ** Math.min(attempt, 16))
  const requestedMs = Math.max(backoffMs, parseRetryAfterMs(retryAfter, nowMs) ?? 0)
  // Cap before adding the jitter, so callers held at the cap still spread out.
  return Math.max(0, Math.min(requestedMs, policy.maxDelayMs - policy.jitterMs)) + Math.floor(random() * policy.jitterMs)
}

function redactedRequestPath(url: string): string {
  try {
    return new URL(url).pathname.replace(/\/accounts\/[^/]+/, '/accounts/<id>')
  } catch {
    return '<invalid-url>'
  }
}

function firstSqlToken(sql: string): string {
  return sql.trim().replace(/^--.*(?:\r?\n|$)/, '').trim().split(/\s+/, 1)[0]?.toLowerCase() ?? ''
}

function isMutatingSql(sql: string): boolean {
  return new Set(['alter', 'create', 'delete', 'drop', 'insert', 'replace', 'truncate', 'update', 'vacuum'])
    .has(firstSqlToken(sql))
}

function noopD1Result<T>(changes = 1): D1Result<T> {
  return {
    results: [],
    success: true,
    meta: {
      changes,
      rows_written: changes,
      duration: 0,
      timings: { sql_duration_ms: 0 },
      allocator_contract_noop: true,
    },
  }
}

export async function fetchWithRetry(
  url: string,
  init: RequestInit,
  maxRetries: number,
  options: {
    rateLimit?: RateLimitRetryPolicy
    processDeadline?: RateLimitProcessDeadline
    sleep?: (ms: number) => Promise<void>
    now?: () => number
    random?: () => number
    timeoutMs?: number
    retryOutcome?: FetchRetryOutcome
  } = {},
): Promise<Response> {
  const wait = options.sleep ?? sleep
  const now = options.now ?? Date.now
  const random = options.random ?? Math.random
  const processDeadline = options.processDeadline ?? cloudflareApiRateLimitProcessDeadline
  let lastError: unknown = null
  let attempt = 0
  let rateLimitAttempts = 0
  let rateLimitSleptMs = 0
  let shortRetryLogged = false
  let priorAttemptUnknown = false
  while (true) {
    let abortTimer: ReturnType<typeof setTimeout> | null = null
    let timedOut = false
    let effectiveInit = init
    if (options.timeoutMs !== undefined && options.timeoutMs > 0) {
      const controller = new AbortController()
      const callerSignal = init.signal
      if (callerSignal) {
        if (callerSignal.aborted) {
          controller.abort(callerSignal.reason)
        } else {
          callerSignal.addEventListener('abort', () => controller.abort(callerSignal.reason), { once: true })
        }
      }
      abortTimer = setTimeout(() => {
        timedOut = true
        controller.abort()
      }, Math.max(1, Math.floor(options.timeoutMs)))
      if (typeof (abortTimer as { unref?: () => void }).unref === 'function') {
        ;(abortTimer as { unref: () => void }).unref()
      }
      effectiveInit = { ...init, signal: controller.signal }
    }
    try {
      const res = await fetch(url, effectiveInit)
      if (abortTimer !== null) {
        clearTimeout(abortTimer)
        abortTimer = null
      }
      if (res.status === 429 && options.rateLimit) {
        const policy = options.rateLimit
        const nowMs = now()
        processDeadline.deadlineMs ??= nowMs + processDeadline.windowMs
        const windowLeftMs = processDeadline.deadlineMs - nowMs
        if (windowLeftMs <= 0) {
          if (!shortRetryLogged) {
            shortRetryLogged = true
            console.warn(
              `[CloudflareRest] HTTP 429 process wait window closed path=${redactedRequestPath(url)} ` +
              `retries=${rateLimitAttempts}; short retries only`,
            )
          }
        } else {
          // Own budget, independent of maxRetries, so 429s do not eat the 5xx retries.
          // A 429 is rejected before SQL executes, so it does NOT set priorAttemptUnknown.
          const remainingMs = Math.min(policy.budgetMs - rateLimitSleptMs, windowLeftMs)
          if (rateLimitAttempts >= policy.maxAttempts || remainingMs <= 0) {
            console.warn(
              `[CloudflareRest] HTTP 429 retry budget exhausted path=${redactedRequestPath(url)} ` +
              `retries=${rateLimitAttempts} slept_ms=${rateLimitSleptMs}`,
            )
            if (options.retryOutcome) options.retryOutcome.priorAttemptUnknown = priorAttemptUnknown
            return res
          }
          const retryAfter = res.headers.get('retry-after')
          const delayMs = Math.min(rateLimitDelayMs(policy, retryAfter, rateLimitAttempts, nowMs, random), remainingMs)
          console.warn(
            `[CloudflareRest] HTTP 429 path=${redactedRequestPath(url)} retry=${rateLimitAttempts + 1} ` +
            `retry_after=${retryAfter ?? 'none'} sleep_ms=${delayMs} slept_ms=${rateLimitSleptMs}`,
          )
          await res.body?.cancel().catch(() => undefined)
          rateLimitAttempts++
          rateLimitSleptMs += delayMs
          await wait(delayMs)
          continue
        }
      }
      if (!RETRYABLE_STATUS.has(res.status) || attempt >= maxRetries) {
        if (options.retryOutcome) options.retryOutcome.priorAttemptUnknown = priorAttemptUnknown
        return res
      }
      // 5xx (and 408 if ever retried) has unknown commit outcome; 429 is rejected before SQL runs.
      if (res.status >= 500 || res.status === 408) {
        priorAttemptUnknown = true
      }
      await res.body?.cancel().catch(() => undefined)
      await wait(retryDelayMs(attempt))
    } catch (error) {
      if (abortTimer !== null) {
        clearTimeout(abortTimer)
        abortTimer = null
      }
      if (timedOut) {
        const timeoutErr = new Error('Cloudflare REST request timed out')
        timeoutErr.name = 'TimeoutError'
        lastError = timeoutErr
      } else {
        lastError = error
      }
      priorAttemptUnknown = true
      if (attempt >= maxRetries) break
      await wait(retryDelayMs(attempt))
    }
    attempt++
  }
  if (options.retryOutcome) options.retryOutcome.priorAttemptUnknown = priorAttemptUnknown
  const finalError = lastError instanceof Error ? lastError : new Error(String(lastError ?? 'fetch failed'))
  throw attachPriorAttemptUnknown(finalError, priorAttemptUnknown)
}

export class RestEvidenceArtifactWriter implements EvidenceArtifactWriter {
  constructor(private readonly config: EvidenceArtifactWriterConfig) {}

  static fromEnv(): RestEvidenceArtifactWriter {
    return new RestEvidenceArtifactWriter({
      workerUrl: requiredWorkerUrl('STOCKVISION_WORKER_URL'),
      serviceToken: requiredEnv('STOCKVISION_AUTH_TOKEN'),
      maxRetries: optionalIntEnv('ARTIFACT_WRITER_MAX_RETRIES', 3),
    })
  }

  private async post(input: EvidenceArtifactWriteInput): Promise<EvidenceArtifactManifest> {
    const response = await fetchWithRetry(
      `${this.config.workerUrl}/api/internal/evidence-artifacts/screener-funnel`,
      {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${this.config.serviceToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(input),
      },
      this.config.maxRetries,
    )
    const text = await response.text()
    if (!response.ok) {
      throw new Error(`Evidence artifact writer HTTP ${response.status}: ${text.slice(0, 300)}`)
    }
    const payload = JSON.parse(text) as { ok?: boolean; manifest?: EvidenceArtifactManifest }
    const manifest = payload.manifest
    if (
      !payload.ok
      || !manifest
      || manifest.status !== 'ready'
      || manifest.domain !== input.domain
      || manifest.schema_version !== input.schemaVersion
      || manifest.row_count !== input.rowCount
      || manifest.business_date !== input.businessDate
      || manifest.producer_run_id !== input.producerRunId
      || !manifest.artifact_id
      || !manifest.r2_key
      || !/^sha256:[a-f0-9]{64}$/i.test(manifest.checksum)
    ) {
      throw new Error(`Evidence artifact writer returned invalid manifest: ${text.slice(0, 300)}`)
    }
    return manifest
  }

  private partitionScreenerItems(items: unknown[]): unknown[][] {
    const chunks: unknown[][] = []
    let current: unknown[] = []
    let currentBytes = 0
    for (const item of items) {
      const itemBytes = utf8ByteLength(JSON.stringify(item)) + 1
      if (itemBytes > SCREENER_ARTIFACT_CHUNK_TARGET_BYTES) {
        throw new Error(`screener_funnel_item_exceeds_transport_limit:${itemBytes}`)
      }
      if (
        current.length
        && (
          current.length >= SCREENER_ARTIFACT_CHUNK_MAX_ROWS
          || currentBytes + itemBytes > SCREENER_ARTIFACT_CHUNK_TARGET_BYTES
        )
      ) {
        chunks.push(current)
        current = []
        currentBytes = 0
      }
      current.push(item)
      currentBytes += itemBytes
    }
    if (current.length) chunks.push(current)
    return chunks
  }

  private async writeChunkedScreener(
    input: EvidenceArtifactWriteInput,
    items: unknown[],
  ): Promise<EvidenceArtifactManifest> {
    const chunks = this.partitionScreenerItems(items)
    // Empty evidence rows still have explicit coverage when a large source
    // header requires chunk transport; never invent a placeholder stock.
    if (!chunks.length) chunks.push([])
    const chunkManifests: Array<Record<string, unknown>> = []
    let rowOffset = 0
    for (let index = 0; index < chunks.length; index++) {
      const chunkItems = chunks[index]
      const chunkInput: EvidenceArtifactWriteInput = {
        ...input,
        domain: SCREENER_ARTIFACT_CHUNK_DOMAIN,
        schemaVersion: SCREENER_ARTIFACT_CHUNK_SCHEMA,
        payload: {
          storage_mode: 'chunked_r2_child_v1',
          logical_domain: input.domain,
          logical_schema_version: input.schemaVersion,
          chunk_index: index,
          chunk_count: chunks.length,
          row_start: rowOffset,
          row_end_exclusive: rowOffset + chunkItems.length,
          items: chunkItems,
        },
        rowCount: chunkItems.length,
        metadata: {
          ...(input.metadata ?? {}),
          parent_producer_run_id: input.producerRunId,
          chunk_index: index,
          chunk_count: chunks.length,
        },
      }
      const serializedBytes = utf8ByteLength(JSON.stringify(chunkInput))
      if (serializedBytes > SCREENER_ARTIFACT_DIRECT_WRITE_MAX_BYTES) {
        throw new Error(`screener_funnel_chunk_exceeds_transport_limit:${serializedBytes}`)
      }
      const manifest = await this.post(chunkInput)
      chunkManifests.push({
        chunk_index: index,
        row_start: rowOffset,
        row_end_exclusive: rowOffset + chunkItems.length,
        artifact_id: manifest.artifact_id,
        r2_key: manifest.r2_key,
        checksum: manifest.checksum,
        row_count: manifest.row_count,
        byte_size: manifest.byte_size,
        schema_version: manifest.schema_version,
      })
      rowOffset += chunkItems.length
    }
    if (rowOffset !== items.length) {
      throw new Error(`screener_funnel_chunk_row_count_mismatch:${rowOffset}:${items.length}`)
    }

    const { items: _items, ...payloadHeader } = input.payload as Record<string, unknown> & { items: unknown[] }
    // Full L0 inputs are not item telemetry. Preserve them in their own stream
    // using the same verified artifact transport, not an unbounded index header.
    if (payloadHeader.atomic_strategy_source != null) {
      const json = JSON.stringify(payloadHeader.atomic_strategy_source)
      if (utf8ByteLength(json) > SCREENER_ARTIFACT_CHUNK_TARGET_BYTES / 2) {
        const fragments: string[] = []
        // At most six JSON bytes per UTF-16 code unit (including lone surrogate
        // escaping). Reassembly precedes JSON parsing, preserving exact text.
        const maxChars = Math.floor(SCREENER_ARTIFACT_CHUNK_TARGET_BYTES / 6)
        for (let offset = 0; offset < json.length; offset += maxChars) fragments.push(json.slice(offset, offset + maxChars))
        const manifests: Array<Pick<EvidenceArtifactManifest, 'artifact_id' | 'status' | 'domain' | 'business_date'
          | 'producer_run_id' | 'r2_key' | 'checksum' | 'schema_version' | 'row_count' | 'created_at'>> = []
        for (const [index, fragment] of fragments.entries()) {
          const child: EvidenceArtifactWriteInput = { ...input,
            domain: SCREENER_ARTIFACT_CHUNK_DOMAIN, schemaVersion: SCREENER_ARTIFACT_CHUNK_SCHEMA,
            rowCount: 1, payload: { storage_mode: 'chunked_r2_child_v1',
              logical_domain: input.domain, logical_schema_version: input.schemaVersion,
              collection: 'atomic_strategy_source_json_v1', chunk_index: index, chunk_count: fragments.length,
              row_start: index, row_end_exclusive: index + 1, items: [fragment] } }
          if (utf8ByteLength(JSON.stringify(child)) > SCREENER_ARTIFACT_DIRECT_WRITE_MAX_BYTES) {
            throw new Error('atomic_source_fragment_exceeds_transport_limit')
          }
          const manifest = await this.post(child)
          // Verification timestamps/retention telemetry are mutable on retry;
          // they must not change the content-addressed parent artifact identity.
          const { artifact_id, status, domain, business_date, producer_run_id, r2_key,
            checksum, schema_version, row_count, created_at } = manifest
          manifests.push({ artifact_id, status, domain, business_date, producer_run_id, r2_key,
            checksum, schema_version, row_count, created_at })
        }
        payloadHeader.atomic_strategy_source = { schema_version: 'atomic-strategy-source-chunks-v1',
          json_checksum: await sha256Text(json), byte_size: utf8ByteLength(json), fragments: manifests }
      }
    }
    const logicalPayloadChecksum = await sha256Text(JSON.stringify(input.payload))
    const parent: EvidenceArtifactWriteInput = {
      ...input,
      schemaVersion: SCREENER_ARTIFACT_INDEX_SCHEMA,
      payload: {
        storage_mode: 'chunked_r2_manifest_v1',
        logical_schema_version: input.schemaVersion,
        logical_payload_checksum: logicalPayloadChecksum,
        payload_header: payloadHeader,
        item_count: items.length,
        chunks: chunkManifests,
      },
      metadata: {
        ...(input.metadata ?? {}),
        artifact_transport: {
          mode: 'chunked_r2_manifest_v1',
          chunk_count: chunkManifests.length,
          logical_schema_version: input.schemaVersion,
        },
      },
    }
    if (utf8ByteLength(JSON.stringify(parent)) > SCREENER_ARTIFACT_DIRECT_WRITE_MAX_BYTES) {
      throw new Error('screener_funnel_index_exceeds_transport_limit')
    }
    return this.post(parent)
  }

  async write(input: EvidenceArtifactWriteInput): Promise<EvidenceArtifactManifest> {
    const items = input.domain === 'screener_funnel'
      && SCREENER_ARTIFACT_LOGICAL_SCHEMAS.has(input.schemaVersion)
      && Array.isArray(input.payload?.items)
      ? input.payload.items
      : null
    if (items && input.rowCount !== items.length) {
      throw new Error(`screener_funnel_row_count_mismatch:${input.rowCount}:${items.length}`)
    }
    const serializedBytes = utf8ByteLength(JSON.stringify(input))
    if (
      items
      && (
        items.length > SCREENER_ARTIFACT_CHUNK_MAX_ROWS
        || serializedBytes > SCREENER_ARTIFACT_DIRECT_WRITE_MAX_BYTES
      )
    ) {
      return this.writeChunkedScreener(input, items)
    }
    return this.post(input)
  }
}

export class RestEvidenceArtifactReader implements EvidenceArtifactReader {
  constructor(private readonly config: EvidenceArtifactWriterConfig) {}

  static fromEnv(): RestEvidenceArtifactReader {
    return new RestEvidenceArtifactReader({
      workerUrl: requiredWorkerUrl('STOCKVISION_WORKER_URL'),
      serviceToken: requiredEnv('STOCKVISION_AUTH_TOKEN'),
      maxRetries: optionalIntEnv('ARTIFACT_READER_MAX_RETRIES', 3),
    })
  }

  async read(r2Key: string): Promise<string | null> {
    if (!/^evidence\/class=raw_market_unreferenced\/domain=s12_research_minute_bars\//.test(r2Key)) {
      throw new Error('Evidence artifact reader rejected non-S12 key')
    }
    const response = await fetchWithRetry(
      `${this.config.workerUrl}/api/internal/evidence-artifacts/s12-research/read`,
      {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${this.config.serviceToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ r2_key: r2Key }),
      },
      this.config.maxRetries,
    )
    if (response.status === 404) return null
    const text = await response.text()
    if (!response.ok) {
      throw new Error(`Evidence artifact reader HTTP ${response.status}: ${text.slice(0, 300)}`)
    }
    const payload = JSON.parse(text) as { ok?: boolean; body?: string }
    if (!payload.ok || typeof payload.body !== 'string') {
      throw new Error('Evidence artifact reader returned invalid payload')
    }
    return payload.body
  }
}

/** Bounded raw transport for the canonical Atomic reader; no replay in Worker. */
export class RestAtomicArtifactReader implements EvidenceArtifactReader {
  constructor(private readonly config: EvidenceArtifactWriterConfig) {}

  static fromEnv(): RestAtomicArtifactReader {
    return new RestAtomicArtifactReader({ workerUrl: requiredWorkerUrl('STOCKVISION_WORKER_URL'),
      serviceToken: requiredEnv('STOCKVISION_AUTH_TOKEN'), maxRetries: optionalIntEnv('ARTIFACT_READER_MAX_RETRIES', 3) })
  }

  async read(key: string): Promise<string | null> {
    if (!/^evidence\/class=canonical_model_evidence\/domain=screener_funnel(?:_chunk)?\//.test(key))
      throw new Error('atomic_artifact_key_invalid')
    const response = await fetchWithRetry(`${this.config.workerUrl}/api/internal/evidence-artifacts/atomic-source/read`, {
      method: 'POST', headers: { Authorization: `Bearer ${this.config.serviceToken}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ r2_key: key }),
    }, this.config.maxRetries)
    if (response.status === 404) return null
    if (!response.ok) throw new Error(`atomic_artifact_read_http_${response.status}`)
    return response.text()
  }
}

class RestD1PreparedStatement implements D1PreparedStatement {
  constructor(
    private readonly db: RestD1Database,
    readonly sql: string,
    readonly params: unknown[] = [],
  ) {}

  bind(...values: unknown[]): D1PreparedStatement {
    return new RestD1PreparedStatement(this.db, this.sql, values)
  }

  async first<T = unknown>(colName?: string): Promise<T | null> {
    const result = await this.all<Record<string, unknown>>()
    const row = result.results?.[0] ?? null
    if (!row) return null
    if (colName) return ((row as Record<string, unknown>)[colName] as T) ?? null
    return row as T
  }

  async run<T = unknown>(): Promise<D1Result<T>> {
    return this.db.execute<T>(this.sql, this.params)
  }

  async all<T = unknown>(): Promise<D1Result<T>> {
    return this.db.execute<T>(this.sql, this.params)
  }

  async raw<T = unknown[]>(): Promise<T[]> {
    return this.db.executeRaw<T>(this.sql, this.params)
  }
}

function queryRows<T>(rows: any[] | { columns?: string[]; rows?: any[][] } | undefined): T[] {
  return Array.isArray(rows) ? rows as T[] : []
}

function rawRows<T>(rows: any[] | { columns?: string[]; rows?: any[][] } | undefined): T[] {
  if (Array.isArray(rows)) return rows as T[]
  return Array.isArray(rows?.rows) ? rows.rows as T[] : []
}

export class RestD1Database implements D1Database {
  private readonly baseUrl: string

  constructor(private readonly config: D1RestConfig) {
    this.baseUrl = `https://api.cloudflare.com/client/v4/accounts/${config.accountId}/d1/database/${config.databaseId}`
  }

  static fromEnv(databaseIdEnv = 'CF_D1_DB_ID'): RestD1Database {
    return new RestD1Database({
      accountId: requiredEnv('CF_ACCOUNT_ID'),
      databaseId: requiredEnv(databaseIdEnv),
      apiToken: requiredEnv('CF_API_TOKEN'),
      maxRetries: optionalIntEnv('D1_CLIENT_MAX_RETRIES', 3),
    })
  }

  /** The retired legacy binding: absent once CF_D1_DB_ID is removed from the job env. */
  static optionalFromEnv(databaseIdEnv = 'CF_D1_DB_ID'): RestD1Database | undefined {
    return String(process.env[databaseIdEnv] ?? '').trim() ? RestD1Database.fromEnv(databaseIdEnv) : undefined
  }

  /**
   * Dedicated 1-attempt, zero-retry, zero-429-sleep REST client bounded by `timeoutMs`
   * for pg_mirror ops outbox markers (SPEC 12/23 補二 #4 / CR r4 F3).
   */
  withMarkerBudget(timeoutMs = 15_000): RestD1Database {
    return new RestD1Database({
      accountId: this.config.accountId,
      databaseId: this.config.databaseId,
      apiToken: this.config.apiToken,
      maxRetries: 0,
      rateLimitPolicy: null,
      requestTimeoutMs: Math.max(1, Math.floor(timeoutMs)),
    })
  }

  prepare(query: string): D1PreparedStatement {
    return new RestD1PreparedStatement(this, query)
  }

  async batch<T = unknown>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
    if (!statements.length) return []
    if (allocatorContractGuardEnabled()) {
      console.warn(`[AllocatorContractGuard] D1 batch() no-op statements=${statements.length}`)
      return statements.map(() => noopD1Result<T>(1))
    }
    const chunkSize = Math.max(1, Math.min(optionalIntEnv('SCREENER_D1_RAW_BATCH_SIZE', 250), 500))
    const out: D1Result<T>[] = []
    let priorChunkCommitted = false
    for (let i = 0; i < statements.length; i += chunkSize) {
      const chunk = statements.slice(i, i + chunkSize)
      const payload = {
        batch: chunk.map((statement) => {
          const restStatement = statement as unknown as { sql?: string; params?: unknown[] }
          if (!restStatement.sql) {
            throw new Error('RestD1Database.batch received a non-REST prepared statement')
          }
          return { sql: restStatement.sql, params: restStatement.params ?? [] }
        }),
      }
      let data: D1RestResponse
      let priorAttemptUnknown = false
      try {
        const res = await this.postQueryWithOutcome(payload)
        data = res.data
        priorAttemptUnknown = res.priorAttemptUnknown
      } catch (error) {
        if (priorChunkCommitted) {
          attachPriorAttemptUnknown(error, true)
        }
        throw error
      }
      const results = data.result ?? []
      const effectivePriorUnknown = priorAttemptUnknown || priorChunkCommitted
      for (let idx = 0; idx < chunk.length; idx++) {
        const item = results[idx] ?? { success: false, error: 'missing D1 batch result' }
        const entry: D1Result<T> = {
          results: queryRows<T>(item.results),
          success: item.success !== false,
          meta: item.meta ?? {},
          error: item.error,
        }
        if (entry.success === false && effectivePriorUnknown) {
          attachNonEnumerablePriorAttemptUnknown(entry, true)
        }
        out.push(entry)
      }
      if (results.some((item) => item && item.success !== false)) {
        priorChunkCommitted = true
      }
    }
    return out
  }

  async exec(query: string): Promise<D1ExecResult> {
    const result = await this.execute(query, [])
    return {
      count: Number(result.meta?.changes ?? result.meta?.rows_written ?? 0),
      duration: Number((result.meta?.timings as any)?.sql_duration_ms ?? result.meta?.duration ?? 0),
    }
  }

  async execute<T = unknown>(sql: string, params: unknown[]): Promise<D1Result<T>> {
    if (allocatorContractGuardEnabled() && isMutatingSql(sql)) {
      console.warn(`[AllocatorContractGuard] D1 execute() no-op op=${firstSqlToken(sql)}`)
      return noopD1Result<T>(1)
    }
    const { data, priorAttemptUnknown } = await this.postQueryWithOutcome({ sql, params })
    const item = data.result?.[0] ?? {}
    const entry: D1Result<T> = {
      results: queryRows<T>(item.results),
      success: item.success !== false,
      meta: item.meta ?? {},
      error: item.error,
    }
    if (entry.success === false && priorAttemptUnknown) {
      attachNonEnumerablePriorAttemptUnknown(entry, true)
    }
    return entry
  }

  async executeRaw<T = unknown[]>(sql: string, params: unknown[]): Promise<T[]> {
    const { data, priorAttemptUnknown } = await this.postRawWithOutcome({ sql, params })
    const item = data.result?.[0] ?? {}
    if (item.success === false) {
      throw attachPriorAttemptUnknown(
        new Error(`D1 raw query unsuccessful: ${item.error ?? 'unknown error'}`),
        priorAttemptUnknown,
      )
    }
    return rawRows<T>(item.results)
  }

  private async postQueryWithOutcome(body: Record<string, unknown>): Promise<{ data: D1RestResponse; priorAttemptUnknown: boolean }> {
    return this.postJsonWithOutcome(`${this.baseUrl}/query`, body)
  }

  private async postRawWithOutcome(body: Record<string, unknown>): Promise<{ data: D1RestResponse; priorAttemptUnknown: boolean }> {
    return this.postJsonWithOutcome(`${this.baseUrl}/raw`, body)
  }

  private async postJsonWithOutcome(
    url: string,
    body: Record<string, unknown>,
  ): Promise<{ data: D1RestResponse; priorAttemptUnknown: boolean }> {
    const retryOutcome: FetchRetryOutcome = { priorAttemptUnknown: false }
    const res = await fetchWithRetry(url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${this.config.apiToken}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(body),
    }, this.config.maxRetries, {
      rateLimit: this.config.rateLimitPolicy === undefined
        ? CLOUDFLARE_API_RATE_LIMIT_POLICY
        : (this.config.rateLimitPolicy ?? undefined),
      processDeadline: this.config.rateLimitProcessDeadline,
      timeoutMs: this.config.requestTimeoutMs,
      retryOutcome,
    })
    let text: string
    try {
      text = await res.text()
    } catch (error) {
      throw attachPriorAttemptUnknown(error, true)
    }
    if (!res.ok) {
      const err = new Error(`D1 REST HTTP ${res.status}: ${text.slice(0, 300)}`) as Error & {
        status?: number
        d1PriorAttemptUnknown?: boolean
      }
      err.status = res.status
      throw attachPriorAttemptUnknown(err, retryOutcome.priorAttemptUnknown)
    }
    let data: D1RestResponse
    try {
      data = JSON.parse(text) as D1RestResponse
    } catch (error) {
      throw attachPriorAttemptUnknown(error, true)
    }
    if (!data.success) {
      const err = new Error(`D1 REST unsuccessful: ${JSON.stringify(data.errors ?? data).slice(0, 300)}`) as Error & {
        status?: number
        d1PriorAttemptUnknown?: boolean
      }
      err.status = res.status
      throw attachPriorAttemptUnknown(err, retryOutcome.priorAttemptUnknown)
    }
    return { data, priorAttemptUnknown: retryOutcome.priorAttemptUnknown }
  }
}

export class RestKVNamespace implements KVNamespace {
  private readonly baseUrl: string

  constructor(private readonly config: KVRestConfig) {
    this.baseUrl = `https://api.cloudflare.com/client/v4/accounts/${config.accountId}/storage/kv/namespaces/${config.namespaceId}`
  }

  static fromEnv(): RestKVNamespace {
    return new RestKVNamespace({
      accountId: requiredEnv('CF_ACCOUNT_ID'),
      namespaceId: requiredEnv('CF_KV_NAMESPACE_ID'),
      apiToken: requiredEnv('CF_API_TOKEN'),
      maxRetries: optionalIntEnv('KV_CLIENT_MAX_RETRIES', 3),
    })
  }

  /**
   * Dedicated 1-attempt, zero-retry, zero-429-sleep REST KV client bounded by `timeoutMs`
   * for pg_mirror KV lost-marker fallbacks (SPEC 12/23 補二 #4 / CR r4 F3).
   */
  withMarkerBudget(timeoutMs = 15_000): RestKVNamespace {
    return new RestKVNamespace({
      accountId: this.config.accountId,
      namespaceId: this.config.namespaceId,
      apiToken: this.config.apiToken,
      maxRetries: 0,
      rateLimitPolicy: null,
      requestTimeoutMs: Math.max(1, Math.floor(timeoutMs)),
    })
  }

  private retryOptions() {
    return {
      rateLimit: this.config.rateLimitPolicy === undefined
        ? CLOUDFLARE_API_RATE_LIMIT_POLICY
        : (this.config.rateLimitPolicy ?? undefined),
      processDeadline: this.config.rateLimitProcessDeadline,
      timeoutMs: this.config.requestTimeoutMs,
    }
  }

  async get(key: string, optionsOrType?: { type?: 'text' | 'json' | 'arrayBuffer' | 'stream' } | 'text' | 'json'): Promise<any> {
    const type = typeof optionsOrType === 'string' ? optionsOrType : optionsOrType?.type ?? 'text'
    const res = await fetchWithRetry(`${this.baseUrl}/values/${encodeURIComponent(key)}`, {
      method: 'GET',
      headers: { Authorization: `Bearer ${this.config.apiToken}` },
    }, this.config.maxRetries, this.retryOptions())
    if (res.status === 404) return null
    const value = type === 'arrayBuffer'
      ? await res.arrayBuffer()
      : await res.text()
    if (!res.ok) throw new Error(`KV get HTTP ${res.status}: ${String(value).slice(0, 300)}`)
    if (type === 'json') {
      if (typeof value !== 'string' || !value.trim()) return null
      return JSON.parse(value)
    }
    return value
  }

  async put(
    key: string,
    value: string | ArrayBuffer | ReadableStream,
    options?: { expirationTtl?: number; expiration?: number; metadata?: unknown },
  ): Promise<void> {
    if (allocatorContractGuardEnabled()) {
      console.warn(`[AllocatorContractGuard] KV put() no-op key=${key}`)
      return
    }
    const params = new URLSearchParams()
    if (options?.expirationTtl) params.set('expiration_ttl', String(options.expirationTtl))
    if (options?.expiration) params.set('expiration', String(options.expiration))
    const suffix = params.toString() ? `?${params.toString()}` : ''
    const body = typeof value === 'string' || value instanceof ArrayBuffer
      ? value
      : await new Response(value).arrayBuffer()
    const res = await fetchWithRetry(`${this.baseUrl}/values/${encodeURIComponent(key)}${suffix}`, {
      method: 'PUT',
      headers: { Authorization: `Bearer ${this.config.apiToken}` },
      body,
    }, this.config.maxRetries, this.retryOptions())
    const text = await res.text()
    if (!res.ok) throw new Error(`KV put HTTP ${res.status}: ${text.slice(0, 300)}`)
  }

  async delete(key: string): Promise<void> {
    if (allocatorContractGuardEnabled()) {
      console.warn(`[AllocatorContractGuard] KV delete() no-op key=${key}`)
      return
    }
    const res = await fetchWithRetry(`${this.baseUrl}/values/${encodeURIComponent(key)}`, {
      method: 'DELETE',
      headers: { Authorization: `Bearer ${this.config.apiToken}` },
    }, this.config.maxRetries, this.retryOptions())
    if (res.status === 404) return
    const text = await res.text()
    if (!res.ok) throw new Error(`KV delete HTTP ${res.status}: ${text.slice(0, 300)}`)
  }

  async list(options?: { prefix?: string; limit?: number; cursor?: string }): Promise<{ keys: { name: string }[]; list_complete: boolean; cursor?: string }> {
    const params = new URLSearchParams()
    if (options?.prefix) params.set('prefix', options.prefix)
    if (options?.limit) params.set('limit', String(options.limit))
    if (options?.cursor) params.set('cursor', options.cursor)
    const suffix = params.toString() ? `?${params.toString()}` : ''
    const res = await fetchWithRetry(`${this.baseUrl}/keys${suffix}`, {
      method: 'GET',
      headers: { Authorization: `Bearer ${this.config.apiToken}` },
    }, this.config.maxRetries, this.retryOptions())
    const text = await res.text()
    if (!res.ok) throw new Error(`KV list HTTP ${res.status}: ${text.slice(0, 300)}`)
    const data = JSON.parse(text) as {
      success?: boolean
      result?: { keys?: { name: string }[]; list_complete?: boolean; cursor?: string }
      errors?: unknown
    }
    if (!data.success) throw new Error(`KV list unsuccessful: ${JSON.stringify(data.errors ?? data).slice(0, 300)}`)
    return {
      keys: data.result?.keys ?? [],
      list_complete: Boolean(data.result?.list_complete),
      cursor: data.result?.cursor,
    }
  }
}

export function createNoopQueue(): Queue<any> {
  return {
    async send(): Promise<void> {},
    async sendBatch(): Promise<void> {},
  }
}
