/**
 * Cloud SQL Stage 1 (S1-2, board#786 / #581):
 * Node-runner spool sink for `screenerJobMain.ts` and `s12StructureBatchJobMain.ts`.
 *
 * Kept separate from `learningMirrorRecorder.ts` so `node:fs` / `node:path` are NEVER
 * pulled into the Cloudflare Worker (`worker/src/index.ts`) bundle.
 *
 * Contracts (SPEC §3.3 W3, §3.6; SECURITY_REVIEW §10-3, S-F; S1-3 `apply.py`):
 * 1. Write-ahead `inflight` marker: written to ops D1 (`kind='table_dirty'`,
 *    `error_class='inflight'`, `payload_mac=NULL`, KV `pg_mirror:lost:*` fallback)
 *    BEFORE the first learning D1 write, and echoed as the first JSONL line
 *    `{"event":"inflight","flush_id":"...","tables":[...]}` so parent `apply_spool_file`
 *    marks it `applied` after processing the spool.
 * 2. Spool file path comes from `PG_MIRROR_SPOOL`, enforced mode `0600`, and MUST NOT
 *    reside inside `ATOMIC_CHECKPOINT_DIR`.
 * 3. Hard 256 MiB cap (`NODE_SPOOL_MAX_BYTES`): exceeding stops spooling immediately
 *    and writes an ops D1 `table_dirty` (`error_class='budget'`, reason `spool_overflow`) marker.
 * 4. Node child never holds `PG_MIRROR_HMAC_KEY`, so node NEVER writes `kind='payload'`
 *    to ops outbox — only unsigned markers using canonical SPEC §3.6 / 12/23 `error_class` values
 *    (`inflight`, `budget`, `ddl_seen`, `unmirrored_context`, `d1_commit_unknown`).
 * 5. Spool-disabled markers are deduplicated once per job run to protect REST 429 quota (CR r1 S4).
 * 6. Logs emit ONLY counts, table counts, `flush_id`, `source`, `error_class`, `reason`,
 *    and byte counters — zero SQL text, zero bind parameters, zero credentials (S-F).
 */

import * as fs from 'node:fs'
import * as path from 'node:path'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import {
  applyMarkerBudgetClient,
  computeMarkerOpsTimeoutMs,
  createEmptyLearningMirrorMetrics,
  createInvocationOutboxBudget,
  createLearningMirrorD1,
  D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS,
  flushCoalescedOutboxBudget,
  LearningMirrorRecorder,
  utf8ByteLength,
  writeOpsOutboxRecord,
  type CanonicalOutboxErrorClass,
  type LearningMirrorFlushPayload,
  type LearningMirrorLogger,
  type LearningMirrorMetrics,
  type LearningMirrorSink,
  type LearningMirrorSinkResult,
  type OpsOutboxWriterOptions,
} from './learningMirrorRecorder'
import { resolveLearningMirrorRouting, type LearningMirrorEnv } from './learningMirrorRouting'
import { currentDbRoutingScope } from './pgD1Adapter'
import { sanitizePgMirrorTableNames } from './pgMirrorSign'

export const NODE_SPOOL_MAX_BYTES = 256 * 1024 * 1024 // 256 MiB (SPEC §3.3 #3, §10-3)

export interface NodeSpoolMirrorSinkOptions {
  source: 'node:screener' | 'node:s12' | string
  spoolPath: string | null | undefined
  jobTables: readonly string[]
  opsDb?: D1Database | null
  kv?: KVNamespace | null
  atomicCheckpointDir?: string | null
  maxSpoolBytes?: number
  markerTimeoutMs?: number
  now?: () => number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
}

export interface NodeSpoolMirrorSink extends LearningMirrorSink {
  writeInflightMarker(runId?: string): Promise<string>
  getBytesWritten(): number
  isOverflowed(): boolean
  getInflightFlushId(): string | null
}

function isPathInsideDir(candidatePath: string, forbiddenRoot: string | null | undefined): boolean {
  const root = (forbiddenRoot ?? '').trim()
  if (!root) return false
  try {
    const resolvedCandidate = path.resolve(candidatePath)
    const resolvedRoot = path.resolve(root)
    const rel = path.relative(resolvedRoot, resolvedCandidate)
    return rel === '' || (!rel.startsWith('..') && !path.isAbsolute(rel))
  } catch {
    return true
  }
}

function makeMarkerFlushId(prefix: string, runId?: string): string {
  const cleanPrefix = prefix.replace(/[^A-Za-z0-9:._-]/g, '_').slice(0, 36)
  const cleanRun = runId ? runId.replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 32) : ''
  const rand = crypto.randomUUID().replaceAll('-', '').slice(0, 24)
  return (cleanRun ? `${cleanPrefix}:${cleanRun}:${rand}` : `${cleanPrefix}:${rand}`).slice(0, 128)
}

function appendSpoolLineStrict0600(spoolPath: string, line: string): void {
  const fd = fs.openSync(
    spoolPath,
    fs.constants.O_CREAT | fs.constants.O_APPEND | fs.constants.O_WRONLY,
    0o600,
  )
  try {
    fs.fchmodSync(fd, 0o600)
    fs.writeSync(fd, line, undefined, 'utf8')
  } finally {
    fs.closeSync(fd)
  }
}

export function createNodeSpoolMirrorSink(options: NodeSpoolMirrorSinkOptions): NodeSpoolMirrorSink {
  const source = options.source
  const rawSpoolPath = (options.spoolPath ?? '').trim()
  const maxSpoolBytes = Math.max(1, options.maxSpoolBytes ?? NODE_SPOOL_MAX_BYTES)
  const jobTables = sanitizePgMirrorTableNames(options.jobTables)
  const effectiveJobTables = jobTables.length > 0 ? jobTables : ['__unknown_learning__']
  const jobTableSet = new Set(effectiveJobTables)
  const logger = options.logger ?? console
  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const now = options.now ?? Date.now
  const markerTimeoutMs = options.markerTimeoutMs ?? D1_COMMIT_UNKNOWN_MARKER_TIMEOUT_MS
  const opsMarkerTimeoutMs = computeMarkerOpsTimeoutMs(markerTimeoutMs)
  // SPEC 12/24 補六: node-runner jobs are long-running background batch jobs; only failed/timed-out
  // ops D1 and KV marker writes deduct from the 10s ops / 5s KV budgets.
  const invocationOutboxBudget = createInvocationOutboxBudget(markerTimeoutMs, { opsFailuresOnly: true })
  const markerKv = applyMarkerBudgetClient(options.kv ?? null, Math.max(1, markerTimeoutMs - opsMarkerTimeoutMs))

  // SPEC 12/23 補二 #4 & 補三 #5–#7 / CR r5 F2: dedicated 1-attempt, 0-retry, 0-429-sleep REST
  // clients sharing ONE 15s per-invocation budget (ops D1 max 10s, 5s reserved for KV fallback)
  // for ALL node markers (`inflight`, `d1_commit_unknown`, `budget`, `ddl_seen`, `unmirrored_context`).
  const outboxOpts: OpsOutboxWriterOptions = {
    opsDb: applyMarkerBudgetClient(options.opsDb ?? null, opsMarkerTimeoutMs),
    kv: markerKv,
    hmacKey: null, // Node child never holds PG_MIRROR_HMAC_KEY (SPEC §3.6, §10-3).
    fallbackContextTables: effectiveJobTables,
    totalTimeoutMs: markerTimeoutMs,
    invocationBudget: invocationOutboxBudget,
    now,
    logger,
    metrics,
  }

  let bytesWritten = 0
  let overflowed = false
  let spoolDisabled = false
  let spoolDisableReason: string | null = null
  let spoolDisabledMarkerWritten = false // CR r1 S4: deduplicate once per job run.
  let inflightFlushId: string | null = null
  const unmirroredMarked = new Set<string>()

  // Validate spool path upfront (must exist/be configured and never under ATOMIC_CHECKPOINT_DIR).
  if (!rawSpoolPath) {
    spoolDisabled = true
    spoolDisableReason = 'spool_path_missing'
  } else if (isPathInsideDir(rawSpoolPath, options.atomicCheckpointDir)) {
    spoolDisabled = true
    spoolDisableReason = 'spool_inside_atomic_checkpoint_dir'
  } else {
    try {
      if (fs.existsSync(rawSpoolPath)) {
        const stat = fs.statSync(rawSpoolPath)
        bytesWritten = stat.size
        fs.chmodSync(rawSpoolPath, 0o600)
      }
    } catch {
      spoolDisabled = true
      spoolDisableReason = 'spool_stat_failed'
    }
  }

  function intersectWithJobTables(tables: readonly string[]): string[] {
    const matched = sanitizePgMirrorTableNames(tables).filter((t) => jobTableSet.has(t))
    return matched.length > 0 ? matched : effectiveJobTables
  }

  async function writeDirtyMarker(
    prefix: string,
    tables: readonly string[],
    errorClass: CanonicalOutboxErrorClass,
    entryCount: number,
  ): Promise<boolean> {
    const effective = intersectWithJobTables(tables)
    const flushId = makeMarkerFlushId(prefix)
    const res = await writeOpsOutboxRecord(
      {
        flushId,
        source,
        kind: 'table_dirty',
        tables: effective,
        entryCount,
        errorClass,
        payload: null,
      },
      outboxOpts,
    )
    return res.persistedToOutbox || res.persistedToKv
  }

  return {
    getBytesWritten(): number {
      return bytesWritten
    },

    isOverflowed(): boolean {
      return overflowed
    },

    getInflightFlushId(): string | null {
      return inflightFlushId
    },

    async writeInflightMarker(runId?: string): Promise<string> {
      const flushId = makeMarkerFlushId(`inflight:${source}`, runId)
      inflightFlushId = flushId

      await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effectiveJobTables,
          entryCount: 0,
          errorClass: 'inflight',
          payload: null,
        },
        outboxOpts,
      )

      if (spoolDisabled) {
        logger.warn(
          `[pg_mirror] node_spool_disabled flush_id=${flushId} source=${source} ` +
          `error_class=unmirrored_context reason=${spoolDisableReason ?? 'spool_unavailable'}`,
        )
        return flushId
      }

      const headerLine = `${JSON.stringify({
        event: 'inflight',
        flush_id: flushId,
        tables: effectiveJobTables,
      })}\n`
      const headerBytes = utf8ByteLength(headerLine)
      if (bytesWritten + headerBytes > maxSpoolBytes) {
        overflowed = true
        await writeDirtyMarker(`overflow:${source}`, effectiveJobTables, 'budget', 0)
        logger.warn(
          `[pg_mirror] node_spool_overflow source=${source} error_class=budget reason=spool_overflow ` +
          `bytes_written=${bytesWritten} max_bytes=${maxSpoolBytes}`,
        )
        return flushId
      }

      try {
        appendSpoolLineStrict0600(rawSpoolPath, headerLine)
        bytesWritten += headerBytes
      } catch {
        spoolDisabled = true
        spoolDisableReason = 'spool_write_error'
        spoolDisabledMarkerWritten = await writeDirtyMarker(
          `spoolerr:${source}`,
          effectiveJobTables,
          'unmirrored_context',
          0,
        )
        logger.error(
          `[pg_mirror] node_spool_write_failed flush_id=${flushId} source=${source} ` +
          `error_class=unmirrored_context reason=spool_write_error phase=inflight`,
        )
      }
      return flushId
    },

    async sendFlush(
      payload: LearningMirrorFlushPayload,
      context: { tables: string[]; useBudgetMarker: boolean },
    ): Promise<LearningMirrorSinkResult> {
      const touchedTables = intersectWithJobTables([...effectiveJobTables, ...context.tables])

      if (overflowed) {
        // Already capped at 256 MiB and marked table_dirty (error_class=budget); stop spooling.
        return { ok: false, status: 'outbox', errorClass: 'budget', alreadyPersisted: true }
      }

      if (spoolDisabled) {
        if (spoolDisabledMarkerWritten) {
          return { ok: false, status: 'outbox', errorClass: 'unmirrored_context', alreadyPersisted: true }
        }
        const persisted = await writeDirtyMarker(
          `spoolunavail:${source}`,
          touchedTables,
          'unmirrored_context',
          payload.entries.length,
        )
        spoolDisabledMarkerWritten = persisted
        logger.warn(
          `[pg_mirror] node_spool_disabled flush_id=${payload.flush_id} source=${source} ` +
          `error_class=unmirrored_context reason=${spoolDisableReason ?? 'spool_unavailable'} ` +
          `table_count=${touchedTables.length}`,
        )
        return {
          ok: false,
          status: 'outbox',
          errorClass: 'unmirrored_context',
          alreadyPersisted: persisted,
        }
      }

      const line = `${JSON.stringify(payload)}\n`
      const lineBytes = utf8ByteLength(line)

      if (bytesWritten + lineBytes > maxSpoolBytes) {
        overflowed = true
        const persisted = await writeDirtyMarker(
          `overflow:${source}`,
          touchedTables,
          'budget',
          payload.entries.length,
        )
        logger.warn(
          `[pg_mirror] node_spool_overflow flush_id=${payload.flush_id} source=${source} ` +
          `error_class=budget reason=spool_overflow bytes_written=${bytesWritten} ` +
          `next_bytes=${lineBytes} max_bytes=${maxSpoolBytes} table_count=${touchedTables.length}`,
        )
        return {
          ok: false,
          status: 'outbox',
          errorClass: 'budget',
          alreadyPersisted: persisted,
        }
      }

      try {
        appendSpoolLineStrict0600(rawSpoolPath, line)
        bytesWritten += lineBytes
        metrics.appliedFlushes += 1
        return { ok: true, status: 'spooled', errorClass: null }
      } catch {
        spoolDisabled = true
        spoolDisableReason = 'spool_write_error'
        const persisted = await writeDirtyMarker(
          `spoolerr:${source}`,
          touchedTables,
          'unmirrored_context',
          payload.entries.length,
        )
        spoolDisabledMarkerWritten = persisted
        logger.error(
          `[pg_mirror] node_spool_write_failed flush_id=${payload.flush_id} source=${source} ` +
          `error_class=unmirrored_context reason=spool_write_error ` +
          `entry_count=${payload.entries.length} table_count=${touchedTables.length}`,
        )
        return {
          ok: false,
          status: 'outbox',
          errorClass: 'unmirrored_context',
          alreadyPersisted: persisted,
        }
      }
    },

    async onDdlSeen(tables): Promise<void> {
      metrics.ddlSeenCount += 1
      const effective = intersectWithJobTables(tables)
      await writeDirtyMarker(`ddl:${source}`, effective, 'ddl_seen', 1)
      logger.warn(
        `[pg_mirror] ddl_seen source=${source} table_count=${effective.length}`,
      )
    },

    async onUnmirroredContext(methodName, tables): Promise<void> {
      metrics.unmirroredContextCount += 1
      const cleanMethod = String(methodName || 'unknown').replace(/[^A-Za-z0-9_.-]/g, '_').slice(0, 48)
      if (unmirroredMarked.has(cleanMethod)) return
      unmirroredMarked.add(cleanMethod)
      const effective = intersectWithJobTables(tables)
      await writeDirtyMarker(`unmirrored:${source}:${cleanMethod}`, effective, 'unmirrored_context', 0)
      logger.warn(
        `[pg_mirror] unmirrored_context source=${source} method=${cleanMethod} table_count=${effective.length}`,
      )
    },

    async onD1CommitUnknown(tables): Promise<void> {
      metrics.d1CommitUnknownCount += 1
      const effective = intersectWithJobTables(tables)
      const flushId = makeMarkerFlushId(`d1unknown:${source}`)
      const res = await writeOpsOutboxRecord(
        {
          flushId,
          source,
          kind: 'table_dirty',
          tables: effective,
          entryCount: 1,
          errorClass: 'd1_commit_unknown',
          payload: null,
        },
        outboxOpts,
      )
      const persisted = res.persistedToOutbox || res.persistedToKv
      logger.error(
        `[pg_mirror] d1_commit_unknown flush_id=${flushId} source=${source} ` +
        `error_class=d1_commit_unknown table_count=${effective.length} persisted=${persisted}`,
      )
    },

    async onRowImageOversized(table, rowBytes, maxBytes): Promise<void> {
      const effective = intersectWithJobTables([table])
      await writeDirtyMarker(`rowimg_oversize:${source}`, effective, 'budget', 1)
      logger.warn(
        `[pg_mirror] row_image_oversized source=${source} table=${table} row_bytes=${rowBytes} max_bytes=${maxBytes}`,
      )
    },

    async onRowImageChangesMismatch({ table, op, d1Changes, returnedRows }): Promise<void> {
      const effective = intersectWithJobTables([table])
      await writeDirtyMarker(`rowimg_mismatch:${source}`, effective, 'unmirrored_context', 1)
      logger.warn(
        `[pg_mirror] row_image_changes_mismatch source=${source} table=${table} op=${op} ` +
        `d1_changes=${d1Changes} returned_rows=${returnedRows}`,
      )
    },

    async onOversizedGroupSplit({ group, entryCount, groupBytes, maxEntries, maxBytes, tables }): Promise<void> {
      const effective = intersectWithJobTables(tables)
      logger.warn(
        `[pg_mirror] batch_group_split_exceeded_cap source=${source} group=${group} ` +
        `entry_count=${entryCount} group_bytes=${groupBytes} max_entries=${maxEntries} ` +
        `max_bytes=${maxBytes} table_count=${effective.length}`,
      )
    },

    async flushCoalescedTimeoutMarker(): Promise<void> {
      await flushCoalescedOutboxBudget(invocationOutboxBudget, {
        source,
        kv: markerKv,
        now,
        logger,
        metrics,
      })
    },
  }
}

export interface WithNodeSpoolLearningMirrorOptions {
  source: 'node:screener' | 'node:s12' | string
  runId?: string
  /** Required OPS D1 over direct REST for the outbox: under ops=pg_only the job's `OPS_DB` is the PG proxy (SPEC §8.1 #6). */
  outboxDb: D1Database
  jobTables: readonly string[]
  spoolPath?: string | null
  atomicCheckpointDir?: string | null
  maxSpoolBytes?: number
  markerTimeoutMs?: number
  now?: () => number
  logger?: LearningMirrorLogger
  metrics?: LearningMirrorMetrics
}

/**
 * Wrap a node-runner job (`screenerJobMain`, `s12StructureBatchJobMain`):
 * - Reads KV `db:routing:v1:learning` once at job start.
 * - When mode !== `dual_write_read_d1`: calls `fn(baseEnv)` directly with 0 proxy,
 *   0 inflight marker, and 0 spool I/O.
 * - When enabled: writes write-ahead `inflight` marker BEFORE `fn` starts (before first D1 write),
 *   wraps `LEARNING_DB` with spool recorder, and flushes all buffered writes in `finally`.
 */
export async function withNodeSpoolLearningMirror<TEnv extends LearningMirrorEnv, TResult>(
  baseEnv: TEnv,
  options: WithNodeSpoolLearningMirrorOptions,
  fn: (effectiveEnv: TEnv) => Promise<TResult>,
): Promise<TResult> {
  if (!options?.outboxDb) {
    throw new Error('pg_mirror_outbox_db_required')
  }
  // SPEC §2.5 #2 & #8:
  // - When `learning` is routed to PG (via frozen routing scope), NEVER write to the D1 mirror
  //   spool or inflight marker (prevents duplicating PG writes into the D1 mirror spool).
  // - When running under outer Python's frozen Node proxy routing, NEVER re-read KV for
  //   `db:routing:v1:learning` — use the exact frozen `rawMode` supplied by outer Python.
  const activeScope = currentDbRoutingScope()
  if (activeScope) {
    let learningEngine: 'd1' | 'pg' | null = null
    let learningRawMode: string | null = null
    try {
      learningEngine = activeScope.getEngine('learning')
      learningRawMode = activeScope.getRawMode('learning')
    } catch {
      learningEngine = null
    }
    if (learningEngine === 'pg') {
      return await fn(baseEnv)
    }
    if (activeScope.isNodeProxy && learningRawMode !== null) {
      if (learningRawMode !== 'dual_write_read_d1' || !baseEnv?.LEARNING_DB) {
        return await fn(baseEnv)
      }
      // `dual_write_read_d1` in mixed node_proxy mode (e.g. market=pg, learning=dual_write_read_d1):
      // proceed directly to spool setup without re-reading KV.
    } else {
      const routing = await resolveLearningMirrorRouting(baseEnv, { logger: options.logger })
      if (!routing.enabled || !baseEnv?.LEARNING_DB) {
        return await fn(baseEnv)
      }
    }
  } else {
    const routing = await resolveLearningMirrorRouting(baseEnv, { logger: options.logger })
    if (!routing.enabled || !baseEnv?.LEARNING_DB) {
      return await fn(baseEnv)
    }
  }

  const metrics = options.metrics ?? createEmptyLearningMirrorMetrics()
  const spoolPath = options.spoolPath !== undefined ? options.spoolPath : process.env.PG_MIRROR_SPOOL
  const atomicCheckpointDir =
    options.atomicCheckpointDir !== undefined
      ? options.atomicCheckpointDir
      : process.env.ATOMIC_CHECKPOINT_DIR

  const sink = createNodeSpoolMirrorSink({
    source: options.source,
    spoolPath,
    jobTables: options.jobTables,
    opsDb: options.outboxDb,
    kv: baseEnv.KV ?? null,
    atomicCheckpointDir,
    maxSpoolBytes: options.maxSpoolBytes,
    markerTimeoutMs: options.markerTimeoutMs,
    now: options.now,
    logger: options.logger,
    metrics,
  })

  // SPEC §3.3 #1 / Card #786: write-ahead inflight marker MUST be written BEFORE the first D1 write.
  await sink.writeInflightMarker(options.runId)

  const recorder = new LearningMirrorRecorder({
    source: options.source,
    sink,
    contextTables: options.jobTables,
    markerTimeoutMs: options.markerTimeoutMs,
    logger: options.logger,
    metrics,
  })

  const mirroredEnv: TEnv = {
    ...baseEnv,
    LEARNING_DB: createLearningMirrorD1(baseEnv.LEARNING_DB, recorder),
  }

  try {
    return await fn(mirroredEnv)
  } finally {
    try {
      await recorder.finishInvocation()
    } catch {
      ;(options.logger ?? console).error(`[pg_mirror] node_finally_flush_error source=${options.source}`)
    }
  }
}
