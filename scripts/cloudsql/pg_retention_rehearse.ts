/**
 * Card #798 PR-C (SPEC v2 §7 PR-C & §10): 1/2 Staging/Trial-Import Retention Rehearsal Harness.
 *
 * Reuses Worker's own retention/archive modules directly from `worker/src/lib/` (without modifying
 * `worker/src/`) to run:
 *   1. `dry-run`: Candidate calculation across the 5 active nightly deletion tables (or a single
 *      specified table) using Worker's exact hot-window cutoffs, drain specs, and session cutoffs.
 *   2. `rehearse`: Bounded delete (<= 250 rows) on staging/trial-import `market.theme_signals`
 *      followed by round-trip restore from the rehearsal archive with column-by-column &
 *      key-by-key 0-diff comparison (handling `released_before_date` floor triggers per SPEC §10 #3).
 *
 * Mandatory Safety Guards (SPEC §10 #2, #4, #5 — ALL FAIL-CLOSED):
 *   - Routes `market` to PG ONLY in-process via an in-memory KV stub passed to Worker's
 *     `freezeFlowRouting()` (NEVER touches live Cloudflare KV or prod routing).
 *   - Refuses to execute delete/restore unless the staging/trial-import marker named by `--marker-id`
 *     is verified in `sv_mirror.trial_import_marker_v1` on the target PG DB, again inside the delete
 *     transaction. A marker must expire within 48 hours of creation (trial_import_marker_v1.sql).
 *   - `rehearse` needs an explicit `--dsn-env`; `dry-run` uses a read-only session.
 *   - Deletes with the formal 7-step plan (`buildRetentionSourceReleasePlanPg`, PR #965) and writes the
 *     formal archive envelope. Without that function the delete is refused: no second copy of the SQL.
 *   - `learning` is strictly dry-run ONLY (never deletes during dual-write).
 *   - Writes rehearsal archives ONLY under a dedicated `rehearsal/` prefix, never prod R2 paths.
 *   - Emits full SPEC §10 19-field receipt JSON with strict secret/DSN redaction.
 *
 * Run via:
 *   CLOUDSQL_TEST_PG_DSN=... <worker/node_modules/.bin/tsx> scripts/cloudsql/pg_retention_rehearse.ts \
 *     --mode rehearse --dsn-env CLOUDSQL_TEST_PG_DSN --marker-id trial-20270102 --domain market --table theme_signals --business-date 2026-12-27 \
 *     --limit 250 --archive-dir /tmp/rehearse-archives
 */
import { execFileSync, spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, posix, resolve } from 'node:path'
import { createInterface, type Interface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { sha256Text } from '../../worker/src/lib/datasetSnapshots'
import {
  releasedFloorMarkerDataset,
  releasedFloorMarkerPrefix,
} from '../../worker/src/lib/learningReleasedDateFloor'
import {
  freezeFlowRouting,
  pgNativeRoutingKvKey,
  setDefaultPgExecutorResolver,
  type FlowRoutingContext,
  type PgExecuteResult,
  type PgQueryExecutor,
  type PgQueryResult,
} from '../../worker/src/lib/pgNativeRouting'
import {
  retentionR2PolicyConfig,
  type RetentionArchiveSource,
} from '../../worker/src/lib/retentionArchiveOnly'
import {
  buildExactRetentionDelete,
  RETENTION_CHUNK_MAX_BYTES,
} from '../../worker/src/lib/retentionExactRows'
import { retentionHotDrainCutoff } from '../../worker/src/lib/retentionHotWindowDrain'
import {
  LEARNING_DRAIN_POLICY_ID,
  MARKET_SHORT_DRAIN_POLICY_ID,
  POLICY_DRAIN_SPECS,
  policyDatasetHotWindow,
  resolvePolicyDrainSource,
  type LearningDrainGate,
} from '../../worker/src/lib/retentionLearningDrainGates'
import * as sourceRelease from '../../worker/src/lib/retentionSourceRelease'
import type { DataDomain } from '../../worker/src/lib/dataDomainRegistry'

const { sourceReleaseTable } = sourceRelease

/** Formal release plan from PR #965 (subset used here). */
interface FormalReleasePlan {
  lockTimeoutSql: string
  advisoryLockSql: string
  advisoryLockParams: string[]
  selectReceiptSql: string
  tableLockSql: string | null
  rowLockSql: string
  verifySql: string
  coldStatsSql: string | null
  atomicDeleteAndReceiptSql: string
  rowsJson: string
  floorLockSql: string | null
  floorGuardShareSql: string | null
  raiseFloorSql: string | null
}

type FormalPlanBuilder = (source: RetentionArchiveSource, rows: Record<string, unknown>[]) => FormalReleasePlan

/** The one owner of the delete SQL is retentionSourceRelease.ts; without it a rehearsal proves nothing. */
export function formalReleasePlanBuilder(): FormalPlanBuilder {
  const build = (sourceRelease as Record<string, unknown>).buildRetentionSourceReleasePlanPg
  if (typeof build !== 'function') throw new Error('rehearsal_formal_release_plan_missing:needs_PR_965')
  return build as FormalPlanBuilder
}

export const SCHEMA_VERSION = 'stockvision-cloudsql-pg-retention-rehearse-v1'
export const REHEARSAL_MAX_BATCH_LIMIT = 250
export const REHEARSAL_ALLOWED_PREFIX = 'rehearsal/'
export const REHEARSAL_ALLOWED_DELETE_TARGETS: ReadonlySet<string> = new Set(['market.theme_signals'])
export const TRIAL_MARKER_TABLE = 'sv_mirror.trial_import_marker_v1'
export const TRIAL_MARKER_MAX_HOURS = 48
export const ALLOWED_TRIAL_ENVIRONMENTS: ReadonlySet<string> = new Set([
  'staging',
  'trial_import',
  'local_test',
])

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}$/

export interface ActiveRetentionTargetSpec {
  readonly domain: 'learning' | 'market'
  readonly policyId: typeof LEARNING_DRAIN_POLICY_ID | typeof MARKET_SHORT_DRAIN_POLICY_ID
  readonly datasetId: string
  readonly table: string
  readonly dateColumn: string
  readonly keyColumn: string
  readonly policyDefaultHotDays: number
}

// SPEC §2: 5 active nightly deletion tables (4 jobs)
export const ACTIVE_5_RETENTION_TARGETS: readonly ActiveRetentionTargetSpec[] = Object.freeze([
  {
    domain: 'learning',
    policyId: LEARNING_DRAIN_POLICY_ID,
    datasetId: 'predictions',
    table: 'predictions',
    dateColumn: 'prediction_date',
    keyColumn: 'id',
    policyDefaultHotDays: 120,
  },
  {
    domain: 'learning',
    policyId: LEARNING_DRAIN_POLICY_ID,
    datasetId: 'strategy_decision_log',
    table: 'strategy_decision_log',
    dateColumn: 'date',
    keyColumn: 'decision_id',
    policyDefaultHotDays: 45,
  },
  {
    domain: 'market',
    policyId: MARKET_SHORT_DRAIN_POLICY_ID,
    datasetId: 'canonical_broker_rank_daily',
    table: 'canonical_broker_rank_daily',
    dateColumn: 'date',
    keyColumn: 'id',
    policyDefaultHotDays: 90,
  },
  {
    domain: 'market',
    policyId: MARKET_SHORT_DRAIN_POLICY_ID,
    datasetId: 'stock_theme_features',
    table: 'stock_theme_features',
    dateColumn: 'date',
    keyColumn: 'id',
    policyDefaultHotDays: 90,
  },
  {
    domain: 'market',
    policyId: MARKET_SHORT_DRAIN_POLICY_ID,
    datasetId: 'theme_signals',
    table: 'theme_signals',
    dateColumn: 'date',
    keyColumn: 'id',
    policyDefaultHotDays: 90,
  },
])

export interface Spec10Receipt {
  run_id: string
  source_engine: 'pg'
  routing_revision: string
  domain: string
  table: string
  cutoff_date: string
  rows_before: number
  candidates: number
  archived_rows: number
  deleted_rows: number
  rows_after: number
  artifact_id: string | null
  checksum: string | null
  released_before_date: string | null
  lock_wait_ms: number
  elapsed_ms: number
  dead_tuples_after: number
  git_sha: string
  status: string
}

export interface TrialMarkerInfo {
  marker_id: string
  environment: string
  allow_rehearsal_delete: boolean
  created_at: string | null
  expires_at: string | null
}

export interface RehearsalRunOutput {
  schema_version: string
  mode: 'dry-run' | 'rehearse'
  marker_verified: boolean
  trial_marker: TrialMarkerInfo | null
  in_process_routing: Record<string, string>
  rehearsal_archive_key: string | null
  rehearsal_archive_path: string | null
  archived_keys: Array<string | number>
  deleted_keys: Array<string | number>
  restore_requested: boolean
  restore_verified: boolean
  restore_diff_count: number
  rows_after_restore: number | null
  triggers_re_enabled: boolean | null
  receipt: Spec10Receipt
  all_tables_dry_run?: Array<{
    domain: string
    table: string
    cutoff_date: string | null
    rows_before: number
    candidates: number
    min_candidate_date: string | null
    max_candidate_date: string | null
    released_before_date: string | null
    dead_tuples_after: number
    receipt: Spec10Receipt
  }>
}

const REDACTION_REGEXES: readonly RegExp[] = [
  /postgres(?:ql)?:\/\/[^\s'"<>]+/gi,
  /\b(?:\d{1,3}\.){3}\d{1,3}(?:\/\d{1,2})?\b/g,
  /projects\/[A-Za-z0-9._-]+/g,
  /[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com/gi,
  /[A-Za-z0-9._-]+\.workers\.dev/gi,
  /\b[a-z][a-z0-9-]{4,}:[a-z]+-[a-z]+\d:[A-Za-z0-9-]+/g,
  /\buser(?:name)? "[^"]+"/g,
]

export function sanitizeText(input: string, extraSecrets: readonly string[] = []): string {
  let out = String(input ?? '')
  for (const re of REDACTION_REGEXES) {
    out = out.replace(re, '<redacted>')
  }
  for (const secret of extraSecrets) {
    if (secret && secret.length >= 4) {
      out = out.split(secret).join('<redacted>')
    }
  }
  return out
}

function extractDsnSecrets(dsn: string): string[] {
  const secrets: string[] = []
  if (dsn) secrets.push(dsn)
  const m = dsn.match(/^postgres(?:ql)?:\/\/([^:/@\s]+)(?::([^@\s]+))?@([^:/\s]+)/i)
  if (m) {
    if (m[2]) secrets.push(m[2])
    if (m[3] && m[3] !== 'localhost' && m[3] !== '127.0.0.1') secrets.push(m[3])
  }
  const mpw = dsn.match(/\bpassword\s*=\s*'?([^\s']+)'?/i)
  if (mpw?.[1]) secrets.push(mpw[1])
  for (const mh of dsn.matchAll(/\bhost(?:addr)?\s*=\s*'?([^\s'&]+)'?/gi)) {
    if (mh[1] !== 'localhost' && mh[1] !== '127.0.0.1') secrets.push(mh[1])
  }
  return [...new Set(secrets.filter((s) => s.length >= 4))]
}

export function validateRehearsalArchivePrefix(prefix: string): string {
  const cleaned = String(prefix ?? '').trim().replace(/\\/g, '/')
  if (!cleaned || cleaned.startsWith('/') || cleaned.includes('..')) {
    throw new Error('rehearsal_archive_prefix_forbidden:traversal_or_empty')
  }
  const normalized = posix.normalize(cleaned).replace(/\/+$/, '') + '/'
  if (!normalized.startsWith(REHEARSAL_ALLOWED_PREFIX)) {
    throw new Error(`rehearsal_archive_prefix_forbidden:must_start_with_${REHEARSAL_ALLOWED_PREFIX}`)
  }
  return normalized
}

export function assertDeleteTargetAllowed(domain: string, table: string, limit: number): void {
  if (domain === 'learning') {
    throw new Error('rehearsal_learning_delete_forbidden:learning_is_dry_run_only_during_dual_write')
  }
  const qualified = `${domain}.${table}`
  if (!REHEARSAL_ALLOWED_DELETE_TARGETS.has(qualified)) {
    throw new Error(`rehearsal_target_not_allowed:${qualified}`)
  }
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > REHEARSAL_MAX_BATCH_LIMIT) {
    throw new Error(`rehearsal_batch_limit_exceeded:${limit}:max_${REHEARSAL_MAX_BATCH_LIMIT}`)
  }
}

function validateIdent(value: string, label: string): string {
  if (!IDENT_RE.test(value)) {
    throw new Error(`rehearsal_invalid_${label}:${value}`)
  }
  return value
}

/**
 * Resolve Worker's own RetentionArchiveSource for one of the 5 active tables by calling
 * `retentionR2PolicyConfig` and `resolvePolicyDrainSource` from `worker/src/lib/`.
 */
export function resolveWorkerRetentionSource(target: ActiveRetentionTargetSpec): {
  source: RetentionArchiveSource
  hotWindow: { days: number; unit: 'days' | 'sessions' }
} {
  const policyCfg = retentionR2PolicyConfig(target.policyId)
  if (!policyCfg) {
    throw new Error(`rehearsal_worker_policy_missing:${target.policyId}`)
  }
  const configured = policyCfg.sources.find((s) => s.datasetId === target.datasetId)
  if (!configured) {
    throw new Error(`rehearsal_worker_source_missing:${target.policyId}:${target.datasetId}`)
  }
  const hotWindow = policyDatasetHotWindow(target.policyId, target.datasetId, target.policyDefaultHotDays)
  const spec = POLICY_DRAIN_SPECS[target.policyId]?.[target.datasetId]
  if (!spec) {
    return { source: configured, hotWindow }
  }
  const syntheticGates = new Map<string, LearningDrainGate>([
    [
      target.datasetId,
      {
        dataset_id: target.datasetId,
        hot_retention_days: spec.hotRetentionDays,
        hot_window_unit: spec.hotWindowUnit ?? 'days',
        action: 'archive_delete',
        status: 'active',
      },
    ],
  ])
  const resolved = resolvePolicyDrainSource(target.policyId, configured, syntheticGates)
  if (resolved.blockedReason) {
    throw new Error(`rehearsal_worker_source_blocked:${target.datasetId}:${resolved.blockedReason}`)
  }
  return { source: resolved.source, hotWindow }
}

/**
 * In-process-only PG routing context (SPEC §10 #2):
 * Routes ONLY `market` to `pg_native` inside an in-memory KV stub passed to Worker's
 * `freezeFlowRouting()`. Keeps `learning` on `dual_write_read_d1` (engine='d1').
 * NEVER touches live Cloudflare KV or production routing!
 */
export async function createInProcessRehearsalRouting(
  pgExecutor: PgQueryExecutor,
  routingRevision: string,
): Promise<{ flow: FlowRoutingContext; snapshot: Record<string, string> }> {
  const nowIso = new Date().toISOString()
  const kvStore = new Map<string, string>([
    [
      pgNativeRoutingKvKey('market'),
      JSON.stringify({ mode: 'pg_native', updated_at: nowIso, release_ref: routingRevision }),
    ],
    [
      pgNativeRoutingKvKey('learning'),
      JSON.stringify({ mode: 'dual_write_read_d1', updated_at: nowIso, release_ref: routingRevision }),
    ],
  ])
  const inMemoryKv = {
    async get(key: string, _type?: string): Promise<string | null> {
      return kvStore.get(key) ?? null
    },
  } as unknown as KVNamespace

  setDefaultPgExecutorResolver((domain: DataDomain) => (domain === 'market' ? pgExecutor : null))
  const flow = await freezeFlowRouting(
    { KV: inMemoryKv },
    ['market', 'learning'],
    { flowId: `pg-retention-rehearse:${routingRevision}`, frozenAt: nowIso },
  )
  return {
    flow,
    snapshot: {
      market: `${flow.getDecision('market').rawMode}->${flow.getEngine('market')}`,
      learning: `${flow.getDecision('learning').rawMode}->${flow.getEngine('learning')}`,
    },
  }
}

const PG_BRIDGE_PY = `
import datetime, decimal, json, os, sys, psycopg

def _convert(v):
    if isinstance(v, (datetime.datetime, datetime.date)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return bytes(v).decode("utf-8", errors="replace")
    return v

def _translate_dollar_params(sql, params):
    if not params:
        return sql, []
    import re
    out = []
    pos = 0
    bound = []
    for m in re.finditer(r"\\$(\\d+)", sql):
        out.append(sql[pos:m.start()].replace("%", "%%"))
        idx = int(m.group(1)) - 1
        if idx < 0 or idx >= len(params):
            raise ValueError(f"param index out of range: \${idx+1}")
        out.append("%s")
        bound.append(params[idx])
        pos = m.end()
    out.append(sql[pos:].replace("%", "%%"))
    return "".join(out), bound

dsn = os.environ.get("PG_REHEARSE_DSN", "")
if not dsn:
    sys.stdout.write(json.dumps({"id": 0, "ok": False, "error": "missing_pg_rehearse_dsn"}) + "\\n")
    sys.stdout.flush()
    sys.exit(2)

conn = psycopg.connect(dsn, autocommit=True)
in_tx = False

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    op = req.get("op")
    try:
        if op == "close":
            if in_tx:
                conn.rollback()
                in_tx = False
            conn.close()
            sys.stdout.write(json.dumps({"id": rid, "ok": True}) + "\\n")
            sys.stdout.flush()
            break
        elif op == "begin":
            conn.autocommit = False
            in_tx = True
            sys.stdout.write(json.dumps({"id": rid, "ok": True}) + "\\n")
        elif op == "commit":
            conn.commit()
            conn.autocommit = True
            in_tx = False
            sys.stdout.write(json.dumps({"id": rid, "ok": True}) + "\\n")
        elif op == "rollback":
            conn.rollback()
            conn.autocommit = True
            in_tx = False
            sys.stdout.write(json.dumps({"id": rid, "ok": True}) + "\\n")
        elif op in ("query", "execute"):
            sql, bound = _translate_dollar_params(req["sql"], req.get("params") or [])
            with conn.cursor() as cur:
                cur.execute(sql, bound)
                rows = []
                if cur.description is not None:
                    cols = [d.name for d in cur.description]
                    for r in cur.fetchall():
                        rows.append({cols[i]: _convert(r[i]) for i in range(len(cols))})
                rc = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(rows)
            sys.stdout.write(json.dumps({"id": rid, "ok": True, "rows": rows, "rowCount": rc}, ensure_ascii=False) + "\\n")
        else:
            sys.stdout.write(json.dumps({"id": rid, "ok": False, "error": f"unknown_op:{op}"}) + "\\n")
    except Exception as exc:
        sys.stdout.write(json.dumps({"id": rid, "ok": False, "error": str(exc)}, ensure_ascii=False) + "\\n")
    sys.stdout.flush()
`

export class PythonPsycopgExecutor implements PgQueryExecutor {
  private readonly proc: ChildProcessWithoutNullStreams
  private readonly rl: Interface
  private readonly secrets: string[]
  private nextId = 1
  private readonly pending = new Map<
    number,
    { resolve: (v: Record<string, unknown>) => void; reject: (e: Error) => void }
  >()
  private closed = false

  constructor(dsn: string, pythonBin: string) {
    this.secrets = extractDsnSecrets(dsn)
    this.proc = spawn(pythonBin, ['-u', '-c', PG_BRIDGE_PY], {
      env: { ...process.env, PG_REHEARSE_DSN: dsn },
      stdio: ['pipe', 'pipe', 'pipe'],
    })
    this.rl = createInterface({ input: this.proc.stdout })
    this.rl.on('line', (line) => {
      if (!line.trim()) return
      let msg: Record<string, unknown>
      try {
        msg = JSON.parse(line) as Record<string, unknown>
      } catch {
        return
      }
      const id = Number(msg.id)
      const waiter = this.pending.get(id)
      if (!waiter) return
      this.pending.delete(id)
      if (msg.ok) {
        waiter.resolve(msg)
      } else {
        waiter.reject(new Error(sanitizeText(String(msg.error ?? 'pg_bridge_error'), this.secrets)))
      }
    })
    this.proc.on('exit', (code) => {
      this.closed = true
      for (const [, waiter] of this.pending) {
        waiter.reject(new Error(`pg_bridge_exited:${code}`))
      }
      this.pending.clear()
    })
  }

  private rpc(payload: Record<string, unknown>): Promise<Record<string, unknown>> {
    if (this.closed) {
      return Promise.reject(new Error('pg_bridge_closed'))
    }
    const id = this.nextId++
    return new Promise((resolvePromise, rejectPromise) => {
      this.pending.set(id, { resolve: resolvePromise, reject: rejectPromise })
      this.proc.stdin.write(JSON.stringify({ id, ...payload }) + '\n')
    })
  }

  async query<T = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[] = [],
  ): Promise<PgQueryResult<T>> {
    const res = await this.rpc({ op: 'query', sql, params })
    return {
      rows: (res.rows as T[]) ?? [],
      rowCount: Number(res.rowCount ?? 0),
    }
  }

  async execute(sql: string, params: readonly unknown[] = []): Promise<PgExecuteResult> {
    const res = await this.rpc({ op: 'execute', sql, params })
    return {
      rowCount: Number(res.rowCount ?? 0),
      rows: (res.rows as Record<string, unknown>[]) ?? [],
    }
  }

  async transaction<T>(fn: (tx: PgQueryExecutor) => Promise<T>): Promise<T> {
    await this.rpc({ op: 'begin' })
    try {
      const result = await fn(this)
      await this.rpc({ op: 'commit' })
      return result
    } catch (err) {
      try {
        await this.rpc({ op: 'rollback' })
      } catch {
        // ignore rollback error after original failure
      }
      throw err
    }
  }

  async close(): Promise<void> {
    if (this.closed) return
    try {
      await this.rpc({ op: 'close' })
    } catch {
      // ignore
    } finally {
      this.rl.close()
      this.proc.kill()
      this.closed = true
    }
  }
}

/**
 * Mandatory staging / trial-import marker verification (SPEC §10 #2 — FAIL-CLOSED).
 * Refuses execution unless `sv_mirror.trial_import_marker_v1` holds the named row, in a
 * staging/trial_import/local_test environment, with `allow_rehearsal_delete = true`, not expired and
 * with a lifetime of at most 48 hours. A leftover marker must not allow a delete after the cutover.
 */
export async function verifyTrialImportMarker(pg: PgQueryExecutor, markerId: string): Promise<TrialMarkerInfo> {
  if (!markerId) throw new Error('rehearsal_trial_marker_invalid:marker_id_required')
  const existsRes = await pg.query<{ exists: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM information_schema.tables
        WHERE table_schema = 'sv_mirror' AND table_name = 'trial_import_marker_v1'
     ) AS exists`,
    [],
  )
  if (!existsRes.rows[0]?.exists) {
    throw new Error('rehearsal_trial_marker_missing:table_sv_mirror_trial_import_marker_v1_absent')
  }
  const rowRes = await pg.query<{
    marker_id: string
    environment: string
    allow_rehearsal_delete: boolean
    created_at: string | null
    expires_at: string | null
  }>(
    `SELECT marker_id, environment, allow_rehearsal_delete, created_at, expires_at
       FROM sv_mirror.trial_import_marker_v1
      WHERE marker_id = $1
        AND allow_rehearsal_delete = true
        AND created_at <= CURRENT_TIMESTAMP
        AND expires_at > CURRENT_TIMESTAMP
        AND expires_at <= created_at + make_interval(hours => $2::int)`,
    [markerId, TRIAL_MARKER_MAX_HOURS],
  )
  const marker = rowRes.rows[0]
  if (!marker) {
    throw new Error('rehearsal_trial_marker_invalid:no_active_rehearsal_delete_marker')
  }
  if (!ALLOWED_TRIAL_ENVIRONMENTS.has(String(marker.environment))) {
    throw new Error(`rehearsal_trial_marker_invalid:disallowed_environment:${marker.environment}`)
  }
  return {
    marker_id: String(marker.marker_id),
    environment: String(marker.environment),
    allow_rehearsal_delete: Boolean(marker.allow_rehearsal_delete),
    created_at: marker.created_at ?? null,
    expires_at: marker.expires_at ?? null,
  }
}

async function resolveTargetCutoffPg(
  pg: PgQueryExecutor,
  target: ActiveRetentionTargetSpec,
  businessDate: string,
): Promise<string | null> {
  const { hotWindow } = resolveWorkerRetentionSource(target)
  // Same clamp as retentionHotWindowDrain.ts: a future business date must not move the cutoff forward.
  const today = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const effectiveDate = businessDate <= today ? businessDate : today
  if (hotWindow.unit === 'days') {
    return retentionHotDrainCutoff(effectiveDate, hotWindow.days, target.datasetId, today)
  }
  // Session-based cutoff (mirroring Worker's resolveSessionCutoffDate in retentionSessionCutoff.ts)
  const res = await pg.query<{ session_date: string | null }>(
    `SELECT session_date
       FROM market.market_trading_sessions
      WHERE session_date <= $1
      ORDER BY session_date DESC
      LIMIT 1 OFFSET $2`,
    [effectiveDate, hotWindow.days - 1],
  )
  const cutoff = res.rows[0]?.session_date ? String(res.rows[0].session_date).trim() : null
  return cutoff && ISO_DATE_RE.test(cutoff) ? cutoff : null
}

async function loadReleasedFloorPg(
  pg: PgQueryExecutor,
  domain: string,
  datasetId: string,
): Promise<string | null> {
  const relTable = sourceReleaseTable(domain)
  const markerDs = releasedFloorMarkerDataset(datasetId)
  const prefix = releasedFloorMarkerPrefix(datasetId)
  const res = await pg.query<{ marker: string | null }>(
    `SELECT MAX(artifact_id) AS marker
       FROM "${validateIdent(domain, 'domain')}"."${validateIdent(relTable, 'release_table')}"
      WHERE dataset_id = $1`,
    [markerDs],
  )
  const marker = res.rows[0]?.marker ? String(res.rows[0].marker) : ''
  if (!marker || !marker.startsWith(prefix)) return null
  const floor = marker.slice(prefix.length)
  return ISO_DATE_RE.test(floor) ? floor : null
}

async function queryDeadTuples(pg: PgQueryExecutor, domain: string, table: string): Promise<number> {
  const res = await pg.query<{ dead: number }>(
    `SELECT COALESCE(n_dead_tup, 0)::bigint AS dead
       FROM pg_stat_user_tables
      WHERE schemaname = $1 AND relname = $2`,
    [domain, table],
  )
  return Number(res.rows[0]?.dead ?? 0)
}

async function queryTableColumns(pg: PgQueryExecutor, domain: string, table: string): Promise<string[]> {
  const res = await pg.query<{ column_name: string }>(
    `SELECT column_name
       FROM information_schema.columns
      WHERE table_schema = $1 AND table_name = $2
        AND column_name <> 'legacy_rowid'
      ORDER BY ordinal_position ASC`,
    [domain, table],
  )
  return res.rows.map((r) => String(r.column_name))
}

function getGitSha(repoRoot: string): string {
  try {
    return execFileSync('git', ['rev-parse', '--short=12', 'HEAD'], { cwd: repoRoot, encoding: 'utf8' }).trim()
  } catch {
    return 'unknown'
  }
}

function canonicalValue(value: unknown): unknown {
  if (value === null || value === undefined) return null
  if (typeof value === 'number') {
    return Number.isInteger(value) ? value : Number(value.toPrecision(12))
  }
  return value
}

export function diffRowSnapshots(
  expectedRows: readonly Record<string, unknown>[],
  actualRows: readonly Record<string, unknown>[],
  keyColumn: string,
  columns: readonly string[],
): string[] {
  const diffs: string[] = []
  const expByKey = new Map<string, Record<string, unknown>>()
  const actByKey = new Map<string, Record<string, unknown>>()
  for (const r of expectedRows) expByKey.set(String(r[keyColumn]), r)
  for (const r of actualRows) actByKey.set(String(r[keyColumn]), r)

  for (const [k, expRow] of expByKey) {
    const actRow = actByKey.get(k)
    if (!actRow) {
      diffs.push(`missing_key_after_restore:${k}`)
      continue
    }
    for (const col of columns) {
      const a = canonicalValue(expRow[col])
      const b = canonicalValue(actRow[col])
      if (a !== b) {
        diffs.push(`column_mismatch:${k}.${col}:expected=${JSON.stringify(a)}:actual=${JSON.stringify(b)}`)
      }
    }
  }
  for (const k of actByKey.keys()) {
    if (!expByKey.has(k)) {
      diffs.push(`unexpected_extra_key_after_restore:${k}`)
    }
  }
  return diffs
}

async function dryRunTarget(
  pg: PgQueryExecutor,
  target: ActiveRetentionTargetSpec,
  businessDate: string,
  runId: string,
  routingRevision: string,
  gitSha: string,
): Promise<{
  domain: string
  table: string
  cutoff_date: string | null
  rows_before: number
  candidates: number
  min_candidate_date: string | null
  max_candidate_date: string | null
  released_before_date: string | null
  dead_tuples_after: number
  receipt: Spec10Receipt
}> {
  const t0 = Date.now()
  const cutoffDate = await resolveTargetCutoffPg(pg, target, businessDate)
  const dom = validateIdent(target.domain, 'domain')
  const tbl = validateIdent(target.table, 'table')
  const dateCol = validateIdent(target.dateColumn, 'date_column')

  const totalRes = await pg.query<{ cnt: number }>(`SELECT COUNT(*)::bigint AS cnt FROM "${dom}"."${tbl}"`)
  const rowsBefore = Number(totalRes.rows[0]?.cnt ?? 0)

  let candidates = 0
  let minDate: string | null = null
  let maxDate: string | null = null
  if (cutoffDate) {
    const candRes = await pg.query<{ cnt: number; min_d: string | null; max_d: string | null }>(
      `SELECT COUNT(*)::bigint AS cnt, MIN("${dateCol}") AS min_d, MAX("${dateCol}") AS max_d
         FROM "${dom}"."${tbl}"
        WHERE "${dateCol}" < $1`,
      [cutoffDate],
    )
    candidates = Number(candRes.rows[0]?.cnt ?? 0)
    minDate = candRes.rows[0]?.min_d ?? null
    maxDate = candRes.rows[0]?.max_d ?? null
  }

  const floorDate = await loadReleasedFloorPg(pg, target.domain, target.datasetId)
  const deadAfter = await queryDeadTuples(pg, target.domain, target.table)
  const elapsedMs = Date.now() - t0

  const receipt: Spec10Receipt = {
    run_id: runId,
    source_engine: 'pg',
    routing_revision: routingRevision,
    domain: target.domain,
    table: target.table,
    cutoff_date: cutoffDate ?? '',
    rows_before: rowsBefore,
    candidates,
    archived_rows: 0,
    deleted_rows: 0,
    rows_after: rowsBefore,
    artifact_id: null,
    checksum: null,
    released_before_date: floorDate,
    lock_wait_ms: 0,
    elapsed_ms: elapsedMs,
    dead_tuples_after: deadAfter,
    git_sha: gitSha,
    status: 'dry_run',
  }

  return {
    domain: target.domain,
    table: target.table,
    cutoff_date: cutoffDate,
    rows_before: rowsBefore,
    candidates,
    min_candidate_date: minDate,
    max_candidate_date: maxDate,
    released_before_date: floorDate,
    dead_tuples_after: deadAfter,
    receipt,
  }
}

export interface RehearsalOptions {
  mode: 'dry-run' | 'rehearse'
  domain: string
  table: string
  allActive: boolean
  businessDate: string
  limit: number
  archiveDir: string
  archivePrefix: string
  restore: boolean
  runId: string
  routingRevision: string
  dsn: string
  pythonBin: string
  repoRoot: string
  requireTrialMarker: boolean
  markerId: string
}

export async function runRetentionRehearsal(opts: RehearsalOptions): Promise<RehearsalRunOutput> {
  if (!ISO_DATE_RE.test(opts.businessDate)) {
    throw new Error(`rehearsal_invalid_business_date:${opts.businessDate}`)
  }
  const normalizedPrefix = validateRehearsalArchivePrefix(opts.archivePrefix)
  const gitSha = getGitSha(opts.repoRoot)

  if (opts.mode === 'rehearse') {
    assertDeleteTargetAllowed(opts.domain, opts.table, opts.limit)
    formalReleasePlanBuilder()
  }

  const pg = new PythonPsycopgExecutor(opts.dsn, opts.pythonBin)
  try {
    const { flow, snapshot: routingSnapshot } = await createInProcessRehearsalRouting(
      pg,
      opts.routingRevision,
    )

    await pg.execute(`SET statement_timeout = '60s'`)
    if (opts.mode === 'dry-run') await pg.execute('SET default_transaction_read_only = on')

    let marker: TrialMarkerInfo | null = null
    if (opts.requireTrialMarker || opts.mode === 'rehearse') {
      marker = await verifyTrialImportMarker(pg, opts.markerId)
    }

    if (opts.mode === 'dry-run') {
      const targets = opts.allActive
        ? ACTIVE_5_RETENTION_TARGETS
        : ACTIVE_5_RETENTION_TARGETS.filter(
            (t) => t.domain === opts.domain && t.table === opts.table,
          )
      if (!targets.length) {
        throw new Error(`rehearsal_unknown_target:${opts.domain}.${opts.table}`)
      }
      const results = []
      for (const t of targets) {
        results.push(await dryRunTarget(pg, t, opts.businessDate, opts.runId, opts.routingRevision, gitSha))
      }
      const primary = results[0]
      return {
        schema_version: SCHEMA_VERSION,
        mode: 'dry-run',
        marker_verified: marker !== null,
        trial_marker: marker,
        in_process_routing: routingSnapshot,
        rehearsal_archive_key: null,
        rehearsal_archive_path: null,
        archived_keys: [],
        deleted_keys: [],
        restore_requested: false,
        restore_verified: false,
        restore_diff_count: 0,
        rows_after_restore: null,
        triggers_re_enabled: null,
        receipt: primary.receipt,
        all_tables_dry_run: results,
      }
    }

    // Mode: `rehearse` (SPEC §10 #2, #3, #5 — bounded delete <= 250 on market.theme_signals + round-trip restore)
    if (flow.getEngine('market') !== 'pg') {
      throw new Error('rehearsal_routing_market_not_pg')
    }
    if (flow.getEngine('learning') !== 'd1') {
      throw new Error('rehearsal_routing_learning_must_remain_d1')
    }

    const target = ACTIVE_5_RETENTION_TARGETS.find(
      (t) => t.domain === opts.domain && t.table === opts.table,
    )
    if (!target) {
      throw new Error(`rehearsal_unknown_target:${opts.domain}.${opts.table}`)
    }
    const { source } = resolveWorkerRetentionSource(target)
    const pgExec = flow.getPgExecutor('market')
    const tStart = Date.now()

    const cutoffDate = await resolveTargetCutoffPg(pgExec, target, opts.businessDate)
    if (!cutoffDate) {
      throw new Error('rehearsal_cutoff_unavailable:insufficient_trading_sessions')
    }

    const columns = await queryTableColumns(pgExec, target.domain, target.table)
    const quotedCols = columns.map((c) => `"${validateIdent(c, 'column')}"`).join(', ')
    const rowsBeforeRes = await pgExec.query<{ cnt: number }>(
      `SELECT COUNT(*)::bigint AS cnt FROM "market"."theme_signals"`,
    )
    const rowsBefore = Number(rowsBeforeRes.rows[0]?.cnt ?? 0)

    const candCountRes = await pgExec.query<{ cnt: number }>(
      `SELECT COUNT(*)::bigint AS cnt FROM "market"."theme_signals" WHERE "date" < $1`,
      [cutoffDate],
    )
    const totalCandidates = Number(candCountRes.rows[0]?.cnt ?? 0)

    // Bounded candidate fetch (<= 250 rows, ordered by date, concept, source matching Worker candidateDayOrder)
    const candRes = await pgExec.query<Record<string, unknown>>(
      `SELECT ${quotedCols}
         FROM "market"."theme_signals"
        WHERE "date" < $1
        ORDER BY "date" ASC, "concept" ASC, "source" ASC, "id" ASC
        LIMIT $2`,
      [cutoffDate, opts.limit],
    )
    const batchRows = candRes.rows
    if (!batchRows.length) {
      throw new Error(`rehearsal_no_eligible_rows_before_cutoff:${cutoffDate}`)
    }

    // Validate exact row contract using Worker's own `buildExactRetentionDelete` (enforces <= 250 rows,
    // <= 1.9 MB binding limit, finite numbers, valid ISO archive dates, uniform columns)
    const rowsForWorkerContract = batchRows.map((row) => ({
      ...row,
      __cursor_key: Number(row.id),
      __archive_date: String(row.date).slice(0, 10),
    }))
    const workerContract = buildExactRetentionDelete(source, rowsForWorkerContract)
    if (new TextEncoder().encode(workerContract.rowsJson).length > RETENTION_CHUNK_MAX_BYTES * 2) {
      throw new Error('rehearsal_chunk_exceeds_budget')
    }

    // Step 1 (SPEC §4): Write rehearsal archive OUTSIDE any PG transaction, strictly under rehearsal/ prefix!
    const artifactId = `rehearsal-${opts.runId}-${target.table}`
    const archiveRelKey = `${normalizedPrefix}${opts.runId}/${target.domain}__${target.table}.json`
    const archiveFullPath = resolve(opts.archiveDir, archiveRelKey)
    mkdirSync(dirname(archiveFullPath), { recursive: true })
    // Same envelope as the formal R2 file (artifactLifecycle.ts writeEvidenceArtifact): rows sit in payload.rows.
    const archivePayload = JSON.stringify({
      schema_version: 'd1-retention-hot-window-drain-v1',
      domain: `retention_${target.policyId}_${target.datasetId}`,
      business_date: opts.businessDate,
      payload: {
        schema_version: 'd1-retention-hot-window-drain-v1',
        policy_id: target.policyId,
        dataset_id: target.datasetId,
        source_domain: target.domain,
        cutoff_date: cutoffDate,
        rows: rowsForWorkerContract,
      },
    })
    writeFileSync(archiveFullPath, archivePayload, 'utf8')
    const rawHash = await sha256Text(archivePayload)
    const checksum = rawHash.startsWith('sha256:') ? rawHash : `sha256:${rawHash}`

    if ((await sha256Text(readFileSync(archiveFullPath, 'utf8'))) !== rawHash) {
      throw new Error('rehearsal_archive_reread_checksum_mismatch')
    }

    const batchIds = batchRows.map((r) => Number(r.id))
    const floorDataset = releasedFloorMarkerDataset(target.datasetId)
    const floorMarker = `${releasedFloorMarkerPrefix(target.datasetId)}${cutoffDate}`
    const prevFloorBeforeDelete = await loadReleasedFloorPg(pgExec, target.domain, target.datasetId)

    // Step 2: the formal 7-step plan, statement for statement (single owner: retentionSourceRelease.ts).
    const plan = formalReleasePlanBuilder()(source, rowsForWorkerContract)
    if (!plan.tableLockSql || !plan.floorLockSql || !plan.floorGuardShareSql || !plan.raiseFloorSql || plan.coldStatsSql) {
      throw new Error('rehearsal_formal_release_plan_unexpected_shape')
    }
    const { tableLockSql, floorLockSql, floorGuardShareSql, raiseFloorSql } = plan
    let lockWaitMs = 0
    let deletedCount = 0
    let floorInsertedThisRun = false
    const releaseTable = sourceReleaseTable(target.domain)

    await pgExec.transaction!(async (tx) => {
      await verifyTrialImportMarker(tx, opts.markerId)
      await tx.execute(plan.lockTimeoutSql)
      const lockStart = Date.now()
      await tx.query(plan.advisoryLockSql, plan.advisoryLockParams)
      const saved = await tx.query(plan.selectReceiptSql, [artifactId])
      if (saved.rows.length > 0) throw new Error(`rehearsal_run_id_already_released:${artifactId}`)
      await tx.execute(tableLockSql)
      await tx.query(plan.rowLockSql, [plan.rowsJson])
      lockWaitMs = Date.now() - lockStart

      const verified = await tx.query<{ expected_count: number; matched_count: number }>(plan.verifySql, [
        plan.rowsJson,
        cutoffDate,
      ])
      const { expected_count: expected, matched_count: matched } = verified.rows[0]
      if (Number(expected) !== batchRows.length || Number(matched) !== batchRows.length) {
        throw new Error(`rehearsal_exact_match_drift:${matched}_of_${expected}`)
      }

      const delRec = await tx.query<{ row_count: number }>(plan.atomicDeleteAndReceiptSql, [
        plan.rowsJson,
        cutoffDate,
        artifactId,
        checksum,
        target.datasetId,
        batchRows.length,
      ])
      deletedCount = Number(delRec.rows[0]?.row_count ?? 0)
      if (deletedCount !== batchRows.length) {
        throw new Error(`rehearsal_delete_count_mismatch:${deletedCount}_vs_${batchRows.length}`)
      }

      await tx.query(floorLockSql, [])
      await tx.query(floorGuardShareSql, [floorDataset, floorMarker])
      const raised = await tx.execute(raiseFloorSql, [
        floorMarker,
        checksum,
        floorDataset,
        batchRows.length,
        floorDataset,
        floorMarker,
      ])
      floorInsertedThisRun = raised.rowCount > 0
    })

    const rowsAfterRes = await pgExec.query<{ cnt: number }>(
      `SELECT COUNT(*)::bigint AS cnt FROM "market"."theme_signals"`,
    )
    const rowsAfter = Number(rowsAfterRes.rows[0]?.cnt ?? 0)
    const releasedFloorAfter = await loadReleasedFloorPg(pgExec, target.domain, target.datasetId)
    const deadTuplesAfter = await queryDeadTuples(pgExec, target.domain, target.table)
    const elapsedMs = Date.now() - tStart

    let restoreVerified = false
    let restoreDiffCount = 0
    let rowsAfterRestore: number | null = null
    let triggersReEnabled: boolean | null = null

    if (opts.restore) {
      // Step 3 (SPEC §10 #3): Read archive back, verify checksum, handle released_before_date floor,
      // restore rows verbatim, and verify 0-diff column-by-column & key-by-key!
      await verifyTrialImportMarker(pgExec, opts.markerId)
      const rereadRaw = readFileSync(archiveFullPath, 'utf8')
      const rereadHash = await sha256Text(rereadRaw)
      const rereadChecksum = rereadHash.startsWith('sha256:') ? rereadHash : `sha256:${rereadHash}`
      if (rereadChecksum !== checksum) {
        throw new Error('rehearsal_archive_reread_checksum_mismatch')
      }
      const archived = (JSON.parse(rereadRaw) as { payload: { rows: Record<string, unknown>[] } }).payload.rows
      const parsedArchive = {
        columns: Object.keys(archived[0]).filter((c) => c !== '__cursor_key' && c !== '__archive_date'),
        rows: archived,
      }

      const placeholders = parsedArchive.columns.map((_, i) => `$${i + 1}`).join(', ')
      const insertCols = parsedArchive.columns.map((c) => `"${validateIdent(c, 'column')}"`).join(', ')
      // Check whether `id` is GENERATED ALWAYS AS IDENTITY
      const idIdentityRes = await pgExec.query<{ is_identity: string; identity_generation: string | null }>(
        `SELECT is_identity, identity_generation
           FROM information_schema.columns
          WHERE table_schema = 'market' AND table_name = 'theme_signals' AND column_name = 'id'`,
      )
      const overridingClause =
        idIdentityRes.rows[0]?.identity_generation === 'ALWAYS' ? ' OVERRIDING SYSTEM VALUE' : ''

      await pgExec.transaction!(async (tx) => {
        // Handle released_before_date floor per SPEC §10 #3: temporarily disable immutable/floor
        // triggers (supporting both plain and LIFO-prefixed `tNNN_` names from translate_triggers.py)
        // only on trial-marked DB, clean rehearsal receipt/floor rows, restore rows, re-enable.
        const trgRes = await tx.query<{ tgname: string; tbl: string }>(
          `SELECT t.tgname, c.relname AS tbl
             FROM pg_trigger t
             JOIN pg_class c ON c.oid = t.tgrelid
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'market'
              AND NOT t.tgisinternal
              AND (
                (c.relname = 'theme_signals' AND t.tgname LIKE '%theme_signals_released_date_insert_v1')
                OR (c.relname = $1 AND t.tgname LIKE $2)
              )`,
          [releaseTable, `%${releaseTable}_immutable_delete`],
        )
        const floorTrgs = trgRes.rows.filter((r) => r.tbl === 'theme_signals').map((r) => validateIdent(r.tgname, 'trigger'))
        const immDelTrgs = trgRes.rows.filter((r) => r.tbl === releaseTable).map((r) => validateIdent(r.tgname, 'trigger'))

        for (const tg of immDelTrgs) {
          await tx.execute(`ALTER TABLE "market"."${releaseTable}" DISABLE TRIGGER "${tg}"`)
        }
        for (const tg of floorTrgs) {
          await tx.execute(`ALTER TABLE "market"."theme_signals" DISABLE TRIGGER "${tg}"`)
        }

        // A failure rolls the whole transaction back, including the trigger state.
        await tx.execute(
          `DELETE FROM "market"."${releaseTable}" WHERE "artifact_id" = $1`,
          [artifactId],
        )
        if (floorInsertedThisRun) {
          await tx.execute(
            `DELETE FROM "market"."${releaseTable}" WHERE "dataset_id" = $1 AND "artifact_id" = $2`,
            [floorDataset, floorMarker],
          )
        }

        for (const row of parsedArchive.rows) {
          const vals = parsedArchive.columns.map((c) => row[c] ?? null)
          await tx.execute(
            `INSERT INTO "market"."theme_signals" (${insertCols})${overridingClause} VALUES (${placeholders})`,
            vals,
          )
        }

        // Re-sync identity/serial sequence for theme_signals.id if present
        await tx.query(
          `SELECT CASE
             WHEN pg_get_serial_sequence('market.theme_signals', 'id') IS NOT NULL
             THEN setval(pg_get_serial_sequence('market.theme_signals', 'id'),
                         COALESCE((SELECT MAX(id) FROM "market"."theme_signals"), 1), true)
             ELSE NULL
           END`,
        )
        for (const tg of floorTrgs) {
          await tx.execute(`ALTER TABLE "market"."theme_signals" ENABLE TRIGGER "${tg}"`)
        }
        for (const tg of immDelTrgs) {
          await tx.execute(`ALTER TABLE "market"."${releaseTable}" ENABLE TRIGGER "${tg}"`)
        }
      })

      // Verify triggers are enabled again
      const trgCheck = await pgExec.query<{ tgname: string; tgenabled: string }>(
        `SELECT t.tgname, t.tgenabled
           FROM pg_trigger t
           JOIN pg_class c ON c.oid = t.tgrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = 'market'
            AND NOT t.tgisinternal
            AND (
              (c.relname = 'theme_signals' AND t.tgname LIKE '%theme_signals_released_date_insert_v1')
              OR (c.relname = $1 AND t.tgname LIKE $2)
            )`,
        [releaseTable, `%${releaseTable}_immutable_delete`],
      )
      triggersReEnabled = trgCheck.rows.length > 0 && trgCheck.rows.every((r) => r.tgenabled === 'O')

      // Verify restored rows column-by-column & key-by-key
      const restoredRes = await pgExec.query<Record<string, unknown>>(
        `SELECT ${quotedCols}
           FROM "market"."theme_signals"
          WHERE "id" = ANY($1::bigint[])
          ORDER BY "id" ASC`,
        [batchIds],
      )
      const diffs = diffRowSnapshots(batchRows, restoredRes.rows, 'id', columns)
      restoreDiffCount = diffs.length

      const finalCountRes = await pgExec.query<{ cnt: number }>(
        `SELECT COUNT(*)::bigint AS cnt FROM "market"."theme_signals"`,
      )
      rowsAfterRestore = Number(finalCountRes.rows[0]?.cnt ?? 0)
      const floorAfterRestore = await loadReleasedFloorPg(pgExec, target.domain, target.datasetId)
      if (restoreDiffCount !== 0 || rowsAfterRestore !== rowsBefore || floorAfterRestore !== prevFloorBeforeDelete) {
        throw new Error(
          `rehearsal_restore_diff_nonzero:diffs=${restoreDiffCount}:rows=${rowsAfterRestore}_vs_${rowsBefore}:floor=${floorAfterRestore}_vs_${prevFloorBeforeDelete}`,
        )
      }
      restoreVerified = true
    }

    const receipt: Spec10Receipt = {
      run_id: opts.runId,
      source_engine: 'pg',
      routing_revision: opts.routingRevision,
      domain: target.domain,
      table: target.table,
      cutoff_date: cutoffDate,
      rows_before: rowsBefore,
      candidates: totalCandidates,
      archived_rows: batchRows.length,
      deleted_rows: deletedCount,
      rows_after: rowsAfter,
      artifact_id: artifactId,
      checksum,
      released_before_date: releasedFloorAfter,
      lock_wait_ms: lockWaitMs,
      elapsed_ms: elapsedMs,
      dead_tuples_after: deadTuplesAfter,
      git_sha: gitSha,
      status: opts.restore ? (restoreVerified ? 'rehearsed_and_restored' : 'restore_failed') : 'deleted',
    }

    return {
      schema_version: SCHEMA_VERSION,
      mode: 'rehearse',
      marker_verified: true,
      trial_marker: marker,
      in_process_routing: routingSnapshot,
      rehearsal_archive_key: archiveRelKey,
      rehearsal_archive_path: archiveFullPath,
      archived_keys: batchIds,
      deleted_keys: batchIds,
      restore_requested: opts.restore,
      restore_verified: restoreVerified,
      restore_diff_count: restoreDiffCount,
      rows_after_restore: rowsAfterRestore,
      triggers_re_enabled: triggersReEnabled,
      receipt,
    }
  } finally {
    setDefaultPgExecutorResolver(null)
    await pg.close()
  }
}

function parseCliArgs(argv: string[]): RehearsalOptions {
  const getFlag = (name: string): string | undefined => {
    const idx = argv.indexOf(name)
    return idx >= 0 && idx + 1 < argv.length ? argv[idx + 1] : undefined
  }
  const hasFlag = (name: string): boolean => argv.includes(name)

  const modeRaw = (getFlag('--mode') ?? 'dry-run').trim()
  if (modeRaw !== 'dry-run' && modeRaw !== 'rehearse') {
    throw new Error(`rehearsal_invalid_mode:${modeRaw}`)
  }
  const dsnEnv = getFlag('--dsn-env')
  if (modeRaw === 'rehearse' && !dsnEnv) throw new Error('rehearsal_dsn_env_required')
  const dsnCandidates = dsnEnv ? [dsnEnv] : ['CLOUDSQL_TEST_PG_DSN', 'PG_REHEARSE_DSN', 'CLOUDSQL_DSN']
  let dsn = ''
  for (const envName of dsnCandidates) {
    const val = (process.env[envName] ?? '').trim()
    if (val) {
      dsn = val
      break
    }
  }
  if (!dsn) {
    throw new Error(`rehearsal_dsn_missing:checked=${dsnCandidates.join(',')}`)
  }

  const __dirname = dirname(fileURLToPath(import.meta.url))
  const repoRoot = resolve(__dirname, '../..')
  const businessDate =
    getFlag('--business-date') ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const runId = getFlag('--run-id') ?? `rehearse-${Date.now()}`

  return {
    mode: modeRaw,
    domain: getFlag('--domain') ?? 'market',
    table: getFlag('--table') ?? 'theme_signals',
    allActive: hasFlag('--all-active'),
    businessDate,
    limit: Number(getFlag('--limit') ?? REHEARSAL_MAX_BATCH_LIMIT),
    archiveDir: resolve(getFlag('--archive-dir') ?? resolve(repoRoot, '.tmp-rehearsal-archives')),
    archivePrefix: getFlag('--archive-prefix') ?? 'rehearsal/pg-retention/',
    restore: !hasFlag('--no-restore'),
    runId,
    routingRevision: getFlag('--routing-revision') ?? `rehearsal:${runId}`,
    dsn,
    pythonBin: getFlag('--python-bin') ?? process.env.PG_PYTHON ?? 'python3',
    repoRoot,
    requireTrialMarker: !hasFlag('--skip-marker-on-dry-run'),
    markerId: (getFlag('--marker-id') ?? '').trim(),
  }
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2)
  const outIdx = argv.indexOf('--out-json')
  const outJsonPath = outIdx >= 0 ? argv[outIdx + 1] : undefined
  try {
    const opts = parseCliArgs(argv)
    const secrets = extractDsnSecrets(opts.dsn)
    const output = await runRetentionRehearsal(opts)
    const rendered = sanitizeText(JSON.stringify(output, null, 2), secrets) + '\n'
    if (outJsonPath) {
      writeFileSync(resolve(outJsonPath), rendered, 'utf8')
    }
    process.stdout.write(rendered)
  } catch (err) {
    const msg = sanitizeText(err instanceof Error ? err.message : String(err))
    process.stderr.write(JSON.stringify({ schema_version: SCHEMA_VERSION, ok: false, error: msg }) + '\n')
    process.exit(2)
  }
}

const isMain = process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)
if (isMain) {
  main().catch((err) => {
    process.stderr.write(
      JSON.stringify({
        schema_version: SCHEMA_VERSION,
        ok: false,
        error: sanitizeText(err instanceof Error ? err.message : String(err)),
      }) + '\n',
    )
    process.exit(2)
  })
}
