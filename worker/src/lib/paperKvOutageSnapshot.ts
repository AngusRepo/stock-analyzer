/**
 * Card #965: Paper KV Total Outage Exit Fallback (Cloud SQL-only snapshot).
 *
 * Source SPEC: output/kv-outage-exit-fallback-20261225/SPEC.md §1-§7
 * (incorporating 2026-12-26 01:09 TW SA correction to §7(2)-(3)).
 *
 * Invariants:
 *   1. Cloud SQL ONLY: snapshot table `paper.paper_kv_outage_snapshots_v1` exists
 *      exclusively in Cloud SQL (`scripts/cloudsql/pg_migrations/paper/0001_paper_kv_outage_snapshot.sql`).
 *      Zero D1 tables, zero D1 migrations, zero D1 writes on KV outage.
 *   2. Capture gate: snapshot is written ONLY when `db:routing:v1:paper` resolves to
 *      Cloud SQL (`pg`) AND AFTER today is confirmed as an open trading day.
 *      Updated only when `payload_sha256` changes (<= a few rows/writes per day, 1 row/date).
 *   3. KV total outage vs key-deleted distinction:
 *      - Key deleted (`kv.get` resolves to `null`): NEVER falls back to snapshot;
 *        preserves exact `main` fail-closed / default behavior.
 *      - Single-key `regime` read failure while rest of KV is healthy: stays in
 *        normal mode (identical to `main`).
 *      - KV read throws across short retry on critical config/routing/session reads:
 *        loads today's snapshot directly from Cloud SQL `paper` executor (zero KV
 *        reads to find PG; cold-start safe).
 *   4. Strict validation gates (all fail-closed -> 0 sells + alert):
 *      - `row.trade_date === today && payload.trade_date === today`
 *      - `row.invalidated_at == null` (P5 rollback invalidation check)
 *      - `sha256(row.payload_json) === row.payload_sha256`
 *      - `payload.trading_day_confirmed === true`
 *      - All 7 domain routings valid & `paper` engine === `'pg'`
 *      - `trading:config` and `trading:risk_config` pass the exact same normal parsers/validators
 *      - `holiday:*` (-14d..+14d) and `market:twse_holiday_schedule:v2:<year>` (both years on year-crossing)
 *      - Exception: if ONLY `market:daytrade_eligible` is missing/corrupt, keep snapshot active,
 *        skip same-day bought positions + alert, and sell all other positions normally.
 *   5. Buy blocking: in snapshot mode `canExecuteNewBuys()` is strictly `false` —
 *      0 intraday buys, 0 morning pending buys, 0 post-recompute/replan buys, 0 rerank buys.
 *   6. Concurrency lease: during KV outage, replaces `cron:intraday-lock` with a 120s TTL
 *      atomic single-row lease on `paper.paper_kv_outage_snapshots_v1`.
 *   7. Alert dedup (SPEC 2026-12-26 CR r2 correction):
 *      - With PG & today's snapshot row: conditional single-row UPDATE on `outage_alerted_at`,
 *        `stale_alerted_at`, `recovered_alerted_at`; reverts column to NULL on delivery failure.
 *      - Without PG / without today's row / unreadable snapshot table: Cloudflare Cache API
 *        dedup (max 1 alert per 30 min across cold starts); when Cache API is also unavailable,
 *        fixed clock gate (:00 and :30 minutes only) + in-isolate dedup. Recovery emits 1 alert.
 *   8. Cooldown backfill: failed `paper:cooldown:*` / `paper:stop_day_freeze:*` writes during
 *      outage are queued into `pending_cooldowns_json` and flushed back to KV on recovery.
 */

import type { Bindings } from '../types'
import { DATA_DOMAINS, type DataDomain } from './dataDomainRegistry'
import { capturePaperNotification, paperExecutionDate, paperExecutionFetch, paperExecutionNow, scopedPaperAccountId } from './paperExecutionScope'
import {
  classifyPgErrorCode,
  createFrozenFlowRoutingFromDecisions,
  parseDomainRoutingRaw,
  PgExecutionError,
  pgNativeRoutingKvKey,
  resolveDefaultPgExecutor,
  type DomainRoutingDecision,
  type FlowRoutingContext,
  type PgQueryExecutor,
} from './pgNativeRouting'
import {
  parseAndValidateTradingConfigRaw,
  type TradingConfig,
} from './tradingConfig'
import {
  parseRiskConfigRaw,
  RISK_CONFIG_KV_KEY,
  riskConfigUnavailable,
  type RiskConfig,
} from './riskConfig'
import {
  LEGACY_REGIME_KEY,
  LEGACY_REGIME_META_KEY,
  MARKET_REGIME_STATE_KEY,
} from './marketRegimeState'

export const PAPER_KV_OUTAGE_SNAPSHOT_SCHEMA_VERSION = 'paper-kv-outage-snapshot-v1' as const
export const SNAPSHOT_HOLIDAY_WINDOW_DAYS = 14
export const PAPER_KV_OUTAGE_LEASE_TTL_SECONDS = 120
export const SNAPSHOT_PG_LOCK_TIMEOUT_MS = 5_000
export const SNAPSHOT_PG_STATEMENT_TIMEOUT_MS = 5_200
export const SNAPSHOT_PG_TOTAL_TIMEOUT_MS = 6_000
const DEFAULT_KV_RETRY_ATTEMPTS = 2
const DEFAULT_KV_RETRY_DELAY_MS = 25
export const DEFAULT_KV_CALL_TIMEOUT_MS = 1_500
export const DEFAULT_KV_ROUND_BUDGET_MS = 3_000

const KV_TIMEOUT_GLOBAL_CONFIG_SYMBOL = Symbol.for('stockvision.paper.kv_timeout_config.v1')
const KV_ROUND_BUDGET_SYMBOL = Symbol.for('stockvision.paper.kv_round_budget.v1')

export class KvTimeoutError extends Error {
  readonly isKvTimeout = true as const
  readonly timeoutMs: number
  constructor(detail: string, timeoutMs = 0) {
    super(`kv_timeout:${detail}`)
    this.name = 'KvTimeoutError'
    this.timeoutMs = timeoutMs
  }
}

export function isKvTimeoutError(err: unknown): boolean {
  return Boolean(
    err && typeof err === 'object'
    && ((err as { isKvTimeout?: unknown }).isKvTimeout === true || (err as { name?: unknown }).name === 'KvTimeoutError'),
  )
}

export interface RoundKvTimeoutBudget {
  callTimeoutMs: number
  roundBudgetMs: number
  spentWaitMs: number
  tripped: boolean
  tripReason: string | null
}

// ─── Static PostgreSQL 16 Statements (Cloud SQL `paper` schema only, single-row PK) ───

const SQL_SET_LOCAL_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"
const SQL_SET_LOCAL_STATEMENT_TIMEOUT = "SET LOCAL statement_timeout = '5200ms'"

const SQL_UPSERT_SNAPSHOT = `
INSERT INTO paper.paper_kv_outage_snapshots_v1
  (trade_date, payload_json, payload_sha256, captured_at, updated_at, paused_at, paused_reason)
VALUES ($1, $2, $3, $4, $4, NULL, NULL)
ON CONFLICT (trade_date) DO UPDATE SET
  payload_json = EXCLUDED.payload_json,
  payload_sha256 = EXCLUDED.payload_sha256,
  captured_at = EXCLUDED.captured_at,
  updated_at = EXCLUDED.updated_at,
  paused_at = NULL,
  paused_reason = NULL
WHERE (
  paper.paper_kv_outage_snapshots_v1.payload_sha256 IS DISTINCT FROM EXCLUDED.payload_sha256
  OR paper.paper_kv_outage_snapshots_v1.paused_at IS NOT NULL
)
  AND paper.paper_kv_outage_snapshots_v1.invalidated_at IS NULL
RETURNING trade_date, payload_sha256
`

const SQL_SELECT_SNAPSHOT_BY_DATE = `
SELECT trade_date, payload_json, payload_sha256, captured_at, updated_at,
       invalidated_at, invalidated_reason,
       paused_at, paused_reason,
       outage_alerted_at, stale_alerted_at, recovered_alerted_at,
       lease_owner, lease_expires_at, pending_cooldowns_json
  FROM paper.paper_kv_outage_snapshots_v1
 WHERE trade_date = $1
`

const SQL_MARK_SNAPSHOT_PAUSED = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET paused_at = $1,
       paused_reason = $2,
       updated_at = $1
 WHERE trade_date = $3
   AND invalidated_at IS NULL
RETURNING trade_date
`

const SQL_CLEAR_SNAPSHOT_PAUSED = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET paused_at = NULL,
       paused_reason = NULL,
       updated_at = $1
 WHERE trade_date = $2
   AND paused_at IS NOT NULL
RETURNING trade_date
`

const SQL_SELECT_LATEST_SNAPSHOT_DATE = `
SELECT trade_date, invalidated_at
  FROM paper.paper_kv_outage_snapshots_v1
 ORDER BY trade_date DESC
 LIMIT 1
`

const SQL_INVALIDATE_SNAPSHOT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET invalidated_at = COALESCE(invalidated_at, $1),
       invalidated_reason = COALESCE(invalidated_reason, $2),
       updated_at = $1
 WHERE trade_date = $3
RETURNING trade_date
`

const SQL_ACQUIRE_OUTAGE_LEASE = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET lease_owner = $1,
       lease_expires_at = $2,
       updated_at = $3
 WHERE trade_date = $4
   AND invalidated_at IS NULL
   AND (lease_expires_at IS NULL OR lease_expires_at <= $3 OR lease_owner = $1)
RETURNING lease_owner
`

const SQL_RELEASE_OUTAGE_LEASE = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET lease_owner = NULL,
       lease_expires_at = NULL,
       updated_at = $1
 WHERE trade_date = $2
   AND lease_owner = $3
`

const SQL_VERIFY_OUTAGE_LEASE_OWNED = `
SELECT lease_owner
  FROM paper.paper_kv_outage_snapshots_v1
 WHERE trade_date = $1
   AND invalidated_at IS NULL
   AND lease_owner = $2
   AND lease_expires_at > $3
`

const SQL_LOCK_OUTAGE_LEASE_OWNED = `
SELECT lease_owner
  FROM paper.paper_kv_outage_snapshots_v1
 WHERE trade_date = $1
   AND invalidated_at IS NULL
   AND lease_owner = $2
   AND lease_expires_at > $3
 FOR UPDATE
`

const SQL_CLAIM_OUTAGE_ALERT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET outage_alerted_at = $1,
       updated_at = $1
 WHERE trade_date = $2
   AND outage_alerted_at IS NULL
RETURNING trade_date
`

const SQL_REVERT_OUTAGE_ALERT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET outage_alerted_at = NULL,
       updated_at = $1
 WHERE trade_date = $2
   AND outage_alerted_at = $3
`

const SQL_CLAIM_STALE_ALERT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET stale_alerted_at = $1,
       updated_at = $1
 WHERE trade_date = $2
   AND stale_alerted_at IS NULL
RETURNING trade_date
`

const SQL_REVERT_STALE_ALERT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET stale_alerted_at = NULL,
       updated_at = $1
 WHERE trade_date = $2
   AND stale_alerted_at = $3
`

const SQL_CLAIM_RECOVERED_ALERT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET recovered_alerted_at = $1,
       updated_at = $1
 WHERE trade_date = $2
   AND outage_alerted_at IS NOT NULL
   AND recovered_alerted_at IS NULL
RETURNING trade_date
`

const SQL_REVERT_RECOVERED_ALERT = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET recovered_alerted_at = NULL,
       updated_at = $1
 WHERE trade_date = $2
   AND recovered_alerted_at = $3
`

const SQL_APPEND_PENDING_COOLDOWN = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET pending_cooldowns_json = (
     COALESCE(pending_cooldowns_json::jsonb, '[]'::jsonb) || $1::jsonb
   )::text,
       updated_at = $2
 WHERE trade_date = $3
`

const SQL_SELECT_PENDING_COOLDOWN_ROWS = `
SELECT trade_date, pending_cooldowns_json
  FROM paper.paper_kv_outage_snapshots_v1
 WHERE pending_cooldowns_json <> '[]'
 ORDER BY trade_date ASC
`

const SQL_SELECT_PENDING_COOLDOWNS_FOR_UPDATE = `
SELECT pending_cooldowns_json
  FROM paper.paper_kv_outage_snapshots_v1
 WHERE trade_date = $1
 FOR UPDATE
`

const SQL_SET_PENDING_COOLDOWNS = `
UPDATE paper.paper_kv_outage_snapshots_v1
   SET pending_cooldowns_json = $1,
       updated_at = $2
 WHERE trade_date = $3
`

const SQL_PG_SELL_DELETE_POSITION = `
DELETE FROM paper.paper_positions
 WHERE account_id = $1
   AND symbol = $2
   AND shares = $3
RETURNING symbol, shares
`

const SQL_PG_SELL_UPDATE_POSITION = `
UPDATE paper.paper_positions
   SET shares = $1,
       updated_at = $2
 WHERE account_id = $3
   AND symbol = $4
   AND shares = $5
RETURNING symbol, shares
`

const SQL_PG_SELL_INSERT_ORDER = `
INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, $9, $10, $11, $12)
RETURNING id
`

const SQL_PG_SELL_INSERT_SETTLEMENT = `
INSERT INTO paper.paper_settlements
  (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
VALUES ($1, $2, $3, 'sell', $4, $5, $6)
RETURNING id
`

// ─── Types ──────────────────────────────────────────────────────────────────

export interface PaperKvOutageSnapshotRegimePayload {
  market_regime_state_raw: string | null
  ml_regime_meta_raw: string | null
  ml_regime_raw: string | null
}

export interface PaperKvOutageSnapshotPayload {
  schema_version: typeof PAPER_KV_OUTAGE_SNAPSHOT_SCHEMA_VERSION
  trade_date: string
  trading_day_confirmed: true
  routing: Record<DataDomain, string>
  trading_config_raw: string
  risk_config_raw: string
  regime: PaperKvOutageSnapshotRegimePayload
  holidays: Record<string, string | null>
  twse_holiday_schedules: Record<string, string | null>
  daytrade_eligible_raw: string | null
}

export interface PaperKvOutageSnapshotRow {
  trade_date: string
  payload_json: string
  payload_sha256: string
  captured_at: string
  updated_at: string
  invalidated_at: string | null
  invalidated_reason: string | null
  paused_at?: string | null
  paused_reason?: string | null
  outage_alerted_at: string | null
  stale_alerted_at: string | null
  recovered_alerted_at: string | null
  lease_owner: string | null
  lease_expires_at: string | null
  pending_cooldowns_json: string
}

export interface PaperKvOutageAuditMarker {
  readonly used: true
  readonly trade_date: string
  readonly captured_at: string
  readonly payload_sha256: string
}

export interface ValidatedPaperKvOutageSnapshot {
  readonly tradeDate: string
  readonly capturedAt: string
  readonly payloadSha256: string
  readonly payload: PaperKvOutageSnapshotPayload
  readonly tradingConfig: TradingConfig
  readonly riskConfig: RiskConfig
  readonly routingDecisions: Readonly<Record<DataDomain, DomainRoutingDecision>>
  readonly flowRouting: FlowRoutingContext
  readonly daytradeEligibleBroken: boolean
  readonly daytradeEligibleSymbols: ReadonlySet<string> | null
  readonly auditMarker: PaperKvOutageAuditMarker
}

export type KvOutageSnapshotUnavailableReason =
  | 'pg_unavailable'
  | 'snapshot_table_unreadable'
  | 'snapshot_missing'
  | 'snapshot_stale'
  | 'snapshot_invalidated'
  | 'snapshot_paused'
  | 'snapshot_sha_mismatch'
  | 'snapshot_invalid_payload'
  | 'snapshot_paper_not_pg'

export class KvOutageSnapshotUnavailableError extends Error {
  readonly reason: KvOutageSnapshotUnavailableReason
  readonly tradeDate: string

  constructor(reason: KvOutageSnapshotUnavailableReason, tradeDate: string, detail?: string) {
    super(`kv_outage_snapshot_unavailable:${reason}:${tradeDate}${detail ? `:${detail}` : ''}`)
    this.name = 'KvOutageSnapshotUnavailableError'
    this.reason = reason
    this.tradeDate = tradeDate
  }
}

export interface PendingCooldownBackfillEntry {
  kind: 'cooldown' | 'stop_day_freeze'
  key: string
  payload_json: string
  ttl_seconds: number
  symbol: string
  category: string
  trade_date: string
  queued_at: string
}

export type OutageAlertKind = 'outage' | 'stale' | 'recovered'

export interface PaperKvOutageRuntime {
  readonly mode: 'normal' | 'kv_outage_snapshot'
  readonly snapshot: ValidatedPaperKvOutageSnapshot | null
  readonly exitEnv: Bindings
  readonly tradingConfig: TradingConfig
  readonly riskConfig: RiskConfig
  readonly executionRouting: FlowRoutingContext | null
  readonly executionRoutingError: unknown
  readonly canExecuteNewBuys: boolean
  readonly shouldCaptureSnapshot: boolean
}

export interface SnapshotCaptureResult {
  status:
    | 'captured'
    | 'unchanged'
    | 'skipped_sandbox'
    | 'skipped_not_trading_day'
    | 'skipped_paper_not_pg'
    | 'skipped_pg_unconfigured'
    | 'skipped_incomplete_kv'
    | 'error'
  tradeDate: string
  payloadSha256?: string
  reason?: string
}

// ─── Process-local alert throttle state (NEVER used for snapshot SHA dedup or cold-start fallback!) ───

const NO_PG_ALERT_DEDUP_TTL_SECONDS = 1800
const NO_PG_ALERT_DEDUP_TTL_MS = NO_PG_ALERT_DEDUP_TTL_SECONDS * 1000
const NO_PG_ALERT_CACHE_ORIGIN = 'https://paper-kv-outage-alert.internal'

const _adminTriggerDegradedAlertedByKey = new Set<string>()
const _noPgAlertSentAtMsByKey = new Map<string, number>()
const _noPgIncidentActiveByDate = new Set<string>()
const _missingRoutingAlertedByKey = new Set<string>()

let _alertDedupCacheOverrideForTests: Cache | null | undefined = undefined

let _kvRetryConfig = {
  attempts: DEFAULT_KV_RETRY_ATTEMPTS,
  delayMs: DEFAULT_KV_RETRY_DELAY_MS,
  callTimeoutMs: DEFAULT_KV_CALL_TIMEOUT_MS,
  roundBudgetMs: DEFAULT_KV_ROUND_BUDGET_MS,
}

function syncGlobalKvTimeoutConfig(): void {
  ;(globalThis as Record<PropertyKey, unknown>)[KV_TIMEOUT_GLOBAL_CONFIG_SYMBOL] = {
    callTimeoutMs: _kvRetryConfig.callTimeoutMs,
    roundBudgetMs: _kvRetryConfig.roundBudgetMs,
  }
}
syncGlobalKvTimeoutConfig()

let _snapshotPgTotalTimeoutMs = SNAPSHOT_PG_TOTAL_TIMEOUT_MS

export function resetPaperKvOutageSnapshotStateForTests(): void {
  _adminTriggerDegradedAlertedByKey.clear()
  _noPgAlertSentAtMsByKey.clear()
  _noPgIncidentActiveByDate.clear()
  _missingRoutingAlertedByKey.clear()
  _alertDedupCacheOverrideForTests = undefined
  _snapshotPgTotalTimeoutMs = SNAPSHOT_PG_TOTAL_TIMEOUT_MS
  _kvRetryConfig = {
    attempts: DEFAULT_KV_RETRY_ATTEMPTS,
    delayMs: DEFAULT_KV_RETRY_DELAY_MS,
    callTimeoutMs: DEFAULT_KV_CALL_TIMEOUT_MS,
    roundBudgetMs: DEFAULT_KV_ROUND_BUDGET_MS,
  }
  syncGlobalKvTimeoutConfig()
}

export function setAlertDedupCacheForTests(cache: Cache | null | undefined): void {
  _alertDedupCacheOverrideForTests = cache
}

export function setKvOutageRetryConfigForTests(opts: {
  attempts?: number
  delayMs?: number
  callTimeoutMs?: number
  roundBudgetMs?: number
}): void {
  _kvRetryConfig = {
    attempts: Math.max(1, Math.floor(opts.attempts ?? DEFAULT_KV_RETRY_ATTEMPTS)),
    delayMs: Math.max(0, Math.floor(opts.delayMs ?? DEFAULT_KV_RETRY_DELAY_MS)),
    callTimeoutMs: Math.max(1, Math.floor(opts.callTimeoutMs ?? DEFAULT_KV_CALL_TIMEOUT_MS)),
    roundBudgetMs: Math.max(1, Math.floor(opts.roundBudgetMs ?? DEFAULT_KV_ROUND_BUDGET_MS)),
  }
  syncGlobalKvTimeoutConfig()
}

export function getRoundKvTimeoutBudget(target: unknown): RoundKvTimeoutBudget | null {
  if (!target || typeof target !== 'object') return null
  const direct = (target as Record<PropertyKey, unknown>)[KV_ROUND_BUDGET_SYMBOL] as RoundKvTimeoutBudget | undefined
  if (direct) return direct
  const maybeKv = (target as { KV?: unknown }).KV
  if (maybeKv && typeof maybeKv === 'object') {
    const viaKv = (maybeKv as Record<PropertyKey, unknown>)[KV_ROUND_BUDGET_SYMBOL] as RoundKvTimeoutBudget | undefined
    if (viaKv) return viaKv
  }
  return null
}

async function runKvOpWithTimeout<T>(
  op: () => Promise<T>,
  label: string,
  options?: { timeoutMs?: number; budget?: RoundKvTimeoutBudget | null },
): Promise<T> {
  const budget = options?.budget ?? null
  if (budget?.tripped) {
    throw new KvTimeoutError(`short_circuited:${label}:${budget.tripReason ?? 'budget_exhausted'}`, 0)
  }
  const baseTimeoutMs = Math.max(1, Math.floor(options?.timeoutMs ?? budget?.callTimeoutMs ?? _kvRetryConfig.callTimeoutMs))
  let effectiveTimeoutMs = baseTimeoutMs
  if (budget) {
    const remaining = Math.floor(budget.roundBudgetMs - budget.spentWaitMs)
    if (remaining <= 0) {
      budget.tripped = true
      budget.tripReason = budget.tripReason ?? `budget_exhausted:${label}`
      throw new KvTimeoutError(`budget_exhausted:${label}`, 0)
    }
    effectiveTimeoutMs = Math.max(1, Math.min(baseTimeoutMs, remaining))
  }
  const t0 = Date.now()
  let timer: ReturnType<typeof setTimeout> | null = null
  try {
    return await Promise.race([
      op(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new KvTimeoutError(`${label}:${effectiveTimeoutMs}ms`, effectiveTimeoutMs)), effectiveTimeoutMs)
      }),
    ])
  } catch (err) {
    if (budget) {
      const elapsed = Math.max(0, Date.now() - t0)
      budget.spentWaitMs += elapsed
      if (budget.spentWaitMs >= budget.roundBudgetMs) {
        budget.tripped = true
        budget.tripReason = budget.tripReason ?? (isKvTimeoutError(err) ? `timeout:${label}` : `slow_error:${label}`)
      }
    }
    throw err
  } finally {
    if (timer != null) clearTimeout(timer)
  }
}

export function createRoundBoundedExitKv(
  underlyingKv: KVNamespace | null | undefined,
  options?: { callTimeoutMs?: number; roundBudgetMs?: number; budget?: RoundKvTimeoutBudget },
): {
  kv: KVNamespace
  budget: RoundKvTimeoutBudget
  trip: (reason: string) => void
} {
  const existingBudget = options?.budget ?? getRoundKvTimeoutBudget(underlyingKv)
  const budget: RoundKvTimeoutBudget = existingBudget ?? {
    callTimeoutMs: Math.max(1, Math.floor(options?.callTimeoutMs ?? _kvRetryConfig.callTimeoutMs)),
    roundBudgetMs: Math.max(1, Math.floor(options?.roundBudgetMs ?? _kvRetryConfig.roundBudgetMs)),
    spentWaitMs: 0,
    tripped: false,
    tripReason: null,
  }
  const trip = (reason: string) => {
    budget.tripped = true
    if (!budget.tripReason) budget.tripReason = reason
  }
  const wrapped = {
    get: async (key: string, type?: unknown): Promise<unknown> => {
      if (!underlyingKv || typeof underlyingKv.get !== 'function') {
        throw new Error(`kv_binding_missing:${key}`)
      }
      return await runKvOpWithTimeout(
        () => (underlyingKv.get as (k: string, t?: unknown) => Promise<unknown>)(key, type),
        `get:${key}`,
        { budget },
      )
    },
    put: async (key: string, value: string | ArrayBuffer | ArrayBufferView | ReadableStream, opts?: Parameters<KVNamespace['put']>[2]) => {
      if (!underlyingKv || typeof underlyingKv.put !== 'function') {
        throw new Error(`kv_binding_missing:${key}`)
      }
      return await runKvOpWithTimeout(
        () => underlyingKv.put(key, value as any, opts),
        `put:${key}`,
        { budget },
      )
    },
    delete: async (key: string) => {
      if (!underlyingKv || typeof underlyingKv.delete !== 'function') {
        throw new Error(`kv_binding_missing:${key}`)
      }
      return await runKvOpWithTimeout(
        () => underlyingKv.delete(key),
        `delete:${key}`,
        { budget },
      )
    },
    list: async (opts?: Parameters<KVNamespace['list']>[0]) => {
      if (!underlyingKv || typeof underlyingKv.list !== 'function') {
        throw new Error('kv_binding_missing:list')
      }
      return await runKvOpWithTimeout(
        () => underlyingKv.list(opts),
        'list',
        { budget },
      )
    },
    getWithMetadata: async (key: string, type?: unknown) => {
      const rawWithMeta = underlyingKv as unknown as { getWithMetadata?: (k: string, t?: unknown) => Promise<unknown> } | undefined
      if (rawWithMeta && typeof rawWithMeta.getWithMetadata === 'function') {
        return await runKvOpWithTimeout(
          () => rawWithMeta.getWithMetadata!(key, type),
          `getWithMetadata:${key}`,
          { budget },
        )
      }
      return { value: await wrapped.get(key, type), metadata: null, cacheStatus: null }
    },
  } as unknown as KVNamespace
  Object.defineProperty(wrapped, KV_ROUND_BUDGET_SYMBOL, {
    value: budget,
    enumerable: false,
    configurable: true,
  })
  return { kv: wrapped, budget, trip }
}

export function attachRoundKvTimeoutBudget<T extends Bindings>(env: T, budget: RoundKvTimeoutBudget): T {
  const { kv } = createRoundBoundedExitKv(env.KV, { budget })
  const cloned = Object.assign(Object.create(Object.getPrototypeOf(env)), env, { KV: kv }) as T
  Object.defineProperty(cloned, KV_ROUND_BUDGET_SYMBOL, {
    value: budget,
    enumerable: false,
    configurable: true,
  })
  return cloned
}

export function setSnapshotPgTimeoutForTests(totalTimeoutMs?: number): void {
  _snapshotPgTotalTimeoutMs = totalTimeoutMs != null && Number.isFinite(totalTimeoutMs) && totalTimeoutMs > 0
    ? Math.floor(totalTimeoutMs)
    : SNAPSHOT_PG_TOTAL_TIMEOUT_MS
}

class SnapshotPgTimeoutError extends Error {
  readonly code = 'SNAPSHOT_PG_TIMEOUT'
  constructor(timeoutMs: number) {
    super(`snapshot_pg_timeout:${timeoutMs}ms`)
    this.name = 'TimeoutError'
  }
}

async function withSnapshotPgTimeout<T>(op: () => Promise<T>, totalTimeoutMs = _snapshotPgTotalTimeoutMs): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | null = null
  try {
    return await Promise.race([
      op(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new SnapshotPgTimeoutError(totalTimeoutMs)), totalTimeoutMs)
      }),
    ])
  } finally {
    if (timer != null) clearTimeout(timer)
  }
}

/**
 * Execute a snapshot Cloud SQL operation inside a bounded transaction with
 * `SET LOCAL lock_timeout = '5s'`, `SET LOCAL statement_timeout = '5s'`, and a
 * JS total timeout cap so PG lock contention or hung sockets never stall stop-loss.
 */
async function runSnapshotPgTransaction<T>(
  pg: PgQueryExecutor,
  fn: (tx: PgQueryExecutor) => Promise<T>,
  options?: { totalTimeoutMs?: number },
): Promise<T> {
  const timeoutMs = options?.totalTimeoutMs ?? _snapshotPgTotalTimeoutMs
  return await withSnapshotPgTimeout(async () => {
    if (typeof pg.transaction === 'function') {
      return await pg.transaction(async (tx) => {
        await tx.execute(SQL_SET_LOCAL_LOCK_TIMEOUT, [])
        await tx.execute(SQL_SET_LOCAL_STATEMENT_TIMEOUT, [])
        return await fn(tx)
      })
    }
    return await fn(pg)
  }, timeoutMs)
}

// ─── Symbol Tagging for Active Snapshot Mode ────────────────────────────────

const KV_OUTAGE_SNAPSHOT_SYMBOL = Symbol.for('stockvision.paper.kv_outage_snapshot.v1')
const KV_OUTAGE_LEASE_OWNER_SYMBOL = Symbol.for('stockvision.paper.kv_outage_lease_owner.v1')
const KV_OUTAGE_DAYTRADE_ALERT_SYMBOL = Symbol.for('stockvision.paper.kv_outage_daytrade_alert.v1')
const KV_OUTAGE_DAYTRADE_CORRUPT_ALERT_FN_SYMBOL = Symbol.for('stockvision.paper.kv_outage_daytrade_corrupt_alert_fn.v1')
const KV_OUTAGE_ROUND_DEGRADATION_SYMBOL = Symbol.for('stockvision.paper.kv_outage_round_degradation.v1')

interface RoundKvDegradationState {
  degraded: boolean
  reasons: string[]
}

export function getRoundKvDegradationState(target: unknown): RoundKvDegradationState | null {
  if (!target || typeof target !== 'object') return null
  const direct = (target as Record<PropertyKey, unknown>)[KV_OUTAGE_ROUND_DEGRADATION_SYMBOL] as RoundKvDegradationState | undefined
  if (direct) return direct
  const viaExitEnv = (target as { exitEnv?: unknown }).exitEnv
  if (viaExitEnv && typeof viaExitEnv === 'object') {
    const found = (viaExitEnv as Record<PropertyKey, unknown>)[KV_OUTAGE_ROUND_DEGRADATION_SYMBOL] as RoundKvDegradationState | undefined
    if (found) return found
  }
  const maybeKv = (target as { KV?: unknown }).KV
  if (maybeKv && typeof maybeKv === 'object') {
    const viaKv = (maybeKv as Record<PropertyKey, unknown>)[KV_OUTAGE_ROUND_DEGRADATION_SYMBOL] as RoundKvDegradationState | undefined
    if (viaKv) return viaKv
  }
  return null
}

export function isRoundKvDegraded(target: unknown): boolean {
  return getRoundKvDegradationState(target)?.degraded === true
}

export function getActiveKvOutageSnapshot(target: unknown): ValidatedPaperKvOutageSnapshot | null {
  if (!target || typeof target !== 'object') return null
  const direct = (target as Record<PropertyKey, unknown>)[KV_OUTAGE_SNAPSHOT_SYMBOL] as ValidatedPaperKvOutageSnapshot | undefined
  if (direct) return direct
  const maybeKv = (target as { KV?: unknown }).KV
  if (maybeKv && typeof maybeKv === 'object') {
    const viaKv = (maybeKv as Record<PropertyKey, unknown>)[KV_OUTAGE_SNAPSHOT_SYMBOL] as ValidatedPaperKvOutageSnapshot | undefined
    if (viaKv) return viaKv
  }
  return null
}

export function isKvOutageSnapshotActive(target: unknown): boolean {
  return getActiveKvOutageSnapshot(target) !== null
}

/**
 * Explicit buy-permission gate (SPEC §2 #4, §5, §7(6)).
 * Returns `false` whenever KV outage snapshot mode is active — zero new buys,
 * zero morning pending buys, zero post-recompute/replan buys, zero rerank buys.
 */
export function canExecuteNewBuys(target: unknown): boolean {
  if (!target) return false
  if (isRoundKvDegraded(target)) return false
  if (typeof target === 'object' && 'mode' in (target as Record<string, unknown>)) {
    const rt = target as PaperKvOutageRuntime
    if (rt.mode === 'kv_outage_snapshot' || rt.snapshot !== null || rt.canExecuteNewBuys === false) {
      return false
    }
    return true
  }
  return !isKvOutageSnapshotActive(target)
}

export function getActiveKvOutageLeaseOwner(env: unknown): string | null {
  if (!env || typeof env !== 'object') return null
  const v = (env as Record<PropertyKey, unknown>)[KV_OUTAGE_LEASE_OWNER_SYMBOL]
  return typeof v === 'string' && v.trim() ? v : null
}

export function attachKvOutageLeaseOwner<T extends Bindings>(env: T, leaseOwner: string): T {
  const cloned = Object.assign(Object.create(Object.getPrototypeOf(env)), env) as T
  Object.defineProperty(cloned, KV_OUTAGE_LEASE_OWNER_SYMBOL, {
    value: leaseOwner,
    enumerable: false,
    configurable: true,
  })
  return cloned
}

// ─── Utilities: TW date math, canonical JSON, SHA-256, short KV retry ───────

export function twTodayString(nowMs = paperExecutionNow()): string {
  return new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)
}

export function addUtcCalendarDays(dateStr: string, deltaDays: number): string {
  return new Date(Date.parse(`${dateStr}T00:00:00Z`) + deltaDays * 86_400_000).toISOString().slice(0, 10)
}

export function buildSnapshotHolidayDates(today: string): string[] {
  const dates: string[] = []
  for (let delta = -SNAPSHOT_HOLIDAY_WINDOW_DAYS; delta <= SNAPSHOT_HOLIDAY_WINDOW_DAYS; delta += 1) {
    dates.push(addUtcCalendarDays(today, delta))
  }
  return dates
}

export function buildSnapshotHolidayYears(today: string): string[] {
  const years = new Set<string>([
    // Cover P5/swing 20-session lookback (~45 calendar days) + future T+2 window (+14d), including year-crossing!
    addUtcCalendarDays(today, -45).slice(0, 4),
    addUtcCalendarDays(today, -SNAPSHOT_HOLIDAY_WINDOW_DAYS).slice(0, 4),
    today.slice(0, 4),
    addUtcCalendarDays(today, SNAPSHOT_HOLIDAY_WINDOW_DAYS).slice(0, 4),
  ])
  return [...years].sort()
}

function canonicalizeJsonValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeJsonValue)
  }
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {}
    for (const key of Object.keys(value as Record<string, unknown>).sort()) {
      const v = (value as Record<string, unknown>)[key]
      if (v !== undefined) out[key] = canonicalizeJsonValue(v)
    }
    return out
  }
  return value
}

export function serializeCanonicalSnapshotPayload(payload: PaperKvOutageSnapshotPayload): string {
  return JSON.stringify(canonicalizeJsonValue(payload))
}

export async function computePayloadSha256(text: string): Promise<string> {
  const bytes = new TextEncoder().encode(text)
  const digest = await crypto.subtle.digest('SHA-256', bytes)
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('')
}

function sleepMs(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve()
  return new Promise((resolve) => setTimeout(resolve, ms))
}

export async function kvGetTextWithRetry(
  kv: KVNamespace | null | undefined,
  key: string,
  options?: { attempts?: number; delayMs?: number; timeoutMs?: number; budget?: RoundKvTimeoutBudget | null },
): Promise<{ ok: true; value: string | null } | { ok: false; error: unknown }> {
  if (!kv || typeof kv.get !== 'function') {
    return { ok: false, error: new Error('kv_binding_missing') }
  }
  const attempts = Math.max(1, options?.attempts ?? _kvRetryConfig.attempts)
  const delayMs = Math.max(0, options?.delayMs ?? _kvRetryConfig.delayMs)
  const budget = options?.budget !== undefined ? options.budget : getRoundKvTimeoutBudget(kv)
  let lastError: unknown = null
  for (let i = 0; i < attempts; i += 1) {
    if (budget?.tripped) {
      return { ok: false, error: new KvTimeoutError(`short_circuited:get:${key}`, 0) }
    }
    try {
      // If `kv` is already wrapped with `createRoundBoundedExitKv`, avoid double-counting budget!
      const alreadyWrapped = getRoundKvTimeoutBudget(kv) != null && options?.budget === undefined && options?.timeoutMs === undefined
      const value = alreadyWrapped
        ? await kv.get(key, 'text')
        : await runKvOpWithTimeout(() => kv.get(key, 'text'), `get:${key}`, {
          timeoutMs: options?.timeoutMs,
          budget,
        })
      return { ok: true, value: value == null ? null : String(value) }
    } catch (error) {
      lastError = error
      // Never stack another hung retry after a KV timeout or tripped round budget.
      if (isKvTimeoutError(error) || budget?.tripped) {
        break
      }
      if (i + 1 < attempts) await sleepMs(delayMs)
    }
  }
  return { ok: false, error: lastError }
}

export async function kvGetJsonWithRetry<T = unknown>(
  kv: KVNamespace | null | undefined,
  key: string,
  options?: { attempts?: number; delayMs?: number; timeoutMs?: number; budget?: RoundKvTimeoutBudget | null },
): Promise<{ ok: true; value: T | null } | { ok: false; error: unknown }> {
  if (!kv || typeof kv.get !== 'function') {
    return { ok: false, error: new Error('kv_binding_missing') }
  }
  const attempts = Math.max(1, options?.attempts ?? _kvRetryConfig.attempts)
  const delayMs = Math.max(0, options?.delayMs ?? _kvRetryConfig.delayMs)
  const budget = options?.budget !== undefined ? options.budget : getRoundKvTimeoutBudget(kv)
  let lastError: unknown = null
  for (let i = 0; i < attempts; i += 1) {
    if (budget?.tripped) {
      return { ok: false, error: new KvTimeoutError(`short_circuited:get:${key}`, 0) }
    }
    try {
      const alreadyWrapped = getRoundKvTimeoutBudget(kv) != null && options?.budget === undefined && options?.timeoutMs === undefined
      const value = alreadyWrapped
        ? await kv.get(key, 'json') as T | null
        : await runKvOpWithTimeout(() => kv.get(key, 'json') as Promise<T | null>, `get:${key}`, {
          timeoutMs: options?.timeoutMs,
          budget,
        })
      return { ok: true, value: value ?? null }
    } catch (error) {
      lastError = error
      // Never stack another hung retry after a KV timeout or tripped round budget.
      if (isKvTimeoutError(error) || budget?.tripped) {
        break
      }
      if (i + 1 < attempts) await sleepMs(delayMs)
    }
  }
  return { ok: false, error: lastError }
}

// ─── Delivery-verified Alerting + Conditional-UPDATE Dedup (§7(5)) ──────────

export async function deliverKvOutageDiscordAlert(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  message: string,
): Promise<boolean> {
  console.error(message)
  if (capturePaperNotification('discord', message)) return true
  const webhookUrl = env?.DISCORD_WEBHOOK_URL
  if (!webhookUrl) return true
  try {
    const res = await paperExecutionFetch(webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: message }),
      signal: AbortSignal.timeout(5_000),
    })
    return Boolean(res && res.ok)
  } catch {
    console.warn('[KvOutageSnapshot] Discord alert delivery failed (code=delivery_failed)')
    return false
  }
}

function alertSqlPair(kind: OutageAlertKind): { claimSql: string; revertSql: string } {
  if (kind === 'outage') return { claimSql: SQL_CLAIM_OUTAGE_ALERT, revertSql: SQL_REVERT_OUTAGE_ALERT }
  if (kind === 'stale') return { claimSql: SQL_CLAIM_STALE_ALERT, revertSql: SQL_REVERT_STALE_ALERT }
  return { claimSql: SQL_CLAIM_RECOVERED_ALERT, revertSql: SQL_REVERT_RECOVERED_ALERT }
}

function resolveAlertDedupCache(): Cache | null {
  if (_alertDedupCacheOverrideForTests !== undefined) return _alertDedupCacheOverrideForTests
  try {
    const g = globalThis as unknown as { caches?: { default?: Cache } }
    const c = g.caches?.default
    if (c && typeof c.match === 'function' && typeof c.put === 'function') return c
  } catch {
    // Cache API unavailable
  }
  return null
}

function buildNoPgAlertCacheRequest(tradeDate: string, kind: string, reasonBucket: string): Request {
  const safeKind = encodeURIComponent(kind)
  const safeReason = encodeURIComponent(reasonBucket || 'default')
  return new Request(`${NO_PG_ALERT_CACHE_ORIGIN}/v1/${encodeURIComponent(tradeDate)}/${safeKind}/${safeReason}`)
}

function buildNoPgIncidentCacheRequest(tradeDate: string): Request {
  return new Request(`${NO_PG_ALERT_CACHE_ORIGIN}/v1/${encodeURIComponent(tradeDate)}/incident_active`)
}

/**
 * Deduplicated alert emitter when PG is unconfigured, today's snapshot row does not exist,
 * or the snapshot table itself is unreadable (SPEC 2026-12-26 CR r2 correction #1):
 *   1. Same-isolate guard: max 1 alert per 30 minutes per `(tradeDate, kind, reasonBucket)`.
 *   2. Cloudflare Cache API (`caches.default`): max 1 alert per 30 minutes across cold starts.
 *   3. When Cache API is unavailable: fixed clock gate — only emit on `:00` and `:30` minutes
 *      of the hour (Taiwan/UTC share the same minute), except `recovered` which emits once.
 */
async function emitNoPgDedupedAlert(args: {
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined
  tradeDate: string
  kind: OutageAlertKind
  reasonBucket: string
  message: string
  trackIncident?: boolean
  deliver: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
}): Promise<{ sent: boolean; deduped: boolean; reverted: boolean; direct: boolean }> {
  const trackIncident = args.trackIncident !== false
  const nowMs = paperExecutionNow()
  const memKey = `${args.tradeDate}:${args.kind}:${args.reasonBucket}`
  const prevSentMs = _noPgAlertSentAtMsByKey.get(memKey)
  if (prevSentMs != null && nowMs - prevSentMs < NO_PG_ALERT_DEDUP_TTL_MS) {
    return { sent: false, deduped: true, reverted: false, direct: false }
  }

  const cache = resolveAlertDedupCache()
  if (cache) {
    try {
      const req = buildNoPgAlertCacheRequest(args.tradeDate, args.kind, args.reasonBucket)
      const hit = await cache.match(req)
      if (hit) {
        _noPgAlertSentAtMsByKey.set(memKey, nowMs)
        return { sent: false, deduped: true, reverted: false, direct: false }
      }
      const delivered = await args.deliver(args.env, args.message)
      if (delivered) {
        _noPgAlertSentAtMsByKey.set(memKey, nowMs)
        await cache.put(req, new Response('1', {
          headers: { 'Cache-Control': `max-age=${NO_PG_ALERT_DEDUP_TTL_SECONDS}` },
        })).catch(() => {})
        if (trackIncident) {
          if (args.kind !== 'recovered') {
            _noPgIncidentActiveByDate.add(args.tradeDate)
            await cache.put(
              buildNoPgIncidentCacheRequest(args.tradeDate),
              new Response('1', { headers: { 'Cache-Control': 'max-age=86400' } }),
            ).catch(() => {})
          } else {
            _noPgIncidentActiveByDate.delete(args.tradeDate)
            if (typeof cache.delete === 'function') {
              await cache.delete(buildNoPgIncidentCacheRequest(args.tradeDate)).catch(() => {})
            }
          }
        }
      }
      return { sent: delivered, deduped: false, reverted: false, direct: false }
    } catch {
      // Cache API threw -> fall through to clock-minute gate below
    }
  }

  // Cache API unavailable: only emit on :00 and :30 minute slots (for outage/stale),
  // bounding worst-case cold-start alerts to <= 2 per hour!
  if (args.kind !== 'recovered') {
    const twMinute = new Date(nowMs + 8 * 3600_000).getUTCMinutes()
    if (twMinute !== 0 && twMinute !== 30) {
      return { sent: false, deduped: true, reverted: false, direct: false }
    }
  }

  const delivered = await args.deliver(args.env, args.message)
  if (delivered) {
    _noPgAlertSentAtMsByKey.set(memKey, nowMs)
    if (trackIncident) {
      if (args.kind !== 'recovered') {
        _noPgIncidentActiveByDate.add(args.tradeDate)
      } else {
        _noPgIncidentActiveByDate.delete(args.tradeDate)
      }
    }
  }
  return { sent: delivered, deduped: false, reverted: false, direct: false }
}

export async function emitNoPgRecoveryAlertIfNeeded(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  tradeDate: string,
  deliver?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>,
): Promise<boolean> {
  let hadIncident = _noPgIncidentActiveByDate.has(tradeDate)
  const cache = resolveAlertDedupCache()
  if (!hadIncident && cache) {
    try {
      const hit = await cache.match(buildNoPgIncidentCacheRequest(tradeDate))
      if (hit) hadIncident = true
    } catch {
      // ignore cache failure
    }
  }
  if (!hadIncident) return false
  const res = await emitNoPgDedupedAlert({
    env,
    tradeDate,
    kind: 'recovered',
    reasonBucket: 'no_pg_recovered',
    message: `[KvOutage/Recovered] Cloudflare KV recovered on ${tradeDate}: resumed live KV config and buy/sell paths.`,
    deliver: deliver ?? deliverKvOutageDiscordAlert,
  })
  return res.sent
}

/**
 * Emit an outage / stale / recovered alert deduplicated by conditional UPDATE on
 * `paper.paper_kv_outage_snapshots_v1`, or by Cloudflare Cache API (30-min TTL) /
 * `:00` & `:30` fixed clock gate when PG or today's snapshot row is unavailable.
 */
export async function emitSnapshotDedupedAlert(args: {
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined
  pg: PgQueryExecutor | null
  tradeDate: string
  kind: OutageAlertKind
  message: string
  reasonBucket?: string
  allowDirectWhenNoRow?: boolean
  hasTodayRow?: boolean
  deliver?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
}): Promise<{ sent: boolean; deduped: boolean; reverted: boolean; direct: boolean }> {
  const send = args.deliver ?? deliverKvOutageDiscordAlert
  const reasonBucket = args.reasonBucket ?? args.kind
  if (!args.pg || args.hasTodayRow === false) {
    return await emitNoPgDedupedAlert({
      env: args.env,
      tradeDate: args.tradeDate,
      kind: args.kind,
      reasonBucket,
      message: args.message,
      deliver: send,
    })
  }

  const nowIso = paperExecutionDate().toISOString()
  const { claimSql, revertSql } = alertSqlPair(args.kind)
  let claimed = false
  try {
    const res = await runSnapshotPgTransaction(args.pg, (tx) => tx.execute(claimSql, [nowIso, args.tradeDate]))
    claimed = Number(res.rowCount ?? 0) > 0 || (Array.isArray(res.rows) && res.rows.length > 0)
  } catch (err) {
    console.warn(
      `[KvOutageSnapshot] alert dedup claim failed (${args.kind}); falling back to Cache/clock dedup (code=${classifyPgErrorCode(err)})`,
    )
    return await emitNoPgDedupedAlert({
      env: args.env,
      tradeDate: args.tradeDate,
      kind: args.kind,
      reasonBucket: `${reasonBucket}_pg_claim_failed`,
      message: args.message,
      deliver: send,
    })
  }

  if (!claimed) {
    return { sent: false, deduped: true, reverted: false, direct: false }
  }

  const delivered = await send(args.env, args.message)
  if (!delivered) {
    const revertNowIso = paperExecutionDate().toISOString()
    await runSnapshotPgTransaction(args.pg, (tx) => tx.execute(revertSql, [revertNowIso, args.tradeDate, nowIso])).catch((err) => {
      console.warn(
        `[KvOutageSnapshot] alert dedup revert failed (${args.kind}, code=${classifyPgErrorCode(err)})`,
      )
    })
    return { sent: false, deduped: false, reverted: true, direct: false }
  }

  return { sent: true, deduped: false, reverted: false, direct: false }
}

export async function emitAdminTriggerKvDegradedAlert(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  task: string,
  tradeDate: string,
  degradedReasons: readonly string[],
): Promise<boolean> {
  if (degradedReasons.length === 0) return false
  const res = await emitNoPgDedupedAlert({
    env,
    tradeDate,
    kind: 'stale',
    reasonBucket: `admin_trigger_degraded:${task}`,
    message: `[KvOutage/EntryDegraded] /api/admin/trigger/${task} (${tradeDate}) KV gate unreadable (${degradedReasons.join(',')}): trading-day & config verification strictly delegated fail-closed to Cloud SQL snapshot.`,
    deliver: deliverKvOutageDiscordAlert,
  })
  return res.sent
}

// ─── Daytrade Eligible Parsing (§7(4) partial degradation) ──────────────────

function parseDaytradeEligibleList(raw: string | null | undefined): {
  ok: boolean
  symbols: ReadonlySet<string> | null
} {
  if (raw == null || raw.trim() === '') {
    return { ok: false, symbols: null }
  }
  try {
    const parsed = JSON.parse(raw)
    if (!Array.isArray(parsed) || !parsed.every((item) => typeof item === 'string')) {
      return { ok: false, symbols: null }
    }
    return { ok: true, symbols: new Set(parsed) }
  } catch {
    return { ok: false, symbols: null }
  }
}

export async function emitDaytradeEligibleCorruptAlert(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  tradeDate: string,
  _symbol?: string,
  options?: {
    skippedCount?: number
    deliver?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  },
): Promise<{ sent: boolean; deduped: boolean }> {
  const countNote = options?.skippedCount != null && Number.isFinite(options.skippedCount) && options.skippedCount > 0
    ? ` (skipped_same_day_count=${Math.floor(options.skippedCount)})`
    : ''
  // CR r4 Required #3 (SA decision): max 1 alert per 30 minutes across cold starts (Cache API + :00/:30 clock fallback),
  // and NEVER include stock symbols or dollar amounts in alert text.
  const res = await emitNoPgDedupedAlert({
    env,
    tradeDate,
    kind: 'stale',
    reasonBucket: 'daytrade_eligible_corrupt',
    trackIncident: false,
    message: `[KvOutage/Alert] market:daytrade_eligible corrupt/missing in snapshot (${tradeDate}): skipping same-day positions${countNote}; non-same-day exits continue normally.`,
    deliver: options?.deliver ?? deliverKvOutageDiscordAlert,
  })
  return { sent: res.sent, deduped: res.deduped }
}

export async function emitP9NavPeakMissingAlert(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  tradeDate: string,
  reason: string,
  options?: {
    deliver?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  },
): Promise<{ sent: boolean; deduped: boolean }> {
  const safeReason = String(reason || 'unavailable').replace(/[^a-zA-Z0-9_:-]/g, '_').slice(0, 80)
  // CR r4 Required #3 (SA decision): max 1 alert per 30 minutes across cold starts (Cache API + :00/:30 clock fallback),
  // and NEVER include stock symbols or dollar amounts in alert text.
  const res = await emitNoPgDedupedAlert({
    env,
    tradeDate,
    kind: 'stale',
    reasonBucket: 'p9_nav_peak_missing',
    trackIncident: false,
    message: `[KvOutage/Alert] P9 intraday_nav_peak unavailable in both DB and KV (${tradeDate}, reason=${safeReason}): de-risk halted for P9 only; stop-loss exits remain active.`,
    deliver: options?.deliver ?? deliverKvOutageDiscordAlert,
  })
  return { sent: res.sent, deduped: res.deduped }
}

// ─── Snapshot Capture (when KV healthy + paper is PG + trading day confirmed) ─

export async function capturePaperKvOutageSnapshotIfEligible(
  env: Bindings,
  options: {
    today?: string
    tradingDayConfirmed?: boolean
    pgExecutor?: PgQueryExecutor | null
  } = {},
): Promise<SnapshotCaptureResult> {
  const today = options.today ?? twTodayString()
  if (scopedPaperAccountId() !== null) {
    return { status: 'skipped_sandbox', tradeDate: today }
  }

  // Fast path (CR r2 必修 3): Read ONLY `db:routing:v1:paper` FIRST (1 KV read).
  // When paper is still on D1, return immediately without reading the other 6 routing keys,
  // 29 holiday keys, config keys, or touching PG!
  const paperRoutingRes = await kvGetTextWithRetry(env.KV, pgNativeRoutingKvKey('paper'), { attempts: 1, delayMs: 0 })
  if (!paperRoutingRes.ok || paperRoutingRes.value == null) {
    return { status: 'skipped_paper_not_pg', tradeDate: today, reason: 'paper_routing_missing_or_unreadable' }
  }
  let paperEngine: 'd1' | 'pg' | null = null
  try {
    paperEngine = parseDomainRoutingRaw('paper', paperRoutingRes.value).engine
  } catch {
    return { status: 'skipped_paper_not_pg', tradeDate: today, reason: 'paper_routing_invalid' }
  }
  if (paperEngine !== 'pg') {
    // Paper is still on D1: NEVER write snapshot, ZERO Cloud SQL / D1 snapshot writes (§7(3)).
    return { status: 'skipped_paper_not_pg', tradeDate: today, reason: 'paper_engine_d1' }
  }

  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) {
    return { status: 'skipped_pg_unconfigured', tradeDate: today }
  }

  // Confirm trading day BEFORE capturing snapshot (§7(4), CR r1 #2).
  // Default is strictly FALSE: only callers that verified an open trading day pass true.
  let confirmedOpen = options.tradingDayConfirmed === true
  if (!confirmedOpen) {
    try {
      const { recordedClosure } = await import('./twRecordedClosure')
      if (await recordedClosure(env.KV, today)) {
        confirmedOpen = false
      } else {
        const adhocRes = await kvGetTextWithRetry(env.KV, `market:twse_adhoc_closure_check:v1:${today}`, { attempts: 1, delayMs: 0 })
        confirmedOpen = adhocRes.ok && Boolean(adhocRes.value && adhocRes.value !== 'closed' && adhocRes.value !== 'unavailable')
      }
    } catch {
      return { status: 'skipped_not_trading_day', tradeDate: today, reason: 'trading_day_check_failed' }
    }
  }
  if (!confirmedOpen) {
    return { status: 'skipped_not_trading_day', tradeDate: today, reason: 'market_closed' }
  }

  // CR r3 Required #1: Check global pause BEFORE capturing or clearing `paused_at`.
  // If `scheduler:pause:global` is set, persist pause on today's snapshot row and never clear it.
  const globalPauseRes = await kvGetTextWithRetry(env.KV, 'scheduler:pause:global', { attempts: 1, delayMs: 0 })
  if (!globalPauseRes.ok) {
    return { status: 'skipped_incomplete_kv', tradeDate: today, reason: 'global_pause_read_failed' }
  }
  if (globalPauseRes.value !== null) {
    await recordPaperKvOutageSnapshotPause(
      env,
      today,
      `global_pause:${String(globalPauseRes.value || 'paused').slice(0, 120)}`,
      { pgExecutor: pg },
    )
    return { status: 'skipped_not_trading_day', tradeDate: today, reason: 'global_paused' }
  }

  // Step 1: Read the remaining 6 domain routings from KV (paper already read & validated above).
  const routingRaw: Partial<Record<DataDomain, string>> = { paper: paperRoutingRes.value }
  for (const domain of DATA_DOMAINS) {
    if (domain === 'paper') continue
    const res = await kvGetTextWithRetry(env.KV, pgNativeRoutingKvKey(domain), { attempts: 1, delayMs: 0 })
    if (!res.ok || res.value == null) {
      const alertKey = `${today}:routing_missing:${domain}`
      if (!_missingRoutingAlertedByKey.has(alertKey)) {
        _missingRoutingAlertedByKey.add(alertKey)
        await emitNoPgDedupedAlert({
          env,
          tradeDate: today,
          kind: 'stale',
          reasonBucket: `routing_missing:${domain}`,
          message: `[KvOutageSnapshot/Warn] Cannot capture daily KV outage snapshot on ${today}: db:routing:v1:${domain} is missing or unreadable while paper is on PG.`,
          deliver: deliverKvOutageDiscordAlert,
        }).catch(() => {})
      }
      return { status: 'skipped_incomplete_kv', tradeDate: today, reason: `routing_missing:${domain}` }
    }
    try {
      parseDomainRoutingRaw(domain, res.value)
      routingRaw[domain] = res.value
    } catch {
      const alertKey = `${today}:routing_invalid:${domain}`
      if (!_missingRoutingAlertedByKey.has(alertKey)) {
        _missingRoutingAlertedByKey.add(alertKey)
        await emitNoPgDedupedAlert({
          env,
          tradeDate: today,
          kind: 'stale',
          reasonBucket: `routing_invalid:${domain}`,
          message: `[KvOutageSnapshot/Warn] Cannot capture daily KV outage snapshot on ${today}: db:routing:v1:${domain} is invalid while paper is on PG.`,
          deliver: deliverKvOutageDiscordAlert,
        }).catch(() => {})
      }
      return { status: 'skipped_incomplete_kv', tradeDate: today, reason: `routing_invalid:${domain}` }
    }
  }

  // Step 2: Read all required KV keys raw text (fail-skip without corrupting existing snapshot if any read throws).
  const tradingCfgRes = await kvGetTextWithRetry(env.KV, 'trading:config', { attempts: 1, delayMs: 0 })
  const riskCfgRes = await kvGetTextWithRetry(env.KV, RISK_CONFIG_KV_KEY, { attempts: 1, delayMs: 0 })
  if (!tradingCfgRes.ok || tradingCfgRes.value == null || !riskCfgRes.ok || riskCfgRes.value == null) {
    return { status: 'skipped_incomplete_kv', tradeDate: today, reason: 'core_config_missing_or_unreadable' }
  }

  try {
    parseAndValidateTradingConfigRaw(tradingCfgRes.value, { privateResearch: false })
    const parsedRisk = parseRiskConfigRaw(riskCfgRes.value)
    if (riskConfigUnavailable(parsedRisk)) {
      return { status: 'skipped_incomplete_kv', tradeDate: today, reason: 'risk_config_unavailable' }
    }
  } catch (err) {
    return {
      status: 'skipped_incomplete_kv',
      tradeDate: today,
      reason: `config_validation_failed:${err instanceof Error ? err.message : String(err)}`,
    }
  }

  const [regimeStateRes, regimeMetaRes, regimeLegacyRes, daytradeRes] = await Promise.all([
    kvGetTextWithRetry(env.KV, MARKET_REGIME_STATE_KEY, { attempts: 1, delayMs: 0 }),
    kvGetTextWithRetry(env.KV, LEGACY_REGIME_META_KEY, { attempts: 1, delayMs: 0 }),
    kvGetTextWithRetry(env.KV, LEGACY_REGIME_KEY, { attempts: 1, delayMs: 0 }),
    kvGetTextWithRetry(env.KV, 'market:daytrade_eligible', { attempts: 1, delayMs: 0 }),
  ])
  if (!regimeStateRes.ok || !regimeMetaRes.ok || !regimeLegacyRes.ok || !daytradeRes.ok) {
    return { status: 'skipped_incomplete_kv', tradeDate: today, reason: 'regime_or_daytrade_read_failed' }
  }

  const holidayDates = buildSnapshotHolidayDates(today)
  const holidayResults = await Promise.all(
    holidayDates.map(async (d) => ({ date: d, res: await kvGetTextWithRetry(env.KV, `holiday:${d}`, { attempts: 1, delayMs: 0 }) })),
  )
  const holidays: Record<string, string | null> = {}
  for (const item of holidayResults) {
    if (!item.res.ok) {
      return { status: 'skipped_incomplete_kv', tradeDate: today, reason: `holiday_read_failed:${item.date}` }
    }
    holidays[item.date] = item.res.value
  }

  const holidayYears = buildSnapshotHolidayYears(today)
  const scheduleResults = await Promise.all(
    holidayYears.map(async (year) => ({
      year,
      res: await kvGetTextWithRetry(env.KV, `market:twse_holiday_schedule:v2:${year}`, { attempts: 1, delayMs: 0 }),
    })),
  )
  const twseHolidaySchedules: Record<string, string | null> = {}
  for (const item of scheduleResults) {
    if (!item.res.ok) {
      return { status: 'skipped_incomplete_kv', tradeDate: today, reason: `schedule_read_failed:${item.year}` }
    }
    twseHolidaySchedules[item.year] = item.res.value
  }

  const payload: PaperKvOutageSnapshotPayload = {
    schema_version: PAPER_KV_OUTAGE_SNAPSHOT_SCHEMA_VERSION,
    trade_date: today,
    trading_day_confirmed: true,
    routing: routingRaw as Record<DataDomain, string>,
    trading_config_raw: tradingCfgRes.value,
    risk_config_raw: riskCfgRes.value,
    regime: {
      market_regime_state_raw: regimeStateRes.value,
      ml_regime_meta_raw: regimeMetaRes.value,
      ml_regime_raw: regimeLegacyRes.value,
    },
    holidays,
    twse_holiday_schedules: twseHolidaySchedules,
    daytrade_eligible_raw: daytradeRes.value,
  }

  const payloadJson = serializeCanonicalSnapshotPayload(payload)
  const payloadSha256 = await computePayloadSha256(payloadJson)

  // Always compare against the Cloud SQL row's stored `payload_sha256` (WHERE payload_sha256 IS DISTINCT FROM EXCLUDED.payload_sha256)
  // rather than skipping via a per-isolate in-memory SHA cache (prevents A -> B -> A stale snapshot across isolates).
  // Run upsert FIRST; if PG times out or fails, return immediately without stacking extra PG timeouts!
  const nowIso = paperExecutionDate().toISOString()
  let written = false
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.execute(SQL_UPSERT_SNAPSHOT, [today, payloadJson, payloadSha256, nowIso]),
    )
    written = Number(res.rowCount ?? 0) > 0 || (Array.isArray(res.rows) && res.rows.length > 0)
  } catch (err) {
    const code = classifyPgErrorCode(err)
    console.warn(`[KvOutageSnapshot] Cloud SQL snapshot upsert failed (non-fatal, code=${code})`)
    return { status: 'error', tradeDate: today, reason: code }
  }

  // Only run recovery backfill + recovery alert check after PG upsert succeeded (non-fatal).
  await handleKvRecoveryIfNeeded(env, today, pg).catch((err) => {
    console.warn(`[KvOutageSnapshot] recovery flush/alert check failed (non-fatal, code=${classifyPgErrorCode(err)})`)
  })

  return { status: written ? 'captured' : 'unchanged', tradeDate: today, payloadSha256 }
}

// ─── Snapshot Validation (Pure + Strict Fail-Closed Gates) ──────────────────

export async function validatePaperKvOutageSnapshotRow(
  row: PaperKvOutageSnapshotRow,
  today: string,
  options: {
    pgExecutorResolver?: (domain: DataDomain) => PgQueryExecutor | null | undefined
    /** CR r4 Required #4: True ONLY when this round explicitly read `scheduler:pause:global` from KV and confirmed it is NOT paused. */
    entryConfirmedNotPaused?: boolean
  } = {},
): Promise<ValidatedPaperKvOutageSnapshot> {
  // Gate 1 (Date check — MUST fail closed if snapshot is not from today!)
  if (!row || typeof row.trade_date !== 'string' || row.trade_date !== today) {
    throw new KvOutageSnapshotUnavailableError('snapshot_stale', today, `row_date=${String(row?.trade_date ?? 'none')}`)
  }

  // Gate 2 (P5 rollback invalidation check — MUST fail closed if invalidated!)
  if (row.invalidated_at != null && String(row.invalidated_at).trim() !== '') {
    throw new KvOutageSnapshotUnavailableError(
      'snapshot_invalidated',
      today,
      `invalidated_at=${String(row.invalidated_at)}`,
    )
  }

  // Gate 2b (CR r3 Required #1 + CR r4 Required #4: Reversible global pause check — fail closed
  // whenever `paused_at` is set UNLESS this round explicitly read `scheduler:pause:global` and confirmed NOT paused!)
  if (row.paused_at != null && String(row.paused_at).trim() !== '' && options.entryConfirmedNotPaused !== true) {
    throw new KvOutageSnapshotUnavailableError(
      'snapshot_paused',
      today,
      `paused_at=${String(row.paused_at)}${row.paused_reason ? `:${row.paused_reason}` : ''}`,
    )
  }

  // Gate 3 (SHA-256 integrity check — MUST fail closed on any tampering/corruption!)
  if (typeof row.payload_json !== 'string' || typeof row.payload_sha256 !== 'string') {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'payload_or_sha_missing')
  }
  const actualSha = await computePayloadSha256(row.payload_json)
  if (actualSha !== row.payload_sha256) {
    throw new KvOutageSnapshotUnavailableError('snapshot_sha_mismatch', today)
  }

  // Gate 4 (JSON parse & structural completeness)
  let parsed: unknown
  try {
    parsed = JSON.parse(row.payload_json)
  } catch {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'invalid_json')
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'not_object')
  }
  const payload = parsed as Partial<PaperKvOutageSnapshotPayload>
  if (payload.schema_version !== PAPER_KV_OUTAGE_SNAPSHOT_SCHEMA_VERSION) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'bad_schema_version')
  }
  if (payload.trade_date !== today) {
    throw new KvOutageSnapshotUnavailableError('snapshot_stale', today, `payload_date=${String(payload.trade_date ?? 'none')}`)
  }
  if (payload.trading_day_confirmed !== true) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'trading_day_not_confirmed')
  }

  // Gate 5 (All 7 domain routings valid & paper === 'pg')
  if (!payload.routing || typeof payload.routing !== 'object' || Array.isArray(payload.routing)) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'routing_missing')
  }
  const routingDecisions: Partial<Record<DataDomain, DomainRoutingDecision>> = {}
  for (const domain of DATA_DOMAINS) {
    const rawDomain = (payload.routing as Record<string, unknown>)[domain]
    if (typeof rawDomain !== 'string' || rawDomain.trim() === '') {
      throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, `routing_missing:${domain}`)
    }
    try {
      routingDecisions[domain] = parseDomainRoutingRaw(domain, rawDomain)
    } catch {
      throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, `routing_invalid:${domain}`)
    }
  }
  if (routingDecisions.paper?.engine !== 'pg') {
    throw new KvOutageSnapshotUnavailableError('snapshot_paper_not_pg', today, `paper_engine=${routingDecisions.paper?.engine ?? 'none'}`)
  }

  // Gate 6 (`trading:config` and `trading:risk_config` parsed with exact normal parsers/validators)
  if (typeof payload.trading_config_raw !== 'string' || typeof payload.risk_config_raw !== 'string') {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'configs_missing')
  }
  let tradingConfig: TradingConfig
  try {
    tradingConfig = parseAndValidateTradingConfigRaw(payload.trading_config_raw, { privateResearch: false })
  } catch (err) {
    throw new KvOutageSnapshotUnavailableError(
      'snapshot_invalid_payload',
      today,
      `trading_config_invalid:${err instanceof Error ? err.message : String(err)}`,
    )
  }
  const riskConfig = parseRiskConfigRaw(payload.risk_config_raw)
  if (riskConfigUnavailable(riskConfig)) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'risk_config_unavailable')
  }

  // Gate 7 (`regime`, `holidays` -14d..+14d, `twse_holiday_schedules` covering all years in window)
  if (!payload.regime || typeof payload.regime !== 'object' || Array.isArray(payload.regime)) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'regime_object_missing')
  }
  if (!payload.holidays || typeof payload.holidays !== 'object' || Array.isArray(payload.holidays)) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'holidays_missing')
  }
  for (const d of buildSnapshotHolidayDates(today)) {
    if (!Object.prototype.hasOwnProperty.call(payload.holidays, d)) {
      throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, `holiday_window_incomplete:${d}`)
    }
  }
  if (!payload.twse_holiday_schedules || typeof payload.twse_holiday_schedules !== 'object' || Array.isArray(payload.twse_holiday_schedules)) {
    throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, 'holiday_schedules_missing')
  }
  for (const year of buildSnapshotHolidayYears(today)) {
    if (!Object.prototype.hasOwnProperty.call(payload.twse_holiday_schedules, year)) {
      throw new KvOutageSnapshotUnavailableError('snapshot_invalid_payload', today, `holiday_schedule_year_missing:${year}`)
    }
  }

  // Gate 8 (`market:daytrade_eligible` — if ONLY this field is broken, keep snapshot usable for non-same-day exits!)
  const dt = parseDaytradeEligibleList(payload.daytrade_eligible_raw)

  const flowRouting = createFrozenFlowRoutingFromDecisions(
    routingDecisions,
    {
      flowId: `kv-outage-snapshot:${today}`,
      frozenAt: row.captured_at,
      pgExecutorResolver: options.pgExecutorResolver,
    },
  )

  return Object.freeze({
    tradeDate: row.trade_date,
    capturedAt: row.captured_at,
    payloadSha256: row.payload_sha256,
    payload: payload as PaperKvOutageSnapshotPayload,
    tradingConfig,
    riskConfig,
    routingDecisions: Object.freeze(routingDecisions as Record<DataDomain, DomainRoutingDecision>),
    flowRouting,
    daytradeEligibleBroken: !dt.ok,
    daytradeEligibleSymbols: dt.symbols,
    auditMarker: Object.freeze({
      used: true as const,
      trade_date: row.trade_date,
      captured_at: row.captured_at,
      payload_sha256: row.payload_sha256,
    }),
  })
}

// ─── Load & Validate Directly From Cloud SQL (Cold-Start Safe) ──────────────

export async function loadValidatedPaperKvOutageSnapshot(
  env: Bindings,
  today: string,
  options: {
    caller: string
    pgExecutor?: PgQueryExecutor | null
    entryCheckKvDegradedReasons?: readonly string[]
    entryConfirmedNotPaused?: boolean
    triggerReason?: string
    triggerDetail?: string | null
    deliverAlert?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  },
): Promise<ValidatedPaperKvOutageSnapshot> {
  const degradedSuffix = options.entryCheckKvDegradedReasons && options.entryCheckKvDegradedReasons.length > 0
    ? ` [entry_gates=${options.entryCheckKvDegradedReasons.join(',')}]`
    : ''
  const triggerSuffix = options.triggerDetail
    ? ` [trigger=${options.triggerReason ?? 'kv_degraded'}:${options.triggerDetail}]`
    : ''
  const triggerErrDetail = options.triggerDetail
    ? `${options.triggerReason ?? 'kv_degraded'}:${options.triggerDetail}`
    : undefined
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) {
    await emitSnapshotDedupedAlert({
      env,
      pg: null,
      tradeDate: today,
      kind: 'stale',
      reasonBucket: 'pg_unavailable',
      message: `[KvOutage/HALT] KV unreadable in ${options.caller} (${today})${degradedSuffix}${triggerSuffix} and Cloud SQL paper executor is not configured (paper may still be on D1): sells and buys HALTED (0 sells, 0 buys).`,
      deliver: options.deliverAlert,
    })
    throw new KvOutageSnapshotUnavailableError('pg_unavailable', today, triggerErrDetail)
  }

  let row: PaperKvOutageSnapshotRow | null = null
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.query<PaperKvOutageSnapshotRow>(SQL_SELECT_SNAPSHOT_BY_DATE, [today]),
    )
    row = res.rows[0] ?? null
  } catch (err) {
    const code = classifyPgErrorCode(err)
    await emitSnapshotDedupedAlert({
      env,
      pg: null,
      tradeDate: today,
      kind: 'stale',
      reasonBucket: 'snapshot_table_unreadable',
      message: `[KvOutage/HALT] KV unreadable in ${options.caller} (${today})${degradedSuffix}${triggerSuffix} and Cloud SQL snapshot table is unreadable (code=${code}): sells and buys HALTED (0 sells, 0 buys).`,
      deliver: options.deliverAlert,
    })
    throw new KvOutageSnapshotUnavailableError(
      'snapshot_table_unreadable',
      today,
      triggerErrDetail ? `${code};${triggerErrDetail}` : code,
    )
  }

  if (!row) {
    // Check if there is an older snapshot purely for diagnostic clarity (never write a row!).
    let latestDate: string | null = null
    try {
      const latestRes = await runSnapshotPgTransaction(pg, (tx) =>
        tx.query<{ trade_date: string }>(SQL_SELECT_LATEST_SNAPSHOT_DATE, []),
      )
      latestDate = latestRes.rows[0]?.trade_date ?? null
    } catch {
      latestDate = null
    }
    const reason: KvOutageSnapshotUnavailableReason = latestDate && latestDate !== today ? 'snapshot_stale' : 'snapshot_missing'
    const baseDetail = latestDate ? `latest_snapshot=${latestDate}` : 'no_snapshot_found'
    const detail = triggerErrDetail ? `${baseDetail};${triggerErrDetail}` : baseDetail
    await emitSnapshotDedupedAlert({
      env,
      pg,
      tradeDate: today,
      kind: 'stale',
      reasonBucket: reason,
      hasTodayRow: false,
      message: `[KvOutage/HALT] KV unreadable in ${options.caller} (${today})${degradedSuffix}${triggerSuffix} and no valid today Cloud SQL snapshot (${reason}, ${baseDetail}): sells and buys HALTED (0 sells, 0 buys).`,
      deliver: options.deliverAlert,
    })
    throw new KvOutageSnapshotUnavailableError(reason, today, detail)
  }

  try {
    const validated = await validatePaperKvOutageSnapshotRow(row, today, {
      pgExecutorResolver: options.pgExecutor ? (dom) => (dom === 'paper' ? options.pgExecutor : resolveDefaultPgExecutor(dom)) : undefined,
      entryConfirmedNotPaused: options.entryConfirmedNotPaused === true,
    })
    // CR r4 Required #4: If entry explicitly confirmed `scheduler:pause:global` is NOT paused while
    // today's snapshot row still had a stale `paused_at`, clear it now (zero extra DB wait on normal rounds!).
    if (options.entryConfirmedNotPaused === true && row.paused_at != null && String(row.paused_at).trim() !== '') {
      await clearPaperKvOutageSnapshotPause(env, today, { pgExecutor: pg, deliverAlert: options.deliverAlert }).catch(() => {})
    }
    return validated
  } catch (err) {
    const reason = err instanceof KvOutageSnapshotUnavailableError ? err.reason : 'snapshot_invalid_payload'
    const pauseInfo = reason === 'snapshot_paused'
      ? ` (global pause recorded at ${row.paused_at ?? 'unknown'}${row.paused_reason ? ` reason=${row.paused_reason}` : ''})`
      : ''
    await emitSnapshotDedupedAlert({
      env,
      pg,
      tradeDate: today,
      kind: 'stale',
      reasonBucket: reason,
      hasTodayRow: true,
      message: `[KvOutage/HALT] KV unreadable in ${options.caller} (${today})${degradedSuffix}${triggerSuffix} and today's Cloud SQL snapshot failed validation (${reason})${pauseInfo}: sells and buys HALTED (0 sells, 0 buys).`,
      deliver: options.deliverAlert,
    })
    if (err instanceof KvOutageSnapshotUnavailableError && triggerErrDetail && !err.message.includes(triggerErrDetail)) {
      throw new KvOutageSnapshotUnavailableError(err.reason, err.tradeDate, `${err.message};${triggerErrDetail}`)
    }
    throw err
  }
}

// ─── Snapshot Exit KV Adapter & Wrapped Exit Env ────────────────────────────

function coerceKvReturnType(raw: string | null, type?: unknown): unknown {
  if (raw == null) return null
  if (type === 'json' || (type && typeof type === 'object' && (type as { type?: unknown }).type === 'json')) {
    return JSON.parse(raw)
  }
  return raw
}

function resolveHolidayKeyFromSnapshot(
  snapshot: ValidatedPaperKvOutageSnapshot,
  key: string,
  type?: unknown,
): unknown {
  if (key.startsWith('holiday:')) {
    const dateStr = key.slice('holiday:'.length)
    if (Object.prototype.hasOwnProperty.call(snapshot.payload.holidays, dateStr)) {
      return coerceKvReturnType(snapshot.payload.holidays[dateStr] ?? null, type)
    }
    // For historical lookback dates older than today-14d (e.g. P5 20-session window or swing 20-session hold),
    // derive closure from the snapshotted annual TWSE holiday schedule for that year (both years stored on year-crossing).
    // Future dates beyond today+14d remain fail-closed!
    if (dateStr < snapshot.tradeDate) {
      const yr = dateStr.slice(0, 4)
      if (Object.prototype.hasOwnProperty.call(snapshot.payload.twse_holiday_schedules, yr)) {
        const schedRaw = snapshot.payload.twse_holiday_schedules[yr]
        if (schedRaw) {
          try {
            const sched = JSON.parse(schedRaw) as { dates?: unknown }
            if (Array.isArray(sched?.dates) && sched.dates.includes(dateStr)) {
              return coerceKvReturnType('twse_schedule', type)
            }
          } catch {
            // invalid schedule falls through to null for historical lookback
          }
        }
        return null
      }
    }
    throw new Error(`kv_outage_snapshot_holiday_out_of_window:${dateStr}`)
  }
  if (key.startsWith('market:twse_holiday_schedule:v2:')) {
    const year = key.slice('market:twse_holiday_schedule:v2:'.length)
    if (!Object.prototype.hasOwnProperty.call(snapshot.payload.twse_holiday_schedules, year)) {
      throw new Error(`kv_outage_snapshot_schedule_out_of_window:${year}`)
    }
    return coerceKvReturnType(snapshot.payload.twse_holiday_schedules[year] ?? null, type)
  }
  throw new Error(`kv_outage_snapshot_unsupported_holiday_key:${key}`)
}

/**
 * CR r3 Required #3 (Option b):
 * Lightweight normal-mode KV wrapper for exit paths.
 * - Healthy KV: passes straight through with ZERO extra KV reads and ZERO PG calls.
 * - Partial holiday KV read failure (`holiday:*` or `market:twse_holiday_schedule:v2:*`):
 *   short retry -> lazy-load & validate today's Cloud SQL snapshot ONCE per round ->
 *   return the covered holiday value, mark the round sell-only (`degraded = true`, 0 new buys),
 *   and emit a deduped fallback alert. Already-submitted sells are NEVER retried/duplicated.
 */
function createLazyHolidayFallbackExitEnv(
  env: Bindings,
  today: string,
  options: {
    caller: string
    pgExecutor?: PgQueryExecutor | null
    entryConfirmedNotPaused?: boolean
    deliverAlert?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
    tracker: RoundKvDegradationState
    budget?: RoundKvTimeoutBudget | null
  },
): Bindings {
  const underlyingKv = env.KV
  const budget = options.budget ?? getRoundKvTimeoutBudget(env) ?? {
    callTimeoutMs: _kvRetryConfig.callTimeoutMs,
    roundBudgetMs: _kvRetryConfig.roundBudgetMs,
    spentWaitMs: 0,
    tripped: false,
    tripReason: null,
  }
  let snapshotPromise: Promise<ValidatedPaperKvOutageSnapshot> | null = null
  let fallbackAlertSent = false

  const loadSnapshotOnce = (): Promise<ValidatedPaperKvOutageSnapshot> => {
    if (!snapshotPromise) {
      snapshotPromise = loadValidatedPaperKvOutageSnapshot(env, today, {
        caller: options.caller,
        pgExecutor: options.pgExecutor,
        entryConfirmedNotPaused: options.entryConfirmedNotPaused === true,
        triggerReason: 'partial_holiday_kv_unreadable',
        deliverAlert: options.deliverAlert,
      })
    }
    return snapshotPromise
  }

  const underlyingAlreadyBounded = getRoundKvTimeoutBudget(underlyingKv) === budget

  const boundedCall = async <T>(label: string, fn: () => Promise<T>): Promise<T> => {
    if (underlyingAlreadyBounded) return await fn()
    return await runKvOpWithTimeout(fn, label, { budget })
  }

  const get = async (key: string, type?: unknown): Promise<unknown> => {
    const isHolidayKey = key.startsWith('holiday:') || key.startsWith('market:twse_holiday_schedule:v2:')
    if (!isHolidayKey) {
      if (underlyingKv && typeof underlyingKv.get === 'function') {
        return await boundedCall(`get:${key}`, () => (underlyingKv.get as (k: string, t?: unknown) => Promise<unknown>)(key, type))
      }
      throw new Error(`kv_binding_missing:${key}`)
    }

    const attempts = Math.max(1, _kvRetryConfig.attempts)
    const delayMs = Math.max(0, _kvRetryConfig.delayMs)
    let lastError: unknown = null
    for (let i = 0; i < attempts; i += 1) {
      if (budget.tripped) {
        lastError = new KvTimeoutError(`short_circuited:get:${key}`, 0)
        break
      }
      try {
        if (!underlyingKv || typeof underlyingKv.get !== 'function') {
          throw new Error('kv_binding_missing')
        }
        return await boundedCall(`get:${key}`, () => (underlyingKv.get as (k: string, t?: unknown) => Promise<unknown>)(key, type))
      } catch (err) {
        lastError = err
        if (isKvTimeoutError(err) || budget.tripped) break
        if (i + 1 < attempts) await sleepMs(delayMs)
      }
    }

    // All retry attempts failed -> fall back to validated today Cloud SQL snapshot (fail-closed if unavailable/paused/stale/out-of-window).
    let snapshot: ValidatedPaperKvOutageSnapshot
    try {
      snapshot = await loadSnapshotOnce()
    } catch (snapErr) {
      throw snapErr ?? lastError
    }
    const value = resolveHolidayKeyFromSnapshot(snapshot, key, type)
    options.tracker.degraded = true
    const reasonTag = `holiday_kv_unreadable:${key}`
    if (!options.tracker.reasons.includes(reasonTag)) {
      options.tracker.reasons.push(reasonTag)
    }
    if (!fallbackAlertSent) {
      fallbackAlertSent = true
      const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
      await emitSnapshotDedupedAlert({
        env,
        pg,
        tradeDate: today,
        kind: 'outage',
        reasonBucket: 'partial_holiday_kv_fallback',
        hasTodayRow: true,
        message: `[KvOutage/Fallback] KV degraded (partial_holiday_kv_fallback key=${key}) in ${options.caller} (${today}): serving holiday from Cloud SQL snapshot captured_at=${snapshot.capturedAt} sha=${snapshot.payloadSha256.slice(0, 12)}. Exits remain active; ALL new buys HALTED.`,
        deliver: options.deliverAlert,
      }).catch(() => {})
    }
    return value
  }

  const wrappedKv = {
    get,
    put: async (key: string, value: string | ArrayBuffer | ArrayBufferView | ReadableStream, opts?: Parameters<KVNamespace['put']>[2]) => {
      if (underlyingKv && typeof underlyingKv.put === 'function') {
        return await boundedCall(`put:${key}`, () => underlyingKv.put(key, value as any, opts))
      }
      throw new Error(`kv_binding_missing:${key}`)
    },
    delete: async (key: string) => {
      if (underlyingKv && typeof underlyingKv.delete === 'function') {
        return await boundedCall(`delete:${key}`, () => underlyingKv.delete(key))
      }
      throw new Error(`kv_binding_missing:${key}`)
    },
    list: async (opts?: Parameters<KVNamespace['list']>[0]) => {
      if (underlyingKv && typeof underlyingKv.list === 'function') {
        return await boundedCall('list', () => underlyingKv.list(opts))
      }
      throw new Error('kv_binding_missing:list')
    },
    getWithMetadata: async (key: string, type?: unknown) => {
      if (key.startsWith('holiday:') || key.startsWith('market:twse_holiday_schedule:v2:')) {
        return { value: await get(key, type), metadata: null, cacheStatus: null }
      }
      const rawWithMeta = underlyingKv as unknown as { getWithMetadata?: (k: string, t?: unknown) => Promise<unknown> } | undefined
      if (rawWithMeta && typeof rawWithMeta.getWithMetadata === 'function') {
        return await boundedCall(`getWithMetadata:${key}`, () => rawWithMeta.getWithMetadata!(key, type))
      }
      return { value: await get(key, type), metadata: null, cacheStatus: null }
    },
  } as unknown as KVNamespace

  Object.defineProperty(wrappedKv, KV_ROUND_BUDGET_SYMBOL, {
    value: budget,
    enumerable: false,
    configurable: true,
  })

  Object.defineProperty(wrappedKv, KV_OUTAGE_ROUND_DEGRADATION_SYMBOL, {
    value: options.tracker,
    enumerable: false,
    configurable: true,
  })
  Object.defineProperty(wrappedKv, KV_OUTAGE_DAYTRADE_ALERT_SYMBOL, {
    value: env,
    enumerable: false,
    configurable: true,
  })

  const exitEnv = Object.assign(Object.create(Object.getPrototypeOf(env)), env, {
    KV: wrappedKv,
  }) as Bindings
  Object.defineProperty(exitEnv, KV_OUTAGE_ROUND_DEGRADATION_SYMBOL, {
    value: options.tracker,
    enumerable: false,
    configurable: true,
  })
  const leaseOwner = getActiveKvOutageLeaseOwner(env)
  if (leaseOwner) {
    Object.defineProperty(exitEnv, KV_OUTAGE_LEASE_OWNER_SYMBOL, {
      value: leaseOwner,
      enumerable: false,
      configurable: true,
    })
  }
  return exitEnv
}

export function createSnapshotExitKvAdapter(
  snapshot: ValidatedPaperKvOutageSnapshot,
  underlyingKv: KVNamespace | undefined,
  envForAlerts?: { DISCORD_WEBHOOK_URL?: string },
): KVNamespace {
  const get = async (key: string, type?: unknown): Promise<unknown> => {
    if (key === 'trading:config') {
      return coerceKvReturnType(snapshot.payload.trading_config_raw, type)
    }
    if (key === RISK_CONFIG_KV_KEY) {
      return coerceKvReturnType(snapshot.payload.risk_config_raw, type)
    }
    if (key === MARKET_REGIME_STATE_KEY) {
      return coerceKvReturnType(snapshot.payload.regime.market_regime_state_raw, type)
    }
    if (key === LEGACY_REGIME_META_KEY) {
      return coerceKvReturnType(snapshot.payload.regime.ml_regime_meta_raw, type)
    }
    if (key === LEGACY_REGIME_KEY) {
      return coerceKvReturnType(snapshot.payload.regime.ml_regime_raw, type)
    }
    if (key.startsWith('holiday:') || key.startsWith('market:twse_holiday_schedule:v2:')) {
      return resolveHolidayKeyFromSnapshot(snapshot, key, type)
    }
    if (key === `market:twse_adhoc_closure_check:v1:${snapshot.tradeDate}`) {
      return coerceKvReturnType('open', type)
    }
    if (key === 'market:daytrade_eligible') {
      if (snapshot.daytradeEligibleBroken) {
        throw new Error('kv_outage_snapshot_daytrade_eligible_corrupt')
      }
      return coerceKvReturnType(snapshot.payload.daytrade_eligible_raw, type)
    }
    if (key.startsWith('db:routing:v1:')) {
      const domain = key.slice('db:routing:v1:'.length) as DataDomain
      if (Object.prototype.hasOwnProperty.call(snapshot.payload.routing, domain)) {
        return coerceKvReturnType(snapshot.payload.routing[domain], type)
      }
    }
    // Explicitly NOT served from snapshot per §7(4):
    if (key.startsWith('paper:pending_buys')) {
      throw new Error('kv_outage_snapshot_pending_buys_blocked')
    }
    if (key.startsWith('risk:intraday_nav_peak:') || key === 'ml:adaptive_params' || key === 'p7:cohort_eval_cache_v1') {
      throw new Error(`kv_outage_kv_unavailable:${key}`)
    }
    // CR r4 Required #2: Once in snapshot outage mode, short-circuit ALL non-snapshot KV ops
    // immediately (0ms) so hung KV on `market_regime_state:date:*`, `risk:p9:*`, `intraday:price:*`,
    // `paper:cooldown:*`, etc. NEVER stalls the exit round!
    throw new Error(`kv_outage_kv_unavailable:${key}`)
  }

  const adapter = {
    get,
    put: async (key: string, _value: string | ArrayBuffer | ArrayBufferView | ReadableStream, _options?: Parameters<KVNamespace['put']>[2]) => {
      throw new Error(`kv_outage_kv_put_unavailable:${key}`)
    },
    delete: async (key: string) => {
      throw new Error(`kv_outage_kv_delete_unavailable:${key}`)
    },
    list: async (_options?: Parameters<KVNamespace['list']>[0]) => {
      throw new Error('kv_outage_kv_list_unavailable')
    },
    getWithMetadata: async (key: string, type?: unknown) => ({
      value: await get(key, type),
      metadata: null,
      cacheStatus: null,
    }),
  } as unknown as KVNamespace

  Object.defineProperty(adapter, KV_OUTAGE_SNAPSHOT_SYMBOL, {
    value: snapshot,
    enumerable: false,
    configurable: true,
  })
  Object.defineProperty(adapter, KV_OUTAGE_DAYTRADE_CORRUPT_ALERT_FN_SYMBOL, {
    value: (tradeDate: string, symbol: string) => emitDaytradeEligibleCorruptAlert(envForAlerts, tradeDate, symbol),
    enumerable: false,
    configurable: true,
  })
  if (envForAlerts) {
    Object.defineProperty(adapter, KV_OUTAGE_DAYTRADE_ALERT_SYMBOL, {
      value: envForAlerts,
      enumerable: false,
      configurable: true,
    })
  }
  return adapter
}

export function getAlertEnvFromKv(kv: unknown): { DISCORD_WEBHOOK_URL?: string } | undefined {
  if (!kv || typeof kv !== 'object') return undefined
  return (kv as Record<PropertyKey, unknown>)[KV_OUTAGE_DAYTRADE_ALERT_SYMBOL] as { DISCORD_WEBHOOK_URL?: string } | undefined
}

export function withKvOutageSnapshotEnv(
  env: Bindings,
  snapshot: ValidatedPaperKvOutageSnapshot,
): Bindings {
  const exitEnv = Object.assign(Object.create(Object.getPrototypeOf(env)), env, {
    KV: createSnapshotExitKvAdapter(snapshot, env.KV, env),
  }) as Bindings
  Object.defineProperty(exitEnv, KV_OUTAGE_SNAPSHOT_SYMBOL, {
    value: snapshot,
    enumerable: false,
    configurable: true,
  })
  const leaseOwner = getActiveKvOutageLeaseOwner(env)
  if (leaseOwner) {
    Object.defineProperty(exitEnv, KV_OUTAGE_LEASE_OWNER_SYMBOL, {
      value: leaseOwner,
      enumerable: false,
      configurable: true,
    })
  }
  return exitEnv
}

// ─── Unified Runtime Resolver for Exit Paths ────────────────────────────────

export async function resolvePaperExitRuntime(
  env: Bindings,
  options: {
    today?: string
    caller: string
    tradingDayConfirmed?: boolean
    /** Set true when an entry gate (holiday / scheduler:pause:global / ad-hoc closure) failed KV read after retry. */
    entryCheckKvDegraded?: boolean
    entryCheckKvDegradedReasons?: readonly string[]
    /** CR r4 Required #4: True ONLY when entry explicitly read `scheduler:pause:global` and confirmed it is NOT paused. */
    entryConfirmedNotPaused?: boolean
    /** Set true when an outer caller already owns post-exit snapshot capture for this cycle. */
    skipSnapshotCapture?: boolean
    pgExecutor?: PgQueryExecutor | null
    roundKvBudget?: RoundKvTimeoutBudget | null
    deliverAlert?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  },
): Promise<PaperKvOutageRuntime> {
  const today = options.today ?? twTodayString()
  const roundBudget = options.roundKvBudget ?? getRoundKvTimeoutBudget(env) ?? {
    callTimeoutMs: _kvRetryConfig.callTimeoutMs,
    roundBudgetMs: _kvRetryConfig.roundBudgetMs,
    spentWaitMs: 0,
    tripped: false,
    tripReason: null,
  }
  const boundedKv = getRoundKvTimeoutBudget(env.KV) === roundBudget
    ? env.KV
    : createRoundBoundedExitKv(env.KV, { budget: roundBudget }).kv
  const boundedEnv = env.KV === boundedKv
    ? env
    : Object.assign(Object.create(Object.getPrototypeOf(env)), env, { KV: boundedKv }) as Bindings
  Object.defineProperty(boundedEnv, KV_ROUND_BUDGET_SYMBOL, {
    value: roundBudget,
    enumerable: false,
    configurable: true,
  })
  const inheritedLeaseOwner = getActiveKvOutageLeaseOwner(env)
  if (inheritedLeaseOwner && !getActiveKvOutageLeaseOwner(boundedEnv)) {
    Object.defineProperty(boundedEnv, KV_OUTAGE_LEASE_OWNER_SYMBOL, {
      value: inheritedLeaseOwner,
      enumerable: false,
      configurable: true,
    })
  }

  // Already running inside a validated snapshot-mode exitEnv (e.g., cron -> runIntradayCheck -> pollIntradayStopLoss)
  const existingSnapshot = getActiveKvOutageSnapshot(env)
  if (existingSnapshot) {
    return {
      mode: 'kv_outage_snapshot',
      snapshot: existingSnapshot,
      exitEnv: env,
      tradingConfig: existingSnapshot.tradingConfig,
      riskConfig: existingSnapshot.riskConfig,
      executionRouting: existingSnapshot.flowRouting,
      executionRoutingError: null,
      canExecuteNewBuys: false,
      shouldCaptureSnapshot: false,
    }
  }

  // CR r2 必修 1 & SPEC 2026-12-26 更正 #3:
  // If ANY entry check (holiday / global pause / scheduler pause) failed KV read after short retry,
  // NEVER return mode:'normal' (even if `trading:config` is readable)!
  // Must go straight to Cloud SQL snapshot validation: valid today snapshot -> sell-only (0 buys);
  // no valid today snapshot (e.g. holiday, paused before open, paper still on D1) -> halt & throw!
  const entryCheckDegraded = options.entryCheckKvDegraded === true
  let fallbackTriggerReason = entryCheckDegraded ? 'entry_check_kv_unreadable' : 'trading_config_unreadable'
  let fallbackTriggerDetail: string | null = null

  if (!entryCheckDegraded) {
    // Step 1: Probe `trading:config` from live KV with short retry.
    // - If KV returns `null` (key deleted / missing): NOT a KV outage! Throw exact normal error (SPEC §2 #7).
    // - If KV returns valid JSON & passes validation: normal mode (snapshot capture deferred AFTER exits!).
    // - If KV throws across short retry OR returns corrupt/invalid `trading:config` content (SPEC 更正 #2):
    //   enter Cloud SQL snapshot fallback (sell-only, 0 buys; or halt + alert if no valid today snapshot).
    const cfgProbe = await kvGetJsonWithRetry<unknown>(boundedKv, 'trading:config', { budget: roundBudget })
    if (cfgProbe.ok) {
      const { parseAndValidateTradingConfigObject } = await import('./tradingConfig')
      const { privateL4ResearchAllowed } = await import('./paperExecutionScope')
      if (cfgProbe.value === null) {
        // Key explicitly missing / deleted (null): preserve exact main fail-closed behavior, NEVER use snapshot!
        parseAndValidateTradingConfigObject(null, {
          privateResearch: privateL4ResearchAllowed(env.KV),
        })
      }
      let tradingConfig: TradingConfig | null = null
      try {
        tradingConfig = parseAndValidateTradingConfigObject(cfgProbe.value, {
          privateResearch: privateL4ResearchAllowed(env.KV),
        })
      } catch (err) {
        // SPEC 2026-12-26 更正 #2: `trading:config` present but content corrupt/invalid -> treat same as unreadable!
        // Preserve the exact validation error message so alerts and fail-closed errors show which field was invalid.
        tradingConfig = null
        fallbackTriggerReason = 'trading_config_corrupt'
        fallbackTriggerDetail = err instanceof Error ? err.message : String(err)
      }

      if (tradingConfig !== null) {
        let riskConfig: RiskConfig | null = null
        try {
          riskConfig = await (await import('./riskConfig')).getRiskConfig(boundedKv)
        } catch {
          riskConfig = null
          fallbackTriggerReason = 'risk_config_unreadable'
        }
        if (riskConfig !== null) {
          const { freezeFlowRouting } = await import('./pgNativeRouting')
          let executionRouting: FlowRoutingContext | null = null
          let executionRoutingError: unknown = null
          try {
            executionRouting = await freezeFlowRouting(boundedEnv, ['execution'])
          } catch (err) {
            executionRoutingError = err
          }

          // Recovery alert for no-PG/D1 path (zero KV/PG calls when no prior incident).
          await emitNoPgRecoveryAlertIfNeeded(env, today, options.deliverAlert).catch(() => {})

          const roundTracker: RoundKvDegradationState = getRoundKvDegradationState(env) ?? {
            degraded: false,
            reasons: [],
          }
          const normalExitEnv = (scopedPaperAccountId() !== null || getRoundKvDegradationState(env))
            ? boundedEnv
            : createLazyHolidayFallbackExitEnv(boundedEnv, today, {
              caller: options.caller,
              pgExecutor: options.pgExecutor,
              entryConfirmedNotPaused: options.entryConfirmedNotPaused === true,
              deliverAlert: options.deliverAlert,
              tracker: roundTracker,
              budget: roundBudget,
            })

          const normalRuntime: PaperKvOutageRuntime = {
            mode: 'normal',
            snapshot: null,
            exitEnv: normalExitEnv,
            tradingConfig,
            riskConfig,
            executionRouting,
            executionRoutingError,
            get canExecuteNewBuys() {
              return !roundTracker.degraded
            },
            // CR r2 必修 3: Snapshot capture is deferred until AFTER exits complete, at most once per cycle!
            shouldCaptureSnapshot: options.skipSnapshotCapture !== true,
          }
          Object.defineProperty(normalRuntime, KV_OUTAGE_ROUND_DEGRADATION_SYMBOL, {
            value: roundTracker,
            enumerable: false,
            configurable: true,
          })
          return normalRuntime
        }
      }
    }
  }

  // Step 2: Entry gate degraded OR `trading:config` unreadable/corrupt -> Cloud SQL snapshot fallback!
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  const snapshot = await loadValidatedPaperKvOutageSnapshot(env, today, {
    caller: options.caller,
    pgExecutor: pg,
    entryCheckKvDegradedReasons: options.entryCheckKvDegradedReasons,
    entryConfirmedNotPaused: options.entryConfirmedNotPaused === true,
    triggerReason: fallbackTriggerReason,
    triggerDetail: fallbackTriggerDetail,
    deliverAlert: options.deliverAlert,
  })

  const degradedSuffix = options.entryCheckKvDegradedReasons && options.entryCheckKvDegradedReasons.length > 0
    ? ` entry_gates=${options.entryCheckKvDegradedReasons.join(',')}`
    : ''
  const triggerDetailSuffix = fallbackTriggerDetail ? ` detail=${fallbackTriggerDetail}` : ''
  await emitSnapshotDedupedAlert({
    env,
    pg,
    tradeDate: today,
    kind: 'outage',
    reasonBucket: fallbackTriggerReason,
    hasTodayRow: true,
    message: `[KvOutage/Fallback] KV degraded (${fallbackTriggerReason}${degradedSuffix}${triggerDetailSuffix}) in ${options.caller} (${today}): switched to Cloud SQL snapshot captured_at=${snapshot.capturedAt} sha=${snapshot.payloadSha256.slice(0, 12)}. Exits remain active; ALL new buys HALTED.`,
    deliver: options.deliverAlert,
  })

  const exitEnv = withKvOutageSnapshotEnv(env, snapshot)
  return {
    mode: 'kv_outage_snapshot',
    snapshot,
    exitEnv,
    tradingConfig: snapshot.tradingConfig,
    riskConfig: snapshot.riskConfig,
    executionRouting: snapshot.flowRouting,
    executionRoutingError: null,
    canExecuteNewBuys: false,
    shouldCaptureSnapshot: false,
  }
}

/**
 * CR r2 必修 3 & SPEC 更正 #4:
 * Capture daily KV outage snapshot ONLY AFTER exit processing completes, at most once per cycle.
 * Uses `executionCtx.waitUntil` when available so slow/hung PG adds 0ms foreground latency;
 * without `executionCtx` (tests / standalone callers), still runs strictly after sells commit.
 */
export async function schedulePostExitSnapshotCapture(
  env: Bindings,
  runtime: PaperKvOutageRuntime,
  options: {
    today?: string
    tradingDayConfirmed?: boolean
    pgExecutor?: PgQueryExecutor | null
    executionCtx?: { waitUntil: (promise: Promise<unknown>) => void } | null
  } = {},
): Promise<void> {
  if (!runtime.shouldCaptureSnapshot || runtime.mode !== 'normal' || isRoundKvDegraded(runtime)) return
  const today = options.today ?? twTodayString()
  const task = capturePaperKvOutageSnapshotIfEligible(env, {
    today,
    tradingDayConfirmed: options.tradingDayConfirmed === true,
    pgExecutor: options.pgExecutor,
  }).catch((err) => {
    console.warn(`[KvOutageSnapshot] post-exit snapshot capture failed (non-fatal, code=${classifyPgErrorCode(err)})`)
  })
  if (options.executionCtx && typeof options.executionCtx.waitUntil === 'function') {
    options.executionCtx.waitUntil(task)
    return
  }
  await task
}

// ─── Paper Cloud SQL 120s Outage Lease (§7(4): replaces cron:intraday-lock) ──

export async function acquirePaperKvOutageLease(
  today: string,
  owner: string,
  options: { ttlSec?: number; pgExecutor?: PgQueryExecutor | null } = {},
): Promise<{ acquired: boolean; reason: 'acquired' | 'busy' | 'pg_unavailable' | 'error'; errorCode?: string }> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return { acquired: false, reason: 'pg_unavailable' }
  const ttlSec = Math.max(10, Math.floor(options.ttlSec ?? PAPER_KV_OUTAGE_LEASE_TTL_SECONDS))
  const nowMs = paperExecutionNow()
  const nowIso = new Date(nowMs).toISOString()
  const expiresAtIso = new Date(nowMs + ttlSec * 1000).toISOString()
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.execute(SQL_ACQUIRE_OUTAGE_LEASE, [owner, expiresAtIso, nowIso, today]),
    )
    const acquired = Number(res.rowCount ?? 0) > 0 || (Array.isArray(res.rows) && res.rows.length > 0)
    return { acquired, reason: acquired ? 'acquired' : 'busy' }
  } catch (err) {
    const code = classifyPgErrorCode(err)
    console.warn(`[KvOutageSnapshot] lease acquire failed (code=${code})`)
    return { acquired: false, reason: 'error', errorCode: code }
  }
}

export async function verifyPaperKvOutageLeaseStillOwned(
  today: string,
  owner: string | null | undefined,
  options: { pgExecutor?: PgQueryExecutor | null } = {},
): Promise<{ owned: boolean; reason: 'owned' | 'missing_owner' | 'lease_lost' | 'pg_unavailable' | 'error'; errorCode?: string }> {
  if (!owner || !owner.trim()) return { owned: false, reason: 'missing_owner' }
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return { owned: false, reason: 'pg_unavailable' }
  const nowIso = paperExecutionDate().toISOString()
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.query<{ lease_owner: string }>(SQL_VERIFY_OUTAGE_LEASE_OWNED, [today, owner, nowIso]),
    )
    const owned = Array.isArray(res.rows) && res.rows.length === 1 && res.rows[0]?.lease_owner === owner
    return { owned, reason: owned ? 'owned' : 'lease_lost' }
  } catch (err) {
    const code = classifyPgErrorCode(err)
    console.warn(`[KvOutageSnapshot] lease verify failed (code=${code})`)
    return { owned: false, reason: 'error', errorCode: code }
  }
}

export async function releasePaperKvOutageLease(
  today: string,
  owner: string,
  options: { pgExecutor?: PgQueryExecutor | null } = {},
): Promise<void> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return
  const nowIso = paperExecutionDate().toISOString()
  await runSnapshotPgTransaction(pg, (tx) =>
    tx.execute(SQL_RELEASE_OUTAGE_LEASE, [nowIso, today, owner]),
  ).catch((err) => {
    console.warn(`[KvOutageSnapshot] lease release failed (non-fatal, code=${classifyPgErrorCode(err)})`)
  })
}

export interface PgOutageLeaseGuardedSellArgs {
  pg: PgQueryExecutor
  tradeDate: string
  leaseOwner: string
  accountId: number
  symbol: string
  name: string
  expectedShares: number
  sellShares: number
  price: number
  commission: number
  tax: number
  proceeds: number
  source: string
  signal: string
  confidence: number | null
  note: string
  settlementDate: string
}

/**
 * Atomic PostgreSQL 16 single-transaction outage sell:
 *   1. `SET LOCAL lock_timeout = '5s'` + `SET LOCAL statement_timeout = '5s'`
 *   2. Lock & verify `lease_owner = $2 AND lease_expires_at > $3 AND invalidated_at IS NULL FOR UPDATE`
 *   3. `DELETE` or `UPDATE paper.paper_positions ... WHERE account_id=$1 AND symbol=$2 AND shares=$3 RETURNING`
 *   4. `INSERT INTO paper.paper_orders ... RETURNING id` + `INSERT INTO paper.paper_settlements ...`
 * Any lease loss or position contention rolls back the entire transaction atomically.
 */
export async function executePaperOutageLeaseGuardedSellPg(
  args: PgOutageLeaseGuardedSellArgs,
): Promise<{ orderId: number; settlementId: number }> {
  if (!args.leaseOwner || !args.leaseOwner.trim()) {
    throw new Error('kv_outage_lease_lost_before_sell')
  }
  if (!Number.isSafeInteger(args.expectedShares) || args.expectedShares <= 0
    || !Number.isSafeInteger(args.sellShares) || args.sellShares <= 0
    || args.sellShares > args.expectedShares) {
    throw new Error('paper_sell_transaction_invalid')
  }
  const remainingShares = args.expectedShares - args.sellShares
  const nowIso = paperExecutionDate().toISOString()
  try {
    return await runSnapshotPgTransaction(args.pg, async (tx) => {
      const leaseRes = await tx.query<{ lease_owner: string }>(
        SQL_LOCK_OUTAGE_LEASE_OWNED,
        [args.tradeDate, args.leaseOwner, nowIso],
      )
      if (!Array.isArray(leaseRes.rows) || leaseRes.rows.length !== 1 || leaseRes.rows[0]?.lease_owner !== args.leaseOwner) {
        throw new Error('kv_outage_lease_lost_before_sell')
      }

      const posRes = remainingShares === 0
        ? await tx.execute(SQL_PG_SELL_DELETE_POSITION, [args.accountId, args.symbol, args.expectedShares])
        : await tx.execute(SQL_PG_SELL_UPDATE_POSITION, [remainingShares, nowIso, args.accountId, args.symbol, args.expectedShares])
      const posAffected = Array.isArray(posRes.rows) ? posRes.rows.length : Number(posRes.rowCount ?? 0)
      if (posAffected !== 1) {
        throw new Error('paper_sell_position_contention')
      }

      const orderRes = await tx.execute(SQL_PG_SELL_INSERT_ORDER, [
        args.accountId,
        args.symbol,
        args.name,
        args.sellShares,
        args.price,
        args.commission,
        args.tax,
        args.proceeds,
        args.source,
        args.signal,
        args.confidence,
        args.note,
      ])
      const orderId = Number((orderRes.rows?.[0] as { id?: unknown } | undefined)?.id ?? NaN)
      if (!Number.isSafeInteger(orderId)) {
        throw new Error('paper_sell_transaction_incomplete')
      }

      const settleRes = await tx.execute(SQL_PG_SELL_INSERT_SETTLEMENT, [
        args.accountId,
        orderId,
        args.symbol,
        args.proceeds,
        args.tradeDate,
        args.settlementDate,
      ])
      const settlementId = Number((settleRes.rows?.[0] as { id?: unknown } | undefined)?.id ?? NaN)
      if (!Number.isSafeInteger(settlementId)) {
        throw new Error('paper_sell_settlement_readback_missing')
      }
      return { orderId, settlementId }
    })
  } catch (err) {
    if (err instanceof Error && (
      err.message === 'kv_outage_lease_lost_before_sell'
      || err.message === 'paper_sell_position_contention'
      || err.message === 'paper_sell_transaction_invalid'
      || err.message === 'paper_sell_transaction_incomplete'
      || err.message === 'paper_sell_settlement_readback_missing'
    )) {
      throw err
    }
    throw new PgExecutionError(classifyPgErrorCode(err), 'paper', 'outage_lease_guarded_sell')
  }
}

// ─── Rollback Snapshot Invalidation & Reversible Global Pause Helpers ───────

export async function recordPaperKvOutageSnapshotPause(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  today: string,
  reason = 'global_pause',
  options: {
    pgExecutor?: PgQueryExecutor | null
    deliverAlert?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  } = {},
): Promise<{ recorded: boolean; reason: 'recorded' | 'no_snapshot_row' | 'pg_unavailable' | 'error'; errorCode?: string }> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return { recorded: false, reason: 'pg_unavailable' }
  const nowIso = paperExecutionDate().toISOString()
  const safeReason = String(reason || 'global_pause').slice(0, 200)
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.execute(SQL_MARK_SNAPSHOT_PAUSED, [nowIso, safeReason, today]),
    )
    const updated = Number(res.rowCount ?? 0) > 0 || (Array.isArray(res.rows) && res.rows.length > 0)
    return { recorded: updated, reason: updated ? 'recorded' : 'no_snapshot_row' }
  } catch (err) {
    const code = classifyPgErrorCode(err)
    console.error(`[KvOutageSnapshot] recordPaperKvOutageSnapshotPause failed (code=${code})`)
    await emitSnapshotDedupedAlert({
      env,
      pg: null,
      tradeDate: today,
      kind: 'stale',
      reasonBucket: 'pause_sync_failed',
      hasTodayRow: false,
      message: `[KvOutage/PauseSyncFailed] Failed to record global pause onto Cloud SQL snapshot (${today}, reason=${safeReason}, code=${code}): if KV later fails, outage snapshot may not know trading is paused.`,
      deliver: options.deliverAlert,
    }).catch(() => {})
    return { recorded: false, reason: 'error', errorCode: code }
  }
}

export async function clearPaperKvOutageSnapshotPause(
  env: { DISCORD_WEBHOOK_URL?: string } | null | undefined,
  today: string,
  options: {
    pgExecutor?: PgQueryExecutor | null
    deliverAlert?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  } = {},
): Promise<{ cleared: boolean; reason: 'cleared' | 'not_paused' | 'pg_unavailable' | 'error'; errorCode?: string }> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return { cleared: false, reason: 'pg_unavailable' }
  const nowIso = paperExecutionDate().toISOString()
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.execute(SQL_CLEAR_SNAPSHOT_PAUSED, [nowIso, today]),
    )
    const cleared = Number(res.rowCount ?? 0) > 0 || (Array.isArray(res.rows) && res.rows.length > 0)
    return { cleared, reason: cleared ? 'cleared' : 'not_paused' }
  } catch (err) {
    const code = classifyPgErrorCode(err)
    console.warn(`[KvOutageSnapshot] clearPaperKvOutageSnapshotPause failed (code=${code})`)
    await emitSnapshotDedupedAlert({
      env,
      pg: null,
      tradeDate: today,
      kind: 'stale',
      reasonBucket: 'pause_clear_failed',
      hasTodayRow: false,
      message: `[KvOutage/PauseSyncFailed] Failed to clear global pause on Cloud SQL snapshot (${today}, code=${code}): exits during a subsequent KV outage may remain halted until cleared.`,
      deliver: options.deliverAlert,
    }).catch(() => {})
    return { cleared: false, reason: 'error', errorCode: code }
  }
}

export async function invalidatePaperKvOutageSnapshot(
  today: string,
  reason = 'p5_rollback_to_d1',
  options: { pgExecutor?: PgQueryExecutor | null } = {},
): Promise<boolean> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return false
  const nowIso = paperExecutionDate().toISOString()
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.execute(SQL_INVALIDATE_SNAPSHOT, [nowIso, reason, today]),
    )
    return Number(res.rowCount ?? 0) > 0 || (Array.isArray(res.rows) && res.rows.length > 0)
  } catch (err) {
    throw new PgExecutionError(classifyPgErrorCode(err), 'paper', 'invalidate_snapshot')
  }
}

// ─── Pending Cooldown / Stop-Day-Freeze Backfill Queue (§7(4)) ──────────────

const COOLDOWN_TRADING_DAY_SECONDS = Math.round(1.5 * 86400)

function parseCooldownTimestampMs(rawJson: string | null | undefined, fallbackQueuedAt?: string, fallbackTtlSec?: number): {
  setAtMs: number
  expiresAtMs: number
} {
  let setAtMs = fallbackQueuedAt ? Date.parse(fallbackQueuedAt) : NaN
  let expiresAtMs = Number.isFinite(setAtMs) && fallbackTtlSec != null ? setAtMs + fallbackTtlSec * 1000 : NaN
  if (rawJson && rawJson.trim()) {
    try {
      const parsed = JSON.parse(rawJson) as Record<string, unknown>
      const rawSet = typeof parsed.set_at === 'string'
        ? Date.parse(parsed.set_at)
        : typeof parsed.updated_at === 'string'
          ? Date.parse(parsed.updated_at)
          : NaN
      if (Number.isFinite(rawSet)) setAtMs = rawSet
      const rawExp = typeof parsed.expires_at === 'string'
        ? Date.parse(parsed.expires_at)
        : typeof parsed.until === 'string'
          ? Date.parse(parsed.until)
          : NaN
      if (Number.isFinite(rawExp)) {
        expiresAtMs = rawExp
      } else if (Number.isFinite(setAtMs)) {
        const days = Number(parsed.days)
        if (Number.isFinite(days) && days > 0) {
          expiresAtMs = setAtMs + days * COOLDOWN_TRADING_DAY_SECONDS * 1000
        } else if (fallbackTtlSec != null) {
          expiresAtMs = setAtMs + fallbackTtlSec * 1000
        } else {
          expiresAtMs = setAtMs + 86400 * 1000
        }
      }
    } catch {
      // keep fallback timestamps
    }
  }
  return { setAtMs, expiresAtMs }
}

function cooldownEntrySignature(entry: PendingCooldownBackfillEntry): string {
  return `${entry.key}|${entry.queued_at}|${entry.payload_json}`
}

function isCooldownEntryExpired(entry: PendingCooldownBackfillEntry, nowMs: number): boolean {
  const queuedMs = Date.parse(entry.queued_at)
  const elapsedSec = Number.isFinite(queuedMs) ? Math.max(0, Math.floor((nowMs - queuedMs) / 1000)) : 0
  const remainingTtl = Math.floor(Number(entry.ttl_seconds ?? 86400)) - elapsedSec
  return remainingTtl <= 0
}

export async function enqueuePendingCooldownBackfill(
  entry: Omit<PendingCooldownBackfillEntry, 'queued_at'> & { queued_at?: string },
  options: { pgExecutor?: PgQueryExecutor | null } = {},
): Promise<boolean> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return false
  const nowIso = entry.queued_at ?? paperExecutionDate().toISOString()
  const fullEntry: PendingCooldownBackfillEntry = {
    ...entry,
    queued_at: nowIso,
  }
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.execute(SQL_APPEND_PENDING_COOLDOWN, [
        JSON.stringify([fullEntry]),
        nowIso,
        entry.trade_date,
      ]),
    )
    return Number(res.rowCount ?? 0) > 0
  } catch (err) {
    console.warn(`[KvOutageSnapshot] enqueuePendingCooldownBackfill failed (non-fatal, code=${classifyPgErrorCode(err)})`)
    return false
  }
}

export async function loadActivePendingCooldownBackfills(
  options: { pgExecutor?: PgQueryExecutor | null; nowMs?: number } = {},
): Promise<PendingCooldownBackfillEntry[]> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg) return []
  const nowMs = options.nowMs ?? paperExecutionNow()
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.query<{ trade_date: string; pending_cooldowns_json: string }>(SQL_SELECT_PENDING_COOLDOWN_ROWS, []),
    )
    const active: PendingCooldownBackfillEntry[] = []
    for (const row of res.rows ?? []) {
      let parsed: unknown
      try {
        parsed = JSON.parse(row.pending_cooldowns_json || '[]')
      } catch {
        continue
      }
      if (!Array.isArray(parsed)) continue
      for (const item of parsed as PendingCooldownBackfillEntry[]) {
        if (!item || typeof item.key !== 'string' || !item.key.trim()) continue
        if (!isCooldownEntryExpired(item, nowMs)) {
          active.push(item)
        }
      }
    }
    return active
  } catch (err) {
    console.warn(`[KvOutageSnapshot] loadActivePendingCooldownBackfills failed (non-fatal, code=${classifyPgErrorCode(err)})`)
    return []
  }
}

export async function flushPendingCooldownBackfills(
  env: Pick<Bindings, 'KV'>,
  options: {
    pgExecutor?: PgQueryExecutor | null
    /** Optional hook invoked after KV flush writes and before PG FOR UPDATE queue trim (for concurrency tests). */
    beforeQueueCommitHook?: () => Promise<void>
  } = {},
): Promise<{
  flushed: number
  failed: number
  skippedNewer: number
  flushedEntries: PendingCooldownBackfillEntry[]
  unflushedEntries: PendingCooldownBackfillEntry[]
}> {
  const pg = options.pgExecutor !== undefined ? options.pgExecutor : resolveDefaultPgExecutor('paper')
  if (!pg || !env?.KV || typeof env.KV.put !== 'function') {
    return { flushed: 0, failed: 0, skippedNewer: 0, flushedEntries: [], unflushedEntries: [] }
  }
  let rows: Array<{ trade_date: string; pending_cooldowns_json: string }> = []
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.query<{ trade_date: string; pending_cooldowns_json: string }>(SQL_SELECT_PENDING_COOLDOWN_ROWS, []),
    )
    rows = res.rows ?? []
  } catch (err) {
    console.warn(`[KvOutageSnapshot] pending cooldown queue select failed (code=${classifyPgErrorCode(err)})`)
    return { flushed: 0, failed: 0, skippedNewer: 0, flushedEntries: [], unflushedEntries: [] }
  }

  let flushed = 0
  let failed = 0
  let skippedNewer = 0
  const flushedEntries: PendingCooldownBackfillEntry[] = []
  const unflushedEntries: PendingCooldownBackfillEntry[] = []
  const nowMs = paperExecutionNow()
  const nowIso = new Date(nowMs).toISOString()

  for (const row of rows) {
    let entries: PendingCooldownBackfillEntry[] = []
    try {
      const parsed = JSON.parse(row.pending_cooldowns_json || '[]')
      if (Array.isArray(parsed)) entries = parsed as PendingCooldownBackfillEntry[]
    } catch {
      entries = []
    }
    if (entries.length === 0) continue

    // Group entries by key and pick the newest entry per key to write to KV.
    const entriesByKey = new Map<string, PendingCooldownBackfillEntry[]>()
    const latestByKey = new Map<string, PendingCooldownBackfillEntry>()
    for (const item of entries) {
      if (!item || typeof item.key !== 'string' || !item.key.trim()) continue
      const list = entriesByKey.get(item.key) ?? []
      list.push(item)
      entriesByKey.set(item.key, list)
      const prev = latestByKey.get(item.key)
      if (!prev) {
        latestByKey.set(item.key, item)
      } else {
        const prevTs = parseCooldownTimestampMs(prev.payload_json, prev.queued_at, prev.ttl_seconds).setAtMs
        const curTs = parseCooldownTimestampMs(item.payload_json, item.queued_at, item.ttl_seconds).setAtMs
        if (!Number.isFinite(prevTs) || (Number.isFinite(curTs) && curTs >= prevTs)) {
          latestByKey.set(item.key, item)
        }
      }
    }

    // Track ONLY the exact entry signatures that were flushed, superseded by a newer KV entry, or expired.
    const removableSignatures = new Set<string>()
    for (const [key, item] of latestByKey.entries()) {
      const group = entriesByKey.get(key) ?? [item]
      const queuedMs = Date.parse(item.queued_at)
      const elapsedSec = Number.isFinite(queuedMs) ? Math.max(0, Math.floor((nowMs - queuedMs) / 1000)) : 0
      const remainingTtl = Math.floor(Number(item.ttl_seconds ?? 86400)) - elapsedSec
      if (remainingTtl <= 0) {
        // Already expired before recovery -> remove safely
        for (const e of group) removableSignatures.add(cooldownEntrySignature(e))
        continue
      }

      try {
        // Read existing KV value FIRST so we never overwrite a newer KV cooldown/freeze!
        let existingRaw: string | null = null
        if (typeof env.KV.get === 'function') {
          existingRaw = await env.KV.get(item.key, 'text')
        }
        if (existingRaw != null && existingRaw.trim() !== '') {
          const existingTs = parseCooldownTimestampMs(existingRaw)
          const incomingTs = parseCooldownTimestampMs(item.payload_json, item.queued_at, item.ttl_seconds)
          const existingNewerSet = Number.isFinite(existingTs.setAtMs) && Number.isFinite(incomingTs.setAtMs)
            && existingTs.setAtMs >= incomingTs.setAtMs
          const existingNewerExp = Number.isFinite(existingTs.expiresAtMs) && Number.isFinite(incomingTs.expiresAtMs)
            && existingTs.expiresAtMs >= incomingTs.expiresAtMs
          if (existingNewerSet || existingNewerExp) {
            skippedNewer += 1
            for (const e of group) removableSignatures.add(cooldownEntrySignature(e))
            continue
          }
        }

        await env.KV.put(item.key, item.payload_json, { expirationTtl: Math.max(60, remainingTtl) })
        flushed += 1
        flushedEntries.push(item)
        for (const e of group) removableSignatures.add(cooldownEntrySignature(e))
      } catch {
        failed += 1
        unflushedEntries.push(item)
      }
    }

    if (options.beforeQueueCommitHook) {
      await options.beforeQueueCommitHook()
    }

    if (removableSignatures.size === 0) {
      continue
    }

    // Surgical removal inside a single PG transaction with SELECT ... FOR UPDATE so any entries
    // concurrently appended by another connection while we were flushing KV are strictly preserved!
    try {
      await runSnapshotPgTransaction(pg, async (tx) => {
        const lockedRes = await tx.query<{ pending_cooldowns_json: string }>(
          SQL_SELECT_PENDING_COOLDOWNS_FOR_UPDATE,
          [row.trade_date],
        )
        const liveRaw = lockedRes.rows?.[0]?.pending_cooldowns_json ?? '[]'
        let liveEntries: PendingCooldownBackfillEntry[] = []
        try {
          const parsedLive = JSON.parse(liveRaw || '[]')
          if (Array.isArray(parsedLive)) liveEntries = parsedLive as PendingCooldownBackfillEntry[]
        } catch {
          liveEntries = []
        }
        const remaining = liveEntries.filter((entry) => !removableSignatures.has(cooldownEntrySignature(entry)))
        await tx.execute(SQL_SET_PENDING_COOLDOWNS, [
          JSON.stringify(remaining),
          nowIso,
          row.trade_date,
        ])
      })
    } catch (err) {
      console.warn(`[KvOutageSnapshot] pending cooldown queue update failed (code=${classifyPgErrorCode(err)})`)
    }
  }

  return { flushed, failed, skippedNewer, flushedEntries, unflushedEntries }
}

export async function handleKvRecoveryIfNeeded(
  env: Bindings,
  today: string,
  pg: PgQueryExecutor,
  options: {
    deliverAlert?: (env: { DISCORD_WEBHOOK_URL?: string } | null | undefined, message: string) => Promise<boolean>
  } = {},
): Promise<{ cooldownsFlushed: number; cooldownsFailed: number; recoveryAlertSent: boolean }> {
  const bf = await flushPendingCooldownBackfills(env, { pgExecutor: pg })

  // Check if today's snapshot had an outage alert without a recovery alert yet.
  let recoveryAlertSent = false
  try {
    const res = await runSnapshotPgTransaction(pg, (tx) =>
      tx.query<Pick<PaperKvOutageSnapshotRow, 'outage_alerted_at' | 'recovered_alerted_at'>>(
        SQL_SELECT_SNAPSHOT_BY_DATE,
        [today],
      ),
    )
    const row = res.rows[0]
    if (row && row.outage_alerted_at != null && row.recovered_alerted_at == null) {
      const alertRes = await emitSnapshotDedupedAlert({
        env,
        pg,
        tradeDate: today,
        kind: 'recovered',
        hasTodayRow: true,
        message: `[KvOutage/Recovered] Cloudflare KV recovered on ${today}: resumed live KV config and buy/sell paths (pending cooldowns backfilled=${bf.flushed}, failed=${bf.failed}).`,
        deliver: options.deliverAlert,
      })
      recoveryAlertSent = alertRes.sent
    }
  } catch (err) {
    console.warn(`[KvOutageSnapshot] recovery alert check failed (code=${classifyPgErrorCode(err)})`)
  }

  return {
    cooldownsFlushed: bf.flushed,
    cooldownsFailed: bf.failed,
    recoveryAlertSent,
  }
}
