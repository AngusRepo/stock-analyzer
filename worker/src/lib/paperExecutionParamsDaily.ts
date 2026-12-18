import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperExecutionNow } from './paperExecutionScope'
import { ATR_ONCE_POLICY } from './paperAtrOnce'
import { SECOND_BREAKOUT_POLICY, SECOND_WAITING_DEADLINE_POLICY } from './paperSecondBreakout'
import {
  SWING_DECAY_EXIT_POLICY,
  SWING_LAST_ENTRY_MINUTE_FROM_OPEN,
  SWING_POLICY_VERSION,
  swingExitRules,
} from './paperSwingPolicy'
import { DEFAULT_RISK_CONFIG } from './riskConfig'
import {
  L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT,
  l4EntryDeadlineMs,
  l4SecondWaitingDeadlineFillEnabled,
} from './tradingConfig'

export const PAPER_EXECUTION_PARAMS_DAILY_SCHEMA = 'paper-execution-params-daily-v1' as const

export const SWING_ENTRY_PARAMS_DEFAULTS = Object.freeze({
  orWindowMinutes: 15,
  rsThreshold: 0,
  atrMultiplier: 1.5,
  firstSignalStart: '09:20',
  orTouchToleranceTicks: 0,
  backfillCutoff: null as string | null,
  rsBetaAdjusted: false,
})

const SWING_ENTRY_ALLOWED_KEYS = new Set(Object.keys(SWING_ENTRY_PARAMS_DEFAULTS))

export interface ExecutionGateParams {
  orWindowMinutes: number
  rsThreshold: number
  atrMultiplier: number
  firstSignalStart: string
  orTouchToleranceTicks: number
  backfillCutoff: string | null
  rsBetaAdjusted: boolean
  strongBreakoutMaxEntryChasePct: number
  secondWaitingDeadlineFill: boolean
  entryDeadlineTime: string
  minPositionValue: number
}

export interface ExecutionExitParams {
  swingHardStopPct: number
  swingHardStopMultiplier: number
  swingMaxHoldSessions: number
  exitWindow: number
  decay: boolean
  operatingMode: string | null
  minPositionValue: number
  maxPositions: number
  maxDailyBuyOrders: number
  maxPerSector: number
  commission: number
  minCommission: number
  tax: number
}

export interface ParsedExecutionParamsMeta {
  gateParams: ExecutionGateParams
  exitParams: ExecutionExitParams
  gateParamsDigest: string
  exitParamsDigest: string
  gateSourceDigest: string
  exitSourceDigest: string
  exitWindow: number
}

export interface PaperExecutionParamsDailyRow {
  trade_date: string
  schema_version: string
  gate_params_json: string
  exit_params_json: string
  gate_params_digest: string
  gate_source_digest: string
  exit_params_digest: string
  exit_source_digest: string
  raw_config_json: string
  risk_params_json: string
  payload_checksum: string
  recorded_at: string
}

export const GATE_SOURCE_DESCRIPTOR = Object.freeze({
  schema: 'opb-exec-gate-source-v1',
  swingPolicyVersion: SWING_POLICY_VERSION,
  atrOncePolicy: ATR_ONCE_POLICY,
  secondBreakoutPolicy: SECOND_BREAKOUT_POLICY,
  secondWaitingDeadlinePolicy: SECOND_WAITING_DEADLINE_POLICY,
  lastEntryMinuteFromOpen: SWING_LAST_ENTRY_MINUTE_FROM_OPEN,
  researchBarEndLabelOffsetMs: 60_000,
  flatOpenFill: true,
  fillPriceRule: 'trigger_bar_open',
  modules: [
    'paperSwingPolicy.ts',
    'paperSecondBreakout.ts',
    'paperAtrOnce.ts',
    's12ResearchKbarParser.ts',
    'opbExecutionReplay.ts',
  ],
})

export const EXIT_SOURCE_DESCRIPTOR = Object.freeze({
  schema: 'opb-exec-exit-source-v1',
  swingPolicyVersion: SWING_POLICY_VERSION,
  swingDecayExitPolicy: SWING_DECAY_EXIT_POLICY,
  decayOpenTimeTw: '09:05',
  expiryWindowStartTw: '09:05',
  expiryWindowEndTw: '13:25',
  expiryTriggerTimeTw: '13:24',
  exitPriceRule: 'exit_bar_close',
  arbitrationSchema: 'position-exit-arbitration-v1',
  sealedExecutionSchema: 'l4-sealed-execution-v1',
  modules: [
    'paperSwingPolicy.ts',
    'paperSwingRuntime.ts',
    'l4PortfolioPlan.ts',
    'paperExitTasks.ts',
    'l4RotationGate.ts',
    'positionExitArbiter.ts',
    'portfolioDeRisk.ts',
    'opbExecutionReplay.ts',
  ],
})

export function stableCanonicalJson(value: unknown): string {
  if (Array.isArray(value)) return '[' + value.map(stableCanonicalJson).join(',') + ']'
  if (value !== null && typeof value === 'object') {
    const obj = value as Record<string, unknown>
    return '{' + Object.keys(obj)
      .filter((k) => obj[k] !== undefined)
      .sort()
      .map((k) => JSON.stringify(k) + ':' + stableCanonicalJson(obj[k]))
      .join(',') + '}'
  }
  return JSON.stringify(value)
}

export async function sha256Hex(text: string): Promise<string> {
  const bytes = new TextEncoder().encode(text)
  const digest = await crypto.subtle.digest('SHA-256', bytes)
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('')
}

function isPlainObject(value: unknown): value is Record<string, any> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

function finiteNum(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value)
}

function validTwClock(value: unknown, minHhmm: string, maxHhmm: string): value is string {
  if (typeof value !== 'string' || !/^\d{2}:\d{2}$/.test(value)) return false
  const ms = Date.parse(`2026-01-05T${value}:00+08:00`)
  const lo = Date.parse(`2026-01-05T${minHhmm}:00+08:00`)
  const hi = Date.parse(`2026-01-05T${maxHhmm}:00+08:00`)
  return Number.isFinite(ms) && ms >= lo && ms <= hi
}

function parseSwingEntryParams(raw: unknown): {
  orWindowMinutes: number
  rsThreshold: number
  atrMultiplier: number
  firstSignalStart: string
  orTouchToleranceTicks: number
  backfillCutoff: string | null
  rsBetaAdjusted: boolean
} {
  if (raw === undefined || raw === null) {
    return { ...SWING_ENTRY_PARAMS_DEFAULTS }
  }
  if (!isPlainObject(raw)) {
    throw new Error('execution_params_swing_entry_invalid:not_object')
  }
  for (const key of Object.keys(raw)) {
    if (!SWING_ENTRY_ALLOWED_KEYS.has(key)) {
      throw new Error(`execution_params_swing_entry_invalid:unknown_key:${key}`)
    }
  }
  const orWindowMinutes = raw.orWindowMinutes ?? SWING_ENTRY_PARAMS_DEFAULTS.orWindowMinutes
  if (!Number.isSafeInteger(orWindowMinutes) || orWindowMinutes < 5 || orWindowMinutes > 60) {
    throw new Error('execution_params_swing_entry_invalid:orWindowMinutes')
  }
  const rsThreshold = raw.rsThreshold ?? SWING_ENTRY_PARAMS_DEFAULTS.rsThreshold
  if (!finiteNum(rsThreshold) || rsThreshold < -0.2 || rsThreshold > 0.2) {
    throw new Error('execution_params_swing_entry_invalid:rsThreshold')
  }
  const atrMultiplier = raw.atrMultiplier ?? SWING_ENTRY_PARAMS_DEFAULTS.atrMultiplier
  if (!finiteNum(atrMultiplier) || atrMultiplier <= 0 || atrMultiplier > 10) {
    throw new Error('execution_params_swing_entry_invalid:atrMultiplier')
  }
  const firstSignalStart = raw.firstSignalStart ?? SWING_ENTRY_PARAMS_DEFAULTS.firstSignalStart
  if (!validTwClock(firstSignalStart, '09:05', '13:15')) {
    throw new Error('execution_params_swing_entry_invalid:firstSignalStart')
  }
  const orTouchToleranceTicks = raw.orTouchToleranceTicks ?? SWING_ENTRY_PARAMS_DEFAULTS.orTouchToleranceTicks
  if (!Number.isSafeInteger(orTouchToleranceTicks) || orTouchToleranceTicks < 0 || orTouchToleranceTicks > 10) {
    throw new Error('execution_params_swing_entry_invalid:orTouchToleranceTicks')
  }
  const backfillCutoff = raw.backfillCutoff === undefined ? SWING_ENTRY_PARAMS_DEFAULTS.backfillCutoff : raw.backfillCutoff
  if (backfillCutoff !== null && !validTwClock(backfillCutoff, '09:20', '13:20')) {
    throw new Error('execution_params_swing_entry_invalid:backfillCutoff')
  }
  const rsBetaAdjusted = raw.rsBetaAdjusted ?? SWING_ENTRY_PARAMS_DEFAULTS.rsBetaAdjusted
  if (typeof rsBetaAdjusted !== 'boolean') {
    throw new Error('execution_params_swing_entry_invalid:rsBetaAdjusted')
  }
  return {
    orWindowMinutes,
    rsThreshold,
    atrMultiplier,
    firstSignalStart,
    orTouchToleranceTicks,
    backfillCutoff,
    rsBetaAdjusted,
  }
}

let cachedSourceDigests: Promise<{ gateSourceDigest: string; exitSourceDigest: string }> | null = null

export async function executionSourceDigests(): Promise<{ gateSourceDigest: string; exitSourceDigest: string }> {
  if (!cachedSourceDigests) {
    cachedSourceDigests = Promise.all([
      sha256Hex(stableCanonicalJson(GATE_SOURCE_DESCRIPTOR)),
      sha256Hex(stableCanonicalJson(EXIT_SOURCE_DESCRIPTOR)),
    ]).then(([gateSourceDigest, exitSourceDigest]) => ({ gateSourceDigest, exitSourceDigest }))
  }
  return cachedSourceDigests
}

/**
 * Single owner parser for OPB execution-aware gate & exit parameters from raw `trading:config`
 * (and optional `trading:risk_config`). Fails closed on any missing/invalid required field.
 */
export async function parseExecutionParams(
  rawTradingConfig: unknown,
  rawRiskConfig?: unknown,
): Promise<ParsedExecutionParamsMeta> {
  if (!isPlainObject(rawTradingConfig)) {
    throw new Error('execution_params_config_invalid')
  }
  const rules = swingExitRules(rawTradingConfig)
  const pos = rawTradingConfig.position
  if (!isPlainObject(pos)) {
    throw new Error('execution_params_position_invalid')
  }
  const chase = pos.strongBreakoutMaxEntryChasePct
  if (!finiteNum(chase) || chase < 0 || chase > 0.03) {
    throw new Error('execution_params_chase_invalid')
  }
  const minPositionValue = pos.minPositionValue
  if (!finiteNum(minPositionValue) || minPositionValue <= 0) {
    throw new Error('execution_params_min_position_value_invalid')
  }
  const maxPositions = pos.maxPositions
  if (!Number.isSafeInteger(maxPositions) || maxPositions < 1) {
    throw new Error('execution_params_max_positions_invalid')
  }
  // Validate via tradingConfig.ts single-owner accessors (fail closed on bad values).
  const normalizedPosForAccessors = {
    position: {
      l4EntryContinuationDeadline: pos.l4EntryContinuationDeadline ?? undefined,
      l4SecondWaitingDeadlineFill: pos.l4SecondWaitingDeadlineFill ?? undefined,
    },
  } as any
  l4EntryDeadlineMs('2026-01-05', normalizedPosForAccessors)
  const entryDeadlineTime = typeof pos.l4EntryContinuationDeadline === 'string'
    ? pos.l4EntryContinuationDeadline
    : L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT
  const secondWaitingDeadlineFill = l4SecondWaitingDeadlineFillEnabled(normalizedPosForAccessors)
  const swingEntry = parseSwingEntryParams(pos.swingEntry)

  const fees = rawTradingConfig.fees
  if (!isPlainObject(fees)) {
    throw new Error('execution_params_fees_invalid')
  }
  const commission = fees.commission
  const minCommission = fees.minCommission
  const tax = fees.tax
  if (!finiteNum(commission) || commission < 0 || commission > 0.05
    || !finiteNum(minCommission) || minCommission < 0
    || !finiteNum(tax) || tax < 0 || tax > 0.05) {
    throw new Error('execution_params_fees_invalid')
  }

  let maxDailyBuyOrders = DEFAULT_RISK_CONFIG.order.maxDailyBuyOrders
  let maxPerSector = DEFAULT_RISK_CONFIG.position.maxPerSector
  if (rawRiskConfig !== undefined && rawRiskConfig !== null) {
    if (!isPlainObject(rawRiskConfig)) {
      throw new Error('execution_params_risk_config_invalid')
    }
    if (rawRiskConfig.order !== undefined && rawRiskConfig.order !== null) {
      if (!isPlainObject(rawRiskConfig.order)) {
        throw new Error('execution_params_risk_config_invalid:order')
      }
      if (rawRiskConfig.order.maxDailyBuyOrders !== undefined) {
        const v = rawRiskConfig.order.maxDailyBuyOrders
        if (!Number.isSafeInteger(v) || v < 1) {
          throw new Error('execution_params_risk_config_invalid:maxDailyBuyOrders')
        }
        maxDailyBuyOrders = v
      }
    }
    if (rawRiskConfig.position !== undefined && rawRiskConfig.position !== null) {
      if (!isPlainObject(rawRiskConfig.position)) {
        throw new Error('execution_params_risk_config_invalid:position')
      }
      if (rawRiskConfig.position.maxPerSector !== undefined) {
        const v = rawRiskConfig.position.maxPerSector
        if (!Number.isSafeInteger(v) || v < 1) {
          throw new Error('execution_params_risk_config_invalid:maxPerSector')
        }
        maxPerSector = v
      }
    }
  }

  const exitWindow = rules.maxHoldSessions + 1
  const operatingMode = typeof rawTradingConfig.l4Distribution?.operating_mode === 'string'
    ? rawTradingConfig.l4Distribution.operating_mode
    : null

  const gateParams: ExecutionGateParams = {
    ...swingEntry,
    strongBreakoutMaxEntryChasePct: chase,
    secondWaitingDeadlineFill,
    entryDeadlineTime,
    minPositionValue,
  }
  const exitParams: ExecutionExitParams = {
    swingHardStopPct: rules.hardStopPct,
    swingHardStopMultiplier: rules.hardStopMultiplier,
    swingMaxHoldSessions: rules.maxHoldSessions,
    exitWindow,
    decay: rules.decay,
    operatingMode,
    minPositionValue,
    maxPositions,
    maxDailyBuyOrders,
    maxPerSector,
    commission,
    minCommission,
    tax,
  }

  const [gateParamsDigest, exitParamsDigest, { gateSourceDigest, exitSourceDigest }] = await Promise.all([
    sha256Hex(stableCanonicalJson(gateParams)),
    sha256Hex(stableCanonicalJson(exitParams)),
    executionSourceDigests(),
  ])

  return {
    gateParams,
    exitParams,
    gateParamsDigest,
    exitParamsDigest,
    gateSourceDigest,
    exitSourceDigest,
    exitWindow,
  }
}

export async function computeExecutionParamsPayloadChecksum(fields: {
  trade_date: string
  schema_version: string
  gate_params_json: string
  exit_params_json: string
  gate_params_digest: string
  gate_source_digest: string
  exit_params_digest: string
  exit_source_digest: string
  risk_params_json: string
}): Promise<string> {
  return sha256Hex(stableCanonicalJson({
    trade_date: fields.trade_date,
    schema_version: fields.schema_version,
    gate_params_json: fields.gate_params_json,
    exit_params_json: fields.exit_params_json,
    gate_params_digest: fields.gate_params_digest,
    gate_source_digest: fields.gate_source_digest,
    exit_params_digest: fields.exit_params_digest,
    exit_source_digest: fields.exit_source_digest,
    risk_params_json: fields.risk_params_json,
  }))
}

export async function verifyExecutionParamsSnapshotRow(row: PaperExecutionParamsDailyRow): Promise<boolean> {
  const expected = await computeExecutionParamsPayloadChecksum({
    trade_date: row.trade_date,
    schema_version: row.schema_version,
    gate_params_json: row.gate_params_json,
    exit_params_json: row.exit_params_json,
    gate_params_digest: row.gate_params_digest,
    gate_source_digest: row.gate_source_digest,
    exit_params_digest: row.exit_params_digest,
    exit_source_digest: row.exit_source_digest,
    risk_params_json: row.risk_params_json,
  })
  return expected === row.payload_checksum
}

const recordedDatesByDb = new WeakMap<D1Database, Set<string>>()

export const READ_DAILY_EXECUTION_PARAMS_SQL = `SELECT trade_date, schema_version, gate_params_json, exit_params_json,
  gate_params_digest, gate_source_digest, exit_params_digest, exit_source_digest,
  raw_config_json, risk_params_json, payload_checksum, recorded_at
  FROM paper_execution_params_daily_v1 WHERE trade_date = ?`

export async function readDailyExecutionParams(
  db: D1Database,
  tradeDate: string,
): Promise<PaperExecutionParamsDailyRow | null> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) {
    throw new Error('paper_execution_params_daily_trade_date_invalid')
  }
  return db.prepare(READ_DAILY_EXECUTION_PARAMS_SQL).bind(tradeDate).first<PaperExecutionParamsDailyRow>()
}

/**
 * Insert-or-verify daily execution params snapshot for `tradeDate`.
 * Memoized per D1Database instance + tradeDate so subsequent intraday ticks in the same isolate skip D1 writes.
 */
export async function recordDailyExecutionParams(
  env: Pick<Bindings, 'DB' | 'PAPER_DB' | 'MULTI_D1_ACTIVE_DOMAINS' | 'MULTI_D1_STRICT'>,
  tradeDate: string,
  rawTradingConfig: unknown,
  rawRiskConfig?: unknown,
  options?: { bypassMemo?: boolean },
): Promise<{
  status: 'memoized' | 'inserted' | 'verified'
  tradeDate: string
  payloadChecksum: string | null
  meta?: ParsedExecutionParamsMeta
}> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) {
    throw new Error('paper_execution_params_daily_trade_date_invalid')
  }
  const db = paperDomainDatabase(env)
  let seen = recordedDatesByDb.get(db)
  if (!seen) {
    seen = new Set<string>()
    recordedDatesByDb.set(db, seen)
  }
  if (!options?.bypassMemo && seen.has(tradeDate)) {
    return { status: 'memoized', tradeDate, payloadChecksum: null }
  }

  const meta = await parseExecutionParams(rawTradingConfig, rawRiskConfig)
  const gateParamsJson = stableCanonicalJson(meta.gateParams)
  const exitParamsJson = stableCanonicalJson(meta.exitParams)
  const riskParamsJson = stableCanonicalJson({
    order: { maxDailyBuyOrders: meta.exitParams.maxDailyBuyOrders },
    position: { maxPerSector: meta.exitParams.maxPerSector },
  })
  const rawConfigJson = stableCanonicalJson(rawTradingConfig)
  const payloadChecksum = await computeExecutionParamsPayloadChecksum({
    trade_date: tradeDate,
    schema_version: PAPER_EXECUTION_PARAMS_DAILY_SCHEMA,
    gate_params_json: gateParamsJson,
    exit_params_json: exitParamsJson,
    gate_params_digest: meta.gateParamsDigest,
    gate_source_digest: meta.gateSourceDigest,
    exit_params_digest: meta.exitParamsDigest,
    exit_source_digest: meta.exitSourceDigest,
    risk_params_json: riskParamsJson,
  })
  const recordedAt = new Date(paperExecutionNow()).toISOString()

  const insertResult = await db.prepare(`INSERT INTO paper_execution_params_daily_v1 (
      trade_date, schema_version, gate_params_json, exit_params_json,
      gate_params_digest, gate_source_digest, exit_params_digest, exit_source_digest,
      raw_config_json, risk_params_json, payload_checksum, recorded_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date) DO NOTHING`)
    .bind(
      tradeDate,
      PAPER_EXECUTION_PARAMS_DAILY_SCHEMA,
      gateParamsJson,
      exitParamsJson,
      meta.gateParamsDigest,
      meta.gateSourceDigest,
      meta.exitParamsDigest,
      meta.exitSourceDigest,
      rawConfigJson,
      riskParamsJson,
      payloadChecksum,
      recordedAt,
    )
    .run()

  const stored = await readDailyExecutionParams(db, tradeDate)
  if (!stored) {
    throw new Error(`paper_execution_params_daily_readback_missing:${tradeDate}`)
  }
  if (!await verifyExecutionParamsSnapshotRow(stored)) {
    throw new Error(`paper_execution_params_daily_tampered:${tradeDate}`)
  }
  if (stored.payload_checksum !== payloadChecksum) {
    throw new Error(`paper_execution_params_daily_checksum_mismatch:${tradeDate}`)
  }
  seen.add(tradeDate)
  return {
    status: Number(insertResult.meta?.changes ?? 0) > 0 ? 'inserted' : 'verified',
    tradeDate,
    payloadChecksum,
    meta,
  }
}
