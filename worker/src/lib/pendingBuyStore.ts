import { paperAccountId, paperExecutionDate } from './paperExecutionScope'
import type { Bindings } from '../types'
import { databaseForDataDomain, databaseForTable } from './dataDomainRegistry'
import { isMissingColumnError, isMissingTableError } from './d1ErrorClassification'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'
import {
  appendPendingBuyExecutionNote,
  applyPendingBuyExecutionEvents,
  applyPendingBuySlaExpiry,
  type PendingBuyExecutionEvent,
  type PendingBuyExecutionStatus,
} from './pendingBuyExecutionState'
import { formatExecutionStatusEvent } from './executionEvent'
import { recordPaperExecutionEvents } from './paperExecutionEvents'
import {
  readScoreV2Snapshot,
  serializeScoreV2Snapshot,
  type ScoreV2SnapshotSummary,
  type ScoreV2StorageRow,
} from './scoreV2Taxonomy'

function pendingBuyDatabase(env: Bindings): D1Database {
  return databaseForTable(env, 'pending_buy_runs')
}

export type PendingBuyRunStatus =
  | 'ready'
  | 'empty'
  | 'halted'
  | 'error'
  | 'superseded'

export type PendingBuyDebateStatus =
  | 'pending'
  | 'completed'
  | 'failed'
  | 'skipped'

export interface DebateAgentTurn {
  agent: string
  round?: number | null
  stance?: string | null
  summary: string
  source?: string | null
}

export interface PendingBuy {
  symbol: string
  name: string
  signal: string
  confidence: number
  ml_entry_price: number
  ml_stop_loss: number | null
  ml_target1: number | null
  ml_target2: number | null
  reason: string
  watch_points: string[]
  debate_verdict: string
  risk_pct: number
  kelly_pct: number | null
  chip_score?: number | null
  tech_score?: number | null
  ml_score?: number | null
  score?: number | null
  score_v2?: ScoreV2SnapshotSummary | null
  source?: string | null
  debate_status?: PendingBuyDebateStatus
  execution_status?: PendingBuyExecutionStatus
  original_entry?: number | null
  retry_count?: number | null
  debate_turns?: DebateAgentTurn[]
}

interface PendingBuyRunRow {
  id: number
  trade_date: string
  source_reco_date: string | null
  status: PendingBuyRunStatus
  debate_status: PendingBuyDebateStatus
  candidate_count: number
  error_message: string | null
  created_at: string
  updated_at: string
}

interface PendingBuyItemRow {
  symbol: string
  name: string
  signal: string
  confidence: number
  ml_entry_price: number
  ml_stop_loss: number | null
  ml_target1: number | null
  ml_target2: number | null
  reason: string | null
  watch_points_json: string | null
  debate_verdict: string | null
  debate_status: PendingBuyDebateStatus | null
  execution_status: PendingBuyExecutionStatus | null
  risk_pct: number | null
  kelly_pct: number | null
  chip_score: number | null
  tech_score: number | null
  ml_score: number | null
  score: number | null
  source: string | null
  original_entry: number | null
  retry_count: number | null
  debate_turns_json?: string | null
}

interface PendingBuyCountRow {
  key: string | null
  count: number
}

interface PendingBuyIntradayEventRow {
  symbol: string
  status: string
  reason: string | null
  detail_json: string | null
  created_at: string
}

export interface PendingBuySnapshot {
  date: string
  requested_date: string
  is_stale: boolean
  resolved_from: 'today' | 'fallback_recent' | 'empty'
  source: 'd1' | 'kv' | 'none'
  pendingBuys: PendingBuy[]
  meta?: Record<string, unknown>
}

export interface PendingBuyRunHistoryEntry {
  run_id: number
  trade_date: string
  source_reco_date: string | null
  status: PendingBuyRunStatus
  debate_status: PendingBuyDebateStatus
  candidate_count: number
  error_message: string | null
  created_at: string
  updated_at: string
  execution_counts: Record<string, number>
  debate_counts: Record<string, number>
  items: PendingBuy[]
}

export interface PendingBuyRunHistory {
  requested_date: string
  source: 'd1' | 'none'
  runs: PendingBuyRunHistoryEntry[]
}

interface ReplacePendingBuyStateParams {
  tradeDate: string
  sourceRecoDate?: string | null
  status: PendingBuyRunStatus
  debateStatus?: PendingBuyDebateStatus
  errorMessage?: string | null
  pendingBuys: PendingBuy[]
  kvPendingBuys?: PendingBuy[]
  meta?: Record<string, unknown>
}

const ACTIVE_RUN_STATUSES: PendingBuyRunStatus[] = ['ready', 'empty', 'halted', 'error']
const D1_IN_CHUNK_SIZE = 40
const PENDING_BUY_BASE_COLUMNS = `
  symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2,
  reason, watch_points_json, debate_verdict, debate_status, execution_status, risk_pct,
  kelly_pct, chip_score, tech_score, ml_score, score, source, original_entry, retry_count
`
const PENDING_BUY_COLUMNS_WITH_TURNS = `${PENDING_BUY_BASE_COLUMNS}, debate_turns_json`
const debateTurnsColumnCache = new WeakMap<D1Database, boolean>()

function toWatchPointsJson(points: string[] | null | undefined): string {
  return JSON.stringify(Array.isArray(points) ? points : [])
}

function fromWatchPointsJson(raw: string | null): string[] {
  if (!raw) return []
  try {
    const parsed = JSON.parse(raw)
    return Array.isArray(parsed)
      ? parsed.filter((v): v is string => typeof v === 'string' && v.trim().length > 0)
      : []
  } catch {
    return []
  }
}

function toDebateTurnsJson(turns: DebateAgentTurn[] | null | undefined): string | null {
  const clean = Array.isArray(turns)
    ? turns
      .filter((turn) => turn && typeof turn.agent === 'string' && typeof turn.summary === 'string' && turn.summary.trim().length > 0)
      .slice(0, 12)
      .map((turn) => ({
        agent: turn.agent,
        round: turn.round ?? null,
        stance: turn.stance ?? null,
        summary: turn.summary.slice(0, 4000),
        source: turn.source ?? null,
      }))
    : []
  return clean.length > 0 ? JSON.stringify(clean) : null
}

function fromDebateTurnsJson(raw: string | null | undefined): DebateAgentTurn[] {
  if (!raw) return []
  try {
    const parsed = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    return parsed
      .filter((turn) => turn && typeof turn === 'object' && typeof turn.agent === 'string' && typeof turn.summary === 'string')
      .map((turn) => ({
        agent: String(turn.agent),
        round: turn.round == null ? null : Number(turn.round),
        stance: typeof turn.stance === 'string' ? turn.stance : null,
        summary: String(turn.summary),
        source: typeof turn.source === 'string' ? turn.source : null,
      }))
  } catch {
    return []
  }
}

export function normalizePendingBuyScoreProjection<T extends PendingBuy>(item: T): T {
  const scoreV2 = item.score_v2 ?? null
  return {
    ...item,
    chip_score: scoreV2?.components.chipFlow ?? null,
    tech_score: scoreV2?.components.technicalStructure ?? null,
    ml_score: scoreV2?.components.mlEdge ?? null,
    score: scoreV2?.finalScore ?? null,
  }
}

function normalizePendingBuyScoreProjections(pendingBuys: PendingBuy[]): PendingBuy[] {
  return pendingBuys.map(normalizePendingBuyScoreProjection)
}

async function hasDebateTurnsColumn(db: D1Database): Promise<boolean> {
  const cached = debateTurnsColumnCache.get(db)
  if (cached != null) return cached
  const { results } = await db.prepare('PRAGMA table_info(pending_buy_items)').all<{ name: string }>()
  const rows = results ?? []
  if (rows.length === 0) {
    throw new Error('pending_buy_items_schema_probe_empty')
  }
  const present = hasDebateTurnsColumnInRows(rows)
  debateTurnsColumnCache.set(db, present)
  return present
}

function mapItemRow(row: PendingBuyItemRow): PendingBuy {
  return {
    symbol: row.symbol,
    name: row.name,
    signal: row.signal,
    confidence: Number(row.confidence ?? 0),
    ml_entry_price: Number(row.ml_entry_price ?? 0),
    ml_stop_loss: row.ml_stop_loss ?? null,
    ml_target1: row.ml_target1 ?? null,
    ml_target2: row.ml_target2 ?? null,
    reason: row.reason ?? '',
    watch_points: fromWatchPointsJson(row.watch_points_json),
    debate_verdict: row.debate_verdict ?? 'PENDING',
    debate_status: row.debate_status ?? 'pending',
    execution_status: row.execution_status ?? 'pending',
    risk_pct: Number(row.risk_pct ?? 0),
    kelly_pct: row.kelly_pct ?? null,
    chip_score: row.chip_score ?? null,
    tech_score: row.tech_score ?? null,
    ml_score: row.ml_score ?? null,
    score: row.score ?? null,
    source: row.source ?? null,
    original_entry: row.original_entry ?? null,
    retry_count: row.retry_count ?? null,
    debate_turns: fromDebateTurnsJson(row.debate_turns_json),
  }
}

function chunkArray<T>(items: T[], size = D1_IN_CHUNK_SIZE): T[][] {
  const safeSize = Math.max(1, Math.min(D1_IN_CHUNK_SIZE, Math.floor(size || D1_IN_CHUNK_SIZE)))
  const chunks: T[][] = []
  for (let i = 0; i < items.length; i += safeSize) chunks.push(items.slice(i, i + safeSize))
  return chunks
}

async function loadPendingBuyScoreV2BySymbol(
  db: D1Database,
  sourceRecoDate: string | null | undefined,
  pendingBuys: PendingBuy[],
): Promise<Map<string, ScoreV2SnapshotSummary>> {
  const date = String(sourceRecoDate ?? '').trim()
  const symbols = Array.from(new Set(pendingBuys.map((item) => item.symbol).filter(Boolean)))
  const out = new Map<string, ScoreV2SnapshotSummary>()
  if (!date || symbols.length === 0) return out

  for (const chunk of chunkArray(symbols)) {
    const placeholders = chunk.map(() => '?').join(',')
    const { results } = await db.prepare(`
      SELECT symbol, score_components
        FROM daily_recommendations
       WHERE date = ?
         AND symbol IN (${placeholders})
    `).bind(date, ...chunk).all<{ symbol: string; score_components: unknown }>()
    for (const row of results ?? []) {
      const snapshot = readScoreV2Snapshot(row as ScoreV2StorageRow)
      if (snapshot) out.set(String(row.symbol), serializeScoreV2Snapshot(snapshot))
    }
  }
  return out
}

function enrichPendingBuysWithScoreV2(
  pendingBuys: PendingBuy[],
  scoreV2BySymbol: Map<string, ScoreV2SnapshotSummary>,
): PendingBuy[] {
  return pendingBuys.map((item) => ({
    ...item,
    score_v2: item.score_v2 ?? scoreV2BySymbol.get(item.symbol) ?? null,
  }))
}

export type PendingBuyWeightOf = (item: PendingBuy) => number | null | undefined

function compareDescendingFinite(a: unknown, b: unknown): number {
  const aValid = typeof a === 'number' && Number.isFinite(a)
  const bValid = typeof b === 'number' && Number.isFinite(b)
  if (aValid && bValid) {
    if (a > b) return -1
    if (a < b) return 1
    return 0
  }
  if (aValid) return -1
  if (bValid) return 1
  return 0
}

function toFiniteConfidence(value: unknown): number | null {
  if (value === null || value === undefined || typeof value === 'boolean') return null
  if (typeof value === 'string' && value.trim() === '') return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

export function comparePendingBuysForExecution(
  a: PendingBuy,
  b: PendingBuy,
  weightOf?: PendingBuyWeightOf,
): number {
  if (weightOf) {
    const weightCmp = compareDescendingFinite(weightOf(a), weightOf(b))
    if (weightCmp !== 0) return weightCmp
  }
  const scoreCmp = compareDescendingFinite(a.score_v2?.finalScore, b.score_v2?.finalScore)
  if (scoreCmp !== 0) return scoreCmp
  const confidenceCmp = compareDescendingFinite(
    toFiniteConfidence(a.confidence),
    toFiniteConfidence(b.confidence),
  )
  if (confidenceCmp !== 0) return confidenceCmp
  if (a.symbol < b.symbol) return -1
  if (a.symbol > b.symbol) return 1
  return 0
}

export function orderPendingBuysForExecution(
  items: PendingBuy[],
  weightOf?: PendingBuyWeightOf,
): PendingBuy[] {
  return [...items].sort((a, b) => comparePendingBuysForExecution(a, b, weightOf))
}

function sortPendingBuysByScoreV2(pendingBuys: PendingBuy[]): PendingBuy[] {
  return orderPendingBuysForExecution(pendingBuys)
}

function rowsToCounts(rows: PendingBuyCountRow[] | undefined): Record<string, number> {
  const counts: Record<string, number> = {}
  for (const row of rows ?? []) {
    const key = row.key ?? 'unknown'
    counts[key] = Number(row.count ?? 0)
  }
  return counts
}

async function readKvSnapshot(
  env: Bindings,
  requestedDate: string,
  allowFallbackRecent: boolean,
): Promise<PendingBuySnapshot> {
  let raw = await env.KV.get(`paper:pending_buys:${requestedDate}`, 'json') as PendingBuy[] | null
  let resolvedDate = requestedDate
  let resolvedFrom: PendingBuySnapshot['resolved_from'] = 'today'
  if ((!raw || !Array.isArray(raw) || raw.length === 0) && allowFallbackRecent) {
    for (let d = 1; d <= 4; d++) {
      const prev = new Date(new Date(`${requestedDate}T00:00:00Z`).getTime() - d * 86400_000).toISOString().slice(0, 10)
      raw = await env.KV.get(`paper:pending_buys:${prev}`, 'json') as PendingBuy[] | null
      if (raw && Array.isArray(raw) && raw.length > 0) {
        resolvedDate = prev
        resolvedFrom = 'fallback_recent'
        break
      }
    }
  }
  if (!raw || !Array.isArray(raw) || raw.length === 0) resolvedFrom = 'empty'
  const meta = await env.KV.get(`paper:pending_buys_meta:${resolvedDate}`, 'json') as Record<string, unknown> | null
  return {
    date: resolvedDate,
    requested_date: requestedDate,
    is_stale: resolvedDate !== requestedDate,
    resolved_from: resolvedFrom,
    source: resolvedFrom === 'empty' ? 'none' : 'kv',
    pendingBuys: sortPendingBuysByScoreV2(normalizePendingBuyScoreProjections(raw ?? [])),
    meta: meta ?? undefined,
  }
}

async function syncKvSnapshot(
  env: Bindings,
  tradeDate: string,
  pendingBuys: PendingBuy[],
  meta?: Record<string, unknown>,
): Promise<void> {
  const projectedPendingBuys = normalizePendingBuyScoreProjections(pendingBuys)
  await env.KV.put(`paper:pending_buys:${tradeDate}`, JSON.stringify(projectedPendingBuys), { expirationTtl: 86400 })
  if (!meta) return
  await env.KV.put(
    `paper:pending_buys_meta:${tradeDate}`,
    JSON.stringify({ updated_at: paperExecutionDate().toISOString(), ...meta }),
    { expirationTtl: 86400 },
  )
}

async function recordPendingBuyAuditEvents(
  env: Bindings,
  tradeDate: string,
  source: string,
  pendingRunId: number | null,
  auditEvents: Array<Record<string, unknown>>,
): Promise<void> {
  if (auditEvents.length === 0) return
  await recordPaperExecutionEvents(env, auditEvents.map((event) => ({
    tradeDate,
    symbol: typeof event.symbol === 'string' ? event.symbol : null,
    eventType: 'pending_buy',
    status: typeof event.status === 'string' ? event.status : 'unknown',
    reason: typeof event.reason === 'string' ? event.reason : null,
    detail: event.detail ? { detail: event.detail } : null,
    pendingRunId,
    source,
  })))
}

export async function recordPendingBuyAuditOnly(
  env: Bindings,
  tradeDate: string,
  pendingRunId: number | null,
  source: string,
  auditEvents: Array<Record<string, unknown>>,
): Promise<void> {
  await recordPendingBuyAuditEvents(env, tradeDate, source, pendingRunId, auditEvents)
}

function auditEventsFromMeta(meta?: Record<string, unknown>): Array<Record<string, unknown>> {
  return Array.isArray(meta?.execution_events)
    ? meta.execution_events as Array<Record<string, unknown>>
    : []
}

function detailTextFromJson(raw: string | null): string | null {
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>
    const detail = parsed?.detail
    if (typeof detail === 'string') return detail
    if (detail != null) return JSON.stringify(detail)
  } catch {
    return raw
  }
  return null
}

function normalizeActiveIntradayStatus(status: string): PendingBuyExecutionStatus {
  return status === 'pending' ? 'checked_waiting' : status as PendingBuyExecutionStatus
}

function intradayEventToMeta(row: PendingBuyIntradayEventRow): Record<string, unknown> {
  return {
    symbol: row.symbol,
    status: normalizeActiveIntradayStatus(row.status),
    reason: row.reason ?? 'intraday_check',
    detail: detailTextFromJson(row.detail_json),
    source: 'intraday_check',
    created_at: row.created_at,
  }
}

function enrichPendingBuysWithIntradayEvents(
  pendingBuys: PendingBuy[],
  rows: PendingBuyIntradayEventRow[],
): PendingBuy[] {
  if (!rows.length) return pendingBuys
  const eventsBySymbol = new Map<string, PendingBuyIntradayEventRow[]>()
  for (const row of rows) {
    const existing = eventsBySymbol.get(row.symbol) ?? []
    existing.push(row)
    eventsBySymbol.set(row.symbol, existing)
  }
  return pendingBuys.map((item) => {
    const events = eventsBySymbol.get(item.symbol) ?? []
    if (!events.length) return item
    let noted = item
    let status: PendingBuyExecutionStatus = item.execution_status ?? 'pending'
    for (const event of events) {
      status = normalizeActiveIntradayStatus(event.status)
      const reason = event.reason ?? 'intraday_check'
      const detail = detailTextFromJson(event.detail_json)
      noted = appendPendingBuyExecutionNote(
        noted,
        formatExecutionStatusEvent(status, reason, detail),
      )
    }
    return {
      ...noted,
      execution_status: status,
    }
  })
}

async function loadLatestPendingBuyIntradayEvents(
  db: D1Database,
  tradeDate: string,
  pendingRunId: number,
): Promise<PendingBuyIntradayEventRow[]> {
  const { results } = await db.prepare(`
    WITH latest AS (
      SELECT symbol, MAX(id) AS max_id
        FROM paper_execution_events
       WHERE trade_date = ?
         AND pending_run_id = ?
         AND event_type = 'pending_buy'
         AND source = 'intraday_check'
         AND status IN (
           'pending',
           'checked_waiting',
           'submitted',
           'requoted',
           'partially_filled',
           'stale_quote',
           'quote_unavailable'
         )
       GROUP BY symbol
    ),
    latest_s12 AS (
      SELECT symbol, MAX(id) AS max_id
        FROM paper_execution_events
       WHERE trade_date = ?
         AND pending_run_id = ?
         AND event_type = 'pending_buy'
         AND source = 'intraday_check'
         AND reason LIKE 's12_%'
       GROUP BY symbol
    ),
    selected AS (
      SELECT max_id FROM latest
      UNION
      SELECT max_id FROM latest_s12
    )
    SELECT e.symbol, e.status, e.reason, e.detail_json, e.created_at
      FROM paper_execution_events e
      JOIN selected l ON e.id = l.max_id
     ORDER BY e.symbol ASC, e.id ASC
  `).bind(tradeDate, pendingRunId, tradeDate, pendingRunId).all<PendingBuyIntradayEventRow>()
  return results ?? []
}

async function findRunForDate(db: D1Database, tradeDate: string): Promise<PendingBuyRunRow | null> {
  return await db.prepare(
    `SELECT id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at
       FROM pending_buy_runs
      WHERE trade_date = ? AND status != 'superseded'
      ORDER BY id DESC
      LIMIT 1`
  ).bind(tradeDate).first<PendingBuyRunRow>()
}

async function readD1Snapshot(
  env: Bindings,
  requestedDate: string,
  allowFallbackRecent: boolean,
): Promise<PendingBuySnapshot> {
  const dates = [requestedDate]
  if (allowFallbackRecent) {
    for (let d = 1; d <= 4; d++) {
      dates.push(new Date(new Date(`${requestedDate}T00:00:00Z`).getTime() - d * 86400_000).toISOString().slice(0, 10))
    }
  }

  let run: PendingBuyRunRow | null = null
  let resolvedDate = requestedDate
  for (const date of dates) {
    run = await findRunForDate(pendingBuyDatabase(env), date)
    if (run) {
      resolvedDate = date
      break
    }
  }
  if (!run) {
    return {
      date: requestedDate,
      requested_date: requestedDate,
      is_stale: false,
      resolved_from: 'empty',
      source: 'none',
      pendingBuys: [],
    }
  }

  const withDebateTurns = await hasDebateTurnsColumn(pendingBuyDatabase(env))
  let itemRows: PendingBuyItemRow[] = []
  try {
    const { results } = await pendingBuyDatabase(env).prepare(
      `SELECT ${withDebateTurns ? PENDING_BUY_COLUMNS_WITH_TURNS : PENDING_BUY_BASE_COLUMNS}
       FROM pending_buy_items
      WHERE run_id = ?
        AND COALESCE(execution_status, 'pending') NOT IN ('filled', 'skipped', 'cancelled', 'expired', 'rejected')
      ORDER BY symbol ASC`
    ).bind(run.id).all<PendingBuyItemRow>()
    itemRows = results ?? []
  } catch (error) {
    if (!withDebateTurns || !isMissingColumnError(error)) throw error
    debateTurnsColumnCache.set(pendingBuyDatabase(env), false)
    const { results } = await pendingBuyDatabase(env).prepare(
      `SELECT ${PENDING_BUY_BASE_COLUMNS}
       FROM pending_buy_items
      WHERE run_id = ?
        AND COALESCE(execution_status, 'pending') NOT IN ('filled', 'skipped', 'cancelled', 'expired', 'rejected')
      ORDER BY symbol ASC`
    ).bind(run.id).all<PendingBuyItemRow>()
    itemRows = results ?? []
  }
  const [executionCountRows, debateCountRows, intradayEventRows] = await Promise.all([
    pendingBuyDatabase(env).prepare(
      `SELECT COALESCE(execution_status, 'pending') AS key, COUNT(*) AS count
         FROM pending_buy_items
        WHERE run_id = ?
        GROUP BY COALESCE(execution_status, 'pending')`
    ).bind(run.id).all<PendingBuyCountRow>(),
    pendingBuyDatabase(env).prepare(
      `SELECT COALESCE(debate_status, 'pending') AS key, COUNT(*) AS count
         FROM pending_buy_items
        WHERE run_id = ?
        GROUP BY COALESCE(debate_status, 'pending')`
    ).bind(run.id).all<PendingBuyCountRow>(),
    loadLatestPendingBuyIntradayEvents(paperDomainDatabase(env), resolvedDate, run.id),
  ])
  const pendingBuys = itemRows.map(mapItemRow)
  const scoreV2BySymbol = await loadPendingBuyScoreV2BySymbol(databaseForDataDomain(env, 'core'), run.source_reco_date ?? resolvedDate, pendingBuys)
  const enrichedPendingBuys = enrichPendingBuysWithIntradayEvents(
    enrichPendingBuysWithScoreV2(pendingBuys, scoreV2BySymbol),
    intradayEventRows,
  )
  const intradayEvents = intradayEventRows.map(intradayEventToMeta)

  return {
    date: resolvedDate,
    requested_date: requestedDate,
    is_stale: resolvedDate !== requestedDate,
    resolved_from: resolvedDate === requestedDate ? 'today' : 'fallback_recent',
    source: 'd1',
    pendingBuys: sortPendingBuysByScoreV2(enrichedPendingBuys),
    meta: {
      run_id: run.id,
      status: run.status,
      debate_status: run.debate_status,
      candidate_count: run.candidate_count,
      source_reco_date: run.source_reco_date,
      error_message: run.error_message ?? undefined,
      execution_counts: rowsToCounts(executionCountRows.results),
      debate_counts: rowsToCounts(debateCountRows.results),
      execution_events: intradayEvents,
      intraday_execution_events: intradayEvents,
      created_at: run.created_at,
      updated_at: run.updated_at,
    },
  }
}

export async function loadPendingBuySnapshot(
  env: Bindings,
  requestedDate: string,
  opts: { allowFallbackRecent?: boolean } = {},
): Promise<PendingBuySnapshot> {
  const allowFallbackRecent = opts.allowFallbackRecent ?? false
  try {
    return await readD1Snapshot(env, requestedDate, allowFallbackRecent)
  } catch (error) {
    if (!isMissingTableError(error)) throw error
    return await readKvSnapshot(env, requestedDate, allowFallbackRecent)
  }
}

export async function loadPendingBuyRunHistory(
  env: Bindings,
  requestedDate: string,
  opts: { limit?: number } = {},
): Promise<PendingBuyRunHistory> {
  const limit = Math.max(1, Math.min(opts.limit ?? 5, 10))
  try {
    const { results: runs } = await pendingBuyDatabase(env).prepare(
      `SELECT id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at
         FROM pending_buy_runs
        WHERE trade_date <= ? AND status != 'superseded'
        ORDER BY trade_date DESC, id DESC
        LIMIT ?`
    ).bind(requestedDate, limit).all<PendingBuyRunRow>()
    const out: PendingBuyRunHistoryEntry[] = []
    const withDebateTurns = await hasDebateTurnsColumn(pendingBuyDatabase(env))
    for (const run of runs ?? []) {
      const [itemRows, executionCountRows, debateCountRows] = await Promise.all([
        pendingBuyDatabase(env).prepare(
          `SELECT ${withDebateTurns ? PENDING_BUY_COLUMNS_WITH_TURNS : PENDING_BUY_BASE_COLUMNS}
             FROM pending_buy_items
            WHERE run_id = ?
            ORDER BY symbol ASC`
        ).bind(run.id).all<PendingBuyItemRow>().then((res) => res.results ?? []),
        pendingBuyDatabase(env).prepare(
          `SELECT COALESCE(execution_status, 'pending') AS key, COUNT(*) AS count
             FROM pending_buy_items
            WHERE run_id = ?
            GROUP BY COALESCE(execution_status, 'pending')`
        ).bind(run.id).all<PendingBuyCountRow>(),
        pendingBuyDatabase(env).prepare(
          `SELECT COALESCE(debate_status, 'pending') AS key, COUNT(*) AS count
             FROM pending_buy_items
            WHERE run_id = ?
            GROUP BY COALESCE(debate_status, 'pending')`
        ).bind(run.id).all<PendingBuyCountRow>(),
      ])
      const pendingBuys = itemRows.map(mapItemRow)
      const scoreV2BySymbol = await loadPendingBuyScoreV2BySymbol(databaseForDataDomain(env, 'core'), run.source_reco_date ?? run.trade_date, pendingBuys)
      const enrichedPendingBuys = enrichPendingBuysWithScoreV2(pendingBuys, scoreV2BySymbol)
      out.push({
        run_id: run.id,
        trade_date: run.trade_date,
        source_reco_date: run.source_reco_date,
        status: run.status,
        debate_status: run.debate_status,
        candidate_count: run.candidate_count,
        error_message: run.error_message,
        created_at: run.created_at,
        updated_at: run.updated_at,
        execution_counts: rowsToCounts(executionCountRows.results),
        debate_counts: rowsToCounts(debateCountRows.results),
        items: sortPendingBuysByScoreV2(enrichedPendingBuys),
      })
    }
    return { requested_date: requestedDate, source: out.length ? 'd1' : 'none', runs: out }
  } catch (error) {
    if (!isMissingTableError(error)) throw error
    return { requested_date: requestedDate, source: 'none', runs: [] }
  }
}

/** Only persisted fields define a new batch; item order and read-time enrichments do not. */
export function pendingBuyPersistedContent(items: PendingBuy[], debateStatus: PendingBuyDebateStatus, withTurns = true): string {
  return JSON.stringify([...items].sort((a, b) => a.symbol.localeCompare(b.symbol)).map(item => [
    item.symbol, item.name, item.signal, item.confidence, item.ml_entry_price,
    item.ml_stop_loss ?? null, item.ml_target1 ?? null, item.ml_target2 ?? null,
    item.reason ?? '', toWatchPointsJson(item.watch_points), item.debate_verdict ?? 'SKIPPED',
    item.debate_status ?? debateStatus, item.execution_status ?? 'pending', item.risk_pct ?? 0,
    item.kelly_pct ?? null, item.chip_score ?? null, item.tech_score ?? null, item.ml_score ?? null,
    item.score ?? null, item.source ?? 'morning_setup', item.original_entry ?? null, item.retry_count ?? 0,
    withTurns ? toDebateTurnsJson(item.debate_turns) : null,
  ]))
}

export async function replacePendingBuyState(
  env: Bindings,
  params: ReplacePendingBuyStateParams,
): Promise<number | null> {
  const pendingBuys = normalizePendingBuyScoreProjections(params.pendingBuys)
  const kvPendingBuys = params.kvPendingBuys
    ? normalizePendingBuyScoreProjections(params.kvPendingBuys)
    : pendingBuys
  const debateStatus = params.debateStatus ?? 'pending'
  const baseMeta = {
    status: params.status,
    debate_status: debateStatus,
    source_reco_date: params.sourceRecoDate ?? undefined,
    error_message: params.errorMessage ?? undefined,
    ...(params.meta ?? {}),
  }
  let runId: number | null = null
  const txResult = await withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(paperAccountId())],
    async () => {
    // Probe before the first write: D1 has no wrapping transaction, so a failure after the run INSERT
    // would leave a 'ready' run with zero items that every retry preserves as today's decision.
    const withTurns = await hasDebateTurnsColumn(pendingBuyDatabase(env))
    const current = await pendingBuyDatabase(env).prepare(
      `SELECT id,source_reco_date,status,debate_status,candidate_count,error_message
       FROM pending_buy_runs WHERE trade_date=? AND status!='superseded' ORDER BY id DESC LIMIT 1`
    ).bind(params.tradeDate).first<PendingBuyRunRow>()
    if (current && current.status === params.status && current.debate_status === debateStatus
      && (current.source_reco_date ?? null) === (params.sourceRecoDate ?? null)
      && (current.error_message ?? null) === (params.errorMessage ?? null)
      && current.candidate_count === pendingBuys.length) {
      const rows = await pendingBuyDatabase(env).prepare(
        `SELECT ${withTurns ? PENDING_BUY_COLUMNS_WITH_TURNS : PENDING_BUY_BASE_COLUMNS}
         FROM pending_buy_items WHERE run_id=? ORDER BY symbol`
      ).bind(current.id).all<PendingBuyItemRow>()
      if (pendingBuyPersistedContent((rows.results ?? []).map(mapItemRow), debateStatus, withTurns)
        === pendingBuyPersistedContent(pendingBuys, debateStatus, withTurns)) {
        return { runId: current.id, unchanged: true }
      }
    }
    await pendingBuyDatabase(env).prepare(
      `UPDATE pending_buy_runs
          SET status='superseded', updated_at=datetime('now')
        WHERE trade_date=? AND status IN (${ACTIVE_RUN_STATUSES.map(() => '?').join(',')})`
    ).bind(params.tradeDate, ...ACTIVE_RUN_STATUSES).run()

    const runRow = await pendingBuyDatabase(env).prepare(
      `INSERT INTO pending_buy_runs
        (trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, datetime('now'), datetime('now'))
       RETURNING id`
    ).bind(
      params.tradeDate,
      params.sourceRecoDate ?? null,
      params.status,
      debateStatus,
      pendingBuys.length,
      params.errorMessage ?? null,
    ).first<{ id: number }>()

    const insertedRunId = Number(runRow?.id ?? 0)
    runId = Number.isFinite(insertedRunId) && insertedRunId > 0 ? insertedRunId : null
    if (!runId) {
      throw new Error(`pending_buy_runs insert did not return id for ${params.tradeDate}`)
    }
    if (runId != null && pendingBuys.length > 0) {
      for (const item of pendingBuys) {
        const baseValues = [
          runId,
          item.symbol,
          item.name,
          item.signal,
          item.confidence,
          item.ml_entry_price,
          item.ml_stop_loss ?? null,
          item.ml_target1 ?? null,
          item.ml_target2 ?? null,
          item.reason ?? '',
          toWatchPointsJson(item.watch_points),
          item.debate_verdict ?? 'SKIPPED',
          item.debate_status ?? debateStatus,
          item.execution_status ?? 'pending',
          item.risk_pct ?? 0,
          item.kelly_pct ?? null,
          item.chip_score ?? null,
          item.tech_score ?? null,
          item.ml_score ?? null,
          item.score ?? null,
          item.source ?? 'morning_setup',
          item.original_entry ?? null,
          item.retry_count ?? 0,
        ]
        try {
          if (withTurns) {
            await pendingBuyDatabase(env).prepare(
              `INSERT INTO pending_buy_items
                (run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2,
                 reason, watch_points_json, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct,
                 chip_score, tech_score, ml_score, score, source, original_entry, retry_count, debate_turns_json, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), datetime('now'))`
            ).bind(
              ...baseValues,
              toDebateTurnsJson(item.debate_turns),
            ).run()
          } else {
            await pendingBuyDatabase(env).prepare(
              `INSERT INTO pending_buy_items
                (run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2,
                 reason, watch_points_json, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct,
                 chip_score, tech_score, ml_score, score, source, original_entry, retry_count, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), datetime('now'))`
            ).bind(...baseValues).run()
          }
        } catch (error) {
          if (!withTurns || !isMissingColumnError(error)) throw error
          debateTurnsColumnCache.set(pendingBuyDatabase(env), false)
          await pendingBuyDatabase(env).prepare(
            `INSERT INTO pending_buy_items
              (run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2,
               reason, watch_points_json, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct,
               chip_score, tech_score, ml_score, score, source, original_entry, retry_count, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), datetime('now'))`
          ).bind(...baseValues).run()
        }
      }

      const inserted = await pendingBuyDatabase(env).prepare(
        'SELECT COUNT(*) AS count FROM pending_buy_items WHERE run_id = ?',
      ).bind(runId).first<{ count: number }>()
      if (Number(inserted?.count ?? 0) !== pendingBuys.length) {
        throw new Error(
          `pending_buy_items insert mismatch for run ${runId}: expected ${pendingBuys.length}, got ${inserted?.count ?? 0}`,
        )
      }
    }
    return { runId, unchanged: false }
    },
    { onLockTimeout: 'fail_fast' },
  )
  runId = txResult.runId
  if (txResult.unchanged && runId != null) {
    // Reconcile KV even after a previous post-D1 KV failure; keep the durable run ID.
    await syncKvSnapshot(env, params.tradeDate, kvPendingBuys, { ...baseMeta, run_id: runId })
    return runId
  }

  const meta = runId != null ? { ...baseMeta, run_id: runId } : baseMeta
  await syncKvSnapshot(env, params.tradeDate, kvPendingBuys, meta)
  return runId
}

export async function appendPendingBuy(
  env: Bindings,
  tradeDate: string,
  entry: PendingBuy,
  meta?: Record<string, unknown>,
): Promise<void> {
  const snapshot = await loadPendingBuySnapshot(env, tradeDate, { allowFallbackRecent: false })
  const existing = snapshot.pendingBuys.filter((item) => item.symbol !== entry.symbol)
  existing.push(entry)
  await replacePendingBuyState(env, {
    tradeDate,
    sourceRecoDate: typeof snapshot.meta?.source_reco_date === 'string' ? String(snapshot.meta?.source_reco_date) : tradeDate,
    status: 'ready',
    debateStatus: existing.some((item) => (item.debate_status ?? 'pending') === 'pending') ? 'pending' : 'completed',
    pendingBuys: existing,
    meta: {
      previous_source: snapshot.source,
      ...(meta ?? {}),
    },
  })
}

export async function persistPendingBuyActiveState(
  env: Bindings,
  tradeDate: string,
  remaining: PendingBuy[],
  meta?: Record<string, unknown>,
): Promise<void> {
  const snapshot = await loadPendingBuySnapshot(env, tradeDate, { allowFallbackRecent: false })
  const pendingRunId = await replacePendingBuyState(env, {
    tradeDate,
    sourceRecoDate: typeof snapshot.meta?.source_reco_date === 'string' ? String(snapshot.meta?.source_reco_date) : tradeDate,
    status: 'ready',
    debateStatus: remaining.some((item) => (item.debate_status ?? 'pending') === 'pending') ? 'pending' : 'completed',
    pendingBuys: remaining,
    meta: {
      previous_source: snapshot.source,
      ...(meta ?? {}),
    },
  })
  await recordPendingBuyAuditEvents(
    env,
    tradeDate,
    typeof meta?.stage === 'string' ? meta.stage : 'pending_buy',
    pendingRunId,
    auditEventsFromMeta(meta),
  )
}

export const markPendingBuysFilled = persistPendingBuyActiveState

export async function markPendingBuyExecutionEvents(
  env: Bindings,
  tradeDate: string,
  pendingBuys: PendingBuy[],
  events: PendingBuyExecutionEvent[],
  meta?: Record<string, unknown>,
): Promise<void> {
  if (events.length === 0) return
  const snapshot = await loadPendingBuySnapshot(env, tradeDate, { allowFallbackRecent: false })
  const transition = applyPendingBuyExecutionEvents(pendingBuys, events)
  const auditEvents = auditEventsFromMeta(meta)
  const pendingRunId = await replacePendingBuyState(env, {
    tradeDate,
    sourceRecoDate: typeof snapshot.meta?.source_reco_date === 'string' ? String(snapshot.meta?.source_reco_date) : tradeDate,
    status: 'ready',
    debateStatus: transition.activeItems.some((item) => (item as PendingBuy).debate_status === 'pending') ? 'pending' : 'completed',
    pendingBuys: transition.allItems as PendingBuy[],
    kvPendingBuys: transition.activeItems as PendingBuy[],
    meta: {
      previous_source: snapshot.source,
      execution_summary: transition.summary,
      ...(meta ?? {}),
    },
  })
  await recordPaperExecutionEvents(env, events.map((event) => {
    const auditEvent = auditEvents.find((candidate) =>
      candidate.symbol === event.symbol
      && candidate.status === event.status
      && candidate.reason === event.reason
    )
    return {
      tradeDate,
      symbol: event.symbol,
      eventType: 'pending_buy',
      status: event.status,
      reason: event.reason,
      detail: auditEvent?.detail ? { detail: auditEvent.detail } : null,
      pendingRunId,
      source: typeof meta?.stage === 'string' ? meta.stage : 'pending_buy',
    }
  }))
  const terminalEventKeys = new Set(events.map((event) => `${event.symbol}:${event.status}:${event.reason}`))
  await recordPendingBuyAuditEvents(
    env,
    tradeDate,
    typeof meta?.stage === 'string' ? meta.stage : 'pending_buy',
    pendingRunId,
    auditEvents.filter((event) => {
      const symbol = typeof event.symbol === 'string' ? event.symbol : ''
      const status = typeof event.status === 'string' ? event.status : ''
      const reason = typeof event.reason === 'string' ? event.reason : ''
      return !terminalEventKeys.has(`${symbol}:${status}:${reason}`)
    }),
  )
}

function previousDate(dateStr: string, offsetDays: number): string {
  return new Date(new Date(`${dateStr}T00:00:00Z`).getTime() - offsetDays * 86400_000)
    .toISOString()
    .slice(0, 10)
}

function normalizeDebateStatus(value: unknown): PendingBuyDebateStatus {
  return value === 'failed' || value === 'skipped' ? value : 'completed'
}

export async function expirePendingBuysForDate(
  env: Bindings,
  tradeDate: string,
  reason = 'stale_pending_buy_sla',
): Promise<number> {
  const snapshot = await loadPendingBuySnapshot(env, tradeDate, { allowFallbackRecent: false })
  if (snapshot.pendingBuys.length === 0) return 0

  const transition = applyPendingBuySlaExpiry(snapshot.pendingBuys, reason)
  if (!transition.changed) return 0

  await replacePendingBuyState(env, {
    tradeDate,
    sourceRecoDate: typeof snapshot.meta?.source_reco_date === 'string' ? String(snapshot.meta.source_reco_date) : tradeDate,
    status: 'ready',
    debateStatus: normalizeDebateStatus(snapshot.meta?.debate_status),
    pendingBuys: transition.allItems as PendingBuy[],
    kvPendingBuys: transition.activeItems as PendingBuy[],
    meta: {
      previous_source: snapshot.source,
      stage: 'sla_expiry',
      expiry_reason: reason,
      execution_summary: transition.summary,
    },
  })

  return transition.summary.expired
}

export async function expireRecentPendingBuys(
  env: Bindings,
  beforeDate: string,
  lookbackDays = 4,
): Promise<number> {
  let expired = 0
  for (let offset = 1; offset <= lookbackDays; offset += 1) {
    expired += await expirePendingBuysForDate(env, previousDate(beforeDate, offset), 'stale_previous_session')
  }
  return expired
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants, builders & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG transaction replacing `paper.pending_buy_runs` / `paper.pending_buy_items` MUST execute
// `PENDING_BUY_STORE_LOCK_TIMEOUT_PG_SQL` and `PENDING_BUY_STORE_HEAD_FOR_UPDATE_PG_SQL` as
// standalone first statements (fail closed if 0 rows) so morning setup & rebuilds serialize cleanly.
export const PENDING_BUY_STORE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PENDING_BUY_STORE_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL = ({
  pgSql:
    "SELECT column_name AS name FROM information_schema.columns WHERE table_schema = 'paper' AND table_name = 'pending_buy_items' ORDER BY ordinal_position ASC",
}).pgSql

export function hasDebateTurnsColumnInRows(rows: ReadonlyArray<{ name?: string | null }>): boolean {
  return rows.some((row) => row.name === 'debate_turns_json')
}

export function buildPendingBuyScoreV2BySymbolPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return `SELECT symbol, score_components FROM core.daily_recommendations WHERE date = $1 AND symbol IN (${params})`
}

export const PENDING_BUY_STORE_LATEST_INTRADAY_EVENTS_PG_SQL = `WITH latest AS (
    SELECT symbol, MAX(id) AS max_id
    FROM paper.paper_execution_events
    WHERE trade_date = $1 AND pending_run_id = $2
      AND event_type = 'pending_buy' AND source = 'intraday_check'
      AND status IN ('pending', 'checked_waiting', 'submitted', 'requoted', 'partially_filled', 'stale_quote', 'quote_unavailable')
    GROUP BY symbol
  ), latest_s12 AS (
    SELECT symbol, MAX(id) AS max_id
    FROM paper.paper_execution_events
    WHERE trade_date = $3 AND pending_run_id = $4
      AND event_type = 'pending_buy' AND source = 'intraday_check'
      AND reason ILIKE 's12_%'
    GROUP BY symbol
  ), selected AS (
    SELECT max_id FROM latest
    UNION
    SELECT max_id FROM latest_s12
  )
  SELECT e.symbol, e.status, e.reason, e.detail_json, e.created_at
  FROM paper.paper_execution_events e
  JOIN selected l ON e.id = l.max_id
  ORDER BY e.symbol ASC, e.id ASC`

export const PENDING_BUY_STORE_FIND_RUN_FOR_DATE_PG_SQL =
  'SELECT id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at ' +
  "FROM paper.pending_buy_runs WHERE trade_date = $1 AND status <> 'superseded' ORDER BY id DESC LIMIT 1"

export function buildPendingBuyOpenItemsPgSql(withDebateTurns: boolean): string {
  const cols = (withDebateTurns ? PENDING_BUY_COLUMNS_WITH_TURNS : PENDING_BUY_BASE_COLUMNS).trim()
  return `SELECT ${cols} FROM paper.pending_buy_items ` +
    "WHERE run_id = $1 AND COALESCE(execution_status, 'pending') NOT IN ('filled', 'skipped', 'cancelled', 'expired', 'rejected') " +
    'ORDER BY symbol ASC'
}

export const PENDING_BUY_STORE_EXECUTION_COUNTS_PG_SQL =
  "SELECT COALESCE(execution_status, 'pending') AS key, COUNT(*) AS count " +
  "FROM paper.pending_buy_items WHERE run_id = $1 GROUP BY COALESCE(execution_status, 'pending')"

export const PENDING_BUY_STORE_DEBATE_COUNTS_PG_SQL =
  "SELECT COALESCE(debate_status, 'pending') AS key, COUNT(*) AS count " +
  "FROM paper.pending_buy_items WHERE run_id = $1 GROUP BY COALESCE(debate_status, 'pending')"

export const PENDING_BUY_STORE_RUN_HISTORY_PG_SQL =
  'SELECT id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at ' +
  "FROM paper.pending_buy_runs WHERE trade_date <= $1 AND status <> 'superseded' ORDER BY trade_date DESC, id DESC LIMIT $2"

export function buildPendingBuyAllItemsPgSql(withDebateTurns: boolean): string {
  const cols = (withDebateTurns ? PENDING_BUY_COLUMNS_WITH_TURNS : PENDING_BUY_BASE_COLUMNS).trim()
  return `SELECT ${cols} FROM paper.pending_buy_items WHERE run_id = $1 ORDER BY symbol ASC`
}

export const PENDING_BUY_STORE_CURRENT_RUN_SUMMARY_PG_SQL =
  'SELECT id, source_reco_date, status, debate_status, candidate_count, error_message ' +
  "FROM paper.pending_buy_runs WHERE trade_date = $1 AND status <> 'superseded' ORDER BY id DESC LIMIT 1"

export function buildPendingBuySupersedeRunsPgSql(statusCount = ACTIVE_RUN_STATUSES.length): string {
  if (!Number.isInteger(statusCount) || statusCount <= 0) {
    throw new Error('statusCount must be a positive integer')
  }
  const params = Array.from({ length: statusCount }, (_, i) => `$${i + 2}`).join(', ')
  return `UPDATE paper.pending_buy_runs
    SET status = 'superseded',
        updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    WHERE trade_date = $1 AND status IN (${params})`
}

export const PENDING_BUY_STORE_INSERT_RUN_PG_SQL = `INSERT INTO paper.pending_buy_runs
  (trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at)
  VALUES ($1, $2, $3, $4, $5, $6,
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
  RETURNING id`

export const PENDING_BUY_STORE_INSERT_ITEM_WITH_TURNS_PG_SQL = `INSERT INTO paper.pending_buy_items
  (run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2,
   reason, watch_points_json, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct,
   chip_score, tech_score, ml_score, score, source, original_entry, retry_count, debate_turns_json,
   created_at, updated_at)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24,
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))`

export const PENDING_BUY_STORE_INSERT_ITEM_BASE_PG_SQL = `INSERT INTO paper.pending_buy_items
  (run_id, symbol, name, signal, confidence, ml_entry_price, ml_stop_loss, ml_target1, ml_target2,
   reason, watch_points_json, debate_verdict, debate_status, execution_status, risk_pct, kelly_pct,
   chip_score, tech_score, ml_score, score, source, original_entry, retry_count, created_at, updated_at)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23,
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))`

export const PENDING_BUY_STORE_COUNT_ITEMS_PG_SQL =
  'SELECT COUNT(*) AS count FROM paper.pending_buy_items WHERE run_id = $1'
