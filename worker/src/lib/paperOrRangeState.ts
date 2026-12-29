/**
 * OR15 opening-range latch (ENTRY-BARS-1203). The 09:00-09:14 range is latched the first time a
 * complete set of minutes is seen at/after 09:15. A recomputation may only widen it: a missed tick
 * (late subscription, lagging research bars) can only make a range narrower, never wider. Every
 * widening and every ignored narrower recomputation is kept as a revision, never silently applied.
 */
import type { SwingMinute } from './paperSwingPolicy'

const MIN = 60_000
const EPS = 1e-9
export const OR_RANGE_MAX_REVISIONS = 50
export type OrRangePoint = { h: number; l: number; source: string }
export type OrRangeRevision = {
  at_ms: number; kind: 'widened' | 'ignored_narrower'
  /** Latched range before this revision. */
  from: OrRangePoint
  /** widened: the new latched range; ignored_narrower: the rejected recomputation. */
  to: OrRangePoint
}
export type OrRangeLatch = {
  orHigh: number; orLow: number; source: string; latchedMs: number; subscribedAt: string | null; revisions: OrRangeRevision[]
}
export type OrRangeObservation = { orHigh: number; orLow: number; source: string; atMs: number; subscribedAt: string | null }
export type OrRangeChange = 'latched' | 'widened' | 'ignored_narrower' | 'unchanged' | 'contended'
export const STREAMING_SOURCE = 'streaming_start_label'
export const RESEARCH_SOURCE = 'research_start_label'

const positive = (x: number) => Number.isFinite(x) && x > 0

/**
 * High/low of the `orWindowMinutes` start-labelled opening minutes (default 15 = 09:00-09:14; board#249 KV
 * trading:config.position.swingEntry.orWindowMinutes). Every minute must either have a valid bar or appear in
 * `provenNoTradeMinutes` (#729; empty by default, keeping strict all-minutes behavior). High/low use traded bars
 * (volume > 0) only, requiring at least one.
 */
export function openingRangeFromBars(
  bars: SwingMinute[],
  tradeDate: string,
  provenNoTradeMinutes: Iterable<number> = [],
  orWindowMinutes = 15,
): { high: number; low: number } | null {
  const open = Date.parse(tradeDate + 'T09:00:00+08:00')
  const byStart = new Map(bars.map(b => [b.startMs, b]))
  const proven = new Set(provenNoTradeMinutes)
  const traded: SwingMinute[] = []
  for (let i = 0; i < orWindowMinutes; i += 1) {
    const t = open + i * MIN
    const b = byStart.get(t)
    if (!b) {
      if (proven.has(t)) continue
      return null
    }
    if (!positive(b.high) || !positive(b.low) || b.low > b.high) return null
    if (Number.isFinite(b.volume) && b.volume > 0) traded.push(b)
  }
  if (!traded.length) return null
  return { high: Math.max(...traded.map(b => b.high)), low: Math.min(...traded.map(b => b.low)) }
}

/**
 * Which bars may define the opening range this round. Streaming bars only cover ticks after the
 * proxy's Tick subscription; when it started after 09:00:00 (or is unknown) they missed the opening
 * auction, so the range comes from the research session bars (start-labelled at the research boundary) instead.
 * subscribedAt is kept only for a streaming range, the only source it describes.
 */
export async function openingRangeObservation(
  minute: { bars: SwingMinute[]; source: string; subscribedAt?: string | null; provenNoTradeMinutes?: number[] },
  tradeDate: string,
  loadResearch: () => Promise<SwingMinute[]>,
  orWindowMinutes = 15,
): Promise<{ range: { high: number; low: number }; source: string; subscribedAt: string | null } | { skip: string }> {
  const streaming = minute.source === STREAMING_SOURCE
  const subscribedMs = Date.parse(minute.subscribedAt ?? '')
  if (!streaming || subscribedMs <= Date.parse(tradeDate + 'T09:00:00+08:00')) {
    const range = openingRangeFromBars(minute.bars, tradeDate, streaming ? (minute.provenNoTradeMinutes ?? []) : [], orWindowMinutes)
    return range ? { range, source: minute.source, subscribedAt: streaming ? minute.subscribedAt ?? null : null } : { skip: 'opening_minutes_incomplete' }
  }
  let research: SwingMinute[]
  try { research = await loadResearch() } catch { return { skip: 'stream_missed_open_research_unavailable' } }
  const range = openingRangeFromBars(research, tradeDate, [], orWindowMinutes)
  return range ? { range, source: RESEARCH_SOURCE, subscribedAt: null } : { skip: 'stream_missed_open_research_incomplete' }
}

/** Pure merge of a new observation into the latched range. */
export function reconcileOrRange(saved: OrRangeLatch | null, obs: OrRangeObservation): { latch: OrRangeLatch; change: OrRangeChange; added: OrRangeRevision[] } {
  if (!positive(obs.orHigh) || !positive(obs.orLow) || obs.orLow > obs.orHigh) throw new Error('paper_or_range_observation_invalid')
  if (!saved) return { change: 'latched', added: [], latch: { orHigh: obs.orHigh, orLow: obs.orLow, source: obs.source,
    latchedMs: obs.atMs, subscribedAt: obs.subscribedAt, revisions: [] } }
  const from = { h: saved.orHigh, l: saved.orLow, source: saved.source }
  const higher = obs.orHigh > saved.orHigh + EPS, lower = obs.orLow < saved.orLow - EPS
  if (higher || lower) {
    const to = { h: Math.max(saved.orHigh, obs.orHigh), l: Math.min(saved.orLow, obs.orLow), source: obs.source }
    const revisions: OrRangeRevision[] = [{ at_ms: obs.atMs, kind: 'widened', from, to }]
    // Mixed observation: one side widened, the other was narrower. The narrower side is kept as
    // evidence too (the whole observation is recorded as the rejected value).
    if (obs.orHigh < saved.orHigh - EPS || obs.orLow > saved.orLow + EPS)
      revisions.push({ at_ms: obs.atMs, kind: 'ignored_narrower', from, to: { h: obs.orHigh, l: obs.orLow, source: obs.source } })
    return { change: 'widened', added: revisions, latch: { ...saved, orHigh: to.h, orLow: to.l, source: obs.source,
      revisions: [...saved.revisions, ...revisions].slice(-OR_RANGE_MAX_REVISIONS) } }
  }
  if (obs.orHigh < saved.orHigh - EPS || obs.orLow > saved.orLow + EPS) {
    const to = { h: obs.orHigh, l: obs.orLow, source: obs.source }
    // The same rejected recomputation repeats every round; keep it once until it changes.
    const last = saved.revisions.at(-1)
    if (last?.kind === 'ignored_narrower' && last.to.h === to.h && last.to.l === to.l && last.to.source === to.source
      && last.from.h === from.h && last.from.l === from.l) return { change: 'unchanged', added: [], latch: saved }
    const revision: OrRangeRevision = { at_ms: obs.atMs, kind: 'ignored_narrower', from, to }
    return { change: 'ignored_narrower', added: [revision], latch: { ...saved,
      revisions: [...saved.revisions, revision].slice(-OR_RANGE_MAX_REVISIONS) } }
  }
  return { change: 'unchanged', added: [], latch: saved }
}

type Row = { or_high: number; or_low: number; source: string; latched_ms: number; revisions_json: string; subscribed_at: string | null }
const fromRow = (row: Row): OrRangeLatch => {
  const revisions = JSON.parse(row.revisions_json)
  if (!Array.isArray(revisions) || !positive(row.or_high) || !positive(row.or_low) || !Number.isFinite(row.latched_ms))
    throw new Error('paper_or_range_state_invalid')
  return { orHigh: row.or_high, orLow: row.or_low, source: row.source, latchedMs: row.latched_ms, subscribedAt: row.subscribed_at ?? null, revisions }
}

export async function readOrRange(db: D1Database, account: number, date: string, symbol: string): Promise<OrRangeLatch | null> {
  const row = await db.prepare(`SELECT or_high,or_low,source,latched_ms,revisions_json,subscribed_at FROM paper_or_range_v1
    WHERE account_id=? AND trade_date=? AND symbol=?`).bind(account, date, symbol).first<Row>()
  return row ? fromRow(row) : null
}

/**
 * Latches or widens the stored range with compare-and-swap writes (two assessors may race on the
 * same symbol). Returns the stored latch and what this observation changed.
 */
export async function latchOrRange(db: D1Database, account: number, date: string, symbol: string,
  obs: OrRangeObservation): Promise<{ latch: OrRangeLatch; change: OrRangeChange; added: OrRangeRevision[] }> {
  for (let attempt = 0; attempt < 4; attempt++) {
    const saved = await readOrRange(db, account, date, symbol)
    const next = reconcileOrRange(saved, obs)
    if (next.change === 'unchanged') return next
    const result = saved
      ? await db.prepare(`UPDATE paper_or_range_v1 SET or_high=?,or_low=?,source=?,revisions_json=?
          WHERE account_id=? AND trade_date=? AND symbol=? AND or_high=? AND or_low=? AND revisions_json=?`)
        .bind(next.latch.orHigh, next.latch.orLow, next.latch.source, JSON.stringify(next.latch.revisions),
          account, date, symbol, saved.orHigh, saved.orLow, JSON.stringify(saved.revisions)).run()
      : await db.prepare(`INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms,revisions_json,subscribed_at)
          VALUES(?,?,?,?,?,?,?,'[]',?) ON CONFLICT(account_id,trade_date,symbol) DO NOTHING`)
        .bind(account, date, symbol, next.latch.orHigh, next.latch.orLow, next.latch.source, next.latch.latchedMs, next.latch.subscribedAt).run()
    if (!result.success) throw new Error('paper_or_range_write_failed')
    if (Number(result.meta?.changes ?? 0) === 1) {
      if (next.change !== 'latched') {
        for (const r of next.added)
          console.warn(`[OR15] ${symbol} ${date} opening range ${r.kind}: ${r.from.h}/${r.from.l} (${r.from.source}) -> ${r.to.h}/${r.to.l} (${r.to.source})`)
      }
      return next
    }
  }
  // Every compare-and-swap lost to a concurrent writer: the stored row is authoritative.
  const stored = await readOrRange(db, account, date, symbol)
  if (!stored) throw new Error('paper_or_range_write_failed')
  console.warn(`[OR15] ${symbol} ${date} opening range write contended; using the stored latch`)
  return { latch: stored, change: 'contended', added: [] }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
export const PAPER_OR_RANGE_READ_PG_SQL =
  'SELECT or_high, or_low, source, latched_ms, revisions_json, subscribed_at ' +
  'FROM paper.paper_or_range_v1 WHERE account_id = $1 AND trade_date = $2 AND symbol = $3'

export const PAPER_OR_RANGE_CAS_UPDATE_PG_SQL =
  'UPDATE paper.paper_or_range_v1 SET or_high = $1, or_low = $2, source = $3, revisions_json = $4 ' +
  'WHERE account_id = $5 AND trade_date = $6 AND symbol = $7 ' +
  'AND or_high = $8 AND or_low = $9 AND revisions_json = $10'

export const PAPER_OR_RANGE_INSERT_PG_SQL =
  'INSERT INTO paper.paper_or_range_v1 ' +
  '(account_id, trade_date, symbol, or_high, or_low, source, latched_ms, revisions_json, subscribed_at) ' +
  "VALUES ($1, $2, $3, $4, $5, $6, $7, '[]', $8) " +
  'ON CONFLICT (account_id, trade_date, symbol) DO NOTHING'
