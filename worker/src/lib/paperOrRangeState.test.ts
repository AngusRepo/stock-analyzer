import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import { assessSwingEntry, type SwingEntryInput, type SwingMinute } from './paperSwingPolicy'
import { latchOrRange, openingRangeFromBars, openingRangeObservation, readOrRange, reconcileOrRange, OR_RANGE_MAX_REVISIONS } from './paperOrRangeState'
import { loadOr15ResearchSessionBars } from './s12RuntimeBars'
import { normalizeTwLimitPrice } from './twMarketRules'

const MIN = 60_000
function paperDb() {
  const sql = new DatabaseSync(':memory:')
  sql.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0013_or_range.sql', import.meta.url), 'utf8'))
  const statement = (query: string, args: unknown[] = []): any => ({
    bind: (...values: unknown[]) => statement(query, values),
    first: async () => sql.prepare(query).get(...(args as any[])) ?? null,
    run: async () => ({ success: true, meta: { changes: Number(sql.prepare(query).run(...(args as any[])).changes) } }),
  })
  return { sql, db: { prepare: statement } as unknown as D1Database }
}
function openingBars(date: string, high: number, low: number): SwingMinute[] {
  const open = Date.parse(date + 'T09:00:00+08:00')
  return Array.from({ length: 15 }, (_, i) => ({ startMs: open + i * MIN, open: low, high: i === 3 ? high : low + 0.1,
    low: i === 7 ? low : low + 0.05, close: low + 0.1, volume: 10 }))
}

test('opening range needs all fifteen 09:00-09:14 minutes', () => {
  const bars = openingBars('2026-12-03', 54.8, 53.9)
  assert.deepEqual(openingRangeFromBars(bars, '2026-12-03'), { high: 54.8, low: 53.9 })
  assert.equal(openingRangeFromBars(bars.slice(1), '2026-12-03'), null, 'a missing opening minute cannot latch')
})

test('the latch only widens; a narrower recomputation is recorded once and ignored', () => {
  const obs = (h: number, l: number, source: string, atMs: number) => ({ orHigh: h, orLow: l, source, atMs, subscribedAt: null })
  let r = reconcileOrRange(null, obs(54, 53, 'streaming_start_label', 1))
  assert.equal(r.change, 'latched'); assert.equal(r.latch.revisions.length, 0)
  r = reconcileOrRange(r.latch, obs(54.3, 53.2, 'research_start_label', 2))
  assert.equal(r.change, 'widened')
  assert.deepEqual([r.latch.orHigh, r.latch.orLow, r.latch.source], [54.3, 53, 'research_start_label'], 'union of both ranges')
  assert.deepEqual(r.latch.revisions[0], { at_ms: 2, kind: 'widened', from: { h: 54, l: 53, source: 'streaming_start_label' },
    to: { h: 54.3, l: 53, source: 'research_start_label' } })
  const narrower = reconcileOrRange(r.latch, obs(54, 53, 'streaming_start_label', 3))
  assert.equal(narrower.change, 'ignored_narrower')
  assert.deepEqual([narrower.latch.orHigh, narrower.latch.orLow], [54.3, 53], 'a narrower range never replaces the latch')
  assert.equal(narrower.latch.revisions.at(-1)?.kind, 'ignored_narrower')
  assert.equal(reconcileOrRange(narrower.latch, obs(54, 53, 'streaming_start_label', 4)).change, 'unchanged', 'the same rejected range is kept once')
  assert.equal(reconcileOrRange(narrower.latch, obs(54.3, 53, 'x', 5)).change, 'unchanged')
  let capped = narrower.latch
  for (let i = 0; i < 80; i++) capped = reconcileOrRange(capped, obs(54.3 + (i + 1) * 0.1, 53, 's', 10 + i)).latch
  assert.equal(capped.revisions.length, OR_RANGE_MAX_REVISIONS)
})

test('replay 12/02 8932: streaming ORH 54 then research 54.3 widens with one revision', async () => {
  const { db } = paperDb()
  const date = '2026-12-02', at = (clock: string) => Date.parse(`${date}T${clock}:00+08:00`)
  const first = await latchOrRange(db, 1, date, '8932', { orHigh: 54, orLow: 53.5, source: 'streaming_start_label', atMs: at('09:20'), subscribedAt: '2026-12-02T09:00:24.000+08:00' })
  assert.equal(first.change, 'latched')
  const second = await latchOrRange(db, 1, date, '8932', { orHigh: 54.3, orLow: 53.5, source: 'research_start_label', atMs: at('10:20'), subscribedAt: null })
  assert.equal(second.change, 'widened')
  const stored = (await readOrRange(db, 1, date, '8932'))!
  assert.equal(stored.orHigh, 54.3); assert.equal(stored.revisions.length, 1)
  assert.equal(stored.latchedMs, at('09:20')); assert.equal(stored.subscribedAt, '2026-12-02T09:00:24.000+08:00', 'the first latch keeps its subscription time')
  // Streaming keeps offering the narrower 54 afterwards: recorded once, never applied.
  for (const clock of ['10:25', '10:30']) await latchOrRange(db, 1, date, '8932', { orHigh: 54, orLow: 53.5, source: 'streaming_start_label', atMs: at(clock), subscribedAt: null })
  const after = (await readOrRange(db, 1, date, '8932'))!
  assert.equal(after.orHigh, 54.3); assert.deepEqual(after.revisions.map(r => r.kind), ['widened', 'ignored_narrower'])
})

test('replay 12/03 9958: 54.8 then 55 widens to 55 and the chase limit follows the latch', async () => {
  const { db } = paperDb()
  const date = '2026-12-03', at = (clock: string) => Date.parse(`${date}T${clock}:00+08:00`)
  const chase = 0.018
  const r1 = await latchOrRange(db, 1, date, '9958', { orHigh: 54.8, orLow: 54, source: 'research_start_label', atMs: at('09:20'), subscribedAt: null })
  assert.equal(normalizeTwLimitPrice(r1.latch.orHigh * (1 + chase), 'buy'), 55.7)
  const r2 = await latchOrRange(db, 1, date, '9958', { orHigh: 55, orLow: 54, source: 'research_start_label', atMs: at('09:25'), subscribedAt: null })
  assert.equal(r2.change, 'widened'); assert.equal(r2.latch.orHigh, 55)
  assert.equal(normalizeTwLimitPrice(r2.latch.orHigh * (1 + chase), 'buy'), 55.9)
  // A later lagging round that sees 54.8 again cannot pull the limit back to 55.7.
  const r3 = await latchOrRange(db, 1, date, '9958', { orHigh: 54.8, orLow: 54, source: 'research_start_label', atMs: at('09:30'), subscribedAt: null })
  assert.equal(r3.latch.orHigh, 55); assert.equal(r3.change, 'ignored_narrower')
})

test('assessSwingEntry uses the latched range instead of the recomputed one', () => {
  const date = '2026-10-02', open = Date.parse(date + 'T09:00:00+08:00')
  const bars: SwingMinute[] = Array.from({ length: 20 }, (_, i) => ({ startMs: open + i * MIN, open: i < 15 ? 100 : 101, high: 101, low: 99, close: i < 15 ? 100 : 101, volume: 100 }))
  const prior = Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 3 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 }))
  const base: SwingEntryInput = { tradeDate: date, nowMs: open + 20 * MIN, label: 'start', bars, benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, benchmarkPriorCloses: prior, previousSession: '2026-10-01', quote: { price: 101, observedAtMs: open + 20 * MIN },
    limitUp: 110, maxBuyPrice: 103, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    quoteMaxAgeMs: 90_000, entryDeadlineMs: null }
  const computed = assessSwingEntry(base)
  assert.equal(computed.action, 'pass'); assert.equal(computed.orHigh, 101); assert.equal(computed.orLow, 99)
  const latched = assessSwingEntry({ ...base, orRange: { high: 101.5, low: 98.5 } })
  assert.equal(latched.orHigh, 101.5); assert.equal(latched.orLow, 98.5)
  assert.equal(latched.reason, 'swing_waiting_or_touch', 'the 101 signal bar no longer touches the latched 101.5 high')
  assert.equal(latched.conditions?.or_touch, false)
})

test('a mixed observation widens one side and records the narrower side as ignored', () => {
  const saved = reconcileOrRange(null, { orHigh: 54, orLow: 53, source: 's', atMs: 1, subscribedAt: null }).latch
  const r = reconcileOrRange(saved, { orHigh: 54.3, orLow: 53.4, source: 'r', atMs: 2, subscribedAt: null })
  assert.equal(r.change, 'widened'); assert.deepEqual([r.latch.orHigh, r.latch.orLow], [54.3, 53])
  assert.deepEqual(r.added.map(x => x.kind), ['widened', 'ignored_narrower'])
  assert.deepEqual(r.added[1].to, { h: 54.3, l: 53.4, source: 'r' })
})

test('a stream that missed the open never defines the range; research does, or nothing this round', async () => {
  const date = '2026-12-03'
  const streaming = openingBars(date, 54.8, 54) // the stream missed the 55 opening print
  // loadOr15ResearchSessionBars converts the SDK end labels once; the observation reads them as given.
  const researchBars = openingBars(date, 55, 53.9)
  const late = { bars: streaming, source: 'streaming_start_label', subscribedAt: '2026-12-03T09:00:24.000+08:00' }
  let researchCalls = 0
  const research = async () => { researchCalls++; return researchBars }
  assert.deepEqual(await openingRangeObservation(late, date, research),
    { range: { high: 55, low: 53.9 }, source: 'research_start_label', subscribedAt: null }, 'research start labels are read as given')
  assert.deepEqual(await openingRangeObservation({ ...late, subscribedAt: null }, date, research),
    { range: { high: 55, low: 53.9 }, source: 'research_start_label', subscribedAt: null }, 'an unknown subscription time is treated as late')
  assert.deepEqual(await openingRangeObservation(late, date, async () => { throw new Error('research_down') }),
    { skip: 'stream_missed_open_research_unavailable' }, 'no research: no latch this round, never the stream range')
  assert.deepEqual(await openingRangeObservation(late, date, async () => researchBars.slice(2)),
    { skip: 'stream_missed_open_research_incomplete' })
  researchCalls = 0
  const onTime = { ...late, subscribedAt: '2026-12-03T08:55:01.000+08:00' }
  assert.deepEqual(await openingRangeObservation(onTime, date, research),
    { range: { high: 54.8, low: 54 }, source: 'streaming_start_label', subscribedAt: '2026-12-03T08:55:01.000+08:00' })
  assert.deepEqual(await openingRangeObservation({ ...onTime, subscribedAt: '2026-12-03T09:00:00.000+08:00' }, date, research).then(r => 'range' in r && r.source),
    'streaming_start_label', 'subscribed exactly at 09:00:00 is on time')
  assert.equal(researchCalls, 0, 'an on-time stream needs no research call')
  // Research-sourced bars carry no subscription time even if the proxy reported one.
  const fromResearch = await openingRangeObservation({ bars: streaming, source: 'research_start_label', subscribedAt: late.subscribedAt }, date, research)
  assert.deepEqual(fromResearch, { range: { high: 54.8, low: 54 }, source: 'research_start_label', subscribedAt: null })
})

test('exhausted compare-and-swap attempts report contended and return the stored latch', async () => {
  const { db, sql } = paperDb()
  await latchOrRange(db, 1, '2026-12-03', '9958', { orHigh: 54.8, orLow: 54, source: 'r', atMs: 1, subscribedAt: null })
  const racing = { prepare: (query: string) => {
    const stmt = (db as any).prepare(query)
    // Every UPDATE loses to a concurrent writer.
    return query.startsWith('UPDATE') ? { bind: () => ({ run: async () => ({ success: true, meta: { changes: 0 } }) }) } : stmt
  } } as unknown as D1Database
  const r = await latchOrRange(racing, 1, '2026-12-03', '9958', { orHigh: 55, orLow: 54, source: 'r', atMs: 2, subscribedAt: null })
  assert.equal(r.change, 'contended'); assert.equal(r.latch.orHigh, 54.8)
  assert.equal(sql.prepare('SELECT or_high FROM paper_or_range_v1').get()?.or_high, 54.8)
})

test('#729 T4/T5/T6/T7: openingRangeFromBars and openingRangeObservation honor provenNoTradeMinutes strictly', async () => {
  const date = '2026-12-15'
  const open = Date.parse(date + 'T09:00:00+08:00')
  const full = openingBars(date, 39.7, 37.0)
  // T4: 09:00 and 09:01 proven trade-free, 09:03 flat (volume 0, price 39.99 should be excluded from traded high/low)
  const delayed = full.slice(2).map((b) => b.startMs === open + 3 * MIN ? { ...b, high: 39.99, low: 36.0, volume: 0 } : b)
  const proven2 = [open, open + MIN]
  assert.deepEqual(openingRangeFromBars(delayed, date, proven2), { high: 37.1, low: 37.0 },
    'T4: traded bars only (volume > 0), proven leading minutes skipped')
  const delayedHigh = full.slice(2)
  assert.deepEqual(openingRangeFromBars(delayedHigh, date, proven2), { high: 39.7, low: 37.0 })
  const streamObs = await openingRangeObservation(
    { bars: delayedHigh, source: 'streaming_start_label', subscribedAt: '2026-12-15T08:55:00.000+08:00', provenNoTradeMinutes: proven2 },
    date,
    async () => { throw new Error('must_not_read_research') },
  )
  assert.deepEqual(streamObs, {
    range: { high: 39.7, low: 37.0 },
    source: 'streaming_start_label',
    subscribedAt: '2026-12-15T08:55:00.000+08:00',
  })

  // T5: all 15 minutes proven trade-free (no traded bar) -> null; all 15 bars volume === 0 -> null
  const all15 = Array.from({ length: 15 }, (_, i) => open + i * MIN)
  assert.equal(openingRangeFromBars([], date, all15), null, 'T5: all 15 proven empty must return null')
  assert.equal(openingRangeFromBars(full.map((b) => ({ ...b, volume: 0 })), date), null, 'T5: zero traded volume must return null')

  // T6: missing minute not in provenNoTradeMinutes -> null
  assert.equal(openingRangeFromBars(delayedHigh, date, [open]), null, 'T6: unproven 09:01 missing must return null')

  // T7: research source never treats missing or zero-volume opening minutes as proven
  const resDirect = await openingRangeObservation(
    { bars: delayedHigh, source: 'research_start_label', subscribedAt: null, provenNoTradeMinutes: proven2 },
    date,
    async () => full,
  )
  assert.deepEqual(resDirect, { skip: 'opening_minutes_incomplete' }, 'T7: research path ignores provenNoTradeMinutes')
  // T7: late stream calling real loadOr15ResearchSessionBars (D2) drops volume===0 leading bars -> incomplete.
  const cache = new Map<string, string>()
  const researchEnv = {
    S12_RESEARCH_KBARS_URL: 'https://research.example',
    PROXY_SERVICE_TOKEN: 'test-token',
    KV: { get: async (k: string) => cache.get(k) ?? null, put: async (k: string, v: string) => { cache.set(k, v) } },
  } as unknown as Parameters<typeof loadOr15ResearchSessionBars>[0]
  const originalFetch = globalThis.fetch, originalNow = Date.now
  try {
    Date.now = () => Date.parse(`${date}T09:20:20+08:00`)
    globalThis.fetch = async () => Response.json({
      data: full.map((b, i) => ({
        ts: new Date(b.startMs + MIN).toISOString(),
        open: i < 2 ? 39.9 : b.open, high: i < 2 ? 39.9 : b.high, low: i < 2 ? 39.9 : b.low, close: i < 2 ? 39.9 : b.close,
        volume: i < 2 ? 0 : b.volume,
      })),
    })
    const lateStreamZeroResearch = await openingRangeObservation(
      { bars: delayedHigh, source: 'streaming_start_label', subscribedAt: '2026-12-15T09:05:00.000+08:00' },
      date,
      () => loadOr15ResearchSessionBars(researchEnv, '8932', date),
    )
    assert.deepEqual(lateStreamZeroResearch, { skip: 'stream_missed_open_research_incomplete' },
      'T7: research zero-volume leading bars dropped by D2 -> incomplete, never proven')
  } finally {
    globalThis.fetch = originalFetch
    Date.now = originalNow
  }
})
