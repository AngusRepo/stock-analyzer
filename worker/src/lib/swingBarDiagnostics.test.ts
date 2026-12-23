// KBAR-DIAG-1208 / KBAR-NOTRADE-1208: loadSwingMinuteBars keeps the stream as the primary source, fills proven
// no-trade minutes, patches other missing minutes one by one from research, and records why (bounded for detail_json).
import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  loadSwingMinuteBars,
  SWING_BAR_DIAGNOSTICS_MAX_BYTES,
  SWING_BAR_DIAGNOSTICS_MISSING_LIST,
  type SwingBarDiagnostics,
} from './s12RuntimeBars'
import { openingRangeFromBars } from './paperOrRangeState'
import { assessSwingEntry, sessionFiveMinuteBlocks } from './paperSwingPolicy'

const T = '2026-12-08'
const PROXY = 'https://proxy.example'
const RESEARCH = 'https://research.example'
const open = Date.parse(`${T}T09:00:00+08:00`)
const minute = (hhmm: string) => Date.parse(`${T}T${hhmm}:00+08:00`)
const row = (ms: number) => ({ ts: new Date(ms).toISOString(), open: 20, high: 20, low: 20, close: 20, volume: 100 })
/** Streaming rows for 09:00 up to (not including) `until`, minus `skip`. */
const streamRows = (until: string, skip: string[] = []) => Array.from({ length: (minute(until) - open) / 60_000 },
  (_, i) => open + i * 60_000).filter((ms) => !skip.map(minute).includes(ms)).map(row)
/** Research rows are SDK end-labelled: 09:01 is the 09:00 bar. Priced 19.5 so a patched minute is identifiable. */
const RESEARCH_PX = 19.5
const researchRows = (until: string) => Array.from({ length: (minute(until) - open) / 60_000 },
  (_, i) => ({ ...row(open + (i + 1) * 60_000), open: RESEARCH_PX, high: RESEARCH_PX, low: RESEARCH_PX, close: RESEARCH_PX }))
const hhmmOf = (ms: number) => new Date(ms + 8 * 3600_000).toISOString().slice(11, 16)

type Stream = { rows?: unknown[]; subscribedAt?: string; status?: number; throws?: Error; continuity?: Record<string, unknown> }
async function load(nowHhmmss: string, stream: Stream, research: { rows?: unknown[]; status?: number } = {}) {
  const cache = new Map<string, string>()
  const env = {
    SHIOAJI_PROXY_URL: PROXY,
    S12_RESEARCH_KBARS_URL: RESEARCH,
    PROXY_SERVICE_TOKEN: 'test-token',
    KV: { get: async (k: string) => cache.get(k) ?? null, put: async (k: string, v: string) => { cache.set(k, v) } },
  } as unknown as Parameters<typeof loadSwingMinuteBars>[0]
  const originalFetch = globalThis.fetch, originalNow = Date.now
  const sink: { current: SwingBarDiagnostics | null } = { current: null }
  Date.now = () => Date.parse(`${T}T${nowHhmmss}+08:00`)
  globalThis.fetch = async (input) => {
    const origin = new URL(String(input)).origin
    if (origin === new URL(PROXY).origin) {
      if (stream.throws) throw stream.throws
      if (stream.status) return new Response('down', { status: stream.status })
      return Response.json({ data: stream.rows ?? [], subscribed_at: stream.subscribedAt ?? `${T}T08:59:58.000+08:00`,
        ...(stream.continuity ? { tick_continuity: stream.continuity } : {}) })
    }
    if (origin === new URL(RESEARCH).origin) {
      if (research.status) return new Response('down', { status: research.status })
      return Response.json({ data: research.rows ?? researchRows('13:30') })
    }
    throw new Error('unexpected_url')
  }
  try {
    const result = await loadSwingMinuteBars(env, '3211', T, sink).then((value) => ({ value, error: null as unknown }),
      (error) => ({ value: null, error }))
    return { ...result, diag: sink.current! }
  } finally {
    globalThis.fetch = originalFetch
    Date.now = originalNow
  }
}

const NO_PATCH = { restored_until: null, partial_minutes: [], research_whole_day_reason: null, patched_minutes_research: [], patched_n: 0,
  patched_zero_volume_n: 0, unpatched_n: 0, patch_error: null }

test('a complete stream is used and the diagnostics say so', async () => {
  const { value, diag } = await load('09:25:20', { rows: streamRows('09:25') })
  assert.equal(value?.source, 'streaming_start_label')
  assert.deepEqual(diag, {
    used: 'streaming', stream_fetch: 'ok', unusable: null, research_fallback: null,
    stream_n: 25, stream_first: '09:00', stream_last: '09:24', subscribed_at: `${T}T08:59:58.000+08:00`,
    complete_until: '09:25', missing_n: 0, missing: [], missing_last: null, research_n: null, research_last: null,
    filled_no_trade_minutes: 0, no_trade_leading_n: 0, fill_rejected_reason: null, ...NO_PATCH,
  })
})

test('a missing middle minute without continuity evidence is patched alone from research; the stream stays', async () => {
  const { value, diag } = await load('09:25:20', { rows: streamRows('09:25', ['09:13']) })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(value!.bars.length, 25)
  assert.deepEqual(value!.bars.filter((b) => b.close === RESEARCH_PX).map((b) => hhmmOf(b.startMs)), ['09:13'])
  assert.equal(diag.used, 'streaming')
  assert.equal(diag.stream_fetch, 'ok')
  assert.equal(diag.stream_n, 24)
  assert.equal(diag.stream_last, '09:24')
  assert.equal(diag.missing_n, 1)
  assert.deepEqual(diag.missing, ['09:13'])
  assert.equal(diag.missing_last, '09:13')
  assert.equal(diag.research_n, 270)
  assert.equal(diag.research_last, '13:29')
  // A proxy without continuity evidence (older build) never gets its gaps filled flat.
  assert.equal(diag.filled_no_trade_minutes, 0)
  assert.equal(diag.fill_rejected_reason, 'continuity_missing')
  assert.deepEqual(diag.patched_minutes_research, ['09:13'])
  assert.equal(diag.patched_n, 1)
  assert.equal(diag.unpatched_n, 0)
  assert.equal(diag.research_whole_day_reason, null)
})

test('a late last minute is the only missing minute and the only one patched', async () => {
  // At 09:25:20 the proxy has not published the 09:24 bar yet (the 3211 case on 12/08).
  const { value, diag } = await load('09:25:20', { rows: streamRows('09:24') })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(diag.complete_until, '09:25')
  assert.equal(diag.stream_last, '09:23')
  assert.deepEqual(diag.missing, ['09:24'])
  assert.equal(diag.missing_n, 1)
  assert.deepEqual(diag.patched_minutes_research, ['09:24'])
  assert.equal(value!.bars.at(-1)!.close, RESEARCH_PX)
})

test('a research failure while patching fails closed (as before) and records the error', async () => {
  const { value, diag, error } = await load('09:25:20', { rows: streamRows('09:25', ['09:13']) }, { status: 500 })
  assert.equal(value, null)
  assert.match(String(error), /swing_bars_patch_unavailable/)
  assert.equal(diag.used, 'streaming')
  assert.equal(diag.patched_n, 0)
  assert.equal(diag.unpatched_n, 1)
  assert.ok(diag.patch_error, 'patch_error is recorded')
})

test('whole-day research only when the stream is unreachable or has no bars; the reason is recorded', async () => {
  const http = await load('09:25:20', { status: 503 })
  assert.equal(http.value?.source, 'research_start_label')
  assert.equal(http.diag.used, 'research')
  assert.equal(http.diag.research_whole_day_reason, 'stream_unreachable')
  assert.equal(http.diag.stream_fetch, 's12_kbars_http_503')
  assert.equal(http.diag.stream_n, 0)
  assert.equal(http.diag.subscribed_at, null)
  assert.equal(http.diag.missing_n, 25)
  assert.equal(http.diag.missing.length, SWING_BAR_DIAGNOSTICS_MISSING_LIST)
  assert.equal(http.diag.missing[0], '09:00')
  assert.equal(http.diag.missing_last, '09:24')
  assert.equal(http.diag.patched_n, 0)

  const empty = await load('09:25:20', { rows: [] })
  assert.equal(empty.value?.source, 'research_start_label')
  assert.equal(empty.diag.research_whole_day_reason, 'stream_no_bars')

  const transport = await load('09:25:20', { throws: new TypeError('fetch failed') }, { status: 500 })
  assert.ok(transport.error, 'a research failure still throws, as before')
  assert.equal(transport.diag.stream_fetch, 'TypeError:fetch failed')
  assert.equal(transport.diag.used, 'research')
  assert.equal(transport.diag.research_n, null)
})

test('diagnostics stay under the byte bound and carry no URL', async () => {
  // Every free-text field at its cap, every minute of the session missing.
  const longUrl = `connect to ${PROXY}/kbars/3211?token=abc failed ${'x'.repeat(300)}`
  const { diag } = await load('13:25:10', { throws: new Error(longUrl) }, { rows: researchRows('13:25') })
  assert.equal(diag.missing_n, 265)
  assert.equal(diag.missing.length, SWING_BAR_DIAGNOSTICS_MISSING_LIST)
  assert.equal(diag.missing_last, '13:24')
  assert.equal(diag.research_n, 265)
  assert.ok(!JSON.stringify(diag).includes('example'), JSON.stringify(diag))
  assert.ok(!JSON.stringify(diag).includes('token'), JSON.stringify(diag))
  const worst: SwingBarDiagnostics = { ...diag, stream_fetch: 'x'.repeat(diag.stream_fetch.length),
    unusable: 'x'.repeat(24), research_fallback: 'x'.repeat(40), subscribed_at: 'x'.repeat(32),
    stream_n: 9999, stream_first: '09:00', stream_last: '13:29', restored_until: '13:29',
    filled_no_trade_minutes: 270, no_trade_leading_n: 270, fill_rejected_reason: 'subscribed_at_missing',
    research_whole_day_reason: 'x'.repeat(40), patched_minutes_research: diag.missing, patched_n: 270, patched_zero_volume_n: 270, unpatched_n: 270,
    patch_error: 'x'.repeat(40) }
  assert.equal(diag.stream_fetch.length, 40)
  const bytes = new TextEncoder().encode(JSON.stringify({ bar_diagnostics: worst })).length
  assert.ok(bytes < SWING_BAR_DIAGNOSTICS_MAX_BYTES, `worst case ${bytes} bytes`)

  // The same caps hold when the proxy itself returns oversized text.
  const big = await load('09:25:20', { rows: streamRows('09:25', ['09:13']), subscribedAt: 'y'.repeat(500) })
  assert.equal(big.diag.subscribed_at?.length, 32)
})

// KBAR-NOTRADE-1208: minutes without trades are filled only when the proxy proves the Tick stream was continuous.
const EPOCH = 3
/** Epoch-tagged streaming rows; close steps by 0.1 per minute so the fill's previous close is identifiable. */
const epochRows = (until: string, skip: string[] = [], epochAt: Record<string, number> = {}, from = '09:00') =>
  Array.from({ length: (minute(until) - minute(from)) / 60_000 }, (_, i) => minute(from) + i * 60_000)
    .filter((ms) => !skip.map(minute).includes(ms))
    .map((ms) => {
      const close = 20 + Math.round((ms - open) / 60_000) / 10
      return { ts: new Date(ms).toISOString(), open: close, high: close + 0.05, low: close - 0.05, close, volume: 100,
        session_epoch: epochAt[hhmmOf(ms)] ?? EPOCH }
    })
const vol = (rows: Array<{ volume: number }>) => rows.reduce((s, r) => s + r.volume, 0)
const continuity = (rows: Array<{ volume: number }>, over: Record<string, unknown> = {}) => ({
  subscribed_at: `${T}T08:58:30.000+08:00`, subscription_epoch: EPOCH, subscription_generation: `p1:${EPOCH}:7`,
  session_epoch: EPOCH, process_instance: 'p1', stream_live: true,
  last_tick_total_volume: vol(rows) + 40, last_tick_ts: `${T}T09:25:10+08:00`, last_tick_epoch: EPOCH,
  last_callback_at: `${T}T09:25:10.000+08:00`, last_callback_epoch: EPOCH,
  pending_volume: 40, pending_bars: 1, truncated_bars: 0,
  snapshot_at: `${T}T09:25:20.500+08:00`, completed_before: `${T}T09:25:00+08:00`, restored: null, ...over,
})
async function withGaps(over: Record<string, unknown> = {}, skip = ['09:13', '09:14'], epochAt: Record<string, number> = {}) {
  const rows = epochRows('09:25', skip, epochAt)
  return { rows, ...(await load('09:25:20', { rows, subscribedAt: `${T}T08:58:30.000+08:00`, continuity: continuity(rows, over) })) }
}
/** A rejected fill: streaming kept, only the missing minutes patched from research, stream minutes untouched. */
function assertPatched(value: Awaited<ReturnType<typeof withGaps>>['value'], rows: Array<{ ts: string; close: number }>,
  skip: string[], diag: SwingBarDiagnostics, reason: string) {
  assert.equal(value?.source, 'streaming_start_label', reason)
  assert.equal(diag.used, 'streaming')
  assert.equal(diag.fill_rejected_reason, reason)
  assert.equal(diag.filled_no_trade_minutes, 0)
  assert.deepEqual(diag.patched_minutes_research, skip)
  for (const r of rows) assert.equal(value!.bars.find((b) => b.startMs === Date.parse(r.ts))!.close, r.close)
  for (const hhmm of skip) assert.equal(value!.bars.find((b) => b.startMs === minute(hhmm))!.close, RESEARCH_PX)
}

test('no-trade fill accepted: gaps become zero-volume bars at the previous close and streaming is kept', async () => {
  const { value, diag } = await withGaps()
  assert.equal(value?.source, 'streaming_start_label')
  const bars = value!.bars
  assert.equal(bars.filter((b) => b.startMs < minute('09:25')).length, 25)
  for (const hhmm of ['09:13', '09:14']) {
    const bar = bars.find((b) => b.startMs === minute(hhmm))!
    assert.deepEqual(bar, { startMs: minute(hhmm), open: 21.2, high: 21.2, low: 21.2, close: 21.2, volume: 0 })
  }
  assert.equal(bars.find((b) => b.startMs === minute('09:15'))!.close, 21.5)
  assert.deepEqual(bars.map((b) => b.startMs), [...bars.map((b) => b.startMs)].sort((a, b) => a - b))
  assert.equal(diag.used, 'streaming')
  assert.equal(diag.missing_n, 2)
  assert.deepEqual(diag.missing, ['09:13', '09:14'])
  assert.equal(diag.filled_no_trade_minutes, 2)
  assert.equal(diag.fill_rejected_reason, null)
  assert.equal(diag.research_n, null, 'research is not read when every gap is proven')
  assert.equal(diag.patched_n, 0)
})

test('a trailing minute after the last trade (the 3211 09:24 case) is never flat: it comes from research', async () => {
  // 24 bars x 100 lots, nothing in progress, every other proof holds.
  const { value, diag } = await withGaps({ last_tick_ts: `${T}T09:23:40+08:00`, pending_volume: 0, last_tick_total_volume: 2400 }, ['09:24'])
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(value!.bars.at(-1)!.close, RESEARCH_PX)
  assert.equal(diag.filled_no_trade_minutes, 0)
  assert.equal(diag.fill_rejected_reason, 'after_last_trade_unproven')
  assert.deepEqual(diag.patched_minutes_research, ['09:24'])
})

test('no-trade fill rejected on a volume mismatch (a tick was lost): only the gaps are patched from research', async () => {
  for (const over of [{ last_tick_total_volume: 2340 + 1 }, { pending_volume: 0 }, { pending_volume: null },
    { last_tick_total_volume: null }]) {
    const { value, diag, rows } = await withGaps(over)
    assertPatched(value, rows, ['09:13', '09:14'], diag, 'volume_mismatch')
  }
})

test('no-trade fill rejected on a subscription that started at/after 09:00', async () => {
  for (const at of [`${T}T09:00:00.000+08:00`, `${T}T09:00:24.000+08:00`]) {
    const { value, diag, rows } = await withGaps({ subscribed_at: at })
    assertPatched(value, rows, ['09:13', '09:14'], diag, 'subscribed_late')
  }
  const missing = await withGaps({ subscribed_at: null })
  assert.equal(missing.diag.fill_rejected_reason, 'subscribed_at_missing')
})

test('no-trade fill rejected on an epoch change (reconnect, resubscribe or restart)', async () => {
  // A bar from the previous broker session: its minute and both neighbours sit on epoch-gap edges, so they are
  // replaced from research along with the gaps.
  const gap = await withGaps({}, ['09:13', '09:14'], { '09:05': EPOCH - 1 })
  assert.equal(gap.value?.source, 'streaming_start_label')
  assert.equal(gap.diag.fill_rejected_reason, 'epoch_changed')
  assert.deepEqual(gap.diag.partial_minutes, ['09:04', '09:05', '09:06'])
  assert.deepEqual(gap.diag.patched_minutes_research, ['09:04', '09:05', '09:06', '09:13', '09:14'])
  assert.equal(gap.value!.bars.find((b) => b.startMs === minute('09:07'))!.close, 20.7, 'other stream minutes kept')
  const cases: Array<[Record<string, unknown>, Record<string, number>]> = [
    [{ subscription_epoch: EPOCH - 1 }, {}],                       // subscribed in an older session
    [{ last_tick_epoch: EPOCH + 1 }, {}],                          // the last tick came from a newer session
    [{ subscription_generation: `p0:${EPOCH}:7` }, {}],            // generation from another process
    [{ subscription_generation: `p1:${EPOCH - 1}:7` }, {}],
  ]
  for (const [over, epochAt] of cases) {
    const { value, diag, rows } = await withGaps(over, ['09:13', '09:14'], epochAt)
    assertPatched(value, rows, ['09:13', '09:14'], diag, 'epoch_changed')
  }
  const absent = await withGaps({ session_epoch: null })
  assert.equal(absent.diag.fill_rejected_reason, 'epoch_missing')
})

test('no-trade fill rejected on the remaining continuity guards', async () => {
  const cases: Array<[Record<string, unknown>, string, string[]?]> = [
    [{ stream_live: false }, 'stream_not_live'],
    [{ last_tick_ts: '2026-12-07T13:29:59+08:00' }, 'last_tick_not_today'],
    [{ completed_before: `${T}T09:24:00+08:00` }, 'proxy_behind'],
    [{ truncated_bars: 1 }, 'bars_truncated'],
    [{ truncated_bars: null }, 'bars_truncated'],
  ]
  for (const [over, reason, skip = ['09:13', '09:14']] of cases) {
    const { value, diag, rows } = await withGaps(over, skip)
    assertPatched(value, rows, skip, diag, reason)
  }
  // #729 SPEC r3: a leading 09:00 gap with valid volume proof is proven trade-free (omitted, never patched).
  const lead = await withGaps({}, ['09:00'])
  assert.equal(lead.value?.source, 'streaming_start_label')
  assert.deepEqual(lead.value!.provenNoTradeMinutes, [minute('09:00')])
  assert.equal(lead.value!.bars.some((b) => b.startMs === minute('09:00')), false)
  assert.equal(lead.diag.fill_rejected_reason, null)
  assert.equal(lead.diag.no_trade_leading_n, 1)
  assert.equal(lead.diag.research_n, null)
  assert.deepEqual(lead.diag.patched_minutes_research, [])
})

test('no gap: streaming bars are returned unchanged and the fill is not evaluated', async () => {
  const rows = epochRows('09:25')
  const { value, diag } = await load('09:25:20', { rows, continuity: continuity(rows, { last_tick_total_volume: 1 }) })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(value!.bars.length, 25)
  assert.ok(value!.bars.every((b) => b.volume === 100))
  assert.equal(diag.filled_no_trade_minutes, 0)
  assert.equal(diag.fill_rejected_reason, null)
  assert.equal(diag.research_n, null)
})

// 12/07 10:18 TW: Cloud Run replaced the proxy; the new instance re-subscribed Tick at 10:19:19 in its own epoch 1.
const newProcess = (rows: Array<{ volume: number }>, over: Record<string, unknown> = {}) => continuity(rows, {
  subscribed_at: `${T}T10:19:19.321+08:00`, subscription_epoch: 1, subscription_generation: 'p2:1:1',
  session_epoch: 1, process_instance: 'p2', last_tick_ts: `${T}T10:30:05+08:00`, last_tick_epoch: 1,
  last_callback_at: `${T}T10:30:05.000+08:00`, last_callback_epoch: 1,
  pending_volume: 0, pending_bars: 0, snapshot_at: `${T}T10:30:20.000+08:00`, completed_before: `${T}T10:30:00+08:00`,
  ...over,
})

test('proxy instance replaced mid-session without a bar store: stream bars kept, only the lost minutes from research', async () => {
  const rows = epochRows('10:30', [], { '10:19': 1 }, '10:19').map((r) => ({ ...r, session_epoch: 1 }))
  const c = newProcess(rows, { last_tick_total_volume: 9_000 })
  const { value, diag } = await load('10:30:20', { rows, subscribedAt: String(c.subscribed_at), continuity: c })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(diag.used, 'streaming')
  assert.equal(diag.missing_n, 79)
  assert.equal(diag.fill_rejected_reason, 'subscribed_late')
  assert.equal(diag.filled_no_trade_minutes, 0)
  // 79 lost minutes plus the 10:19 subscription minute, which started at 10:19:19 and misses its first ticks.
  assert.deepEqual(diag.partial_minutes, ['10:19'])
  assert.equal(diag.patched_n, 80)
  assert.equal(diag.unpatched_n, 0)
  assert.equal(diag.patched_minutes_research[0], '09:00')
  assert.equal(diag.patched_minutes_research.length, SWING_BAR_DIAGNOSTICS_MISSING_LIST)
  assert.equal(value!.subscribedAt, `${T}T10:19:19.321+08:00`, 'the late-subscribe guard still sees the live subscription')
  const bars = value!.bars.filter((b) => b.startMs < minute('10:30'))
  assert.equal(bars.length, 90)
  assert.ok(bars.filter((b) => b.startMs <= minute('10:19')).every((b) => b.close === RESEARCH_PX))
  for (const r of rows.slice(1)) assert.equal(bars.find((b) => b.startMs === Date.parse(r.ts))!.close, r.close, 'stream minute kept')
})

/** Restored rows (from the old process, epoch 5) before restoredUntil, then the new process from 10:19. */
function restoredCase(restoredSkip: string[], restoredUntil = '10:17') {
  const restoredRows = epochRows(restoredUntil, restoredSkip, {}, '09:00').map((r) => ({ ...r, session_epoch: 5, restored: true }))
  const liveRows = epochRows('10:30', [], {}, '10:19').map((r) => ({ ...r, session_epoch: 1 }))
  const rows = [...restoredRows, ...liveRows]
  const restored = { trade_date: T, restored_until: `${T}T${restoredUntil}:00+08:00`, bars: restoredRows.length,
    total_volume_through: vol(restoredRows), origin_subscribed_at: `${T}T08:55:02.000+08:00`,
    source_process_instance: 'p1', source_session_epoch: 5 }
  return { restoredRows, liveRows, rows, restored }
}

test('bar store restore: restored + new volume matches the exchange total, so the lost window is proven trade-free', async () => {
  const { rows, restored } = restoredCase(['09:13'])
  const c = newProcess(rows, { restored, last_tick_total_volume: vol(rows) })
  const { value, diag } = await load('10:30:20', { rows, subscribedAt: String(c.subscribed_at), continuity: c })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(diag.restored_until, '10:17')
  assert.deepEqual(diag.missing, ['09:13', '10:17', '10:18'])
  assert.equal(diag.fill_rejected_reason, null)
  assert.equal(diag.filled_no_trade_minutes, 3)
  assert.equal(diag.patched_n, 0)
  assert.equal(diag.research_n, null)
  assert.equal(value!.bars.find((b) => b.startMs === minute('10:17'))!.volume, 0)
  // The opening-range check sees the restore chain's first subscription, not the new process's 10:19 one.
  assert.equal(value!.subscribedAt, `${T}T08:55:02.000+08:00`)
  assert.equal(diag.subscribed_at, `${T}T08:55:02.000+08:00`)
})

test('bar store restore with trades in the lost window: proven gaps before restored_until are flat, the lost window from research', async () => {
  const { rows, restored, liveRows } = restoredCase(['09:13'])
  const c = newProcess(rows, { restored, last_tick_total_volume: vol(rows) + 9 })
  const { value, diag } = await load('10:30:20', { rows, subscribedAt: String(c.subscribed_at), continuity: c })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(diag.fill_rejected_reason, 'volume_mismatch')
  assert.equal(diag.filled_no_trade_minutes, 1)
  assert.deepEqual(value!.bars.find((b) => b.startMs === minute('09:13')), { startMs: minute('09:13'), open: 21.2, high: 21.2, low: 21.2, close: 21.2, volume: 0 })
  assert.deepEqual(diag.patched_minutes_research, ['10:17', '10:18', '10:19'])
  assert.equal(value!.subscribedAt, `${T}T08:55:02.000+08:00`, 'restored part proven past 09:15')
  for (const r of liveRows.slice(1)) assert.equal(value!.bars.find((b) => b.startMs === Date.parse(r.ts))!.close, r.close)

  // A restored payload that does not add up to its own total proves nothing: every gap goes to research.
  const broken = newProcess(rows, { restored: { ...restored, total_volume_through: restored.total_volume_through + 1 },
    last_tick_total_volume: vol(rows) + 9 })
  const b = await load('10:30:20', { rows, subscribedAt: String(broken.subscribed_at), continuity: broken })
  assert.equal(b.diag.filled_no_trade_minutes, 0)
  assert.deepEqual(b.diag.patched_minutes_research, ['09:13', '10:17', '10:18', '10:19'])
  assert.equal(b.value!.subscribedAt, `${T}T10:19:19.321+08:00`, 'unproven restore: the live subscription is reported')

  // A restore chain that itself started after 09:00 proves nothing either.
  const late = newProcess(rows, { restored: { ...restored, origin_subscribed_at: `${T}T09:00:30.000+08:00` },
    last_tick_total_volume: vol(rows) })
  const l = await load('10:30:20', { rows, subscribedAt: String(late.subscribed_at), continuity: late })
  assert.equal(l.diag.fill_rejected_reason, 'subscribed_late')
  assert.deepEqual(l.diag.patched_minutes_research, ['09:13', '10:17', '10:18', '10:19'])
})

test('a fill never moves the 09:00-09:14 opening range (fill bars sit at the previous close)', async () => {
  const orOf = (bars: Array<{ startMs: number; high: number; low: number }>) => {
    const w = bars.filter((b) => b.startMs >= minute('09:00') && b.startMs < minute('09:15'))
    return { high: Math.max(...w.map((b) => b.high)), low: Math.min(...w.map((b) => b.low)) }
  }
  for (const skip of [['09:05', '09:06', '09:14'], ['09:24']]) {
    const rows = epochRows('09:25', skip)
    const over = { last_tick_total_volume: vol(rows) + 40 }
    const { value, diag } = await withGaps(over, skip)
    assert.equal(diag.filled_no_trade_minutes, skip.length)
    assert.deepEqual(orOf(value!.bars), orOf(rows.map((r) => ({ startMs: Date.parse(r.ts), high: r.high, low: r.low }))))
  }
})

test('bar store restore: a missing 09:00 before restored_until with proven restore volume is proven trade-free, not research', async () => {
  const { rows, restored } = restoredCase(['09:00', '09:13'])
  const c = newProcess(rows, { restored, last_tick_total_volume: vol(rows) + 9 })
  const { value, diag } = await load('10:30:20', { rows, subscribedAt: String(c.subscribed_at), continuity: c })
  assert.equal(value?.source, 'streaming_start_label')
  assert.deepEqual(value!.provenNoTradeMinutes, [minute('09:00')])
  assert.equal(diag.no_trade_leading_n, 1)
  assert.equal(diag.filled_no_trade_minutes, 1)
  assert.deepEqual(diag.patched_minutes_research, ['10:17', '10:18', '10:19'])
  assert.equal(value!.bars.some((b) => b.startMs === minute('09:00')), false)
  assert.equal(value!.bars[0].startMs, minute('09:01'))
})

// Review 1208: a stalled stream (last tick 09:10:30, nothing since) must not be flat-filled to 10:30.
test('stalled Tick (last trade 09:10:30): nothing after the last trade is flat, research per minute', async () => {
  const rows = epochRows('09:11')
  const c = continuity(rows, { last_tick_total_volume: vol(rows), pending_volume: 0, last_tick_ts: `${T}T09:10:30+08:00`,
    last_callback_at: `${T}T09:10:30.000+08:00`, snapshot_at: `${T}T10:30:05.000+08:00`, completed_before: `${T}T10:30:00+08:00` })
  const { value, diag } = await load('10:30:05', { rows, continuity: c })
  assert.equal(value?.source, 'streaming_start_label')
  assert.equal(diag.fill_rejected_reason, 'after_last_trade_unproven')
  assert.equal(diag.filled_no_trade_minutes, 0)
  assert.equal(diag.patched_n, 79)
  assert.equal(diag.research_n, 270)
  assert.ok(value!.bars.filter((b) => b.startMs >= minute('09:11') && b.startMs < minute('10:30')).every((b) => b.close === RESEARCH_PX))
})

test('a gap before the last trade is still proven by volume; only the trailing minutes need research', async () => {
  const rows = epochRows('09:20', ['09:13'])
  const c = continuity(rows, { last_tick_total_volume: vol(rows), pending_volume: 0, last_tick_ts: `${T}T09:19:30+08:00`,
    last_callback_at: `${T}T09:19:30.000+08:00` })
  const { diag } = await load('09:25:20', { rows, continuity: c })
  assert.equal(diag.fill_rejected_reason, 'after_last_trade_unproven')
  assert.equal(diag.filled_no_trade_minutes, 1)
  assert.deepEqual(diag.patched_minutes_research, ['09:20', '09:21', '09:22', '09:23', '09:24'])
})

// Second review R1b: the Tick stream died at 09:10:30 but BidAsk callbacks keep arriving (10:30:04, same epoch).
test('R1b: BidAsk alive, Tick dead -> no flat minute after the last trade; research per minute', async () => {
  const rows = epochRows('09:11')
  const c = continuity(rows, { last_tick_total_volume: vol(rows), pending_volume: 0, last_tick_ts: `${T}T09:10:30+08:00`,
    last_callback_at: `${T}T10:30:04.000+08:00`, snapshot_at: `${T}T10:30:05.000+08:00`, completed_before: `${T}T10:30:00+08:00` })
  const { value, diag } = await load('10:30:05', { rows, continuity: c })
  assert.equal(diag.filled_no_trade_minutes, 0)
  assert.equal(diag.fill_rejected_reason, 'after_last_trade_unproven')
  assert.equal(diag.patched_n, 79)
  assert.equal(diag.unpatched_n, 0)
  assert.ok(value!.bars.filter((b) => b.startMs >= minute('09:11') && b.startMs < minute('10:30')).every((b) => b.close === RESEARCH_PX))
})

// Second review R1c: a run 1.2 s after the 10:30 boundary with a trailing no-trade 10:29 must not defer.
test('R1c: run at 10:30:01.2 with a trailing no-trade 10:29 -> 10:29 from research, no defer', async () => {
  const rows = epochRows('10:29')
  const c = continuity(rows, { last_tick_total_volume: vol(rows), pending_volume: 0, last_tick_ts: `${T}T10:28:40+08:00`,
    last_callback_at: `${T}T10:30:01.000+08:00`, snapshot_at: `${T}T10:30:01.200+08:00`, completed_before: `${T}T10:30:00+08:00` })
  const { value, diag, error } = await load('10:30:01', { rows, continuity: c })
  assert.equal(error, null)
  assert.equal(value?.source, 'streaming_start_label')
  assert.deepEqual(diag.patched_minutes_research, ['10:29'])
  assert.equal(value!.bars.filter((b) => b.startMs < minute('10:30')).length, 90)
})

test('restore unproven before 09:15: the live (late) subscription is reported, not the restore origin', async () => {
  const restoredRows = epochRows('09:08', [], {}, '09:00').map((r) => ({ ...r, session_epoch: 5, restored: true }))
  const liveRows = epochRows('09:20', [], {}, '09:10').map((r) => ({ ...r, session_epoch: 1 }))
  const rows = [...restoredRows, ...liveRows]
  const c = newProcess(rows, { subscribed_at: `${T}T09:10:40.000+08:00`, last_tick_total_volume: 999_999,
    last_tick_ts: `${T}T09:19:50+08:00`, last_callback_at: `${T}T09:20:05.000+08:00`,
    snapshot_at: `${T}T09:20:05.000+08:00`, completed_before: `${T}T09:20:00+08:00`,
    restored: { trade_date: T, restored_until: `${T}T09:08:00+08:00`, total_volume_through: 999,
      origin_subscribed_at: `${T}T08:55:00.000+08:00` } })
  const { value, diag } = await load('09:20:05', { rows, subscribedAt: String(c.subscribed_at), continuity: c })
  assert.equal(value!.subscribedAt, `${T}T09:10:40.000+08:00`)
  assert.equal(diag.fill_rejected_reason, 'volume_mismatch')
  assert.deepEqual(diag.patched_minutes_research, ['09:08', '09:09', '09:10'])
})

test('a stalled stream with empty research fails closed instead of serving stale bars', async () => {
  const rows = epochRows('09:11')
  const c = continuity(rows, { last_tick_total_volume: vol(rows), pending_volume: 0, last_tick_ts: `${T}T09:10:30+08:00`,
    last_callback_at: `${T}T09:10:30.000+08:00`, snapshot_at: `${T}T10:30:05.000+08:00`, completed_before: `${T}T10:30:00+08:00` })
  const { value, error, diag } = await load('10:30:05', { rows, continuity: c }, { rows: [] })
  assert.equal(value, null)
  assert.match(String(error), /swing_bars_patch_unavailable:research_empty/)
  assert.equal(diag.unpatched_n, 79)
})

// #729 SPEC r3 T1 & T2: 2026-12-15 8932 bar-store inline fixture (delayed open at 09:02, missing 09:00/09:01/09:03).
const T_8932 = '2026-12-15'
const BARS_8932_1215 = [
  { ts: '2026-12-15T09:02:00+08:00', open: 37.0, high: 38.25, low: 37.0, close: 38.25, volume: 632, session_epoch: 1 },
  { ts: '2026-12-15T09:04:00+08:00', open: 38.15, high: 39.1, low: 37.4, close: 38.75, volume: 104, session_epoch: 1 },
  { ts: '2026-12-15T09:05:00+08:00', open: 38.85, high: 39.3, low: 38.8, close: 39.05, volume: 92, session_epoch: 1 },
  { ts: '2026-12-15T09:06:00+08:00', open: 39.05, high: 39.1, low: 39.0, close: 39.1, volume: 14, session_epoch: 1 },
  { ts: '2026-12-15T09:07:00+08:00', open: 39.15, high: 39.45, low: 39.15, close: 39.45, volume: 25, session_epoch: 1 },
  { ts: '2026-12-15T09:08:00+08:00', open: 39.4, high: 39.45, low: 39.35, close: 39.35, volume: 9, session_epoch: 1 },
  { ts: '2026-12-15T09:09:00+08:00', open: 39.4, high: 39.7, low: 39.4, close: 39.55, volume: 14, session_epoch: 1 },
  { ts: '2026-12-15T09:10:00+08:00', open: 39.5, high: 39.5, low: 39.25, close: 39.25, volume: 10, session_epoch: 1 },
  { ts: '2026-12-15T09:11:00+08:00', open: 39.1, high: 39.1, low: 39.0, close: 39.0, volume: 26, session_epoch: 1 },
  { ts: '2026-12-15T09:12:00+08:00', open: 39.0, high: 39.2, low: 38.8, close: 38.95, volume: 77, session_epoch: 1 },
  { ts: '2026-12-15T09:13:00+08:00', open: 39.0, high: 39.15, low: 39.0, close: 39.0, volume: 7, session_epoch: 1 },
  { ts: '2026-12-15T09:14:00+08:00', open: 38.95, high: 39.0, low: 38.95, close: 39.0, volume: 3, session_epoch: 1 },
  { ts: '2026-12-15T09:15:00+08:00', open: 39.0, high: 39.0, low: 38.95, close: 38.95, volume: 13, session_epoch: 1 },
  { ts: '2026-12-15T09:16:00+08:00', open: 38.95, high: 38.95, low: 38.6, close: 38.65, volume: 28, session_epoch: 1 },
  { ts: '2026-12-15T09:17:00+08:00', open: 38.65, high: 38.7, low: 37.95, close: 38.15, volume: 88, session_epoch: 1 },
  { ts: '2026-12-15T09:18:00+08:00', open: 38.25, high: 38.25, low: 37.4, close: 37.9, volume: 120, session_epoch: 1 },
  { ts: '2026-12-15T09:19:00+08:00', open: 38.0, high: 38.1, low: 37.85, close: 38.1, volume: 81, session_epoch: 1 },
]
const VOL_8932_1215 = BARS_8932_1215.reduce((s, r) => s + r.volume, 0) // 1343

async function load8932(volumeDelta: number, researchRefVolume: number) {
  const cache = new Map<string, string>()
  const env = {
    SHIOAJI_PROXY_URL: PROXY,
    S12_RESEARCH_KBARS_URL: RESEARCH,
    PROXY_SERVICE_TOKEN: 'test-token',
    KV: { get: async (k: string) => cache.get(k) ?? null, put: async (k: string, v: string) => { cache.set(k, v) } },
  } as unknown as Parameters<typeof loadSwingMinuteBars>[0]
  const originalFetch = globalThis.fetch, originalNow = Date.now
  const sink: { current: SwingBarDiagnostics | null } = { current: null }
  const c = {
    subscribed_at: `${T_8932}T08:55:00.000+08:00`, subscription_epoch: 1, subscription_generation: 'p1:1:1',
    session_epoch: 1, process_instance: 'p1', stream_live: true,
    last_tick_total_volume: VOL_8932_1215 + volumeDelta, last_tick_ts: `${T_8932}T09:19:52+08:00`, last_tick_epoch: 1,
    last_callback_at: `${T_8932}T09:19:52.000+08:00`, last_callback_epoch: 1,
    pending_volume: 0, pending_bars: 0, truncated_bars: 0,
    snapshot_at: `${T_8932}T09:20:20.000+08:00`, completed_before: `${T_8932}T09:20:00+08:00`, restored: null,
  }
  const researchPayload = [
    { ts: `${T_8932}T09:01:00+08:00`, open: 39.9, high: 39.9, low: 39.9, close: 39.9, volume: researchRefVolume },
    { ts: `${T_8932}T09:02:00+08:00`, open: 39.9, high: 39.9, low: 39.9, close: 39.9, volume: researchRefVolume },
    { ts: `${T_8932}T09:04:00+08:00`, open: 39.9, high: 39.9, low: 39.9, close: 39.9, volume: researchRefVolume },
    ...BARS_8932_1215.map((r) => ({
      ts: new Date(Date.parse(r.ts) + 60_000).toISOString(),
      open: r.open, high: r.high, low: r.low, close: r.close, volume: r.volume,
    })),
  ]
  Date.now = () => Date.parse(`${T_8932}T09:20:20+08:00`)
  globalThis.fetch = async (input) => {
    const origin = new URL(String(input)).origin
    if (origin === new URL(PROXY).origin) {
      return Response.json({ data: BARS_8932_1215, subscribed_at: c.subscribed_at, tick_continuity: c })
    }
    if (origin === new URL(RESEARCH).origin) {
      return Response.json({ data: researchPayload })
    }
    throw new Error('unexpected_url')
  }
  try {
    const value = await loadSwingMinuteBars(env, '8932', T_8932, sink)
    return { value, diag: sink.current! }
  } finally {
    globalThis.fetch = originalFetch
    Date.now = originalNow
  }
}

test('#729 T1 8932 delayed open: proven leading minutes omit research (vol=0 & vol>0) and keep OR 39.7/37.0', async () => {
  const m = (hhmm: string) => Date.parse(`${T_8932}T${hhmm}:00+08:00`)
  for (const researchVol of [0, 50]) {
    const { value, diag } = await load8932(0, researchVol)
    assert.equal(value.source, 'streaming_start_label')
    assert.deepEqual(value.provenNoTradeMinutes, [m('09:00'), m('09:01')])
    assert.equal(value.bars.some((b) => b.startMs === m('09:00') || b.startMs === m('09:01')), false)
    const bar0903 = value.bars.find((b) => b.startMs === m('09:03'))
    assert.deepEqual(bar0903, { startMs: m('09:03'), open: 38.25, high: 38.25, low: 38.25, close: 38.25, volume: 0 })
    assert.equal(diag.research_n, null, `research must not be read when proof ok (researchVol=${researchVol})`)
    assert.deepEqual(diag.patched_minutes_research, [])
    assert.equal(diag.no_trade_leading_n, 2)
    assert.equal(diag.filled_no_trade_minutes, 1)
    assert.equal(diag.fill_rejected_reason, null)
    assert.deepEqual(openingRangeFromBars(value.bars, T_8932, value.provenNoTradeMinutes), { high: 39.7, low: 37.0 })
  }
})

test('#729 T2 8932 delayed open with volume mismatch (+1): leading minutes fall back to research', async () => {
  const pos = await load8932(1, 50)
  assert.equal(pos.diag.fill_rejected_reason, 'volume_mismatch')
  assert.equal(pos.diag.no_trade_leading_n, 0)
  assert.deepEqual(pos.value.provenNoTradeMinutes, [])
  assert.deepEqual(pos.diag.patched_minutes_research, ['09:00', '09:01', '09:03'])
  assert.deepEqual(openingRangeFromBars(pos.value.bars, T_8932, pos.value.provenNoTradeMinutes), { high: 39.9, low: 37.0 })

  const zero = await load8932(1, 0)
  assert.equal(zero.diag.fill_rejected_reason, 'volume_mismatch')
  assert.equal(zero.diag.no_trade_leading_n, 0)
  assert.deepEqual(zero.value.provenNoTradeMinutes, [])
  assert.deepEqual(zero.diag.patched_minutes_research, [])
  assert.equal(zero.diag.patched_zero_volume_n, 0)
  assert.equal(zero.diag.unpatched_n, 3)
  assert.equal(openingRangeFromBars(zero.value.bars, T_8932, zero.value.provenNoTradeMinutes), null)
})

// #875 SPEC v2: trailing zero-volume flat research bars after first trade are kept and patch after_last_trade_unproven.
const T_2912 = '2026-12-22'
const m2912 = (hhmm: string) => Date.parse(`${T_2912}T${hhmm}:00+08:00`)

function build2912Fixture(trailing0924: { open: number; high: number; low: number; close: number; volume: number | null }) {
  // Replay 2026-12-22 2912 09:25: 10 traded stream minutes up to 09:23; interior gaps proven flat; 09:24 unproven trailing.
  const tradedSpecs: Array<[string, number, number, number, number, number]> = [
    ['09:00', 201.5, 202.5, 201.0, 202.0, 18],
    ['09:02', 202.0, 202.5, 201.5, 202.0, 9],
    ['09:05', 202.0, 202.0, 201.5, 201.5, 7],
    ['09:08', 201.5, 202.0, 201.5, 202.0, 11],
    ['09:11', 202.0, 202.0, 201.5, 201.5, 6],
    ['09:14', 201.5, 202.0, 201.5, 202.0, 12],
    ['09:16', 202.0, 202.0, 201.5, 201.5, 5],
    ['09:19', 201.5, 202.0, 201.5, 202.0, 8],
    ['09:21', 202.0, 202.5, 202.0, 202.0, 14],
    ['09:23', 202.0, 202.0, 201.5, 201.5, 10],
  ]
  const stream = tradedSpecs.map(([hhmm, open, high, low, close, volume]) => ({
    ts: `${T_2912}T${hhmm}:00+08:00`, open, high, low, close, volume, session_epoch: 1,
  }))
  const tradedByStart = new Map(tradedSpecs.map(([hhmm, open, high, low, close, volume]) => [
    m2912(hhmm), { open, high, low, close, volume },
  ]))
  // Research returns all 25 minutes (SDK end-labelled 09:01..09:25): traded minutes + flat 0-vol minutes.
  const research: Array<{ ts: string; open: number; high: number; low: number; close: number; volume: number | null }> = []
  let prevClose = 202.0
  for (let i = 0; i < 25; i += 1) {
    const startMs = m2912('09:00') + i * 60_000
    const endIso = new Date(startMs + 60_000).toISOString()
    if (startMs === m2912('09:24')) {
      research.push({ ts: endIso, ...trailing0924 })
    } else {
      const t = tradedByStart.get(startMs)
      if (t) {
        research.push({ ts: endIso, ...t })
        prevClose = t.close
      } else {
        research.push({ ts: endIso, open: prevClose, high: prevClose, low: prevClose, close: prevClose, volume: 0 })
      }
    }
  }
  const totalVol = stream.reduce((s, r) => s + r.volume, 0)
  const continuity2912 = {
    subscribed_at: `${T_2912}T08:55:00.000+08:00`, subscription_epoch: 1, subscription_generation: 'p1:1:1',
    session_epoch: 1, process_instance: 'p1', stream_live: true,
    last_tick_total_volume: totalVol, last_tick_ts: `${T_2912}T09:23:42+08:00`, last_tick_epoch: 1,
    last_callback_at: `${T_2912}T09:25:15.000+08:00`, last_callback_epoch: 1,
    pending_volume: 0, pending_bars: 0, truncated_bars: 0,
    snapshot_at: `${T_2912}T09:25:18.000+08:00`, completed_before: `${T_2912}T09:25:00+08:00`, restored: null,
  }
  return { stream, research, continuity2912 }
}

async function load2912(
  streamResp: { data?: unknown[]; status?: number; subscribedAt?: string; continuity?: Record<string, unknown> },
  researchRowsData: unknown[],
) {
  const cache = new Map<string, string>()
  const env = {
    SHIOAJI_PROXY_URL: PROXY,
    S12_RESEARCH_KBARS_URL: RESEARCH,
    PROXY_SERVICE_TOKEN: 'test-token',
    KV: { get: async (k: string) => cache.get(k) ?? null, put: async (k: string, v: string) => { cache.set(k, v) } },
  } as unknown as Parameters<typeof loadSwingMinuteBars>[0]
  const originalFetch = globalThis.fetch, originalNow = Date.now
  const sink: { current: SwingBarDiagnostics | null } = { current: null }
  Date.now = () => Date.parse(`${T_2912}T09:25:18+08:00`)
  globalThis.fetch = async (input) => {
    const origin = new URL(String(input)).origin
    if (origin === new URL(PROXY).origin) {
      if (streamResp.status) return new Response('down', { status: streamResp.status })
      return Response.json({
        data: streamResp.data ?? [],
        subscribed_at: streamResp.subscribedAt ?? `${T_2912}T08:55:00.000+08:00`,
        ...(streamResp.continuity ? { tick_continuity: streamResp.continuity } : {}),
      })
    }
    if (origin === new URL(RESEARCH).origin) {
      return Response.json({ data: researchRowsData })
    }
    throw new Error('unexpected_url')
  }
  try {
    const value = await loadSwingMinuteBars(env, '2912', T_2912, sink)
    return { value, diag: sink.current! }
  } finally {
    globalThis.fetch = originalFetch
    Date.now = originalNow
  }
}

test('#875 replay 12/22 2912 09:25: trailing 0-vol flat research bar patches 09:24 and yields bars=true', async () => {
  const { stream, research, continuity2912 } = build2912Fixture({ open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: 0 })
  const { value, diag } = await load2912({ data: stream, continuity: continuity2912 }, research)
  assert.equal(value.source, 'streaming_start_label')
  assert.equal(diag.fill_rejected_reason, 'after_last_trade_unproven')
  assert.equal(diag.filled_no_trade_minutes, 14)
  assert.deepEqual(diag.patched_minutes_research, ['09:24'])
  assert.equal(diag.patched_n, 1)
  assert.equal(diag.patched_zero_volume_n, 1)
  assert.equal(diag.unpatched_n, 0)
  assert.deepEqual(value.bars.find((b) => b.startMs === m2912('09:24')), {
    startMs: m2912('09:24'), open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: 0,
  })
  const benchmarkBars = Array.from({ length: 25 }, (_, i) => ({
    startMs: m2912('09:00') + i * 60_000, open: 195, high: 195, low: 195, close: 195, volume: 500,
  }))
  const decision = assessSwingEntry({
    tradeDate: T_2912, nowMs: Date.parse(`${T_2912}T09:25:18+08:00`), label: 'start',
    bars: value.bars, benchmarkBars,
    previousClose: 200, benchmarkPreviousClose: 195,
    benchmarkPriorCloses: [{ date: '2026-12-21', close: 195 }], previousSession: '2026-12-21',
    quote: { price: 201.5, observedAtMs: Date.parse(`${T_2912}T09:25:15+08:00`) },
    limitUp: 220, maxBuyPrice: 205, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    provenNoTradeMinutes: value.provenNoTradeMinutes, quoteMaxAgeMs: 60_000, entryDeadlineMs: Date.parse(`${T_2912}T13:20:00+08:00`),
  })
  assert.equal(decision.conditions?.bars, true)
  assert.deepEqual(openingRangeFromBars(value.bars, T_2912, value.provenNoTradeMinutes), { high: 202.5, low: 201.0 })
})

test('#875 0-vol research bar with price mismatch, non-flat OHLC, or invalid volume is dropped and stays unpatched', async () => {
  const badBars = [
    { open: 203.0, high: 203.0, low: 203.0, close: 203.0, volume: 0 }, // flat but != prevClose (201.5)
    { open: 201.5, high: 202.0, low: 201.5, close: 201.5, volume: 0 }, // non-flat OHLC with vol=0
    { open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: -1 }, // negative volume at matching price
    { open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: null }, // non-finite volume at matching price
  ]
  for (const bad of badBars) {
    const { stream, research, continuity2912 } = build2912Fixture(bad)
    const { value, diag } = await load2912({ data: stream, continuity: continuity2912 }, research)
    assert.equal(diag.patched_n, 0)
    assert.equal(diag.patched_zero_volume_n, 0)
    assert.equal(diag.unpatched_n, 1)
    assert.equal(value.bars.some((b) => b.startMs === m2912('09:24')), false)
    const { missing } = sessionFiveMinuteBlocks(value.bars, value.provenNoTradeMinutes, m2912('09:00'), m2912('09:25'))
    assert.deepEqual(missing, [m2912('09:24')])
  }
})

test('#875 whole-day research path keeps intraday 0-vol flat bars and completes 5m blocks while OR15 uses traded bars only', async () => {
  const { research } = build2912Fixture({ open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: 0 })
  const { value, diag } = await load2912({ status: 503 }, research)
  assert.equal(value.source, 'research_start_label')
  assert.equal(diag.used, 'research')
  assert.equal(diag.patched_n, 0)
  assert.equal(diag.patched_zero_volume_n, 0)
  assert.equal(value.bars.length, 25)
  assert.equal(value.bars.filter((b) => b.volume === 0).length, 15)
  const { missing, blocks } = sessionFiveMinuteBlocks(value.bars, value.provenNoTradeMinutes, m2912('09:00'), m2912('09:25'))
  assert.deepEqual(missing, [])
  assert.equal(blocks.length, 5)
  assert.ok(blocks.every((b) => b.bars.length === 5))
  assert.deepEqual(openingRangeFromBars(value.bars, T_2912), { high: 202.5, low: 201.0 })
})
