import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  GATE_INTRADAY_BUCKET_COUNT,
  GATE_INTRADAY_SCHEMA_VERSION,
  computeIntradayBarSegments,
  formatIntradayBucketTitle,
  gateIntradayView,
} from './gateIntradayView'

function makeEmptyBuckets() {
  return Array.from({ length: GATE_INTRADAY_BUCKET_COUNT }, (_, idx) => {
    const startMin = 9 * 60 + idx * 15
    const endMin = startMin + 15
    const fmt = (m: number) => `${String(Math.floor(m / 60)).padStart(2, '0')}:${String(m % 60).padStart(2, '0')}`
    return { start: fmt(startMin), end: fmt(endMin), filled: 0, deferred: 0, blocked: 0, skipped: 0, total: 0 }
  })
}

function makePayload(overrides?: {
  bucketOverrides?: Record<number, Partial<{ filled: number; deferred: number; blocked: number; skipped: number; total: number }>>
  before?: Partial<{ filled: number; deferred: number; blocked: number; skipped: number; total: number }>
  after?: Partial<{ filled: number; deferred: number; blocked: number; skipped: number; total: number }>
  unknown?: Partial<{ filled: number; deferred: number; blocked: number; skipped: number; total: number }>
}) {
  const buckets = makeEmptyBuckets()
  for (const [idxStr, patch] of Object.entries(overrides?.bucketOverrides ?? {})) {
    const b = buckets[Number(idxStr)]
    Object.assign(b, patch)
    if (patch.total === undefined) b.total = b.filled + b.deferred + b.blocked + b.skipped
  }
  const makeOutside = (p?: Partial<{ filled: number; deferred: number; blocked: number; skipped: number; total: number }>) => {
    const g = { filled: 0, deferred: 0, blocked: 0, skipped: 0, total: 0, ...p }
    if (p?.total === undefined) g.total = g.filled + g.deferred + g.blocked + g.skipped
    return g
  }
  const outside_session = {
    before: makeOutside(overrides?.before),
    after: makeOutside(overrides?.after),
    unknown: makeOutside(overrides?.unknown),
  }
  const all = [...buckets, outside_session.before, outside_session.after, outside_session.unknown]
  const sum = (k: 'filled' | 'deferred' | 'blocked' | 'skipped' | 'total') => all.reduce((a, g) => a + g[k], 0)
  return {
    status: 'success' as const,
    days: 7,
    window_start: '2026-11-19',
    window_end: '2026-11-25',
    denominator_definition: 'test',
    filled_events: sum('filled'),
    deferred_events: sum('deferred'),
    blocked_events: sum('blocked'),
    skipped_events: sum('skipped'),
    total_events: sum('total'),
    cancelled_events: 0,
    rows: [],
    intraday: {
      schema_version: GATE_INTRADAY_SCHEMA_VERSION,
      timezone: 'Asia/Taipei',
      bucket_minutes: 15,
      session_start: '09:00',
      session_end: '13:30',
      time_basis: 'test',
      buckets,
      outside_session,
    },
  }
}

test('gateIntradayView: ready state computes maxTotal and preserves outside_session', () => {
  const payload = makePayload({
    bucketOverrides: {
      1: { filled: 1, deferred: 4, blocked: 3, skipped: 0 },
      4: { filled: 0, deferred: 0, blocked: 0, skipped: 2 },
    },
    before: { filled: 1 },
    after: { skipped: 1 },
  })
  const view = gateIntradayView(payload)
  assert.equal(view.state, 'ready')
  assert.equal(view.buckets.length, 18)
  assert.equal(view.maxTotal, 8)
  assert.equal(view.outside.before.total, 1)
  assert.equal(view.outside.after.total, 1)
  assert.equal(view.outside.unknown.total, 0)
})

test('gateIntradayView: absent when intraday missing or unknown schema_version', () => {
  const base = makePayload()
  const { intraday: _omit, ...withoutIntraday } = base
  assert.equal(gateIntradayView(withoutIntraday).state, 'absent')
  assert.equal(gateIntradayView(undefined).state, 'absent')
  assert.equal(
    gateIntradayView({ ...base, intraday: { ...base.intraday, schema_version: 'paper-gate-intraday-v99' } }).state,
    'absent',
  )
})

test('gateIntradayView: inconsistent when bucket total or outcome sum does not match', () => {
  // 1) Single bucket total !== filled + deferred + blocked + skipped
  const badBucketTotal = makePayload({ bucketOverrides: { 0: { filled: 1, deferred: 2, blocked: 0, skipped: 0, total: 9 } } })
  assert.equal(gateIntradayView(badBucketTotal).state, 'inconsistent')

  // 2) Sum of filled across 18 buckets + outside !== filled_events
  const badFilledSum = makePayload({ bucketOverrides: { 1: { filled: 2, deferred: 3 } } })
  badFilledSum.filled_events = 99
  badFilledSum.total_events = 102
  assert.equal(gateIntradayView(badFilledSum).state, 'inconsistent')

  // 3) Sum of deferred !== deferred_events
  const badDeferredSum = makePayload({ bucketOverrides: { 2: { deferred: 4 } } })
  badDeferredSum.deferred_events = 5
  badDeferredSum.total_events = 5
  assert.equal(gateIntradayView(badDeferredSum).state, 'inconsistent')

  // 4) Wrong bucket count (not 18)
  const badCount = makePayload()
  badCount.intraday.buckets = badCount.intraday.buckets.slice(0, 9)
  assert.equal(gateIntradayView(badCount).state, 'inconsistent')

  // 5) Outside-session total mismatch
  const badOutside = makePayload({ after: { skipped: 2, total: 5 } })
  assert.equal(gateIntradayView(badOutside).state, 'inconsistent')
})

test('gateIntradayView: all-0 buckets return ready with maxTotal=0 (both 0 total and outside-only events)', () => {
  const allZero = makePayload()
  const v0 = gateIntradayView(allZero)
  assert.equal(v0.state, 'ready')
  assert.equal(v0.maxTotal, 0)
  assert.equal(v0.buckets.length, 18)

  const outsideOnly = makePayload({ before: { filled: 1 }, after: { skipped: 2 } })
  const vOut = gateIntradayView(outsideOnly)
  assert.equal(vOut.state, 'ready')
  assert.equal(vOut.maxTotal, 0)
  assert.equal(vOut.outside.before.total, 1)
  assert.equal(vOut.outside.after.total, 2)
})

test('computeIntradayBarSegments stacks deferred -> blocked -> filled (>=3px) -> skipped within plotHeight', () => {
  const segs = computeIntradayBarSegments(
    { filled: 1, deferred: 100, blocked: 80, skipped: 20, total: 201 },
    201,
    88,
    64,
  )
  assert.deepEqual(segs.map((s) => s.key), ['deferred', 'blocked', 'filled', 'skipped'])
  const filled = segs.find((s) => s.key === 'filled')!
  assert.ok(filled.height >= 3, `filled segment must be >= 3px, got ${filled.height}`)
  const totalHeight = segs.reduce((acc, s) => acc + s.height, 0)
  assert.ok(totalHeight <= 64, `stacked height ${totalHeight} must not exceed plotHeight 64`)
  // Bottom-to-top ordering: y decreases as we go up the stack.
  for (let i = 1; i < segs.length; i += 1) {
    assert.ok(segs[i].y < segs[i - 1].y, `segment ${segs[i].key} must sit above ${segs[i - 1].key}`)
  }
  assert.equal(
    formatIntradayBucketTitle({ start: '09:15', end: '09:30', filled: 1, deferred: 4, blocked: 3, skipped: 2, total: 10 }),
    '09:15–09:30 成交 1 · 等待 4 · 擋單 3 · 略過 2',
  )
})

test('GateIntradayChart source contract: custom SVG (no recharts) wired between total bar and top reasons in BotDashboard', () => {
  const chart = readFileSync(new URL('../components/charts/GateIntradayChart.tsx', import.meta.url), 'utf8')
  const bot = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
  assert.ok(!chart.includes('recharts'), 'GateIntradayChart must be custom SVG without recharts')
  assert.ok(chart.includes('gateIntradayView'), 'GateIntradayChart must validate invariants via gateIntradayView')
  assert.ok(chart.includes('分時資料尚未提供'), 'GateIntradayChart must show absent fallback copy')
  assert.ok(chart.includes('口徑不一致'), 'GateIntradayChart must show inconsistent warning copy')
  assert.ok(chart.includes('盤前') && chart.includes('盤後'), 'GateIntradayChart must display outside-session counts')

  const legendIdx = bot.indexOf('view.buckets.map((bucket)')
  const chartIdx = bot.indexOf('<GateIntradayChart data={data} />')
  const reasonsIdx = bot.indexOf('topRows.map((row, idx)')
  assert.ok(legendIdx > 0 && chartIdx > legendIdx && reasonsIdx > chartIdx,
    `GateIntradayChart must sit between total bar/legend (${legendIdx}) and top-5 reasons (${reasonsIdx}), got ${chartIdx}`)
})
