/**
 * 進場卡控 09:00–13:30 分時堆疊長條圖 view-model（/api/paper/gate-calibration intraday）。
 *
 * 驗證 D2 不變式：
 *   1. 每一格與盤外三組（before / after / unknown）：total === filled + deferred + blocked + skipped。
 *   2. 18 格 + 盤外三組逐項加總 === 頂層 filled_events / deferred_events / blocked_events / skipped_events。
 *   3. 18 格 + 盤外三組 total 總和 === 頂層 total_events。
 * 任一不變式不成立回 state='inconsistent'，不畫誤導的圖；Worker 尚未提供 intraday 或 schema_version 不認得回 state='absent'。
 */
import type { PaperGateIntradayBucket, PaperGateIntradayCounts } from './api'

export const GATE_INTRADAY_SCHEMA_VERSION = 'paper-gate-intraday-v1' as const
export const GATE_INTRADAY_BUCKET_COUNT = 18
export const GATE_INTRADAY_BUCKET_MINUTES = 15

export type GateIntradayState = 'ready' | 'absent' | 'inconsistent'

export interface GateIntradayOutside {
  before: PaperGateIntradayCounts
  after: PaperGateIntradayCounts
  unknown: PaperGateIntradayCounts
}

export interface GateIntradayView {
  state: GateIntradayState
  buckets: PaperGateIntradayBucket[]
  outside: GateIntradayOutside
  maxTotal: number
}

export interface GateIntradayBarSegment {
  key: 'deferred' | 'blocked' | 'filled' | 'skipped'
  y: number
  height: number
}

function emptyCounts(): PaperGateIntradayCounts {
  return { filled: 0, deferred: 0, blocked: 0, skipped: 0, total: 0 }
}

function emptyOutside(): GateIntradayOutside {
  return { before: emptyCounts(), after: emptyCounts(), unknown: emptyCounts() }
}

function nonNegInt(value: unknown): number | null {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0) return null
  return value
}

function parseCounts(raw: unknown): PaperGateIntradayCounts | null {
  if (!raw || typeof raw !== 'object') return null
  const r = raw as Record<string, unknown>
  const filled = nonNegInt(r.filled)
  const deferred = nonNegInt(r.deferred)
  const blocked = nonNegInt(r.blocked)
  const skipped = nonNegInt(r.skipped)
  const total = nonNegInt(r.total)
  if (filled == null || deferred == null || blocked == null || skipped == null || total == null) return null
  if (total !== filled + deferred + blocked + skipped) return null
  return { filled, deferred, blocked, skipped, total }
}

export function gateIntradayView(data: any): GateIntradayView {
  const intraday = data?.intraday
  if (intraday == null || typeof intraday !== 'object') {
    return { state: 'absent', buckets: [], outside: emptyOutside(), maxTotal: 0 }
  }
  if (intraday.schema_version !== GATE_INTRADAY_SCHEMA_VERSION) {
    return { state: 'absent', buckets: [], outside: emptyOutside(), maxTotal: 0 }
  }

  const invalid = (): GateIntradayView => ({ state: 'inconsistent', buckets: [], outside: emptyOutside(), maxTotal: 0 })

  if (intraday.bucket_minutes !== GATE_INTRADAY_BUCKET_MINUTES) return invalid()
  if (!Array.isArray(intraday.buckets) || intraday.buckets.length !== GATE_INTRADAY_BUCKET_COUNT) return invalid()
  if (!intraday.outside_session || typeof intraday.outside_session !== 'object') return invalid()

  const topFilled = nonNegInt(data?.filled_events)
  const topDeferred = nonNegInt(data?.deferred_events)
  const topBlocked = nonNegInt(data?.blocked_events)
  const topSkipped = nonNegInt(data?.skipped_events)
  const topTotal = nonNegInt(data?.total_events)
  if (topFilled == null || topDeferred == null || topBlocked == null || topSkipped == null || topTotal == null) {
    return invalid()
  }

  const buckets: PaperGateIntradayBucket[] = []
  for (const rawBucket of intraday.buckets) {
    if (!rawBucket || typeof rawBucket !== 'object') return invalid()
    const start = (rawBucket as Record<string, unknown>).start
    const end = (rawBucket as Record<string, unknown>).end
    if (typeof start !== 'string' || typeof end !== 'string' || !start || !end) return invalid()
    const counts = parseCounts(rawBucket)
    if (!counts) return invalid()
    buckets.push({ start, end, ...counts })
  }

  const before = parseCounts(intraday.outside_session.before)
  const after = parseCounts(intraday.outside_session.after)
  const unknown = parseCounts(intraday.outside_session.unknown)
  if (!before || !after || !unknown) return invalid()

  const allGroups: PaperGateIntradayCounts[] = [...buckets, before, after, unknown]
  let sumFilled = 0
  let sumDeferred = 0
  let sumBlocked = 0
  let sumSkipped = 0
  let sumTotal = 0
  for (const g of allGroups) {
    sumFilled += g.filled
    sumDeferred += g.deferred
    sumBlocked += g.blocked
    sumSkipped += g.skipped
    sumTotal += g.total
  }

  if (
    sumFilled !== topFilled ||
    sumDeferred !== topDeferred ||
    sumBlocked !== topBlocked ||
    sumSkipped !== topSkipped ||
    sumTotal !== topTotal
  ) {
    return invalid()
  }

  const maxTotal = buckets.reduce((max, b) => Math.max(max, b.total), 0)
  return {
    state: 'ready',
    buckets,
    outside: { before, after, unknown },
    maxTotal,
  }
}

/**
 * 單根堆疊長條由下而上座標：等待 (deferred) → 擋單 (blocked) → 成交 (filled，有值至少 3px) → 略過 (skipped，最上層，Wei W2)。
 */
export function computeIntradayBarSegments(
  bucket: PaperGateIntradayCounts,
  maxTotal: number,
  baselineY: number,
  plotHeight: number,
): GateIntradayBarSegment[] {
  if (maxTotal <= 0 || bucket.total <= 0) return []
  const minFilledPx = 3
  const hFilled = bucket.filled > 0 ? Math.min(plotHeight, Math.max(minFilledPx, Math.round((bucket.filled / maxTotal) * plotHeight))) : 0
  let hDeferred = bucket.deferred > 0 ? Math.round((bucket.deferred / maxTotal) * plotHeight) : 0
  let hBlocked = bucket.blocked > 0 ? Math.round((bucket.blocked / maxTotal) * plotHeight) : 0
  let hSkipped = bucket.skipped > 0 ? Math.round((bucket.skipped / maxTotal) * plotHeight) : 0

  // Keep stacked height within plotHeight when filled was boosted to minFilledPx.
  const remaining = Math.max(0, plotHeight - hFilled)
  const nonFilledSum = hDeferred + hBlocked + hSkipped
  if (nonFilledSum > remaining && nonFilledSum > 0) {
    const scale = remaining / nonFilledSum
    hDeferred = Math.floor(hDeferred * scale)
    hBlocked = Math.floor(hBlocked * scale)
    hSkipped = Math.floor(hSkipped * scale)
  }

  const segments: GateIntradayBarSegment[] = []
  let cursorY = baselineY
  const ordered: Array<[GateIntradayBarSegment['key'], number]> = [
    ['deferred', hDeferred],
    ['blocked', hBlocked],
    ['filled', hFilled],
    ['skipped', hSkipped],
  ]
  for (const [key, height] of ordered) {
    if (height <= 0) continue
    cursorY -= height
    segments.push({ key, y: cursorY, height })
  }
  return segments
}

export function formatIntradayBucketTitle(bucket: PaperGateIntradayBucket): string {
  return `${bucket.start}–${bucket.end} 成交 ${bucket.filled} · 等待 ${bucket.deferred} · 擋單 ${bucket.blocked} · 略過 ${bucket.skipped}`
}
