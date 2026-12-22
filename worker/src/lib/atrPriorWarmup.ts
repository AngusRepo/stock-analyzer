import type { Bindings } from '../types'
import type { SwingMinute } from './paperSwingPolicy'
import { loadOr15ResearchSessionBars, loadAtrTickWarmupBars } from './s12RuntimeBars'
import { loadMarketPriceHistoryBySymbols } from './stockIdentityMarketBridge'
import { scopedPaperAccountId } from './paperExecutionScope'

export const ATR_PRIOR_WARMUP_BLOCKS = 4 as const
export const ATR_PRIOR_WARMUP_MINUTES = ATR_PRIOR_WARMUP_BLOCKS * 5 + 1
export const ATR_PRIOR_WARMUP_KV_PREFIX = 'paper:atr5-prior:v4' as const
export const ATR_PRIOR_WARMUP_TTL_SECONDS = 86_400

const MIN = 60_000
const ISOLATE_MEMO_MAX_ENTRIES = 512

export type AtrPriorWarmupSource = 'research_kbars' | 'shioaji_ticks'

export type AtrPriorWarmupBlock = {
  /** True Range adjusted to today's reference price basis (TR * reference / rawClose). */
  tr: number
}

export type AtrPriorWarmup = {
  /** Previous session's contiguous tail of 1..4 five-minute blocks (up to 13:05..13:20), oldest to newest. */
  blocks: AtrPriorWarmupBlock[]
  source: AtrPriorWarmupSource
  rawClose: number
  previousSession: string
}

type CachedAtrPriorWarmup = {
  version: 4
  previousSession: string
  source: AtrPriorWarmupSource
  rawClose: number
  blockCount: number
  minutes: SwingMinute[]
}

const isolateMemo = new Map<string, CachedAtrPriorWarmup>()
const scopedMemoByKv = new WeakMap<object, Map<string, CachedAtrPriorWarmup>>()

function positive(x: unknown): x is number {
  return typeof x === 'number' && Number.isFinite(x) && x > 0
}

function memoStoreForEnv(env: Bindings): Map<string, CachedAtrPriorWarmup> {
  if (scopedPaperAccountId() != null && env.KV && typeof env.KV === 'object') {
    let store = scopedMemoByKv.get(env.KV as object)
    if (!store) {
      store = new Map<string, CachedAtrPriorWarmup>()
      scopedMemoByKv.set(env.KV as object, store)
    }
    return store
  }
  return isolateMemo
}

function setMemoEntry(store: Map<string, CachedAtrPriorWarmup>, key: string, entry: CachedAtrPriorWarmup): void {
  if (store.size >= ISOLATE_MEMO_MAX_ENTRIES && !store.has(key)) {
    const oldest = store.keys().next().value
    if (oldest !== undefined) store.delete(oldest)
  }
  store.set(key, entry)
}

/** Clear per-isolate prior-warmup memo (intended for test isolation). */
export function clearAtrPriorWarmupMemo(): void {
  isolateMemo.clear()
}

function validMinuteBar(bar: unknown): bar is SwingMinute {
  if (!bar || typeof bar !== 'object') return false
  const b = bar as SwingMinute
  return typeof b.startMs === 'number' && Number.isFinite(b.startMs)
    && positive(b.open) && positive(b.high) && positive(b.low) && positive(b.close)
    && typeof b.volume === 'number' && Number.isFinite(b.volume) && b.volume >= 0
    && b.low <= Math.min(b.open, b.close)
    && b.high >= Math.max(b.open, b.close)
}

/**
 * Extract the exact contiguous tail of start-labelled minutes [13:25 - (5*N+1)m .. 13:24]
 * needed to build N previous-session 5-minute TR blocks (default N=4 -> 13:04..13:24, 21 minutes).
 * Closing auction minutes (>= 13:25) are always excluded.
 */
export function extractAtrPriorMinutes(
  bars: readonly SwingMinute[],
  previousSession: string,
  blockCount: number = ATR_PRIOR_WARMUP_BLOCKS,
): SwingMinute[] | undefined {
  if (!Number.isSafeInteger(blockCount) || blockCount < 1 || blockCount > ATR_PRIOR_WARMUP_BLOCKS) return undefined
  const end = Date.parse(`${previousSession}T13:25:00+08:00`)
  if (!Number.isFinite(end)) return undefined
  const byTime = new Map<number, SwingMinute>()
  for (const bar of bars) {
    if (bar && typeof bar.startMs === 'number') byTime.set(bar.startMs, bar)
  }
  const needed = 5 * blockCount + 1
  const firstStart = end - needed * MIN
  const minutes: SwingMinute[] = []
  for (let i = 0; i < needed; i += 1) {
    const bar = byTime.get(firstStart + i * MIN)
    if (!validMinuteBar(bar)) return undefined
    minutes.push({
      startMs: bar.startMs,
      open: bar.open,
      high: bar.high,
      low: bar.low,
      close: bar.close,
      volume: bar.volume,
    })
  }
  return minutes
}

/**
 * Extract the longest contiguous usable tail of start-labelled minutes [13:25 - (5*N+1)m .. 13:24]
 * up to maxBlocks (default 4). Returns undefined if not even 1 contiguous tail block (13:19..13:24) is valid.
 * Closing auction minutes (>= 13:25) are always excluded.
 */
export function extractMaxAtrPriorMinutes(
  bars: readonly SwingMinute[],
  previousSession: string,
  maxBlocks: number = ATR_PRIOR_WARMUP_BLOCKS,
): { blockCount: number; minutes: SwingMinute[] } | undefined {
  if (!Number.isSafeInteger(maxBlocks) || maxBlocks < 1 || maxBlocks > ATR_PRIOR_WARMUP_BLOCKS) return undefined
  const end = Date.parse(`${previousSession}T13:25:00+08:00`)
  if (!Number.isFinite(end)) return undefined
  const byTime = new Map<number, SwingMinute>()
  for (const bar of bars) {
    if (bar && typeof bar.startMs === 'number') byTime.set(bar.startMs, bar)
  }
  let bestBlockCount = 0
  for (let blockCount = 1; blockCount <= maxBlocks; blockCount += 1) {
    const needed = 5 * blockCount + 1
    const firstStart = end - needed * MIN
    const prevNeeded = blockCount === 1 ? 0 : 5 * (blockCount - 1) + 1
    const checkCount = needed - prevNeeded
    let ok = true
    for (let i = 0; i < checkCount; i += 1) {
      if (!validMinuteBar(byTime.get(firstStart + i * MIN))) {
        ok = false
        break
      }
    }
    if (!ok) break
    bestBlockCount = blockCount
  }
  if (bestBlockCount === 0) return undefined
  const minutes = extractAtrPriorMinutes(bars, previousSession, bestBlockCount)
  if (!minutes) return undefined
  return { blockCount: bestBlockCount, minutes }
}

/**
 * Single owner of previous-session 5-minute block TR math, scaled to today's reference price basis.
 * Each block's TR uses the preceding block's final minute close (seed minute 13:04 close for block 0).
 */
export function computeAtrPriorBlocks(
  bars: readonly SwingMinute[],
  previousSession: string,
  rawClose: number,
  reference: number,
  blockCount: number = ATR_PRIOR_WARMUP_BLOCKS,
): AtrPriorWarmupBlock[] | undefined {
  if (!positive(rawClose) || !positive(reference)) return undefined
  const minutes = extractAtrPriorMinutes(bars, previousSession, blockCount)
  if (!minutes) return undefined
  const blocks: AtrPriorWarmupBlock[] = []
  let prev = minutes[0].close
  for (let b = 0; b < blockCount; b += 1) {
    const slice = minutes.slice(1 + b * 5, 1 + (b + 1) * 5)
    const high = Math.max(...slice.map(m => m.high))
    const low = Math.min(...slice.map(m => m.low))
    if (high < low) return undefined
    const tr = Math.max(high - low, Math.abs(high - prev), Math.abs(low - prev)) * reference / rawClose
    if (!Number.isFinite(tr) || tr < 0) return undefined
    blocks.push({ tr })
    prev = slice[4].close
  }
  return blocks
}

export function buildAtrPriorWarmupFromBars(
  bars: readonly SwingMinute[],
  previousSession: string,
  rawClose: number,
  reference: number,
  source: AtrPriorWarmupSource,
  blockCount: number = ATR_PRIOR_WARMUP_BLOCKS,
): AtrPriorWarmup | undefined {
  const blocks = computeAtrPriorBlocks(bars, previousSession, rawClose, reference, blockCount)
  if (!blocks) return undefined
  return { blocks, source, rawClose, previousSession }
}

/** Build a typed AtrPriorWarmup from explicit TR values (oldest to newest) for unit tests. */
export function atrPriorWarmupFromTrs(
  trs: readonly number[],
  source: AtrPriorWarmupSource = 'research_kbars',
  previousSession: string = '2026-10-01',
  rawClose: number = 100,
): AtrPriorWarmup {
  return {
    blocks: trs.map(tr => ({ tr })),
    source,
    rawClose,
    previousSession,
  }
}

function parseCachedEntry(raw: string, previousSession: string): CachedAtrPriorWarmup | null {
  try {
    const parsed = JSON.parse(raw) as Partial<CachedAtrPriorWarmup> | null
    if (!parsed || typeof parsed !== 'object') return null
    if (parsed.version !== 4 || parsed.previousSession !== previousSession) return null
    if (parsed.source !== 'research_kbars' && parsed.source !== 'shioaji_ticks') return null
    if (!positive(parsed.rawClose) || !Array.isArray(parsed.minutes)) return null
    const inferredBlocks = (parsed.minutes.length - 1) / 5
    if (!Number.isSafeInteger(inferredBlocks) || inferredBlocks < 1 || inferredBlocks > ATR_PRIOR_WARMUP_BLOCKS) {
      return null
    }
    if (parsed.blockCount !== undefined && parsed.blockCount !== inferredBlocks) {
      return null
    }
    const minutes = extractAtrPriorMinutes(parsed.minutes, previousSession, inferredBlocks)
    if (!minutes) return null
    return {
      version: 4,
      previousSession,
      source: parsed.source,
      rawClose: parsed.rawClose,
      blockCount: inferredBlocks,
      minutes,
    }
  } catch {
    return null
  }
}

function materialize(entry: CachedAtrPriorWarmup, reference: number): AtrPriorWarmup {
  const blocks = computeAtrPriorBlocks(entry.minutes, entry.previousSession, entry.rawClose, reference, entry.blockCount)
  if (!blocks) throw new Error(`atr_prior_warmup_compute_failed:${entry.previousSession}`)
  return {
    blocks,
    source: entry.source,
    rawClose: entry.rawClose,
    previousSession: entry.previousSession,
  }
}

/**
 * Single owner loader for previous-session ATR5 warmup (up to last 4 five-minute blocks, 13:04..13:24; SPEC v1.2).
 * Accepts neededBlocks = max(0, 5 - k) (clamped to >= 1 when 0): uses the longest contiguous usable tail from
 * research kbars directly whenever it has >= neededBlocks, falling back to tick warmup (blocks=requiredBlocks) only when
 * research tail is insufficient. Shorter tails are cached with blockCount and upgraded if a later call needs more.
 */
export async function loadAtrPriorWarmup(
  env: Bindings,
  symbol: string,
  previousSession: string,
  reference: number,
  neededBlocks: number = ATR_PRIOR_WARMUP_BLOCKS,
): Promise<AtrPriorWarmup> {
  if (!previousSession || !Number.isFinite(Date.parse(`${previousSession}T13:25:00+08:00`))) {
    throw new Error('atr_prior_warmup_invalid_session')
  }
  if (!positive(reference)) {
    throw new Error('atr_prior_warmup_invalid_reference')
  }
  if (!Number.isSafeInteger(neededBlocks) || neededBlocks < 0 || neededBlocks > ATR_PRIOR_WARMUP_BLOCKS) {
    throw new Error('atr_prior_warmup_invalid_blocks')
  }
  const requiredBlocks = Math.max(1, neededBlocks)
  const key = `${ATR_PRIOR_WARMUP_KV_PREFIX}:${previousSession}:${symbol}`
  const memo = memoStoreForEnv(env)
  const memoHit = memo.get(key)
  if (memoHit && memoHit.blockCount >= requiredBlocks) {
    return materialize(memoHit, reference)
  }

  let existingCached: CachedAtrPriorWarmup | null = memoHit ?? null
  const cachedRaw = await env.KV.get(key).catch(() => null)
  if (cachedRaw) {
    const parsed = parseCachedEntry(cachedRaw, previousSession)
    if (parsed) {
      if (!existingCached || parsed.blockCount > existingCached.blockCount) {
        existingCached = parsed
        setMemoEntry(memo, key, parsed)
      }
      if (parsed.blockCount >= requiredBlocks) {
        return materialize(parsed, reference)
      }
    }
  }

  let extracted: { blockCount: number; minutes: SwingMinute[] } | undefined
  let source: AtrPriorWarmupSource = 'research_kbars'
  let researchError: unknown = null
  try {
    const history = await loadOr15ResearchSessionBars(env, symbol, previousSession)
    const candidate = extractMaxAtrPriorMinutes(history, previousSession, ATR_PRIOR_WARMUP_BLOCKS)
    if (candidate && candidate.blockCount >= requiredBlocks) {
      extracted = candidate
    }
  } catch (error) {
    researchError = error
  }

  if (!extracted) {
    const tickBars = await loadAtrTickWarmupBars(
      env,
      symbol,
      previousSession,
      requiredBlocks,
      requiredBlocks,
    )
    const candidate = extractMaxAtrPriorMinutes(tickBars, previousSession, ATR_PRIOR_WARMUP_BLOCKS)
    if (!candidate || candidate.blockCount < requiredBlocks) {
      throw researchError instanceof Error ? researchError : new Error('atr_prior_warmup_minutes_incomplete')
    }
    extracted = candidate
    source = 'shioaji_ticks'
  }

  let rawClose = existingCached && positive(existingCached.rawClose) ? existingCached.rawClose : NaN
  if (!positive(rawClose)) {
    const priorRows = await loadMarketPriceHistoryBySymbols(env, [symbol], {
      onOrBeforeDate: previousSession,
      rowsPerSymbol: 1,
      requireQuerySuccess: true,
    })
    rawClose = Number(priorRows.find(r => r.date === previousSession)?.close)
    if (!positive(rawClose)) {
      throw new Error(`atr_prior_warmup_raw_close_missing:${previousSession}:${symbol}`)
    }
  }

  const entry: CachedAtrPriorWarmup = {
    version: 4,
    previousSession,
    source,
    rawClose,
    blockCount: extracted.blockCount,
    minutes: extracted.minutes,
  }
  const result = materialize(entry, reference)
  setMemoEntry(memo, key, entry)
  await env.KV.put(key, JSON.stringify(entry), { expirationTtl: ATR_PRIOR_WARMUP_TTL_SECONDS }).catch(() => {
    console.warn('[ATR] prior-warmup cache unavailable; using verified broker bars')
  })
  return result
}
