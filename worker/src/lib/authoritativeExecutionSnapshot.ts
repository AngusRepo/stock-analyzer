import { paperExecutionNow } from './paperExecutionScope'
import { getTwTickSize, normalizeTwLimitPrice, type TwOrderLotType } from './twMarketRules'
import { executionBookTimingAges, twDateAt, type ExecutionBookTimingReceipt } from './executionBookTiming'

export interface AuthoritativeSourceMaxAgeMs {
  boardLot: number
  oddLot: number
  /** board#816 Rule ②: odd-lot stream connection-alive window (ms), from trading:config.position.executionQuoteMaxAgeMs.oddLotConnectionAlive. */
  oddLotConnectionAlive?: number
  /** board#816 SPEC Supplement #2: max Taiwan stock ticks a fresh 10s board-lot trade may lie outside a stale (>10s) odd-lot [bid1, ask1]. */
  oddLotStaleBoardPriceMaxTicks?: number
}

/**
 * Board-lot Shioaji stream heartbeat age ceiling (ms) for `quote_session_static_book` liveness checks.
 * Unchanged by board#816.
 */
export const STREAM_HEARTBEAT_MAX_AGE_MS = 10_000

/**
 * board#816 Rule ②: default odd-lot stream connection-alive window (ms) when not explicitly passed in `sourceMaxAgeMs`.
 * Callers wire `trading:config.position.executionQuoteMaxAgeMs.oddLotConnectionAlive` (default 60_000 ms).
 */
export const ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT = 60_000

/**
 * board#816 Rule ④: odd-lot `symbol_event` source age beyond this short threshold requires explicit Rule ②
 * connection-alive evidence (streamHeartbeatAgeMs within oddLotConnectionAlive); missing/dead connection fails closed.
 */
export const ODD_LOT_SHORT_SOURCE_AGE_MS = 10_000

/**
 * board#816 SPEC Supplement #2: default max Taiwan stock ticks a fresh 10s board-lot trade may lie
 * outside a stale (>10s) odd-lot [bid1, ask1] before execution is blocked. Calibrated via 12/23-12/24 replay.
 */
export const ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT = 5

const TW_TICK_BANDS: ReadonlyArray<readonly [number, number, number]> = [
  [0, 10, 0.01],
  [10, 50, 0.05],
  [50, 100, 0.1],
  [100, 500, 0.5],
  [500, 1000, 1.0],
  [1000, Number.POSITIVE_INFINITY, 5.0],
]

/** Exact Taiwan tick-ladder distance between two positive stock prices across band boundaries. */
export function twPriceTickDistance(priceA: number, priceB: number): number {
  if (!Number.isFinite(priceA) || !Number.isFinite(priceB) || priceA <= 0 || priceB <= 0) return 0
  if (priceA === priceB) return 0
  const lo = Math.min(priceA, priceB)
  const hi = Math.max(priceA, priceB)
  let ticks = 0
  for (const [bandLo, bandHi, step] of TW_TICK_BANDS) {
    const segLo = Math.max(lo, bandLo)
    const segHi = Math.min(hi, bandHi)
    if (segHi > segLo) ticks += (segHi - segLo) / step
  }
  return ticks
}

/** Tick distance from boardPrice to the nearest side of [bid1, ask1] (0 when inside). */
export function oddLotBookBoardDeviationTicks(boardPrice: number, bid1: number, ask1: number): number {
  if (boardPrice >= bid1 && boardPrice <= ask1) return 0
  return boardPrice < bid1 ? twPriceTickDistance(boardPrice, bid1) : twPriceTickDistance(ask1, boardPrice)
}

export interface ExecutionBookObservation {
  source: 'shioaji_hub' | 'finlab_l5'
  lotType: TwOrderLotType
  bid: number | null
  ask: number | null
  bidVolume?: number | null
  askVolume?: number | null
  bidPrices?: number[]
  askPrices?: number[]
  bidVolumes?: number[]
  askVolumes?: number[]
  volumeUnit?: 'lots' | 'shares'
  sourceTime?: string | null
  receivedAt?: string | null
  ageMs?: number | null
  sessionEpoch?: number | null
  streamHeartbeatAgeMs?: number | null
  oddLotConnectionAlive?: boolean | null
  boardTradePrice?: number | null
  boardTradeSourceTime?: string | null
  confirmationMode?: string | null
  timingReceipt?: ExecutionBookTimingReceipt
}

export interface AuthoritativeExecutionSnapshot {
  schemaVersion: 'authoritative_execution_snapshot_v2'
  snapshotId: string
  createdAt: string
  side: 'buy' | 'sell'
  status: 'ready' | 'blocked'
  reason: string
  lotType: TwOrderLotType
  normalizedLimitPrice: number
  tickSize: number
  maxAgeMs: number
  selectedSource: ExecutionBookObservation['source'] | null
  selectedSourceTime: string | null
  selectedReceivedAt: string | null
  sessionEpoch: number | null
  sourceAgreement: 'none' | 'single_source' | 'agreed' | 'disagreed'
  bid: number | null
  ask: number | null
  bidVolume: number | null
  askVolume: number | null
  ageMs: number | null
  disagreementTicks: number | null
  hardMismatch: boolean
  observations: ExecutionBookObservation[]
}

function stableSnapshotId(parts: Array<string | number | null | undefined>): string {
  const text = parts.map((part) => String(part ?? '')).join('|')
  let hash = 0x811c9dc5
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i)
    hash = Math.imul(hash, 0x01000193)
  }
  return `aes-${(hash >>> 0).toString(16).padStart(8, '0')}`
}

function normalizeObservation(
  observation: ExecutionBookObservation,
  nowMs: number,
  sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs,
): ExecutionBookObservation {
  const normalizePrices = (values: number[] | undefined): number[] => (values ?? [])
    .map((value) => positive(value))
    .filter((value): value is number => value != null)
    .slice(0, 5)
  const normalizeVolumes = (values: number[] | undefined): number[] => (values ?? [])
    .map((value) => Number(value))
    .filter((value) => Number.isFinite(value) && value > 0)
    .slice(0, 5)
  // Filter price/volume levels as pairs: dropping one side alone shifts volumes onto the wrong price.
  const normalizeLevels = (prices: number[] | undefined, volumes: number[] | undefined): [number[], number[]] => {
    if (!volumes?.length || !prices?.length) return [normalizePrices(prices), normalizeVolumes(volumes)]
    const levels: Array<[number, number]> = []
    for (let index = 0; index < Math.min(prices.length, volumes.length); index += 1) {
      const price = positive(prices[index])
      const volume = Number(volumes[index])
      if (price != null && Number.isFinite(volume) && volume > 0) levels.push([price, volume])
    }
    const kept = levels.slice(0, 5)
    return [kept.map(([price]) => price), kept.map(([, volume]) => volume)]
  }
  const [bidPrices, bidVolumes] = normalizeLevels(observation.bidPrices, observation.bidVolumes)
  const [askPrices, askVolumes] = normalizeLevels(observation.askPrices, observation.askVolumes)
  const bid = positive(observation.bid) ?? bidPrices[0] ?? null
  const ask = positive(observation.ask) ?? askPrices[0] ?? null
  const bidVolume = positive(observation.bidVolume) ?? bidVolumes[0] ?? null
  const askVolume = positive(observation.askVolume) ?? askVolumes[0] ?? null
  return {
    ...observation,
    bid,
    ask,
    bidVolume,
    askVolume,
    bidPrices: bidPrices.length > 0 ? bidPrices : bid == null ? [] : [bid],
    askPrices: askPrices.length > 0 ? askPrices : ask == null ? [] : [ask],
    bidVolumes: bidVolumes.length > 0 ? bidVolumes : bidVolume == null ? [] : [bidVolume],
    askVolumes: askVolumes.length > 0 ? askVolumes : askVolume == null ? [] : [askVolume],
    volumeUnit: observation.volumeUnit ?? (observation.lotType === 'board_lot' ? 'lots' : 'shares'),
    ageMs: normalizedAge(observation, nowMs, sourceMaxAgeMs),
  }
}

function snapshotBase(input: {
  side: 'buy' | 'sell'
  lotType: TwOrderLotType
  limitPrice: number
  maxAgeMs: number
  nowMs: number
  observations: ExecutionBookObservation[]
  fresh: ExecutionBookObservation[]
}) {
  const selected = [...input.fresh].sort((left, right) => Number(left.ageMs) - Number(right.ageMs))[0] ?? null
  const createdAt = new Date(input.nowMs).toISOString()
  return {
    schemaVersion: 'authoritative_execution_snapshot_v2' as const,
    snapshotId: stableSnapshotId([
      input.side,
      input.lotType,
      input.limitPrice,
      createdAt,
      selected?.source,
      selected?.sourceTime,
      selected?.sessionEpoch,
    ]),
    createdAt,
    side: input.side,
    lotType: input.lotType,
    normalizedLimitPrice: input.limitPrice,
    tickSize: getTwTickSize(input.limitPrice),
    maxAgeMs: input.maxAgeMs,
    selectedSourceTime: selected?.sourceTime ?? null,
    selectedReceivedAt: selected?.receivedAt ?? null,
    sessionEpoch: selected?.sessionEpoch ?? null,
    observations: input.observations,
  }
}

function positive(value: unknown): number | null {
  const number = Number(value)
  return Number.isFinite(number) && number > 0 ? number : null
}

function normalizedAge(
  observation: ExecutionBookObservation,
  nowMs: number,
  sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs,
): number | null {
  const ages: number[] = []
  if (!Number.isFinite(nowMs)) return null
  if (observation.ageMs != null) {
    if (typeof observation.ageMs !== 'number' || !Number.isFinite(observation.ageMs) || observation.ageMs < 0) return null
    ages.push(observation.ageMs)
  }
  if (observation.confirmationMode === 'quote_session_static_book'
      || observation.confirmationMode === 'symbol_event') {
    if (observation.source !== 'shioaji_hub' || !Number.isInteger(observation.sessionEpoch)
        || Number(observation.sessionEpoch) <= 0 || observation.ageMs == null
        || observation.sourceTime == null || observation.receivedAt == null) return null
    const sourceTime = Date.parse(observation.sourceTime)
    const confirmedAt = Date.parse(observation.receivedAt)
    const sourceAge = nowMs - sourceTime
    const isOddLot = observation.lotType === 'odd_lot'
    const maxSourceAge = isOddLot ? sourceMaxAgeMs.oddLot : sourceMaxAgeMs.boardLot
    if (!Number.isFinite(maxSourceAge) || maxSourceAge <= 0) return null
    const maxHeartbeatAge = isOddLot
      ? (sourceMaxAgeMs.oddLotConnectionAlive ?? ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT)
      : STREAM_HEARTBEAT_MAX_AGE_MS
    if (!Number.isFinite(maxHeartbeatAge) || maxHeartbeatAge <= 0) return null
    const maxBoardDeviationTicks = sourceMaxAgeMs.oddLotStaleBoardPriceMaxTicks ?? ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT
    if (isOddLot && (!Number.isFinite(maxBoardDeviationTicks) || maxBoardDeviationTicks < 1)) return null
    if (isOddLot && observation.oddLotConnectionAlive === false) return null
    const obsBid1 = positive(observation.bid) ?? positive(observation.bidPrices?.[0])
    const obsAsk1 = positive(observation.ask) ?? positive(observation.askPrices?.[0])
    const obsBoardTradePrice = positive(observation.boardTradePrice)
    const obsBoardTradeTimeRaw = observation.boardTradeSourceTime
    const obsBoardTradeTimeMs = obsBoardTradeTimeRaw != null ? Date.parse(obsBoardTradeTimeRaw) : null
    const boardTradeEligibleForDeviation = (evalNowMs: number): boolean => {
      if (obsBoardTradePrice == null) return false
      if (obsBoardTradeTimeRaw == null) return true
      if (obsBoardTradeTimeMs == null || !Number.isFinite(obsBoardTradeTimeMs)) return false
      const boardAgeMs = evalNowMs - obsBoardTradeTimeMs
      if (boardAgeMs < -5_000) return false
      if (twDateAt(obsBoardTradeTimeMs) !== twDateAt(sourceTime)) return false
      // board#816 SPEC Supplement #4: apply deviation check when board-lot trade is within 10s
      // OR strictly newer than the odd-lot book (same TW trading day).
      return boardAgeMs <= ODD_LOT_SHORT_SOURCE_AGE_MS || obsBoardTradeTimeMs > sourceTime
    }
    const staleOddLotDeviatesFromBoard = (ageMs: number, evalNowMs: number): boolean => (
      isOddLot
      && ageMs > ODD_LOT_SHORT_SOURCE_AGE_MS
      && boardTradeEligibleForDeviation(evalNowMs)
      && obsBoardTradePrice != null
      && obsBid1 != null
      && obsAsk1 != null
      && oddLotBookBoardDeviationTicks(obsBoardTradePrice, obsBid1, obsAsk1) > maxBoardDeviationTicks + 1e-9
    )
    if (observation.timingReceipt) {
      const timing = executionBookTimingAges(observation.timingReceipt, nowMs)
      if (!timing || !Number.isFinite(sourceTime) || !Number.isFinite(confirmedAt)
        || confirmedAt < sourceTime
        || twDateAt(sourceTime) !== twDateAt(confirmedAt)
        || twDateAt(confirmedAt) !== twDateAt(observation.timingReceipt.responseReceivedAtMs)) return null
      if (isOddLot) {
        // board#816 Rules ③ & ④: single-symbol odd-lot book age is bounded by KV l5OddLot in BOTH modes.
        if (timing.sourceAgeMs > maxSourceAge) return null
        // board#816 SPEC Supplements #2 & #4: block stale (>10s) odd-lot book when eligible board-lot trade deviates > X ticks.
        if (staleOddLotDeviatesFromBoard(timing.sourceAgeMs, nowMs)) return null
        // board#816 Rule ②: aged odd-lot books (> short threshold) and all static books require live stream connection.
        const requireConnectionAlive = observation.confirmationMode === 'quote_session_static_book'
          || timing.sourceAgeMs > ODD_LOT_SHORT_SOURCE_AGE_MS
        if (requireConnectionAlive
          && (typeof observation.streamHeartbeatAgeMs !== 'number'
            || !Number.isFinite(observation.streamHeartbeatAgeMs) || observation.streamHeartbeatAgeMs < 0
            || observation.streamHeartbeatAgeMs + timing.elapsedUpperBoundMs > maxHeartbeatAge)) return null
      } else {
        // Board-lot rules: 100% unchanged.
        if ((observation.confirmationMode === 'symbol_event' && timing.sourceAgeMs > maxSourceAge)
          || (observation.confirmationMode === 'quote_session_static_book'
            && (typeof observation.streamHeartbeatAgeMs !== 'number'
              || !Number.isFinite(observation.streamHeartbeatAgeMs) || observation.streamHeartbeatAgeMs < 0
              || observation.streamHeartbeatAgeMs + timing.elapsedUpperBoundMs > STREAM_HEARTBEAT_MAX_AGE_MS))) return null
      }
      return timing.quoteAgeMs
    }
    if (!Number.isFinite(sourceTime) || !Number.isFinite(confirmedAt)
        || sourceAge < 0
        || confirmedAt > nowMs
        || confirmedAt < sourceTime) return null
    if (isOddLot) {
      if (sourceAge > maxSourceAge) return null
      if (staleOddLotDeviatesFromBoard(sourceAge, nowMs)) return null
      const requireConnectionAlive = observation.confirmationMode === 'quote_session_static_book'
        || sourceAge > ODD_LOT_SHORT_SOURCE_AGE_MS
      if (requireConnectionAlive
        && (typeof observation.streamHeartbeatAgeMs !== 'number'
          || !Number.isFinite(observation.streamHeartbeatAgeMs)
          || observation.streamHeartbeatAgeMs < 0 || observation.streamHeartbeatAgeMs > maxHeartbeatAge)) return null
    } else {
      if ((observation.confirmationMode === 'symbol_event' && sourceAge > maxSourceAge)
        || (observation.confirmationMode === 'quote_session_static_book'
          && (typeof observation.streamHeartbeatAgeMs !== 'number'
            || !Number.isFinite(observation.streamHeartbeatAgeMs)
            || observation.streamHeartbeatAgeMs < 0 || observation.streamHeartbeatAgeMs > STREAM_HEARTBEAT_MAX_AGE_MS))) return null
    }
    return Math.max(...ages, nowMs - confirmedAt)
  }
  for (const text of [observation.sourceTime, observation.receivedAt]) {
    if (text == null) continue
    const timestamp = Date.parse(text)
    if (!Number.isFinite(timestamp) || timestamp > nowMs) return null
    ages.push(nowMs - timestamp)
  }
  // Null must not coerce to 0; an explicit age cannot overrule a future/stale
  // source timestamp. One owner serves BOTH the buy and sell fill paths.
  return ages.length ? Math.max(...ages) : null
}

export function resolveAuthoritativeBuyExecutionSnapshot(input: {
  limitPrice: number
  lotType: TwOrderLotType
  observations: Array<ExecutionBookObservation | null | undefined>
  sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs
  maxAgeMs?: number
  maxDisagreementTicks?: number
  nowMs?: number
}): AuthoritativeExecutionSnapshot {
  const nowMs = input.nowMs ?? paperExecutionNow()
  const maxAgeMs = Math.max(100, Number(input.maxAgeMs ?? 1500))
  const maxDisagreementTicks = Math.max(0, Number(input.maxDisagreementTicks ?? 1))
  const limitPrice = normalizeTwLimitPrice(input.limitPrice, 'buy')
  const observations = input.observations
    .filter((observation): observation is ExecutionBookObservation => observation != null)
    .map((observation) => normalizeObservation(observation, nowMs, input.sourceMaxAgeMs))
  const matchingLot = observations.filter((observation) => observation.lotType === input.lotType)
  const fresh = matchingLot.filter((observation) => {
    const bid = positive(observation.bid)
    const ask = positive(observation.ask)
    return bid != null && ask != null && observation.ageMs != null && observation.ageMs <= maxAgeMs
  })

  const base = snapshotBase({ side: 'buy', lotType: input.lotType, limitPrice, maxAgeMs, nowMs, observations, fresh })
  if (fresh.length === 0) {
    return {
      ...base,
      status: 'blocked',
      reason: matchingLot.length === 0 ? 'execution_book_unavailable' : 'execution_book_stale_or_incomplete',
      sourceAgreement: 'none',
      selectedSource: null,
      selectedSourceTime: null,
      selectedReceivedAt: null,
      sessionEpoch: null,
      bid: null,
      ask: null,
      bidVolume: null,
      askVolume: null,
      ageMs: null,
      disagreementTicks: null,
      hardMismatch: false,
    }
  }

  const selected = [...fresh].sort((left, right) => Number(left.ageMs) - Number(right.ageMs))[0]
  const selectedAsk = positive(selected.ask)!
  const selectedBid = positive(selected.bid)!
  const askValues = fresh.map((observation) => positive(observation.ask)!).filter((value) => value != null)
  const maxAsk = Math.max(...askValues)
  const minAsk = Math.min(...askValues)
  const disagreementTicks = askValues.length > 1
    ? Math.round(Math.abs(maxAsk - minAsk) / getTwTickSize(Math.max(maxAsk, minAsk)))
    : 0
  const oneSourceMarketable = fresh.some((observation) => positive(observation.ask)! <= limitPrice)
  const oneSourceNotMarketable = fresh.some((observation) => positive(observation.ask)! > limitPrice)
  const hardMismatch = oneSourceMarketable && oneSourceNotMarketable
  const sourceAgreement = fresh.length === 1 ? 'single_source' : disagreementTicks === 0 ? 'agreed' : 'disagreed'

  if (hardMismatch || disagreementTicks > maxDisagreementTicks) {
    return {
      ...base,
      status: 'blocked',
      reason: hardMismatch ? 'buy_fill_below_fresh_best_ask' : 'execution_source_disagreement',
      sourceAgreement: 'disagreed',
      selectedSource: selected.source,
      bid: selectedBid,
      ask: selectedAsk,
      bidVolume: positive(selected.bidVolume),
      askVolume: positive(selected.askVolume),
      ageMs: selected.ageMs ?? null,
      disagreementTicks,
      hardMismatch,
    }
  }

  if (selectedAsk > limitPrice) {
    return {
      ...base,
      status: 'blocked',
      reason: `authoritative_ask_above_limit:${selectedAsk.toFixed(2)}_gt_${limitPrice.toFixed(2)}`,
      sourceAgreement,
      selectedSource: selected.source,
      bid: selectedBid,
      ask: selectedAsk,
      bidVolume: positive(selected.bidVolume),
      askVolume: positive(selected.askVolume),
      ageMs: selected.ageMs ?? null,
      disagreementTicks,
      hardMismatch: false,
    }
  }

  return {
    ...base,
    status: 'ready',
    reason: 'authoritative_execution_book_ready',
    sourceAgreement,
    selectedSource: selected.source,
    bid: selectedBid,
    ask: selectedAsk,
    bidVolume: positive(selected.bidVolume),
    askVolume: positive(selected.askVolume),
    ageMs: selected.ageMs ?? null,
    disagreementTicks,
    hardMismatch: false,
  }
}

export function resolveAuthoritativeSellExecutionSnapshot(input: {
  limitPrice: number
  lotType: TwOrderLotType
  observations: Array<ExecutionBookObservation | null | undefined>
  sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs
  maxAgeMs?: number
  maxDisagreementTicks?: number
  nowMs?: number
}): AuthoritativeExecutionSnapshot {
  const nowMs = input.nowMs ?? paperExecutionNow()
  const maxAgeMs = Math.max(100, Number(input.maxAgeMs ?? 1500))
  const maxDisagreementTicks = Math.max(0, Number(input.maxDisagreementTicks ?? 1))
  const limitPrice = normalizeTwLimitPrice(input.limitPrice, 'sell')
  const observations = input.observations
    .filter((observation): observation is ExecutionBookObservation => observation != null)
    .map((observation) => normalizeObservation(observation, nowMs, input.sourceMaxAgeMs))
  const matchingLot = observations.filter((observation) => observation.lotType === input.lotType)
  const fresh = matchingLot.filter((observation) => {
    const bid = positive(observation.bid)
    const ask = positive(observation.ask)
    return bid != null && ask != null && observation.ageMs != null && observation.ageMs <= maxAgeMs
  })
  const base = snapshotBase({ side: 'sell', lotType: input.lotType, limitPrice, maxAgeMs, nowMs, observations, fresh })
  if (fresh.length === 0) {
    return {
      ...base,
      status: 'blocked',
      reason: matchingLot.length === 0 ? 'execution_book_unavailable' : 'execution_book_stale_or_incomplete',
      sourceAgreement: 'none',
      selectedSource: null,
      selectedSourceTime: null,
      selectedReceivedAt: null,
      sessionEpoch: null,
      bid: null,
      ask: null,
      bidVolume: null,
      askVolume: null,
      ageMs: null,
      disagreementTicks: null,
      hardMismatch: false,
    }
  }
  const selected = [...fresh].sort((left, right) => Number(left.ageMs) - Number(right.ageMs))[0]
  const selectedBid = positive(selected.bid)!
  const selectedAsk = positive(selected.ask)!
  const bids = fresh.map((observation) => positive(observation.bid)!).filter((value) => value != null)
  const maxBid = Math.max(...bids)
  const minBid = Math.min(...bids)
  const disagreementTicks = bids.length > 1
    ? Math.round(Math.abs(maxBid - minBid) / getTwTickSize(Math.max(maxBid, minBid)))
    : 0
  const oneSourceMarketable = fresh.some((observation) => positive(observation.bid)! >= limitPrice)
  const oneSourceNotMarketable = fresh.some((observation) => positive(observation.bid)! < limitPrice)
  const hardMismatch = oneSourceMarketable && oneSourceNotMarketable
  const sourceAgreement = fresh.length === 1 ? 'single_source' : disagreementTicks === 0 ? 'agreed' : 'disagreed'
  const result = {
    ...base,
    selectedSource: selected.source,
    bid: selectedBid,
    ask: selectedAsk,
    bidVolume: positive(selected.bidVolume),
    askVolume: positive(selected.askVolume),
    ageMs: selected.ageMs ?? null,
    disagreementTicks,
  }
  if (hardMismatch || disagreementTicks > maxDisagreementTicks) {
    return {
      ...result,
      status: 'blocked',
      reason: hardMismatch ? 'sell_fill_above_fresh_best_bid' : 'execution_source_disagreement',
      sourceAgreement: 'disagreed',
      hardMismatch,
    }
  }
  if (selectedBid < limitPrice) {
    return {
      ...result,
      status: 'blocked',
      reason: `authoritative_bid_below_limit:${selectedBid.toFixed(2)}_lt_${limitPrice.toFixed(2)}`,
      sourceAgreement,
      hardMismatch: false,
    }
  }
  return {
    ...result,
    status: 'ready',
    reason: 'authoritative_execution_book_ready',
    sourceAgreement,
    hardMismatch: false,
  }
}
