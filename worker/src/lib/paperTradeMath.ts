import type { TradingConfig } from './tradingConfig'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'
import { buildTwOrderLegs, getTwTickSize, normalizeTwLimitPrice, snapToTwPriceTick, stepDownTwPriceTicks } from './twMarketRules'

/** trading:config.position.fillSlippageTicks as a non-negative integer (KV default 1). */
export function resolveFillSlippageTicks(cfg: Pick<TradingConfig, 'position'>): number {
  const raw = Number(cfg.position?.fillSlippageTicks ?? 1)
  return Number.isFinite(raw) ? Math.max(0, Math.floor(raw)) : 1
}

export const PAPER_COMMISSION_CONTRACT = 'tw-equity-per-leg-floor-v1' as const

/** Gross SinoPac commission, before monthly rebates. Each market leg has its own minimum. */
export function calcCommission(value: number, cfg: TradingConfig, shares: number): number {
  if (!Number.isFinite(value) || value <= 0 || !Number.isSafeInteger(shares) || shares <= 0
    || !Number.isFinite(cfg.fees.commission) || cfg.fees.commission < 0
    || !Number.isSafeInteger(cfg.fees.minCommission) || cfg.fees.minCommission < 0) {
    throw new Error('paper_commission_input_invalid')
  }
  // Official odd-lot order page: 0.1425%, minimum NT$1. A configured zero-fee
  // research fixture stays zero; do not apply a monthly discount to charged cash.
  return buildTwOrderLegs(shares).reduce((total, leg) => {
    const minimum = leg.lotType === 'odd_lot' ? Math.min(1, cfg.fees.minCommission) : cfg.fees.minCommission
    const legCommission = value * (leg.shares / shares) * cfg.fees.commission
    return total + Math.max(Math.floor(legCommission), minimum)
  }, 0)
}

export function getTickSize(price: number): number {
  return getTwTickSize(price)
}

export function applySlippage(price: number, side: 'buy' | 'sell', ticks = 1, dailyTurnover?: number): number {
  const tickSize = getTickSize(price)
  let extraTicks = 0
  if (dailyTurnover != null && dailyTurnover > 0) {
    if (dailyTurnover < 10_000_000) extraTicks = 3
    else if (dailyTurnover < 50_000_000) extraTicks = 1
  }
  const totalTicks = Math.max(0, Math.floor(Number(ticks) || 0)) + extraTicks
  // Sell side walks legal ticks so a step across a band edge uses the lower band's tick (100 -> 99.9).
  if (side === 'sell') return stepDownTwPriceTicks(price, totalTicks)
  const slippedPrice = price + tickSize * totalTicks
  return snapToTwPriceTick(slippedPrice, 'ceil')
}

export interface LimitBuyFillInput {
  currentPrice: number
  limitPrice: number
  bestAsk?: number | null
  bestBid?: number | null
  intradayLow?: number | null
  intradayHigh?: number | null
  slippageTicks?: number
  requireBestAsk?: boolean
}

export interface LimitBuyFillResult {
  fillable: boolean
  fillPrice?: number
  reason: string
}

export interface LimitSellFillInput {
  currentPrice: number
  limitPrice: number
  bestBid?: number | null
  bestAsk?: number | null
  intradayLow?: number | null
  intradayHigh?: number | null
  slippageTicks?: number
  requireBestBid?: boolean
}

export interface LimitSellFillResult {
  fillable: boolean
  fillPrice?: number
  reason: string
}

export interface MarketSellFillInput {
  currentPrice: number
  bestBid?: number | null
  bestAsk?: number | null
  intradayLow?: number | null
  intradayHigh?: number | null
  slippageTicks?: number
  requireBestBid?: boolean
}

export interface MarketSellFillResult {
  fillable: boolean
  fillPrice?: number
  reason: string
}

export function resolveLimitBuyFill(input: LimitBuyFillInput): LimitBuyFillResult {
  const currentPrice = Number(input.currentPrice)
  const rawLimitPrice = Number(input.limitPrice)
  const limitPrice = normalizeTwLimitPrice(rawLimitPrice, 'buy')
  if (!Number.isFinite(currentPrice) || currentPrice <= 0) return { fillable: false, reason: 'invalid_current_price' }
  if (!Number.isFinite(rawLimitPrice) || rawLimitPrice <= 0 || !Number.isFinite(limitPrice) || limitPrice <= 0) return { fillable: false, reason: 'invalid_limit_price' }

  const low = input.intradayLow == null ? null : Number(input.intradayLow)
  const high = input.intradayHigh == null ? null : Number(input.intradayHigh)
  if (low != null && high != null && Number.isFinite(low) && Number.isFinite(high) && low > high) {
    return {
      fillable: false,
      reason: `invalid_intraday_range:low_${low.toFixed(2)}_gt_high_${high.toFixed(2)}`,
    }
  }
  if (low != null && Number.isFinite(low) && low > limitPrice) {
    return {
      fillable: false,
      reason: `limit_not_touched:low_${low.toFixed(2)}_gt_limit_${limitPrice.toFixed(2)}`,
    }
  }

  const bestAsk = input.bestAsk == null ? null : Number(input.bestAsk)
  if (input.requireBestAsk && (bestAsk == null || !Number.isFinite(bestAsk) || bestAsk <= 0)) {
    return { fillable: false, reason: 'missing_best_ask' }
  }
  if (bestAsk != null && Number.isFinite(bestAsk) && bestAsk > limitPrice) {
    return {
      fillable: false,
      reason: `ask_above_limit:${bestAsk.toFixed(2)}_gt_${limitPrice.toFixed(2)}`,
    }
  }

  if (currentPrice > limitPrice && bestAsk == null && (low == null || !Number.isFinite(low))) {
    return {
      fillable: false,
      reason: `price_above_limit:${currentPrice.toFixed(2)}_gt_${limitPrice.toFixed(2)}`,
    }
  }

  const referencePrice =
    bestAsk != null && Number.isFinite(bestAsk) && bestAsk <= limitPrice
      ? bestAsk
      : currentPrice <= limitPrice
        ? currentPrice
        : limitPrice
  const slippedPrice = applySlippage(referencePrice, 'buy', input.slippageTicks ?? 1)
  const candidatePrice = Math.min(limitPrice, slippedPrice)
  const snappedCandidate = snapToTwPriceTick(candidatePrice, 'ceil')
  const fillPrice = snappedCandidate > limitPrice ? limitPrice : snappedCandidate
  if (low != null && Number.isFinite(low) && fillPrice < low) {
    return {
      fillable: false,
      reason: `fill_below_intraday_low:${fillPrice.toFixed(2)}_lt_${low.toFixed(2)}`,
    }
  }
  if (high != null && Number.isFinite(high) && fillPrice > high) {
    return {
      fillable: false,
      reason: `fill_above_intraday_high:${fillPrice.toFixed(2)}_gt_${high.toFixed(2)}`,
    }
  }
  return {
    fillable: true,
    fillPrice,
    reason: currentPrice <= limitPrice ? 'marketable_limit' : 'limit_touched_intraday',
  }
}

export function resolveLimitSellFill(input: LimitSellFillInput): LimitSellFillResult {
  const currentPrice = Number(input.currentPrice)
  const rawLimitPrice = Number(input.limitPrice)
  const limitPrice = normalizeTwLimitPrice(rawLimitPrice, 'sell')
  if (!Number.isFinite(currentPrice) || currentPrice <= 0) return { fillable: false, reason: 'invalid_current_price' }
  if (!Number.isFinite(rawLimitPrice) || rawLimitPrice <= 0 || !Number.isFinite(limitPrice) || limitPrice <= 0) return { fillable: false, reason: 'invalid_limit_price' }

  const low = input.intradayLow == null ? null : Number(input.intradayLow)
  const high = input.intradayHigh == null ? null : Number(input.intradayHigh)
  if (low != null && high != null && Number.isFinite(low) && Number.isFinite(high) && low > high) {
    return {
      fillable: false,
      reason: `invalid_intraday_range:low_${low.toFixed(2)}_gt_high_${high.toFixed(2)}`,
    }
  }
  if (high != null && Number.isFinite(high) && high < limitPrice) {
    return {
      fillable: false,
      reason: `limit_not_touched:high_${high.toFixed(2)}_lt_limit_${limitPrice.toFixed(2)}`,
    }
  }

  const bestBid = input.bestBid == null ? null : Number(input.bestBid)
  if (input.requireBestBid && (bestBid == null || !Number.isFinite(bestBid) || bestBid <= 0)) {
    return { fillable: false, reason: 'missing_best_bid' }
  }
  if (bestBid != null && Number.isFinite(bestBid) && bestBid < limitPrice) {
    return {
      fillable: false,
      reason: `bid_below_limit:${bestBid.toFixed(2)}_lt_${limitPrice.toFixed(2)}`,
    }
  }

  if (currentPrice < limitPrice && bestBid == null && (high == null || !Number.isFinite(high))) {
    return {
      fillable: false,
      reason: `price_below_limit:${currentPrice.toFixed(2)}_lt_${limitPrice.toFixed(2)}`,
    }
  }

  const referencePrice =
    bestBid != null && Number.isFinite(bestBid) && bestBid >= limitPrice
      ? bestBid
      : currentPrice >= limitPrice
        ? currentPrice
        : limitPrice
  const slippedPrice = applySlippage(referencePrice, 'sell', input.slippageTicks ?? 1)
  const candidatePrice = Math.max(limitPrice, slippedPrice)
  const snappedCandidate = snapToTwPriceTick(candidatePrice, 'floor')
  const fillPrice = snappedCandidate < limitPrice ? limitPrice : snappedCandidate
  if (low != null && Number.isFinite(low) && fillPrice < low) {
    return {
      fillable: false,
      reason: `fill_below_intraday_low:${fillPrice.toFixed(2)}_lt_${low.toFixed(2)}`,
    }
  }
  if (high != null && Number.isFinite(high) && fillPrice > high) {
    return {
      fillable: false,
      reason: `fill_above_intraday_high:${fillPrice.toFixed(2)}_gt_${high.toFixed(2)}`,
    }
  }
  return {
    fillable: true,
    fillPrice,
    reason: currentPrice >= limitPrice ? 'marketable_limit' : 'limit_touched_intraday',
  }
}

export function resolveMarketSellFill(input: MarketSellFillInput): MarketSellFillResult {
  const currentPrice = Number(input.currentPrice)
  if (!Number.isFinite(currentPrice) || currentPrice <= 0) return { fillable: false, reason: 'invalid_current_price' }

  const low = input.intradayLow == null ? null : Number(input.intradayLow)
  const high = input.intradayHigh == null ? null : Number(input.intradayHigh)
  if (low != null && high != null && Number.isFinite(low) && Number.isFinite(high) && low > high) {
    return {
      fillable: false,
      reason: `invalid_intraday_range:low_${low.toFixed(2)}_gt_high_${high.toFixed(2)}`,
    }
  }

  const bestBid = input.bestBid == null ? null : Number(input.bestBid)
  if (bestBid == null || !Number.isFinite(bestBid) || bestBid <= 0) {
    if (input.requireBestBid ?? true) return { fillable: false, reason: 'missing_best_bid' }
    const fallbackFillPrice = snapToTwPriceTick(applySlippage(currentPrice, 'sell', input.slippageTicks ?? 1), 'floor')
    if (low != null && Number.isFinite(low) && fallbackFillPrice < low) {
      return {
        fillable: false,
        reason: `fill_below_intraday_low:${fallbackFillPrice.toFixed(2)}_lt_${low.toFixed(2)}`,
      }
    }
    if (high != null && Number.isFinite(high) && fallbackFillPrice > high) {
      return {
        fillable: false,
        reason: `fill_above_intraday_high:${fallbackFillPrice.toFixed(2)}_gt_${high.toFixed(2)}`,
      }
    }
    return {
      fillable: true,
      fillPrice: fallbackFillPrice,
      reason: 'last_price_fallback_market_sell',
    }
  }
  const referencePrice = bestBid
  const fillPrice = snapToTwPriceTick(applySlippage(referencePrice, 'sell', input.slippageTicks ?? 1), 'floor')
  if (low != null && Number.isFinite(low) && fillPrice < low) {
    return {
      fillable: false,
      reason: `fill_below_intraday_low:${fillPrice.toFixed(2)}_lt_${low.toFixed(2)}`,
    }
  }
  if (high != null && Number.isFinite(high) && fillPrice > high) {
    return {
      fillable: false,
      reason: `fill_above_intraday_high:${fillPrice.toFixed(2)}_gt_${high.toFixed(2)}`,
    }
  }
  return {
    fillable: true,
    fillPrice,
    reason: 'broker_bid_market_sell',
  }
}

export function applyPartialFill(shares: number, price: number, dailyVolume: number, cfg?: TradingConfig): number {
  if (dailyVolume <= 0) return shares
  const orderVolume = shares * price
  const dailyValue = dailyVolume * price
  const pctOfDaily = orderVolume / dailyValue
  const partialFillThreshold = cfg?.position?.partialFillThreshold ?? 0.05
  const partialFillRate = cfg?.position?.partialFillRate ?? 0.2

  if (pctOfDaily > partialFillThreshold) {
    const maxFillValue = dailyValue * partialFillThreshold
    const excessShares = Math.max(0, shares - Math.floor(maxFillValue / price))
    const filledShares = shares - Math.floor(excessShares * partialFillRate)
    console.log(`[PartialFill] Order ${shares} shares = ${(pctOfDaily * 100).toFixed(1)}% of daily vol -> filled ${filledShares}`)
    return Math.max(1, filledShares)
  }

  return shares
}

export function isLimitDownLocked(
  currentPrice: number,
  prevClose: number,
  volume: number,
  prevVolume: number,
  cfg?: TradingConfig,
): boolean {
  if (prevClose <= 0) return false
  const volRatio = prevVolume > 0 ? volume / prevVolume : 1
  const volThresh = cfg?.circuit?.lockedVolRatio ?? 0.1
  const limitDown = resolveTwEquityPriceBand(prevClose).limitDown
  return limitDown != null && currentPrice <= limitDown && volRatio < volThresh
}

export function calcTax(value: number, cfg: TradingConfig, isDayTrade = false): number {
  const rate = isDayTrade ? cfg.fees.dayTradeTax : cfg.fees.tax
  return Math.round(value * rate)
}
