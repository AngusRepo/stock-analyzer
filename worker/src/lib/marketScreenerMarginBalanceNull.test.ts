import assert from 'node:assert/strict'
import test from 'node:test'
import {
  applyFinLabStyleFactorNormalization,
  buildStockData,
  deriveScreenerStrategyRawSignals,
  scoreMultiFactor,
} from './marketScreener'
import {
  canonicalChipRowsToFmChips,
  type CanonicalChipRow,
  type CanonicalScreenerChip,
  type CanonicalScreenerPrice,
} from './screenerMarketData'
import {
  assessCandidateAgainstStrategySpecs,
  assessStrategySpecEvaluability,
  DEFAULT_STRATEGY_SPECS,
  type StrategySpec,
} from './strategySpec'

function makePrices(stockId: string, days = 25, baseClose = 100): CanonicalScreenerPrice[] {
  return Array.from({ length: days }, (_, idx) => {
    const day = String(idx + 1).padStart(2, '0')
    const close = baseClose + idx * 0.5
    return {
      date: `2026-11-${day}`,
      stock_id: stockId,
      Trading_Volume: 1_000_000,
      Trading_money: Math.round(close * 1_000_000),
      open: close - 0.5,
      max: close + 1,
      min: close - 1,
      close,
      spread: 0.5,
      Trading_turnover: 500,
    }
  })
}

function makeChipRow(overrides: Partial<CanonicalChipRow> & { stock_id: string; date: string }): CanonicalChipRow {
  return {
    market_segment: 'TWSE',
    foreign_net: null,
    trust_net: null,
    dealer_net: null,
    margin_balance: null,
    short_balance: null,
    security_lending_balance: null,
    source: 'finlab',
    ...overrides,
  }
}

test('Card #975: SBL-only chip row with null margin_balance stays null (never coerced to 0)', () => {
  const date = '2026-11-25'
  const prices = makePrices('SYM_SBL_ONLY')
  const chips = canonicalChipRowsToFmChips([
    makeChipRow({
      stock_id: 'SYM_SBL_ONLY',
      date,
      margin_balance: null,
      short_balance: null,
      security_lending_balance: 350,
    }),
  ])

  // canonicalChipRowsToFmChips emits a margin_balance carrier row with buy=0, margin_balance=null.
  const marginCarrier = chips.find((c) => c.name === 'margin_balance')
  assert.ok(marginCarrier, 'SBL-only row emits margin_balance carrier chip')
  assert.equal(marginCarrier.buy, 0)
  assert.equal(marginCarrier.margin_balance, null)

  const stockData = buildStockData(prices, chips)
  const entry = stockData.chips.get('SYM_SBL_ONLY')?.get(date)
  assert.ok(entry)
  assert.strictEqual(entry.marginBalance, null)
  assert.strictEqual(entry.securityLendingBalance, 350)

  const raw = deriveScreenerStrategyRawSignals(prices, stockData.chips.get('SYM_SBL_ONLY'))
  assert.strictEqual(raw.marginBalance, null)
  assert.strictEqual(raw.factorSignals?.marginBalance, null)
  assert.strictEqual(raw.factorSignals?.margin_balance, null)
})

test('Card #975: genuine margin_balance=0 stays 0 and positive margin_balance stays intact', () => {
  const date = '2026-11-25'
  const pricesZero = makePrices('SYM_ZERO')
  const pricesPos = makePrices('SYM_POS')
  const pricesNone = makePrices('SYM_NO_CREDIT')

  const chips = canonicalChipRowsToFmChips([
    makeChipRow({
      stock_id: 'SYM_ZERO',
      date,
      margin_balance: 0,
      short_balance: 0,
    }),
    makeChipRow({
      stock_id: 'SYM_POS',
      date,
      margin_balance: 1200,
      short_balance: 15,
    }),
    makeChipRow({
      stock_id: 'SYM_NO_CREDIT',
      date,
      foreign_net: 200,
      margin_balance: null,
      short_balance: null,
      security_lending_balance: null,
    }),
  ])

  const stockData = buildStockData([...pricesZero, ...pricesPos, ...pricesNone], chips)

  // Genuine 0 stays 0
  assert.strictEqual(stockData.chips.get('SYM_ZERO')?.get(date)?.marginBalance, 0)
  const rawZero = deriveScreenerStrategyRawSignals(pricesZero, stockData.chips.get('SYM_ZERO'))
  assert.strictEqual(rawZero.marginBalance, 0)
  assert.strictEqual(rawZero.factorSignals?.marginBalance, 0)
  assert.strictEqual(rawZero.factorSignals?.margin_balance, 0)

  // Positive value stays 1200
  assert.strictEqual(stockData.chips.get('SYM_POS')?.get(date)?.marginBalance, 1200)
  const rawPos = deriveScreenerStrategyRawSignals(pricesPos, stockData.chips.get('SYM_POS'))
  assert.strictEqual(rawPos.marginBalance, 1200)
  assert.strictEqual(rawPos.factorSignals?.marginBalance, 1200)
  assert.strictEqual(rawPos.factorSignals?.margin_balance, 1200)

  // No margin and no SBL stays null (consistent with SBL-only missing margin)
  assert.strictEqual(stockData.chips.get('SYM_NO_CREDIT')?.get(date)?.marginBalance ?? null, null)
  const rawNone = deriveScreenerStrategyRawSignals(pricesNone, stockData.chips.get('SYM_NO_CREDIT'))
  assert.strictEqual(rawNone.marginBalance, null)
  assert.strictEqual(rawNone.factorSignals?.marginBalance, null)
  assert.strictEqual(rawNone.factorSignals?.margin_balance, null)
})

test('Card #975: null margin_balance is excluded from cross-sectional margin rank and fails closed in strategy comparisons', () => {
  const date = '2026-11-25'
  const symbols = ['SYM_SBL_ONLY', 'SYM_NO_CREDIT', 'SYM_ZERO', 'SYM_POS'] as const
  const pricesBySymbol = new Map(symbols.map((sym) => [sym, makePrices(sym)]))

  const chips = canonicalChipRowsToFmChips([
    makeChipRow({ stock_id: 'SYM_SBL_ONLY', date, security_lending_balance: 400, margin_balance: null }),
    makeChipRow({ stock_id: 'SYM_NO_CREDIT', date, foreign_net: 150, margin_balance: null }),
    makeChipRow({ stock_id: 'SYM_ZERO', date, margin_balance: 0 }),
    makeChipRow({ stock_id: 'SYM_POS', date, margin_balance: 1200 }),
  ])

  const stockData = buildStockData([...pricesBySymbol.values()].flat(), chips)
  const candidates = symbols.map((symbol) => {
    const raw = deriveScreenerStrategyRawSignals(pricesBySymbol.get(symbol)!, stockData.chips.get(symbol))
    // Give every candidate strong US sentiment rank so margin_balance is the deciding factor.
    raw.factorSignals = {
      ...(raw.factorSignals ?? {}),
      us_sentiment_score: 0.9,
      formal137UsSentimentScoreRank: 0.9,
    }
    return {
      symbol,
      industry: 'Electronics',
      current_price: 112,
      raw_signals: raw,
    }
  })

  const telemetry = applyFinLabStyleFactorNormalization(candidates)

  // Only SYM_ZERO and SYM_POS have valid marginBalance; SYM_SBL_ONLY & SYM_NO_CREDIT must be excluded!
  assert.equal(telemetry.fieldCoverage.finlabCsMarginBalanceRank, 2)

  const bySymbol = new Map(candidates.map((c) => [c.symbol, c]))
  for (const missingSym of ['SYM_SBL_ONLY', 'SYM_NO_CREDIT'] as const) {
    const fs = bySymbol.get(missingSym)!.raw_signals.factorSignals ?? {}
    assert.strictEqual(bySymbol.get(missingSym)!.raw_signals.marginBalance, null)
    assert.strictEqual(fs.finlabCsMarginBalanceRank, undefined)
    assert.strictEqual(fs.formal137MarginBalanceRank, undefined)
    assert.strictEqual(fs.margin_balance_rank, undefined)
    assert.strictEqual(fs.marginBalanceRank, undefined)
    assert.strictEqual(fs.margin_balance_normalized, undefined)
  }

  // Genuine 0 is included in the 2-stock margin universe [0, 1200] -> rank 0; 1200 -> rank 1.
  assert.strictEqual(bySymbol.get('SYM_ZERO')!.raw_signals.factorSignals?.finlabCsMarginBalanceRank, 0)
  assert.strictEqual(bySymbol.get('SYM_ZERO')!.raw_signals.factorSignals?.formal137MarginBalanceRank, 0)
  assert.strictEqual(bySymbol.get('SYM_POS')!.raw_signals.factorSignals?.finlabCsMarginBalanceRank, 1)
  assert.strictEqual(bySymbol.get('SYM_POS')!.raw_signals.factorSignals?.formal137MarginBalanceRank, 1)

  // Weighted-score strategy (0193 pattern): missing margin_balance must fail closed (unevaluable, no match).
  const weightedMarginSpec: StrategySpec = {
    ...DEFAULT_STRATEGY_SPECS[0],
    id: 'test_margin_weighted_spec',
    thresholds: {
      minPrice: 10,
      featureRefs: {
        weightedScore: {
          min: 0.4,
          terms: [
            { featureRef: 'us_sentiment_score', signal: 'factorSignals.us_sentiment_score', weight: 0.5 },
            { featureRef: 'margin_balance', signal: 'factorSignals.margin_balance', weight: 0.5 },
          ],
        },
      },
    },
  }

  // Upper-bound comparison (<= 0): proves null is NOT coerced to 0 to satisfy <= 0!
  const upperBoundZeroSpec: StrategySpec = {
    ...DEFAULT_STRATEGY_SPECS[0],
    id: 'test_margin_le_zero_spec',
    thresholds: {
      minPrice: 10,
      featureRefs: {
        all: [
          { featureRef: 'margin_balance', signal: 'factorSignals.margin_balance', op: '<=', value: 0 },
        ],
      },
    },
  }

  for (const missingSym of ['SYM_SBL_ONLY', 'SYM_NO_CREDIT'] as const) {
    const cand = bySymbol.get(missingSym)!
    const evalWeighted = assessStrategySpecEvaluability(cand, weightedMarginSpec)
    assert.equal(evalWeighted.evaluable, false)
    assert.ok(evalWeighted.missingFeatureRefs.includes('margin_balance'))
    assert.equal(assessCandidateAgainstStrategySpecs(cand, [weightedMarginSpec]).matches.length, 0)

    const evalLeZero = assessStrategySpecEvaluability(cand, upperBoundZeroSpec)
    assert.equal(evalLeZero.evaluable, false)
    assert.ok(evalLeZero.missingFeatureRefs.includes('margin_balance'))
    assert.equal(assessCandidateAgainstStrategySpecs(cand, [upperBoundZeroSpec]).matches.length, 0)
  }

  // Genuine 0 IS evaluable and passes both (weighted: 0.5*0.9 + 0.5*0 = 0.45 >= 0.4; and rank 0 <= 0).
  const zeroCand = bySymbol.get('SYM_ZERO')!
  assert.equal(assessStrategySpecEvaluability(zeroCand, weightedMarginSpec).evaluable, true)
  assert.equal(assessCandidateAgainstStrategySpecs(zeroCand, [weightedMarginSpec]).matches.length, 1)
  assert.equal(assessStrategySpecEvaluability(zeroCand, upperBoundZeroSpec).evaluable, true)
  assert.equal(assessCandidateAgainstStrategySpecs(zeroCand, [upperBoundZeroSpec]).matches.length, 1)

  // Positive 1200 IS evaluable, passes weighted (0.95 >= 0.4), fails <= 0 (rank 1 > 0).
  const posCand = bySymbol.get('SYM_POS')!
  assert.equal(assessStrategySpecEvaluability(posCand, weightedMarginSpec).evaluable, true)
  assert.equal(assessCandidateAgainstStrategySpecs(posCand, [weightedMarginSpec]).matches.length, 1)
  assert.equal(assessCandidateAgainstStrategySpecs(posCand, [upperBoundZeroSpec]).matches.length, 0)
})

test('Card #975: SBL-only prior day does not synthesize fake marginDelta in scoreMultiFactor', () => {
  const prices = makePrices('SYM_DELTA')
  const chips = canonicalChipRowsToFmChips([
    makeChipRow({
      stock_id: 'SYM_DELTA',
      date: '2026-11-21',
      margin_balance: null,
      security_lending_balance: 200,
    }),
    makeChipRow({
      stock_id: 'SYM_DELTA',
      date: '2026-11-25',
      margin_balance: 500,
      security_lending_balance: 200,
    }),
  ])

  const stockData = buildStockData(prices, chips)
  const chipDates = stockData.chips.get('SYM_DELTA')
  assert.strictEqual(chipDates?.get('2026-11-21')?.marginBalance, null)
  assert.strictEqual(chipDates?.get('2026-11-25')?.marginBalance, 500)

  const scored = scoreMultiFactor(prices, chipDates, 0, prices[prices.length - 1].close)
  assert.ok(
    !scored.reasons.some((r) => r.startsWith('margin_balance_rising_') || r.startsWith('margin_balance_falling_')),
    `Unexpected synthesized margin delta reason: ${scored.reasons.join(', ')}`,
  )
})

test('Card #975: subsequent null margin_balance chip row on same date preserves earlier non-null marginBalance', () => {
  const date = '2026-11-25'
  const rawChips: CanonicalScreenerChip[] = [
    {
      date,
      stock_id: 'SYM_MULTI',
      name: 'margin_balance',
      buy: 800,
      sell: 0,
      margin_balance: 800,
    },
    {
      date,
      stock_id: 'SYM_MULTI',
      name: 'margin_balance',
      buy: 0,
      sell: 0,
      margin_balance: null,
      security_lending_balance: 150,
    },
  ]

  const stockData = buildStockData([], rawChips)
  assert.strictEqual(stockData.chips.get('SYM_MULTI')?.get(date)?.marginBalance, 800)
  assert.strictEqual(stockData.chips.get('SYM_MULTI')?.get(date)?.securityLendingBalance, 150)
})
