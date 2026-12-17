import assert from 'node:assert/strict'
import {
  classifyInstitutionalChipReconcile,
  reconcileDailyInstitutionalChips,
  loadChipReconcileReceipts,
  CHIP_RECONCILE_BACKOFF_SECONDS,
} from './chipInstitutionalReconcile'
import {
  buildStockData,
  deriveScreenerStrategyRawSignals,
  scoreMultiFactor,
} from './marketScreener'
import {
  loadCanonicalChipsFromD1,
  loadMarketDataFromD1,
  type CanonicalScreenerChip,
  type CanonicalScreenerPrice,
} from './screenerMarketData'
import {
  assessCandidateAgainstStrategySpecs,
  DEFAULT_STRATEGY_SPECS,
} from './strategySpec'
import { passesLayer1TopUpQualityGuard } from './strategyCandidatePool'

type MockRow = Record<string, unknown>

function createMockD1(handlers: {
  all?: (sql: string, args: unknown[]) => MockRow[]
  run?: (sql: string, args: unknown[]) => void
}): D1Database {
  const prep = (sql: string) => {
    let bound: unknown[] = []
    const stmt: any = {
      bind(...args: unknown[]) {
        bound = args
        return stmt
      },
      async all() {
        return { results: handlers.all ? handlers.all(sql, bound) : [] }
      },
      async first() {
        const rows = handlers.all ? handlers.all(sql, bound) : []
        return rows[0] ?? null
      },
      async run() {
        if (handlers.run) handlers.run(sql, bound)
        return { success: true }
      },
    }
    return stmt
  }
  return { prepare: prep } as unknown as D1Database
}

function createMockKV(): KVNamespace {
  const store = new Map<string, string>()
  return {
    async get(key: string) {
      return store.get(key) ?? null
    },
    async put(key: string, value: string) {
      store.set(key, value)
    },
    async delete(key: string) {
      store.delete(key)
    },
  } as unknown as KVNamespace
}

function makePrices(stockId: string, dates: string[], volumes?: number[]): CanonicalScreenerPrice[] {
  return dates.map((date, idx) => {
    const close = 100 + idx * 0.5
    const vol = volumes ? volumes[idx] : 1_000_000
    return {
      date,
      stock_id: stockId,
      Trading_Volume: vol,
      Trading_money: vol * close,
      open: close - 0.5,
      max: close + 1,
      min: close - 1,
      close,
      spread: 0.5,
      Trading_turnover: 500,
    }
  })
}

async function runTests(): Promise<void> {
  // ── T1: Pure classification — zero-trade (official_absent), suspended (not_traded), dropped, extra, mismatch ──
  {
    const cls = classifyInstitutionalChipReconcile({
      tradedSymbols: ['2330', '8272', '2454', '2317', '3008'],
      allKnownSymbols: ['2330', '8272', '2454', '2317', '3008', '9999'],
      officialRows: [
        { symbol: '2330', foreign_net: 10000, trust_net: 2000, dealer_net: -500 },
        { symbol: '2454', foreign_net: 5000, trust_net: 1000, dealer_net: 0 }, // dropped in canonical
        { symbol: '3008', foreign_net: -3000, trust_net: 0, dealer_net: 0 },   // value mismatch
      ],
      canonicalRows: [
        { stock_id: '2330', foreign_net: 10000, trust_net: 2000, dealer_net: -500 },
        { stock_id: '2317', foreign_net: 900, trust_net: 0, dealer_net: 0 },   // extra in canonical
        { stock_id: '3008', foreign_net: -1000, trust_net: 0, dealer_net: 0 }, // mismatch
        // 8272 absent from BOTH official & canonical, traded -> official_absent (legitimate 0)
        // 9999 not traded (suspended) -> notTradedSymbols (mask)
      ],
    })
    assert.deepEqual(cls.okSymbols, ['2330'])
    assert.deepEqual(cls.officialAbsentSymbols, ['8272'])
    assert.deepEqual(cls.notTradedSymbols, ['9999'])
    assert.deepEqual(cls.droppedSymbols, ['2454'])
    assert.deepEqual(cls.extraSymbols, ['2317'])
    assert.deepEqual(cls.valueMismatchSymbols, ['3008'])
    assert.deepEqual(cls.excludedSymbols, ['2317', '2454', '3008'])
  }

  // ── T2: Reconcile backoff 10/20/40m (max 3 retries) -> 4th call excludes ONLY mismatched stocks + alerts with stock_id; update DOES NOT fail ──
  {
    const kv = createMockKV()
    const persistedRows: MockRow[] = []
    const dispatches: Array<{ date: string; delay: number }> = []
    const alerts: Array<{ key: string; msg: string; meta: Record<string, unknown> }> = []

    const db = createMockD1({
      all: (sql) => {
        if (sql.includes('FROM stock_prices')) {
          return [
            { stock_id: '2330', volume: 5_000_000 },
            { stock_id: '8272', volume: 200_000 },
            { stock_id: '2454', volume: 1_000_000 },
            { stock_id: '9999', volume: 0 }, // suspended
          ]
        }
        if (sql.includes('FROM canonical_chip_daily')) {
          return [
            { stock_id: '2330', foreign_net: 50000, trust_net: 1000, dealer_net: 0 },
            // 2454 missing in canonical (dropped!)
            // 8272 absent from both (zero institutional trade)
          ]
        }
        if (sql.includes('FROM stocks')) {
          return [
            { id: 1, symbol: '2330' },
            { id: 2, symbol: '8272' },
            { id: 3, symbol: '2454' },
            { id: 4, symbol: '9999' },
          ]
        }
        return []
      },
      run: (sql, args) => {
        if (sql.includes('INSERT INTO observability_events')) {
          const evidence = JSON.parse(String(args[9] ?? '{}'))
          persistedRows.push({
            business_date: args[1],
            status: args[5],
            attempt: evidence.attempt,
            official_absent_symbols: evidence.official_absent_symbols,
            excluded_symbols: evidence.excluded_symbols,
          })
        }
      },
    })

    const env = { DB: db, KV: kv } as any
    const deps = {
      fetchOfficial: async () => [
        { symbol: '2330', foreign_net: 50000, trust_net: 1000, dealer_net: 0 },
        { symbol: '2454', foreign_net: 12000, trust_net: 3000, dealer_net: 0 },
      ],
      sleep: async () => {},
      dispatchRetry: async (_env: any, date: string, delay: number) => {
        dispatches.push({ date, delay })
        return 1
      },
      sendAlert: async (_env: any, key: string, _cron: string, msg: string, meta: Record<string, unknown>) => {
        alerts.push({ key, msg, meta })
      },
    }

    // Retries 1, 2, 3 -> backoff 600, 1200, 2400s, proceed = false, no alert yet
    for (let i = 0; i < 3; i++) {
      const res = await reconcileDailyInstitutionalChips(env, '2026-11-18', deps)
      assert.equal(res.status, 'retrying')
      assert.equal(res.proceed, false)
      assert.equal(res.delaySeconds, CHIP_RECONCILE_BACKOFF_SECONDS[i])
      assert.equal(alerts.length, 0)
    }
    assert.deepEqual(dispatches.map((d) => d.delay), [600, 1200, 2400])

    // 4th call (after 3 retries exhausted) -> proceed = true (update does NOT fail), excludes ONLY 2454, alert lists 2454!
    const exhausted = await reconcileDailyInstitutionalChips(env, '2026-11-18', deps)
    assert.equal(exhausted.status, 'partial_excluded')
    assert.equal(exhausted.proceed, true, 'exhausted reconcile must NOT fail update; it excludes only mismatched stocks')
    assert.deepEqual(exhausted.excludedSymbols, ['2454'])
    assert.deepEqual(exhausted.officialAbsentSymbols, ['8272'])
    assert.equal(exhausted.alertSent, true)
    assert.equal(alerts.length, 1)
    assert.ok(alerts[0].msg.includes('2454'), `operator alert must list excluded stock_id, got: ${alerts[0].msg}`)
    assert.ok(!alerts[0].msg.includes('2330'), 'non-excluded ok symbol must not be listed as excluded')
    assert.equal(persistedRows.at(-1)?.status, 'partial_excluded')
    assert.deepEqual(persistedRows.at(-1)?.excluded_symbols, ['2454'])
  }

  // ── T3: Official TWSE/TPEx page unreachable -> 3 retries with backoff -> unreconciled + alert + proceed=true (never silent) ──
  {
    const kv = createMockKV()
    let officialCalls = 0
    const sleeps: number[] = []
    const alerts: Array<{ msg: string; meta: Record<string, unknown> }> = []
    const db = createMockD1({
      all: (sql) => {
        if (sql.includes('FROM stock_prices')) return [{ stock_id: '2330', volume: 1_000_000 }]
        if (sql.includes('FROM canonical_chip_daily')) {
          return [{ stock_id: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 }]
        }
        return []
      },
    })
    const res = await reconcileDailyInstitutionalChips({ DB: db, KV: kv } as any, '2026-11-18', {
      fetchOfficial: async () => {
        officialCalls += 1
        throw new Error('HTTP 503 TWSE unavailable')
      },
      sleep: async (ms) => { sleeps.push(ms) },
      sendAlert: async (_env, _key, _cron, msg, meta) => { alerts.push({ msg, meta }) },
    })
    assert.equal(officialCalls, 3, 'must retry official fetch 3 times')
    assert.equal(sleeps.length, 2, 'must sleep between official retry attempts')
    assert.equal(res.status, 'unreconciled')
    assert.equal(res.proceed, true)
    assert.equal(res.alertSent, true)
    assert.equal(alerts.length, 1, 'official failure must NEVER be silent')
    assert.ok(alerts[0].msg.includes('unreconciled'))
  }

  // ── T4: 8272 on 2026-11-20 fixture (11/16..11/20, 11/18 official_absent = 0 -> foreignTrustNet5d === 31505) ──
  {
    const dates = [
      '2026-10-20', '2026-10-21', '2026-10-22', '2026-10-23', '2026-10-26',
      '2026-10-27', '2026-10-28', '2026-10-29', '2026-10-30', '2026-11-02',
      '2026-11-03', '2026-11-04', '2026-11-05', '2026-11-06', '2026-11-09',
      '2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13',
      '2026-11-16', '2026-11-17', '2026-11-18', '2026-11-19', '2026-11-20',
    ]
    const prices8272 = makePrices('8272', dates)
    const chips8272: CanonicalScreenerChip[] = [
      // 11/16: +95505, 11/17: -18000, 11/18: official_absent = 0, 11/19: -2000, 11/20: -44000
      { date: '2026-11-16', stock_id: '8272', name: 'foreign', buy: 95505, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-16', stock_id: '8272', name: 'trust', buy: 0, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-17', stock_id: '8272', name: 'foreign', buy: 0, sell: 18000, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-17', stock_id: '8272', name: 'trust', buy: 0, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-18', stock_id: '8272', name: 'foreign', buy: 0, sell: 0, source: 'official_absent' },
      { date: '2026-11-18', stock_id: '8272', name: 'trust', buy: 0, sell: 0, source: 'official_absent' },
      { date: '2026-11-18', stock_id: '8272', name: 'dealer', buy: 0, sell: 0, source: 'official_absent' },
      { date: '2026-11-19', stock_id: '8272', name: 'foreign', buy: 0, sell: 2000, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-19', stock_id: '8272', name: 'trust', buy: 0, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-20', stock_id: '8272', name: 'foreign', buy: 0, sell: 44000, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-20', stock_id: '8272', name: 'trust', buy: 0, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
    ]
    const built = buildStockData(prices8272, chips8272)
    const raw = deriveScreenerStrategyRawSignals(prices8272, built.chips.get('8272'))
    assert.equal(raw.foreignTrustNet5d, 31505, '8272 5d net on 11/20 must be 95505 - 18000 + 0 - 2000 - 44000 = 31505')

    // Contrast: if 11/18 had NO institutional row at all (missing, not official_absent), 5d window is incomplete -> masked as null!
    const missing1118Chips = chips8272.filter((c) => c.date !== '2026-11-18')
    const builtMissing = buildStockData(prices8272, missing1118Chips)
    const rawMissing = deriveScreenerStrategyRawSignals(prices8272, builtMissing.chips.get('8272'))
    assert.equal(rawMissing.foreignTrustNet5d, null, 'missing active-day institutional chip must mask foreignTrustNet5d as null')

    // Contrast: if 11/18 was suspended (Trading_Volume === 0), 11/18 is masked out and 4 active days still sum cleanly!
    const suspendedVols = dates.map((d) => (d === '2026-11-18' ? 0 : 1_000_000))
    const pricesSuspended = makePrices('8272', dates, suspendedVols)
    const rawSuspended = deriveScreenerStrategyRawSignals(pricesSuspended, builtMissing.chips.get('8272'))
    assert.equal(rawSuspended.foreignTrustNet5d, 31505, 'suspended day (volume=0) must be masked without breaking active-day sum')
  }

  // ── T5: 9-day Lunar New Year holiday -> tradingDates.slice(-5) still loads all 5 trading sessions (unlike -13d calendar) ──
  {
    // 5 trading sessions spanning 15 calendar days across a 9-day holiday gap (2026-02-11..2026-02-26)
    const holidaySessions = ['2026-02-11', '2026-02-12', '2026-02-24', '2026-02-25', '2026-02-26']
    let capturedRange: [string, string] | null = null
    const mockDb = createMockD1({
      all: (sql, args) => {
        if (sql.includes('FROM canonical_chip_daily')) {
          capturedRange = [String(args[0]), String(args[1])]
          return holidaySessions.map((d) => ({
            stock_id: '8272',
            date: d,
            market_segment: 'TWSE',
            foreign_net: 1000,
            trust_net: 0,
            dealer_net: 0,
            source: 'finlab.institutional_investors_trading_summary',
          }))
        }
        return []
      },
    })
    const res = await loadCanonicalChipsFromD1(mockDb, holidaySessions, 5)
    assert.deepEqual(capturedRange, ['2026-02-11', '2026-02-26'], 'session lookback must span exact 5 trading sessions even across 9-day holiday')
    const datesLoaded = new Set(res.chips.filter((c) => c.name === 'foreign').map((c) => c.date))
    assert.equal(datesLoaded.size, 5, 'all 5 trading sessions must be loaded across 9-day holiday')
  }

  // ── T6: 4-path missing-value mask (buildStockData null init, scoreMultiFactor, defensive_accumulation non-match, passesLayer1TopUpQualityGuard unknown) ──
  {
    const dates = Array.from({ length: 25 }, (_, i) => `2026-11-${String(i + 1).padStart(2, '0')}`)
    const prices = makePrices('2330', dates)

    // Margin-only chip rows (NO foreign/trust/dealer) -> buildStockData must keep foreign=null, trust=null (NOT 0!)
    const marginOnlyChips: CanonicalScreenerChip[] = dates.slice(-5).map((d) => ({
      date: d,
      stock_id: '2330',
      name: 'margin_balance',
      buy: 1000,
      sell: 0,
      margin_balance: 1000,
      short_balance: 100,
      source: 'finlab.margin_balance',
    }))
    const built = buildStockData(prices, marginOnlyChips)
    const dayEntry = built.chips.get('2330')?.get(dates.at(-1)!)
    assert.equal(dayEntry?.foreign, null, 'margin-only row must NOT initialize foreign to 0')
    assert.equal(dayEntry?.trust, null, 'margin-only row must NOT initialize trust to 0')

    // scoreMultiFactor must NOT award 15-point neutral institutional score when institutional rows are missing!
    const scoredMissing = scoreMultiFactor(prices, built.chips.get('2330'), 0, prices.at(-1)!.close)
    assert.equal(scoredMissing.chip_score, 0, 'missing institutional chip must not receive 15-point neutral score')
    assert.ok(scoredMissing.reasons.includes('missing_institutional_chip'))
    const scPayload = JSON.parse(scoredMissing.score_components)
    assert.equal(scPayload.chipEvidence.institutionalStatus, 'missing_institutional_chip')

    // deriveScreenerStrategyRawSignals returns null -> defensive_accumulation_seed_v1 MUST NOT match (even though minForeignTrustNet5d = 0)!
    const rawMissing = deriveScreenerStrategyRawSignals(prices, built.chips.get('2330'))
    assert.equal(rawMissing.foreignTrustNet5d, null)
    const defSpec = DEFAULT_STRATEGY_SPECS.find((s) => s.id === 'defensive_accumulation_seed_v1')!
    assert.ok(defSpec, 'defensive_accumulation_seed_v1 spec must exist')
    const assessmentMissing = assessCandidateAgainstStrategySpecs(
      {
        symbol: '2330',
        current_price: 105,
        raw_signals: {
          ...rawMissing,
          closeAboveMa20Pct: 0.02,
          volumeExpansion20: 1.2,
          foreignTrustNet5d: null,
        },
      },
      [defSpec],
    )
    assert.equal(assessmentMissing.matches.length, 0, 'defensive_accumulation_seed_v1 must NOT match when foreignTrustNet5d is null')

    // Contrast: genuine 0 (from official_absent) DOES pass minForeignTrustNet5d: 0
    const assessmentGenuineZero = assessCandidateAgainstStrategySpecs(
      {
        symbol: '2330',
        current_price: 105,
        raw_signals: {
          ...rawMissing,
          closeAboveMa20Pct: 0.02,
          volumeExpansion20: 1.2,
          foreignTrustNet5d: 0,
        },
      },
      [defSpec],
    )
    assert.equal(assessmentGenuineZero.matches.length, 1, 'genuine 0 foreignTrustNet5d still satisfies minForeignTrustNet5d: 0')

    // passesLayer1TopUpQualityGuard: missing institutional chip is unknown (neither unsupportedChip nor constructiveChip)
    const guardUnknown = passesLayer1TopUpQualityGuard({
      symbol: '2330',
      score: 48,
      chip_score: 0,
      tech_score: 20,
      momentum_score: 12,
      raw_signals: { foreignTrustNet5d: null, brokerNetAmount5d: 0, rsi14: 55 },
      score_components: scoredMissing.score_components,
    } as any)
    assert.equal(guardUnknown, true, 'unknown chip with healthy tech/score must not be wrongly rejected as unsupportedChip')
  }

  // ── T7: loadChipReconcileReceipts reads latest observability_events receipt per date ──
  {
    const db = createMockD1({
      all: (sql) => {
        if (sql.includes('FROM observability_events')) {
          return [
            {
              date: '2026-11-18',
              status: 'partial_excluded',
              evidence: JSON.stringify({
                business_date: '2026-11-18',
                status: 'partial_excluded',
                attempt: 4,
                official_absent_symbols: ['8272'],
                excluded_symbols: ['2454'],
                official_sha256: 'abc',
                canonical_sha256: 'def',
              }),
            },
            {
              date: '2026-11-18',
              status: 'retrying',
              evidence: JSON.stringify({
                business_date: '2026-11-18',
                status: 'retrying',
                attempt: 1,
                official_absent_symbols: ['8272'],
                excluded_symbols: ['2454', '9999'],
                official_sha256: 'old',
                canonical_sha256: 'old',
              }),
            },
          ]
        }
        return []
      },
    })
    const receipts = await loadChipReconcileReceipts(db, ['2026-11-18'])
    const rec = receipts.get('2026-11-18')
    assert.ok(rec)
    assert.equal(rec.status, 'partial_excluded')
    assert.ok(rec.officialAbsentSymbols.has('8272'))
    assert.ok(rec.excludedSymbols.has('2454'))
    assert.equal(typeof loadMarketDataFromD1, 'function')
  }

  console.log('✅ chipInstitutionalReconcile.test.ts PASS (7/7 suites)')
}

runTests().catch((err) => {
  console.error(err)
  process.exit(1)
})
