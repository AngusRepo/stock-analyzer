import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  classifyInstitutionalChipReconcile,
  reconcileDailyInstitutionalChips,
  recordChipReconcileUnhandledFailure,
  loadChipReconcileReceipts,
  canonicalPresentOrdinarySymbols,
  sha256SymbolSet,
  CHIP_RECONCILE_BACKOFF_SECONDS,
  type ChipReconcileRetryReason,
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
import {
  dispatchChipReconcileFinLabRefetch,
  handleChipReconcileRetryMessage,
  runChipReconcileIsolatedForBulkFetch,
} from './updateOrchestrator'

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

  // ── T2: Wei AQ Q1(b) + N2 — background 10/20/40m retries (never blocks evening chain, alerts immediately, partial_excluded only after 3 retries) ──
  {
    const kv = createMockKV()
    const persistedRows: MockRow[] = []
    const scheduled: Array<{ date: string; attempt: number; delay: number; reason: ChipReconcileRetryReason }> = []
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
    const baseDeps = {
      fetchOfficial: async () => [
        { symbol: '2330', foreign_net: 50000, trust_net: 1000, dealer_net: 0 },
        { symbol: '2454', foreign_net: 12000, trust_net: 3000, dealer_net: 0 },
      ],
      sleep: async () => {},
      scheduleBackgroundRetry: async (
        _env: any,
        date: string,
        attempt: number,
        delay: number,
        reason: ChipReconcileRetryReason,
      ) => {
        scheduled.push({ date, attempt, delay, reason })
      },
      sendAlert: async (_env: any, key: string, _cron: string, msg: string, meta: Record<string, unknown>) => {
        alerts.push({ key, msg, meta })
      },
    }

    // Initial evening-chain run + background retries 1 & 2 -> schedule 10m (600s), 20m (1200s), 40m (2400s);
    // proceed = true (does NOT block evening chain), alertSent = true (never silent!)
    const initial = await reconcileDailyInstitutionalChips(env, '2026-11-18', baseDeps)
    assert.equal(initial.status, 'retrying')
    assert.equal(initial.proceed, true, 'Wei Q1(b): retrying must not block evening chain')
    assert.equal(initial.delaySeconds, 600)
    assert.equal(initial.alertSent, true, 'N2: retrying must alert immediately (never silent)')

    const bg1 = await reconcileDailyInstitutionalChips(env, '2026-11-18', { ...baseDeps, isBackgroundRetry: true, retryAttempt: 1 })
    assert.equal(bg1.status, 'retrying')
    assert.equal(bg1.delaySeconds, 1200)
    assert.equal(bg1.alertSent, true)

    const bg2 = await reconcileDailyInstitutionalChips(env, '2026-11-18', { ...baseDeps, isBackgroundRetry: true, retryAttempt: 2 })
    assert.equal(bg2.status, 'retrying')
    assert.equal(bg2.delaySeconds, 2400)
    assert.equal(bg2.alertSent, true)

    assert.deepEqual(scheduled.map((d) => d.delay), [...CHIP_RECONCILE_BACKOFF_SECONDS])
    assert.deepEqual(scheduled.map((d) => d.reason), ['canonical_mismatch', 'canonical_mismatch', 'canonical_mismatch'])

    // Background retry 3 (after 10/20/40m retries exhausted) -> partial_excluded with exact stock_id + alert
    const exhausted = await reconcileDailyInstitutionalChips(env, '2026-11-18', { ...baseDeps, isBackgroundRetry: true, retryAttempt: 3 })
    assert.equal(exhausted.status, 'partial_excluded')
    assert.equal(exhausted.proceed, true, 'exhausted reconcile must NOT fail update; it excludes only mismatched stocks')
    assert.deepEqual(exhausted.excludedSymbols, ['2454'])
    assert.deepEqual(exhausted.officialAbsentSymbols, ['8272'])
    assert.equal(exhausted.alertSent, true)
    assert.equal(alerts.length, 4)
    assert.ok(alerts[3].msg.includes('2454'), `operator alert must list excluded stock_id, got: ${alerts[3].msg}`)
    assert.ok(!alerts[3].msg.includes('2330'), 'non-excluded ok symbol must not be listed as excluded')
    assert.equal(persistedRows.at(-1)?.status, 'partial_excluded')
    assert.deepEqual(persistedRows.at(-1)?.excluded_symbols, ['2454'])
  }

  // ── T3: Official TWSE/TPEx unreachable -> alert + unreconciled + background 10/20/40m retry (Wei Q1(b)) ──
  {
    const kv = createMockKV()
    let officialCalls = 0
    const sleeps: number[] = []
    const scheduled: Array<{ attempt: number; delay: number; reason: ChipReconcileRetryReason }> = []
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
      scheduleBackgroundRetry: async (_env, _date, attempt, delay, reason) => {
        scheduled.push({ attempt, delay, reason })
      },
      sendAlert: async (_env, _key, _cron, msg, meta) => { alerts.push({ msg, meta }) },
    })
    assert.equal(officialCalls, 3, 'must retry official fetch 3 times')
    assert.equal(sleeps.length, 2, 'must sleep between official retry attempts')
    assert.equal(res.status, 'unreconciled')
    assert.equal(res.proceed, true)
    assert.equal(res.alertSent, true)
    assert.equal(res.delaySeconds, 600, 'Wei Q1(b): official outage must schedule 10m background reconcile retry')
    assert.deepEqual(scheduled, [{ attempt: 1, delay: 600, reason: 'official_unavailable' }])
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

    // Contrast: if 11/18 was suspended (Trading_Volume === 0), stock's own last 5 active sessions are [11/13,11/16,11/17,11/19,11/20]
    const chipsWith1113: CanonicalScreenerChip[] = [
      { date: '2026-11-13', stock_id: '8272', name: 'foreign', buy: 10000, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
      { date: '2026-11-13', stock_id: '8272', name: 'trust', buy: 0, sell: 0, source: 'finlab.institutional_investors_trading_summary' },
      ...missing1118Chips,
    ]
    const suspendedVols = dates.map((d) => (d === '2026-11-18' ? 0 : 1_000_000))
    const pricesSuspended = makePrices('8272', dates, suspendedVols)
    const builtSuspended = buildStockData(pricesSuspended, chipsWith1113)
    const rawSuspended = deriveScreenerStrategyRawSignals(pricesSuspended, builtSuspended.chips.get('8272'))
    assert.equal(rawSuspended.foreignTrustNet5d, 41505, 'suspended day (volume=0) uses stock own last 5 active sessions (10000 + 31505 = 41505)')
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
  }

  // ── T8: N2 + N3 orchestrator wiring — background retry refetches FinLab & overwrites receipt; reconcile throw isolated from TWSE/TPEx fallback ──
  {
    const kv = createMockKV()
    const insertedEvents: Array<{ status: string; evidence: Record<string, unknown> }> = []
    let canonicalFixed = false
    const db = createMockD1({
      all: (sql) => {
        if (sql.includes('FROM stock_prices')) return [{ stock_id: '2330', volume: 1_000_000 }, { stock_id: '2454', volume: 500_000 }]
        if (sql.includes('FROM canonical_chip_daily')) {
          return canonicalFixed
            ? [
                { stock_id: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 },
                { stock_id: '2454', foreign_net: 2000, trust_net: 0, dealer_net: 0 },
              ]
            : [{ stock_id: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 }]
        }
        if (sql.includes('FROM stocks')) return [{ id: 1, symbol: '2330' }, { id: 2, symbol: '2454' }]
        return []
      },
      run: (sql, args) => {
        if (sql.includes('INSERT INTO observability_events')) {
          insertedEvents.push({ status: String(args[5]), evidence: JSON.parse(String(args[9] ?? '{}')) })
        }
      },
    })
    const sentQueueMsgs: any[] = []
    const env = {
      DB: db,
      KV: kv,
      UPDATE_QUEUE: { send: async (msg: any, opts?: any) => { sentQueueMsgs.push({ msg, opts }) } },
    } as any

    // Step 1: N2 order — sync -> reconcile; when recovered to `ok`, does NOT dispatch redundant FinLab refetch
    let refetchCalled = 0
    let syncCalled = 0
    canonicalFixed = true
    const retryRes = await handleChipReconcileRetryMessage(
      env,
      { triggerTime: '2026-11-18', attempt: 1, reconcileReason: 'canonical_mismatch' },
      {
        refetchFinLab: async () => {
          refetchCalled += 1
          return 'triggered (run_id=test)'
        },
        syncCanonical: async () => { syncCalled += 1 },
        reconcile: async (e, d, opts) => reconcileDailyInstitutionalChips(e, d, {
          ...opts,
          fetchOfficial: async () => [
            { symbol: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 },
            { symbol: '2454', foreign_net: 2000, trust_net: 0, dealer_net: 0 },
          ],
          sleep: async () => {},
          sendAlert: async () => {},
        }),
      },
    )
    assert.equal(syncCalled, 1, 'canonical_mismatch background retry must sync canonical mirror before reconcile')
    assert.equal(refetchCalled, 0, 'N2: recovered ok retry must NOT dispatch another FinLab refetch')
    assert.equal(retryRes.refetched, false)
    assert.equal(retryRes.status, 'ok', 'recovered background retry must overwrite receipt with status=ok')
    assert.equal(insertedEvents.at(-1)?.status, 'ok')

    // Step 2: official_unavailable background retry does NOT refetch FinLab, only re-reconciles & overwrites receipt
    let refetchOfficial = 0
    const offRes = await handleChipReconcileRetryMessage(
      env,
      { triggerTime: '2026-11-18', attempt: 1, reconcileReason: 'official_unavailable' },
      {
        refetchFinLab: async () => { refetchOfficial += 1; return 'ok' },
        syncCanonical: async () => {},
        reconcile: async (e, d, opts) => reconcileDailyInstitutionalChips(e, d, {
          ...opts,
          fetchOfficial: async () => [
            { symbol: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 },
            { symbol: '2454', foreign_net: 2000, trust_net: 0, dealer_net: 0 },
          ],
          sleep: async () => {},
          sendAlert: async () => {},
        }),
      },
    )
    assert.equal(refetchOfficial, 0, 'official_unavailable retry should not unnecessarily re-trigger FinLab')
    assert.equal(offRes.status, 'ok')

    // Step 3: N3 recordChipReconcileUnhandledFailure alerts, persists unreconciled, and schedules 10m retry
    const errAlerts: string[] = []
    await recordChipReconcileUnhandledFailure(env, '2026-11-18', 'd1_timeout', {
      sendAlert: async (_e, _k, _c, m) => { errAlerts.push(m) },
    })
    assert.equal(errAlerts.length, 1)
    assert.equal(insertedEvents.at(-1)?.status, 'unreconciled')
    assert.equal(sentQueueMsgs.at(-1)?.msg?.type, 'chip_reconcile_retry')
    assert.equal(sentQueueMsgs.at(-1)?.opts?.delaySeconds, 600)

    // Step 4: N1 + N2 real default-deps test — handleChipReconcileRetryMessage (WITHOUT injecting refetchFinLab!)
    // (a) Non-final retrying: runs sync -> reconcile -> dispatches /api/finlab/backfill/run with key_scope_json={"chip_diversity":[]}
    //     and reuse_successful_artifacts=false, continue_evening_chain=false; refetched=true ONLY on triggered! (kills R5 & N1!)
    // (b) Final retry (partial_excluded): MUST NOT dispatch any FinLab backfill!
    // (c) Failed dispatch ("failed (...)"): refetched MUST stay false!
    {
      const capturedRequests: Array<{ url: string; body: Record<string, unknown> }> = []
      const order: string[] = []
      let fetchStatus = 200
      const origFetch = globalThis.fetch
      globalThis.fetch = (async (input: any, init?: any) => {
        const url = String(input)
        order.push(`fetch:${new URL(url).pathname}`)
        capturedRequests.push({
          url,
          body: JSON.parse(String(init?.body ?? '{}')),
        })
        if (fetchStatus !== 200) {
          return new Response(JSON.stringify({ detail: 'controller_down' }), { status: fetchStatus })
        }
        return new Response(JSON.stringify({ run_id: 'chip-reconcile-test', function_call_id: 'fc-chip-1' }), { status: 200 })
      }) as any
      const fetchEnv = {
        ...env,
        ML_CONTROLLER_URL: 'https://controller.test',
        ML_CONTROLLER_SECRET: 'tok',
        FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: 'true',
        FINLAB_BACKFILL_GCS_BUCKET: 'test-bucket',
      } as any
      try {
        // (a) Non-final retry (still retrying): default refetchFinLab runs AFTER reconcile
        const r1 = await handleChipReconcileRetryMessage(
          fetchEnv,
          { triggerTime: '2026-11-18', attempt: 1, reconcileReason: 'canonical_mismatch' },
          {
            syncCanonical: async () => { order.push('sync') },
            reconcile: async () => {
              order.push('reconcile')
              return { status: 'retrying', summary: 'chip_reconcile=retrying' }
            },
          },
        )
        assert.deepEqual(order, ['sync', 'reconcile', 'fetch:/finlab/backfill/run'], 'N2: sync -> reconcile -> dispatch order required (kills R5)')
        assert.equal(r1.status, 'retrying')
        assert.equal(r1.refetched, true, 'N2: refetched must be true when runFinLabV4Backfill returns triggered')
        assert.equal(capturedRequests.length, 1)
        const reqBody = capturedRequests[0].body
        assert.equal(reqBody.lanes, 'chip_diversity', 'F1: must refetch ONLY chip_diversity lane')
        assert.equal(reqBody.canonical_datasets, 'canonical_chip_daily')
        assert.equal(reqBody.reuse_successful_artifacts, false, 'F1: must disable artifact reuse so fresh FinLab data is fetched')
        assert.equal(reqBody.continue_evening_chain, false, 'F1: must NOT continue evening chain or trigger runQueueUpdate')
        assert.equal(reqBody.daily_source_refresh, true)
        assert.equal(reqBody.callback_mode, undefined, 'F1: must NOT run evening_chain callback continuation')
        assert.deepEqual(
          JSON.parse(String(reqBody.key_scope_json ?? '{}')),
          { chip_diversity: [] },
          'N1: key_scope_json MUST be {"chip_diversity":[]} (full chip_diversity lane so non-institutional columns are never NULLed)',
        )
        assert.equal(
          reqBody.canonical_keep_existing_when_null,
          'canonical_chip_daily',
          'N1b: chip reconcile refetch MUST pass canonical_keep_existing_when_null=canonical_chip_daily so failed non-institutional fields never NULL existing columns',
        )
        assert.equal(
          reqBody.post_writebacks,
          false,
          'S-2: chip reconcile refetch must skip macro/external-evidence post_writebacks',
        )

        // (b) Final retry returning partial_excluded: MUST NOT dispatch a dangling unverified FinLab refetch!
        const rFinal = await handleChipReconcileRetryMessage(
          fetchEnv,
          { triggerTime: '2026-11-18', attempt: 3, reconcileReason: 'canonical_mismatch' },
          {
            syncCanonical: async () => {},
            reconcile: async () => ({ status: 'partial_excluded', summary: 'chip_reconcile=partial_excluded' }),
          },
        )
        assert.equal(rFinal.status, 'partial_excluded')
        assert.equal(rFinal.refetched, false)
        assert.equal(capturedRequests.length, 1, 'N2: final partial_excluded retry must NOT call /finlab/backfill/run')

        // (c) Failed dispatch returning "failed (...)": refetched MUST be false!
        fetchStatus = 500
        const rFailedDispatch = await handleChipReconcileRetryMessage(
          fetchEnv,
          { triggerTime: '2026-11-18', attempt: 2, reconcileReason: 'canonical_mismatch' },
          {
            syncCanonical: async () => {},
            reconcile: async () => ({ status: 'retrying', summary: 'chip_reconcile=retrying' }),
          },
        )
        assert.equal(rFailedDispatch.refetched, false, 'N2: failed dispatch summary must NOT mark refetched=true')
      } finally {
        globalThis.fetch = origFetch
      }
    }

    // Step 5: S1 behavioral test — runChipReconcileIsolatedForBulkFetch catches throw without rethrowing (kills X6!)
    {
      const recordedFailures: string[] = []
      const isolated = await runChipReconcileIsolatedForBulkFetch(env, '2026-11-18', {
        reconcile: async () => { throw new Error('simulated_d1_boom') },
        recordFailure: async (_e, _d, msg) => { recordedFailures.push(msg) },
      })
      assert.equal(isolated.proceed, true, 'S1/N3: reconcile throw must be caught and proceed without hitting TWSE/TPEx fallback')
      assert.ok(isolated.summary.includes('unreconciled_error'))
      assert.deepEqual(recordedFailures, ['simulated_d1_boom'])
    }

    // Step 6: S3 behavioral test — handleChipReconcileRetryMessage catches reconcile throw without redelivery loop
    {
      const bgErrRes = await handleChipReconcileRetryMessage(
        env,
        { triggerTime: '2026-11-18', attempt: 2, reconcileReason: 'official_unavailable' },
        {
          reconcile: async () => { throw new Error('simulated_bg_boom') },
        },
      )
      assert.equal(bgErrRes.status, 'unreconciled')
      assert.ok(bgErrRes.summary.includes('bg_retry_error'))
    }

    // Step 7: F2 unified canonical_sha256 — includes ALL ordinary stocks in canonical_chip_daily regardless of trading volume
    {
      // 2937 has institutional row in canonical_chip_daily even though NOT traded on 2026-12-16 (same as prod 12/16 finding!)
      const canonicalRowsF2 = [
        { stock_id: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 },
        { stock_id: '2937', foreign_net: -500, trust_net: 0, dealer_net: 0 }, // non-traded stock with institutional value
        { stock_id: '0050', foreign_net: 9000, trust_net: 0, dealer_net: 0 }, // ETF ignored
      ]
      const expectedSet = canonicalPresentOrdinarySymbols(canonicalRowsF2)
      assert.deepEqual(expectedSet, ['2330', '2937'])
      const expectedSha = await sha256SymbolSet(expectedSet)

      const dbF2 = createMockD1({
        all: (sql) => {
          if (sql.includes('FROM stock_prices')) return [{ stock_id: '2330', volume: 1_000_000 }] // 2937 NOT traded!
          if (sql.includes('FROM canonical_chip_daily')) return canonicalRowsF2
          if (sql.includes('FROM stocks')) return [{ id: 1, symbol: '2330' }, { id: 2, symbol: '2937' }]
          return []
        },
      })
      const okOutcome = await reconcileDailyInstitutionalChips({ DB: dbF2, KV: createMockKV() } as any, '2026-12-16', {
        fetchOfficial: async () => [{ symbol: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 }],
        sleep: async () => {},
        sendAlert: async () => {},
      })
      const unrecOutcome = await reconcileDailyInstitutionalChips({ DB: dbF2, KV: createMockKV() } as any, '2026-12-16', {
        fetchOfficial: async () => { throw new Error('503') },
        sleep: async () => {},
        scheduleBackgroundRetry: async () => {},
        sendAlert: async () => {},
      })
      assert.equal(okOutcome.canonicalSha256, expectedSha, 'F2: ok receipt canonical_sha256 must include non-traded ordinary stocks (parity with PR-B #701)')
      assert.equal(unrecOutcome.canonicalSha256, expectedSha, 'F2: unreconciled receipt canonical_sha256 must match ok receipt identically')
      // Cross-language SHA-256 contract lock (parity with Python json.dumps(["2330","2937"], separators=(",",":")))
      assert.equal(expectedSha, 'f90ecb4858afdc7951b559988b8555b7ee1184480a19a25cfcfe2b9cd471150b')
    }

    // Step 8: Structural guard on updateOrchestrator.ts (kills M1, R8, & F1/N3 regressions)
    const orchSrc = readFileSync(new URL('./updateOrchestrator.ts', import.meta.url), 'utf8')
    assert.ok(orchSrc.includes("if (msg.type === 'chip_reconcile_retry')"), 'queue handler must dispatch chip_reconcile_retry')
    assert.ok(
      orchSrc.includes('const reconcile = await runChipReconcileIsolatedForBulkFetch(env, twDate)'),
      'S-a (kills R8): runBulkFetch must invoke runChipReconcileIsolatedForBulkFetch(env, twDate) directly',
    )
    assert.ok(!orchSrc.includes('deps.refetchFinLab ?? ((e, d) => runDailyUpdate'), 'F1: background retry must NOT default to runDailyUpdate')
    const waitingGuards = orchSrc.match(/if \(bulkSummary\.startsWith\('source waiting;'\)\)/g) ?? []
    assert.equal(waitingGuards.length, 2, 'both continueAfterFinLabBackfillWork and source_readiness_retry must honor source waiting;')
  }

  // ── T9: N4 + N5/Wei Q2(b) + N7 loadMarketDataFromD1 end-to-end integration (kills M2, M3, N2 silent exclude, N4, N5) ──
  {
    // 7 market sessions: D1..D7.
    // - 8272 trades all 7 days, zero institutional trade on D5 (11/18), canonical nets on D3..D7 sum to 31505 (95505-18000+0-2000-44000).
    // - 4174 (suspended stock): trades D1, D2, D3, NO PRICE ROWS on D4 & D5 (suspended!), resumes D6 & D7.
    //   Its own last 5 active price sessions are [D1, D2, D3, D6, D7] -> canonical nets [1000, 2000, 3000, 4000, 5000] = 15000!
    // - 9999 trades all 7 days, flagged in latest receipt's excluded_symbols.
    const allDates = ['2026-11-12', '2026-11-13', '2026-11-16', '2026-11-17', '2026-11-18', '2026-11-19', '2026-11-20']
    const makeIntegrationEnv = (receipts: MockRow[], options?: { staleMaxDate?: boolean }) => {
      const kv = createMockKV()
      const opsLogs: string[] = []
      const canonicalAll: MockRow[] = [
        // 8272: D3=95505, D4=-18000, D5=(absent zero-trade!), D6=-2000, D7=-44000
        { stock_id: '8272', date: '2026-11-16', market_segment: 'OTC', foreign_net: 95505, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '8272', date: '2026-11-17', market_segment: 'OTC', foreign_net: -18000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '8272', date: '2026-11-19', market_segment: 'OTC', foreign_net: -2000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '8272', date: '2026-11-20', market_segment: 'OTC', foreign_net: -44000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        // 4174: D1=1000, D2=2000, D3=3000, (D4 & D5 suspended), D6=4000, D7=5000 -> own 5d net = 15000!
        { stock_id: '4174', date: '2026-11-12', market_segment: 'OTC', foreign_net: 1000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '4174', date: '2026-11-13', market_segment: 'OTC', foreign_net: 2000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '4174', date: '2026-11-16', market_segment: 'OTC', foreign_net: 3000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '4174', date: '2026-11-19', market_segment: 'OTC', foreign_net: 4000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '4174', date: '2026-11-20', market_segment: 'OTC', foreign_net: 5000, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        // 9999: present on D5 so D5 has institutional market data even without 8272
        { stock_id: '9999', date: '2026-11-16', market_segment: 'LISTED', foreign_net: 500, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '9999', date: '2026-11-17', market_segment: 'LISTED', foreign_net: 500, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '9999', date: '2026-11-18', market_segment: 'LISTED', foreign_net: 500, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '9999', date: '2026-11-19', market_segment: 'LISTED', foreign_net: 500, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
        { stock_id: '9999', date: '2026-11-20', market_segment: 'LISTED', foreign_net: 500, trust_net: 0, dealer_net: 0, source: 'finlab.institutional_investors_trading_summary' },
      ].filter((r) => !(options?.staleMaxDate && r.date === '2026-11-20'))

      const priceRows: MockRow[] = []
      for (const d of allDates) {
        priceRows.push({ stock_id: 1, date: d, open: 100, high: 102, low: 99, close: 101, volume: 200_000, avg_price: 100.5 })
        if (d !== '2026-11-17' && d !== '2026-11-18') {
          // 4174 has NO price rows on D4 (11/17) & D5 (11/18) — real suspension pattern!
          priceRows.push({ stock_id: 2, date: d, open: 50, high: 52, low: 49, close: 51, volume: 150_000, avg_price: 50.5 })
        }
        priceRows.push({ stock_id: 3, date: d, open: 80, high: 82, low: 79, close: 81, volume: 300_000, avg_price: 80.5 })
      }

      const db = createMockD1({
        all: (sql, args) => {
          if (/WITH RECURSIVE[\s\S]*FROM stock_prices/.test(sql)) {
            return [...allDates].reverse().map((date) => ({ date }))
          }
          if (/FROM stock_prices/.test(sql)) {
            const [minD, maxD] = args as [string, string]
            return priceRows.filter((r) => String(r.date) >= minD && String(r.date) <= maxD)
          }
          if (/FROM stocks/.test(sql)) {
            return [
              { id: 1, symbol: '8272', market: 'OTC', in_current_watchlist: 1 },
              { id: 2, symbol: '4174', market: 'OTC', in_current_watchlist: 1 },
              { id: 3, symbol: '9999', market: 'TWSE', in_current_watchlist: 1 },
            ]
          }
          if (/DISTINCT date FROM chip_data/.test(sql) || /FROM chip_data/.test(sql)) return []
          if (/DISTINCT date FROM canonical_chip_daily/.test(sql)) {
            const [minD, maxD] = args as [string, string]
            const ds = [...new Set(canonicalAll.map((r) => String(r.date)))].filter((d) => d >= minD && d <= maxD).sort().reverse()
            return ds.map((date) => ({ date }))
          }
          if (/FROM canonical_chip_daily/.test(sql)) {
            if (sql.includes('WHERE date IN (')) {
              const dateSet = new Set(args.filter((a) => /^\d{4}-\d{2}-\d{2}$/.test(String(a))).map(String))
              const symSet = new Set(args.filter((a) => /^\d{4}$/.test(String(a))).map(String))
              return canonicalAll.filter((r) => dateSet.has(String(r.date)) && symSet.has(String(r.stock_id)))
            }
            const [minD, maxD] = args as [string, string]
            return canonicalAll.filter((r) => String(r.date) >= minD && String(r.date) <= maxD)
          }
          if (/FROM canonical_broker_flow_daily/.test(sql)) return []
          if (/FROM observability_events/.test(sql)) {
            const requested = new Set(args.slice(1).map(String))
            return receipts.filter((r) => requested.has(String(r.date)))
          }
          return []
        },
        run: (sql, args) => {
          if (sql.includes('INSERT INTO system_logs')) opsLogs.push(String(args[2] ?? ''))
        },
      })
      return { env: { DB: db, KV: kv } as any, opsLogs }
    }

    // (a) Verified receipts: 8272 official_absent -> 31505 (kills M2); 9999 partial_excluded -> excluded (kills M3);
    //     4174 resumed after missing-price-row suspension on D4/D5 -> own 5 active sessions sum to 15000 (verifies N5 / Wei Q2(b))!
    {
      const { env } = makeIntegrationEnv([
        {
          date: '2026-11-18',
          status: 'ok',
          evidence: JSON.stringify({ status: 'ok', attempt: 1, official_absent_symbols: ['8272'], excluded_symbols: [] }),
        },
        {
          date: '2026-11-20',
          status: 'partial_excluded',
          evidence: JSON.stringify({ status: 'partial_excluded', attempt: 4, official_absent_symbols: [], excluded_symbols: ['9999'] }),
        },
      ])
      const data = await loadMarketDataFromD1(env, 20, 5, '2026-11-20')
      assert.ok(data.chipReconcileExcludedSymbols.has('9999'), 'M3: partial_excluded receipt must populate chipReconcileExcludedSymbols')
      assert.ok(!data.chipReconcileExcludedSymbols.has('8272'))
      const chip8272_1118 = data.allChips.find((c) => c.stock_id === '8272' && c.date === '2026-11-18' && c.name === 'foreign')
      assert.equal(chip8272_1118?.source, 'official_absent', 'M2: verified ok receipt must inject source=official_absent')

      const built = buildStockData(data.allPrices, data.allChips)
      const raw8272 = deriveScreenerStrategyRawSignals(built.prices.get('8272')!, built.chips.get('8272'))
      assert.equal(raw8272.foreignTrustNet5d, 31505, 'M2: loadMarketDataFromD1 -> buildStockData -> 8272 5d net must be 31505')

      const raw4174 = deriveScreenerStrategyRawSignals(built.prices.get('4174')!, built.chips.get('4174'))
      assert.equal(raw4174.foreignTrustNet5d, 15000, 'N5/Q2(b): resumed stock 4174 (missing price rows on D4/D5) must sum its own last 5 active sessions (15000), NOT null')
    }

    // (b) Wei 2026-12-17 AQ: retrying receipt MUST immediately exclude pending mismatch symbols (9999) AND emit alert;
    //     once background reconcile overwrites with `ok`, exclusion is lifted!
    {
      const { env, opsLogs } = makeIntegrationEnv([
        {
          date: '2026-11-20',
          status: 'retrying',
          evidence: JSON.stringify({ status: 'retrying', attempt: 1, official_absent_symbols: [], excluded_symbols: ['9999'] }),
        },
      ])
      const data = await loadMarketDataFromD1(env, 20, 5, '2026-11-20')
      assert.equal(data.chipReconcileExcludedSymbols.has('9999'), true, 'Wei AQ: retrying receipt MUST exclude pending mismatch symbols immediately')
      assert.equal(data.chipReconcileExcludedSymbols.has('8272'), false, 'non-mismatched symbols must stay eligible during retrying')
      assert.ok(opsLogs.some((m) => m.includes('retrying')), 'N2: retrying receipt in screener must emit alert (never silent)')

      // Contrast: once overwritten with `ok`, 9999 exclusion is lifted
      const { env: okEnv } = makeIntegrationEnv([
        {
          date: '2026-11-20',
          status: 'ok',
          evidence: JSON.stringify({ status: 'ok', attempt: 2, official_absent_symbols: [], excluded_symbols: [] }),
        },
      ])
      const okData = await loadMarketDataFromD1(okEnv, 20, 5, '2026-11-20')
      assert.equal(okData.chipReconcileExcludedSymbols.has('9999'), false, 'Wei AQ: ok receipt must lift previous retrying exclusion')
    }

    // (c) N4: missing receipt (pre-deploy / unreconciled day) keeps traded-without-row = 0 with source='unverified' (5d net NOT null!)
    {
      const { env } = makeIntegrationEnv([])
      const data = await loadMarketDataFromD1(env, 20, 5, '2026-11-20')
      const chip8272_1118 = data.allChips.find((c) => c.stock_id === '8272' && c.date === '2026-11-18' && c.name === 'foreign')
      assert.equal(chip8272_1118?.source, 'unverified', 'N4: unverified/pre-deploy zero-trade day must get source=unverified')
      const built = buildStockData(data.allPrices, data.allChips)
      const raw8272 = deriveScreenerStrategyRawSignals(built.prices.get('8272')!, built.chips.get('8272'))
      assert.equal(raw8272.foreignTrustNet5d, 31505, 'N4: missing receipt must NOT mask 8272 5d net to null')
    }

    // (d) N4 safety: genuinely stale chip date (zero market institutional rows on maxDate) must NOT fabricate unverified rows!
    {
      const { env } = makeIntegrationEnv([], { staleMaxDate: true })
      const data = await loadMarketDataFromD1(env, 20, 5, '2026-11-20')
      assert.equal(data.allChips.some((c) => c.date === '2026-11-20'), false, 'stale date with zero market chips must not fabricate unverified rows')
      assert.equal(data.chipFreshness.stale, true)
    }

    // (e) CR r3 N3 (Wei 12/17 AQ): official outage during active `retrying` MUST NOT lift exclusion before `ok`!
    {
      // Writer path: prior receipt is `retrying` (excluded=['9999']), official fetch fails 3 times
      const scheduledN3: Array<{ attempt: number; reason: ChipReconcileRetryReason }> = []
      const persistedN3: Array<{ status: string; excluded: string[] }> = []
      const priorReceiptRow = {
        date: '2026-11-20',
        status: 'retrying',
        evidence: JSON.stringify({
          business_date: '2026-11-20',
          status: 'retrying',
          attempt: 1,
          official_absent_symbols: ['8272'],
          excluded_symbols: ['9999'],
          official_sha256: 'abc',
          canonical_sha256: 'def',
        }),
      }
      const dbN3 = createMockD1({
        all: (sql) => {
          if (sql.includes('FROM stock_prices')) return [{ stock_id: '2330', volume: 1_000_000 }, { stock_id: '9999', volume: 200_000 }]
          if (sql.includes('FROM canonical_chip_daily')) return [{ stock_id: '2330', foreign_net: 1000, trust_net: 0, dealer_net: 0 }]
          if (sql.includes('FROM observability_events')) return [priorReceiptRow]
          return []
        },
        run: (sql, args) => {
          if (sql.includes('INSERT INTO observability_events')) {
            const ev = JSON.parse(String(args[9] ?? '{}'))
            persistedN3.push({ status: String(args[5]), excluded: ev.excluded_symbols ?? [] })
          }
        },
      })
      const envN3 = { DB: dbN3, KV: createMockKV() } as any

      // Non-exhausted retry (attempt=1) official outage -> preserves `retrying`, excluded=['9999'], reason='canonical_mismatch'
      const outMid = await reconcileDailyInstitutionalChips(envN3, '2026-11-20', {
        isBackgroundRetry: true,
        retryAttempt: 1,
        fetchOfficial: async () => { throw new Error('HTTP 503 TWSE outage') },
        sleep: async () => {},
        scheduleBackgroundRetry: async (_e, _d, attempt, _delay, reason) => { scheduledN3.push({ attempt, reason }) },
        sendAlert: async () => {},
      })
      assert.equal(outMid.status, 'retrying', 'N3: official outage during retrying must keep status=retrying')
      assert.deepEqual(outMid.excludedSymbols, ['9999'], 'N3: official outage during retrying must preserve excludedSymbols')
      assert.deepEqual(scheduledN3, [{ attempt: 2, reason: 'canonical_mismatch' }], 'N3: next retry must stay canonical_mismatch')
      assert.equal(persistedN3.at(-1)?.status, 'retrying')
      assert.deepEqual(persistedN3.at(-1)?.excluded, ['9999'])

      // Exhausted retry (attempt=3) official outage -> finalizes as `partial_excluded` preserving excluded=['9999']
      const outExhaust = await reconcileDailyInstitutionalChips(envN3, '2026-11-20', {
        isBackgroundRetry: true,
        retryAttempt: 3,
        fetchOfficial: async () => { throw new Error('HTTP 503 TWSE outage') },
        sleep: async () => {},
        scheduleBackgroundRetry: async (_e, _d, attempt, _delay, reason) => { scheduledN3.push({ attempt, reason }) },
        sendAlert: async () => {},
      })
      assert.equal(outExhaust.status, 'partial_excluded', 'N3: exhausted official outage after retrying must finalize partial_excluded')
      assert.deepEqual(outExhaust.excludedSymbols, ['9999'])

      // S-1 (kills M7): recordChipReconcileUnhandledFailure when prior receipt is `retrying` MUST preserve
      // status=retrying, excluded=['9999'], and schedule next retry with reason='canonical_mismatch'!
      const scheduledUnhandled: Array<{ attempt: number; reason: ChipReconcileRetryReason }> = []
      await recordChipReconcileUnhandledFailure(envN3, '2026-11-20', 'bg_retry_attempt_1:d1_boom', {
        isBackgroundRetry: true,
        retryAttempt: 1,
        scheduleBackgroundRetry: async (_e, _d, attempt, _delay, reason) => { scheduledUnhandled.push({ attempt, reason }) },
        sendAlert: async () => {},
      })
      assert.equal(persistedN3.at(-1)?.status, 'retrying', 'S-1 (kills M7): unhandled failure during retrying must keep status=retrying')
      assert.deepEqual(persistedN3.at(-1)?.excluded, ['9999'], 'S-1 (kills M7): unhandled failure during retrying must preserve excludedSymbols')
      assert.deepEqual(scheduledUnhandled, [{ attempt: 2, reason: 'canonical_mismatch' }], 'S-1: unhandled failure during retrying must keep canonical_mismatch reason')

      // Reader defense-in-depth: `unreconciled` on top of `retrying` (without `ok`) still excludes 9999 in screener!
      const { env: unrecOnRetryingEnv } = makeIntegrationEnv([
        {
          date: '2026-11-20',
          status: 'unreconciled',
          evidence: JSON.stringify({ status: 'unreconciled', attempt: 2, official_absent_symbols: [], excluded_symbols: [] }),
        },
        priorReceiptRow,
      ])
      const unrecData = await loadMarketDataFromD1(unrecOnRetryingEnv, 20, 5, '2026-11-20')
      assert.equal(unrecData.chipReconcileExcludedSymbols.has('9999'), true, 'N3: unreconciled over retrying without ok must NOT lift exclusion')

      // Contrast: `retrying` -> `ok` -> `unreconciled` DOES keep 9999 unexcluded (because `ok` already lifted it)
      const { env: unrecAfterOkEnv } = makeIntegrationEnv([
        {
          date: '2026-11-20',
          status: 'unreconciled',
          evidence: JSON.stringify({ status: 'unreconciled', attempt: 3, official_absent_symbols: [], excluded_symbols: [] }),
        },
        {
          date: '2026-11-20',
          status: 'ok',
          evidence: JSON.stringify({ status: 'ok', attempt: 2, official_absent_symbols: [], excluded_symbols: [] }),
        },
        priorReceiptRow,
      ])
      const afterOkData = await loadMarketDataFromD1(unrecAfterOkEnv, 20, 5, '2026-11-20')
      assert.equal(afterOkData.chipReconcileExcludedSymbols.has('9999'), false, 'N3: ok between retrying and unreconciled keeps exclusion lifted')
    }

    // (f) CR r3 S-b (kills R9): >95 extra resumed-stock dates MUST chunk D1 bind params to <= 90 per query!
    {
      const bindCounts: number[] = []
      const manyDates = Array.from({ length: 105 }, (_, i) => {
        const d = new Date(Date.UTC(2026, 5, 1 + i))
        return d.toISOString().slice(0, 10)
      })
      const manyPrices: MockRow[] = []
      // 95 stocks each missing last 5 sessions except resumed on maxDate, spanning 95 distinct extra dates
      for (let s = 1; s <= 95; s++) {
        const d1 = manyDates[s - 1]
        const dLast = manyDates[manyDates.length - 1]
        manyPrices.push({ stock_id: s, date: d1, open: 10, high: 11, low: 9, close: 10, volume: 100_000, avg_price: 10 })
        manyPrices.push({ stock_id: s, date: dLast, open: 10, high: 11, low: 9, close: 10, volume: 100_000, avg_price: 10 })
      }
      const dbMany = createMockD1({
        all: (sql, args) => {
          if (sql.includes('WHERE date IN (')) {
            bindCounts.push(args.length)
            assert.ok(args.length <= 90, `S-b (kills R9): D1 bind param count ${args.length} exceeded 90`)
            return []
          }
          if (/WITH RECURSIVE[\s\S]*FROM stock_prices/.test(sql)) {
            return [...manyDates].reverse().map((date) => ({ date }))
          }
          if (/FROM stock_prices/.test(sql)) return manyPrices
          if (/FROM stocks/.test(sql)) {
            return Array.from({ length: 95 }, (_, i) => ({ id: i + 1, symbol: String(2000 + i), market: 'TWSE', in_current_watchlist: 1 }))
          }
          if (/DISTINCT date FROM canonical_chip_daily/.test(sql)) {
            return manyDates.slice(-5).reverse().map((date) => ({ date }))
          }
          return []
        },
      })
      await loadMarketDataFromD1({ DB: dbMany, KV: createMockKV() } as any, 105, 5, manyDates.at(-1)!)
      assert.ok(bindCounts.length >= 3, `S-b: expected multi-chunk queries for 95 extra dates, got ${bindCounts.length}`)
      assert.ok(bindCounts.every((n) => n <= 90), `S-b: every bind count must be <= 90, got ${JSON.stringify(bindCounts)}`)
    }
  }

  // ── T10: N6 passesLayer1TopUpQualityGuard recognizes 'partial_window_institutional_chip' (kills M7) ──
  {
    const baseCandidate = {
      symbol: '2330',
      score: 48,
      chip_score: 0,
      tech_score: 10, // brokenTrend = true (tech < 12)
      momentum_score: 12,
      raw_signals: {
        closeAboveMa20Pct: -0.01,
        volumeExpansion20: 1.2,
        rsi14: 55,
        foreignTrustNet5d: -5000,
        brokerNetAmount5d: 0,
        monthlyRevenueYoY: 15,
        eps: 5,
        roe: 12,
      },
    }
    const partialGuard = passesLayer1TopUpQualityGuard({
      ...baseCandidate,
      chip_evidence: { evidenceStatus: 'partial_window_institutional_chip' },
    } as any)
    assert.equal(partialGuard, true, 'N6/M7: partial_window_institutional_chip must be treated as chipUnknown, not unsupportedChip')

    const materializedGuard = passesLayer1TopUpQualityGuard({
      ...baseCandidate,
      chip_evidence: { evidenceStatus: 'materialized_institutional_only' },
    } as any)
    assert.equal(materializedGuard, false, 'contrast: materialized negative chip with brokenTrend must still be rejected')
  }

  console.log('✅ chipInstitutionalReconcile.test.ts PASS (10/10 suites)')
}

runTests().catch((err) => {
  console.error(err)
  process.exit(1)
})
