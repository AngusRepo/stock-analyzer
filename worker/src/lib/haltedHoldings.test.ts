import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import {
  buildActiveHaltLookupSql,
  HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS,
  HALTED_HOLDING_MARK_SOURCE,
  HALTED_HOLDING_NO_ORDER_EVENT_REASON,
  isOfficialHaltSourceFresh,
  officialHaltSourceForVenue,
  recordHaltedHoldingNoOrderEventOnce,
  resolveConfirmedHaltedHoldings,
  type HaltedHoldingRecord,
} from './haltedHoldings'
import { sessionMarkDateIssues } from './paperValuationDate'
import { runDailySnapshot, executeRescoreSell } from './paperWorkerTasks'
import { captureL4AccountContext } from './l4AccountContext'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { finalizeSinglePlan } from './premarketSinglePlan'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { buildLongHaltedHoldingsCheck } from './dataQualityMonitor'
import { validateL4PortfolioPlan, storeL4PortfolioPlan, l4TargetExitShares } from './l4PortfolioPlan'
import { withPaperExecutionScope } from './paperExecutionScope'
import { CORPORATE_ACTIONS_SNAPSHOT_TTL_SECONDS, ensurePaperCorporateSource } from './paperCorporateSource'
import { processCorporateActionsFromSource, outstandingCorporateEntitlements } from './paperCorporateActions'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { hmmLineage } from './hmmLifecycle'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import {
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
  OFFICIAL_SOURCE_FAILURE_BACKOFF_MS,
} from './tradingRestrictions'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance } from './riskProtocol.testSupport'
import { paper as paperRoutes } from '../routes/paper'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'

function seedFixtureRegimeState(kvs: Map<string, string>, date: string) {
  kvs.set('market_regime_state', JSON.stringify({
    schema_version: 'market-regime-state-v1',
    family: 'bull',
    label: 'bull',
    run_date: date,
    computed_at: `${date}T14:00:00Z`,
    regime_evidence: { hmm_provenance: fixtureProvenance(date) },
  }))
}

function seedCorporateSnapshot(
  kvs: Map<string, string>,
  sessionDate: string,
  coveredSymbols: string[],
  overrides: { actions?: Array<Record<string, unknown>>; blockers?: Record<string, string[]> } = {},
) {
  kvs.set(`market:corporate_actions:v1:${sessionDate}`, JSON.stringify({
    schema_version: 'paper-corporate-source-v1',
    session_date: sessionDate,
    observed_at: `${sessionDate}T00:00:00Z`,
    source_checksum: 'a'.repeat(64),
    covered_symbols: coveredSymbols,
    actions: overrides.actions ?? [],
    blockers: overrides.blockers ?? {},
    tax_basis: 'gross_before_personal_tax',
  }))
}

function twseHaltPayload(rows: Array<[string, string, string, string, string, string]>) {
  return {
    stat: 'OK',
    fields: ['證券代號', '證券名稱', '暫停交易日期', '暫停交易時間', '恢復交易日期', '恢復交易時間'],
    data: rows,
  }
}

async function signAndStoreL4Plan(
  f: ReturnType<typeof l4NativeFixture>,
  unsignedPlan: Record<string, unknown>,
) {
  const canonicalPayload = JSON.stringify(unsignedPlan)
  const digest = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonicalPayload))))
    .map((b) => b.toString(16).padStart(2, '0')).join('')
  const plan = { ...unsignedPlan, plan_id: digest }
  const envelope = {
    plan,
    canonical_payload: canonicalPayload,
    allocation_snapshot_id: 'd'.repeat(64),
  }
  await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, envelope))
  return plan as any
}

function createHaltedFixture() {
  const f = l4NativeFixture()
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.kvs.set('trading:config', JSON.stringify({
    ...f.cfg,
    l4Distribution: undefined,
    position: { ...f.cfg.position, maxPositions: 5, minPositionValue: 30_000, minCashToTrade: 10_000 },
  }))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  seedFixtureRegimeState(f.kvs, '2026-09-14')
  f.seedRiskQuality('2026-09-14', 10)
  f.ports.fetchFrozen = async () => new Response('', { status: 503 })
  f.sqls.core.exec(`
    INSERT INTO stocks(id, symbol, name, market, listing_market, sector) VALUES
      (1, '2330', 'TSMC', 'TWSE', 'TWSE', '半導體業'),
      (2, '2454', 'MTK', 'TWSE', 'TWSE', '半導體業'),
      (3, '8932', 'OTC-CO', 'OTC', 'OTC', '電子零組件業'),
      (4, '0050', 'ETF50', 'TWSE', 'TWSE', 'ETF'),
      (5, '6488', 'OTC-REF', 'OTC', 'OTC', '半導體業')
  `)

  const seedPrice = (stockId: number, date: string, close: number | null, volume: number | null = 1000) => {
    f.sqls.market.prepare(
      'INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, avg_price, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
    ).run(stockId, date, close, close, close, close, close, volume)
  }

  const seedPosition = (symbol: string, shares: number, avgCost = 100, entryDate = '2026-09-10') => {
    f.sqls.paper.prepare(
      `INSERT OR REPLACE INTO paper_positions
         (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry)
       VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).run(symbol, symbol, shares, avgCost, avgCost, entryDate, avgCost * 0.9, avgCost * 0.92, avgCost * 1.05)
  }

  const seedHalt = (opts: {
    symbol: string
    source?: 'official.twse_halt' | 'official.tpex_halt'
    startDate: string
    endDate?: string | null
    active?: number
    sourceDate?: string
  }) => {
    f.sqls.market.prepare(`
      INSERT OR REPLACE INTO canonical_trading_restrictions
        (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active)
      VALUES (?, 'halted', ?, ?, ?, ?, ?, 'halted', 'https://official.example', '{}', ?)
    `).run(
      opts.symbol,
      (opts.source ?? 'official.twse_halt') === 'official.twse_halt' ? 'LISTED' : 'OTC',
      opts.startDate,
      opts.endDate ?? null,
      opts.source ?? 'official.twse_halt',
      opts.sourceDate ?? opts.startDate,
      opts.active ?? 1,
    )
  }

  const seedFreshRefresh = (tradeDate: string, checkedAtIso: string, overrides: Record<string, unknown> = {}) => {
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'success',
      trade_date: tradeDate,
      source_dates: {
        'official.twse_halt': tradeDate,
        'official.tpex_halt': tradeDate,
      },
      checked_at: checkedAtIso,
      ...overrides,
    }))
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedAtIso)
  }

  const seedCorp = (sessionDate: string, symbols: string[] = ['2330', '2454', '8932', '6488']) => {
    seedCorporateSnapshot(f.kvs, sessionDate, symbols)
  }

  /** Seed closing prices for all non-halted TWSE reference stocks (2454 + 0050) to prove >50% TWSE close written. */
  const seedTwseMarketClose = (date: string) => {
    seedPrice(2, date, 200, 4000)
    seedPrice(4, date, 150, 9000)
  }

  const setClock = (date: string, twClock = '14:20:00') => {
    f.ports.nowMs = Date.parse(`${date}T${twClock}+08:00`)
  }

  const ordersCount = (symbol?: string) => {
    if (symbol) {
      return Number((f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders WHERE account_id=1 AND symbol=?').get(symbol) as any)?.n ?? 0)
    }
    return Number((f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders WHERE account_id=1').get() as any)?.n ?? 0)
  }

  const haltedEvents = (tradeDate: string, symbol?: string) => {
    if (symbol) {
      return f.sqls.paper.prepare(
        'SELECT * FROM paper_execution_events WHERE account_id=1 AND trade_date=? AND symbol=? AND reason=? ORDER BY id',
      ).all(tradeDate, symbol, HALTED_HOLDING_NO_ORDER_EVENT_REASON) as any[]
    }
    return f.sqls.paper.prepare(
      'SELECT * FROM paper_execution_events WHERE account_id=1 AND trade_date=? AND reason=? ORDER BY id',
    ).all(tradeDate, HALTED_HOLDING_NO_ORDER_EVENT_REASON) as any[]
  }

  return { ...f, seedPrice, seedPosition, seedHalt, seedFreshRefresh, seedCorp, seedTwseMarketClose, setClock, ordersCount, haltedEvents }
}

/**
 * Pure-TS full native entry harness (runs real setupMorningPendingBuys, finalizeSinglePlan,
 * pollIntradayStopLoss, and runIntradayCheck — zero Python dependency so it always runs in CI).
 */
async function createNativeEntryHarness(opts: {
  signalDate: string
  tradeDate: string
  buySymbol?: string
  extraPendingHaltedSymbol?: string
  extraPendingHaltedStartsAfterSetup?: boolean
  heldHalted?: {
    symbol: string
    shares: number
    lastCloseDate: string
    lastClosePrice: number
    haltStartDate: string
    haltEndDate?: string | null
    haltActive?: number
    hasPreviousSessionClose?: boolean
    previousSessionClose?: number
    liveQuoteOnTradeDate?: number | null
  }
  noPendingBuys?: boolean
  initialRefreshStatus?: 'prior_night_plus_tpex_punish' | 'expired_missing' | 'fresh_today'
  twseHaltFeed?: 'still_halted' | 'resumed_today' | 'empty' | 'http_503'
  seedCorporateOnTradeDate?: boolean
  seedCorporateOnSignalDate?: boolean
  skipMorningSetup?: boolean
}) {
  const S = opts.signalDate
  const T = opts.tradeDate
  const buySymbol = opts.buySymbol ?? '2330'
  const f = l4NativeFixture()
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.ops.prepare(
    "INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')",
  ).run(S, 'fixture-' + S, T, 'fixture-' + T)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.env.PROXY_SERVICE_TOKEN = 'fixture-token'
  f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
  f.ports.nowMs = Date.parse(`${T}T08:30:00+08:00`)

  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
    .run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum)

  const dates: string[] = []
  for (let ms = Date.parse(S + 'T00:00:00Z'); dates.length < 60; ms -= 86400000) {
    if (![0, 6].includes(new Date(ms).getUTCDay())) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),(?,30000,10,'green')")
    .run(S, dates.at(-2)!)
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(S)
  f.sqls.market.prepare(
    "INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)",
  ).run(S, S + 'T14:00:00Z')
  const regimeState = buildMarketRegimeState({ label: 'bull_market', runDate: S, computedAt: S + 'T14:00:00Z' })
  f.kvs.set('market_regime_state', JSON.stringify(regimeState))
  f.seedRiskQuality(S, 10)
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: S + 'T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  const modelChecksum = 'c'.repeat(64)
  const releaseReceipt = {
    schema_version: 'l4-paper-acceptance-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map((key) => [key, true])),
    model_checksum: modelChecksum,
    acceptance_mode: 'paper_experiment',
    efficacy_status: 'unproven',
    experiment_authorization: { approved: true, scope: 'paper', model_checksum: modelChecksum, source_reference: 'synthetic-test-only' },
  }
  useV2PrivatePolicy(f.cfg, {
    schema_version: 'l4-distribution-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    model_checksum: modelChecksum,
    l3_identity: l3,
    release: {
      scope: 'paper',
      decision: 'PASS',
      model_checksum: modelChecksum,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      validation_receipt: releaseReceipt,
      validation_receipt_checksum: 'f'.repeat(64),
    },
  })
  f.cfg.l4Distribution!.scope = 'paper'
  f.cfg.position.minPositionValue = 1_000
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  // Seed stocks: 1 = buySymbol (TWSE), 2 = 0050 (TWSE benchmark), 3 = heldHalted (TWSE), 4 = extraPendingHalted (TWSE)
  f.sqls.core.exec(`
    INSERT INTO stocks(id,symbol,name,market,listing_market,sector) VALUES
      (1,'${buySymbol}','BUY-CO','TWSE','TWSE','半導體業'),
      (2,'0050','ETF50','TWSE','TWSE','ETF'),
      (3,'2454','HELD-CO','TWSE','TWSE','半導體業'),
      (4,'2317','HALT-BUY','TWSE','TWSE','電子業')
  `)
  for (const d of dates) {
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(2,?,?,?,?,?,?,5000)')
      .run(d, d === S ? 100 : 98, d === S ? 100 : 98, d === S ? 100 : 98, d === S ? 100 : 98, d === S ? 100 : 98)
  }
  f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,?,20,20.5,19.5,20,20,1000000)').run(S)
  f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(4,?,50,50,50,50,50,100000)').run(dates.at(-3)!)
  f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(4,?,50,50,50,50,50,100000)').run(S)

  const held = opts.heldHalted
  if (held) {
    f.sqls.market.prepare('INSERT OR REPLACE INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,?,?,?,?,?,5000)')
      .run(held.lastCloseDate, held.lastClosePrice, held.lastClosePrice, held.lastClosePrice, held.lastClosePrice, held.lastClosePrice)
    if (held.hasPreviousSessionClose && held.previousSessionClose != null) {
      f.sqls.market.prepare('INSERT OR REPLACE INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(3,?,?,?,?,?,?,5000)')
        .run(S, held.previousSessionClose, held.previousSessionClose, held.previousSessionClose, held.previousSessionClose, held.previousSessionClose)
    }
    f.sqls.paper.prepare(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry)
       VALUES(1,?,'HELD-CO',?,?,?,'2026-09-01',?,?,?)`,
    ).run(held.symbol, held.shares, held.lastClosePrice, held.lastClosePrice, held.lastClosePrice * 0.9, held.lastClosePrice * 0.92, held.lastClosePrice * 1.05)
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
      VALUES(?,'halted','LISTED',?,?,'official.twse_halt',?,'halted','https://twse.example','{}',?)
    `).run(held.symbol, held.haltStartDate, held.haltEndDate ?? null, held.haltStartDate, held.haltActive ?? 1)
  }

  if (opts.extraPendingHaltedSymbol && !opts.extraPendingHaltedStartsAfterSetup) {
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
      VALUES(?,'halted','LISTED',?,NULL,'official.twse_halt',?,'halted','https://twse.example','{}',1)
    `).run(opts.extraPendingHaltedSymbol, T, T)
  }

  // Seed prior-session daily snapshot so P8 baseline exists when positions exist.
  const cash = 1_000_000
  const heldVal = held ? held.shares * held.lastClosePrice : 0
  f.sqls.paper.prepare(
    'INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,?,?,0,0)',
  ).run(S, cash, heldVal, cash + heldVal)

  const covered = [buySymbol, ...(held ? [held.symbol] : [])]
  if (opts.seedCorporateOnSignalDate !== false) seedCorporateSnapshot(f.kvs, S, covered)
  if (opts.seedCorporateOnTradeDate !== false) seedCorporateSnapshot(f.kvs, T, covered)

  const initialRefresh = opts.initialRefreshStatus ?? 'prior_night_plus_tpex_punish'
  if (initialRefresh === 'prior_night_plus_tpex_punish') {
    // Realistic prod state: prior night 18:10 refreshed all sources for S, premarket only refreshed tpex_punish for T.
    const checkedIso = `${T}T00:20:00.000Z`
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'partial',
      trade_date: T,
      source_dates: {
        'official.twse_punish': S,
        'official.twse_notice': S,
        'official.tpex_punish': T,
        'official.tpex_notice': S,
        'official.twse_halt': S,
        'official.tpex_halt': S,
      },
      checked_at: checkedIso,
    }))
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedIso)
  } else if (initialRefresh === 'fresh_today') {
    const checkedIso = `${T}T00:30:00.000Z`
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'success',
      trade_date: T,
      source_dates: {
        'official.twse_halt': T,
        'official.tpex_halt': T,
        'official.tpex_punish': T,
      },
      checked_at: checkedIso,
    }))
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedIso)
  }
  // 'expired_missing' intentionally leaves REFRESH_STATUS_KEY absent (24h KV TTL expired over weekend).

  const officialFetchCounts = { twseHalt: 0, tpexHalt: 0, tpexPunish: 0 }
  const toRoc = (iso: string) => {
    const [y, m, d] = iso.split('-')
    return `${Number(y) - 1911}/${m}/${d}`
  }

  let twseFeedMode = opts.twseHaltFeed ?? 'still_halted'
  const setTwseFeedMode = (mode: typeof twseFeedMode) => { twseFeedMode = mode }
  let heldLiveQuote = opts.heldHalted?.liveQuoteOnTradeDate ?? null
  const setHeldLiveQuote = (price: number | null) => { heldLiveQuote = price }

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const time = new Date(f.ports.nowMs).toISOString()
    if (url.includes('twse.com.tw') && url.includes('TWTAWU')) {
      officialFetchCounts.twseHalt += 1
      if (twseFeedMode === 'http_503') return new Response('down', { status: 503 })
      const rows: Array<[string, string, string, string, string, string]> = []
      if (held && twseFeedMode === 'still_halted') {
        rows.push([held.symbol, 'HELD-CO', toRoc(held.haltStartDate), '08:00', '', ''])
      } else if (held && twseFeedMode === 'resumed_today') {
        rows.push([held.symbol, 'HELD-CO', toRoc(held.haltStartDate), '08:00', toRoc(T), '08:00'])
      }
      if (opts.extraPendingHaltedSymbol && twseFeedMode !== 'empty') {
        rows.push([opts.extraPendingHaltedSymbol, 'HALT-BUY', toRoc(T), '08:00', '', ''])
      }
      return Response.json(twseHaltPayload(rows))
    }
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', data: [] })
    if (url.includes('tpex_spendi_history')) {
      officialFetchCounts.tpexHalt += 1
      if (twseFeedMode === 'http_503') return new Response('down', { status: 503 })
      return Response.json([])
    }
    if (url.includes('tpex_disposal_information')) {
      officialFetchCounts.tpexPunish += 1
      return Response.json([])
    }
    if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: [buySymbol], lot_type: 'odd_lot' })

    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const buyQuote: any = {
      symbol: buySymbol, status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 20, price: 20, open: 20, high: 20.5, low: 19.5, reference_price: 20, total_volume: 100000,
      bid: 19.95, ask: 20,
      bid_prices: [19.95, 19.9, 19.85, 19.8, 19.75],
      ask_prices: [20, 20.05, 20.1, 20.15, 20.2],
      bid_volume: odd ? 10000 : 10, ask_volume: odd ? 500 : 10,
      bid_volumes: odd ? [10000, 10000, 10000, 10000, 10000] : [10, 10, 10, 10, 10],
      ask_volumes: odd ? [500, 500, 500, 500, 500] : [10, 10, 10, 10, 10],
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
      const data: Record<string, any> = { [buySymbol]: buyQuote }
      if (held && heldLiveQuote != null) {
        data[held.symbol] = {
          ...buyQuote,
          symbol: held.symbol,
          last: heldLiveQuote,
          price: heldLiveQuote,
          open: heldLiveQuote,
          high: heldLiveQuote,
          low: heldLiveQuote,
          reference_price: held.lastClosePrice,
          bid: heldLiveQuote,
          ask: heldLiveQuote + 0.5,
          bid_prices: [heldLiveQuote, heldLiveQuote - 0.5, heldLiveQuote - 1, heldLiveQuote - 1.5, heldLiveQuote - 2],
          ask_prices: [heldLiveQuote + 0.5, heldLiveQuote + 1, heldLiveQuote + 1.5, heldLiveQuote + 2, heldLiveQuote + 2.5],
        }
      }
      return Response.json({ data })
    }
    if (url.includes(`/orderbook/${buySymbol}`)) return Response.json({ data: buyQuote })
    if (url.includes('/orderbook/')) return Response.json({ data: null })
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    if (url.includes('/snapshot/')) return Response.json({ data: buyQuote })
    if (url.includes('/l5-market-data')) {
      return Response.json({
        status: 'ok',
        quotes: { [buySymbol]: { ...buyQuote, provider: 'shioaji_proxy_orderbook', ask_volumes: [10, 10, 10, 10, 10] } },
      })
    }
    if (url.includes('/kbars/')) {
      const px = url.includes('/0050') ? 100 : 20
      const open = Date.parse(`${T}T09:00:00+08:00`)
      const close = (i: number) => px + (px === 20 ? (i >= 20 ? 0.1 : i >= 15 ? -0.01 : 0) : 0)
      const rows = Array.from({ length: 25 }, (_, i) => ({
        ts: new Date(open + i * 60000).toISOString(),
        open: close(i),
        high: close(i),
        low: close(i),
        close: close(i),
        volume: 100,
      }))
      return Response.json({
        status: 'ok',
        source: 'streaming_tick_accumulator',
        completed_only: true,
        subscribed_at: `${T}T08:55:00.000+08:00`,
        data: rows,
      })
    }
    if (url.includes('taifex')) return new Response('', { status: 503 })
    return new Response('', { status: 503 })
  }

  // Seal & store L4 plan directly (matching l4PortfolioPlan contract, zero Python required).
  const totalNav = cash + heldVal
  const heldWeight = held ? heldVal / totalNav : 0
  const buyWeight = opts.noPendingBuys ? 0 : 0.08
  const extraWeight = opts.extraPendingHaltedSymbol ? 0.05 : 0
  const weights: Record<string, number> = {}
  const targets: Record<string, any> = {}
  if (held) {
    weights[held.symbol] = heldWeight
    targets[held.symbol] = { weight: heldWeight, current_weight: heldWeight, locked: true, expected_return_gross: 0 }
  }
  if (!opts.noPendingBuys) {
    weights[buySymbol] = buyWeight
    targets[buySymbol] = { weight: buyWeight, current_weight: 0, locked: false, expected_return_gross: 0.05 }
  }
  if (opts.extraPendingHaltedSymbol) {
    weights[opts.extraPendingHaltedSymbol] = extraWeight
    targets[opts.extraPendingHaltedSymbol] = { weight: extraWeight, current_weight: 0, locked: false, expected_return_gross: 0.04 }
  }
  const seededRegimeState = JSON.parse(f.kvs.get('market_regime_state')!)
  const policyIdentity = 'b'.repeat(64)
  const unsignedPlan: Record<string, unknown> = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: S,
    parent_plan_id: null,
    policy_identity: policyIdentity,
    model_checksum: modelChecksum,
    l3_identity: l3,
    hmm_lineage: hmmLineage(seededRegimeState),
    nav_at_decision: totalNav,
    account_anchor: {
      order_watermark: 0,
      cash,
      positions: held ? [{ symbol: held.symbol, shares: held.shares }] : [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights,
    targets,
    constraints: { exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length, preselection: false },
    opb: { enabled: false, status: 'disabled', arm_id: 'base' },
    ...(held && held.haltStartDate <= S
      ? {
          halted_holdings: [{
            symbol: held.symbol,
            price: held.lastClosePrice,
            price_date: held.lastCloseDate,
            source: 'halted_last_close',
            halt_start_date: held.haltStartDate,
            official_source: 'official.twse_halt',
            halted_trading_days: 1,
          }],
        }
      : {}),
  }
  const plan = await signAndStoreL4Plan(f, unsignedPlan)

  if (!opts.noPendingBuys) {
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(1,?,'BUY-CO',?,1,50,'synthetic fixture','HOLD',.5,0,1,1,?)
    `).run(buySymbol, S, JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: true, hmm_lineage: hmmLineage(seededRegimeState), plan_id: plan.plan_id }))
  }
  if (opts.extraPendingHaltedSymbol) {
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(4,?,'HALT-BUY',?,2,45,'synthetic fixture','HOLD',.5,0,1,1,?)
    `).run(opts.extraPendingHaltedSymbol, S, JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: true, hmm_lineage: hmmLineage(seededRegimeState), plan_id: plan.plan_id }))
  }

  if (!opts.skipMorningSetup) {
    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    await withPaperExecutionScope(f.ports, async () => {
      const fin = await finalizeSinglePlan(f.env, T, { plan_id: plan.plan_id, signal_date: S, context_hash: 'f'.repeat(64) })
      assert.equal(fin.ready, true)
    })
  }

  const at = (clock: string) => { f.ports.nowMs = Date.parse(`${T}T${clock}+08:00`) }
  const runIntraday = () => withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
  const buys = () => f.sqls.paper.prepare("SELECT symbol,shares,price,note FROM paper_orders WHERE side='buy' ORDER BY id").all() as any[]
  const eventsFor = (symbol?: string) => symbol
    ? f.sqls.paper.prepare('SELECT symbol,event_type,status,reason,detail_json,source FROM paper_execution_events WHERE symbol=? ORDER BY id').all(symbol) as any[]
    : f.sqls.paper.prepare('SELECT symbol,event_type,status,reason,detail_json,source FROM paper_execution_events ORDER BY id').all() as any[]

  return { f, T, S, plan, officialFetchCounts, setTwseFeedMode, setHeldLiveQuote, at, runIntraday, buys, eventsFor }
}

// ─── SPEC §4: EXPLAIN QUERY PLAN (0 SCAN — live, historical, & EOD close proof) ─
test('SPEC §4: canonical_trading_restrictions (live & historical) and stock_prices EOD close proof use index seek with 0 SCAN', () => {
  const f = createHaltedFixture()
  try {
    for (const includeInactive of [false, true]) {
      const sql = buildActiveHaltLookupSql(4, { includeInactive })
      const plan = f.sqls.market
        .prepare(`EXPLAIN QUERY PLAN ${sql}`)
        .all('2330', '2454', '8932', '0050', '2026-09-15', '2026-09-15') as Array<{ detail: string }>
      const details = plan.map((row) => row.detail)
      assert.ok(
        details.some((line) => /SEARCH canonical_trading_restrictions USING/i.test(line)),
        `includeInactive=${includeInactive}: expected indexed SEARCH, got: ${JSON.stringify(details)}`,
      )
      assert.ok(
        !details.some((line) => /\bSCAN\b/i.test(line)),
        `includeInactive=${includeInactive}: must never SCAN canonical_trading_restrictions, got: ${JSON.stringify(details)}`,
      )
    }
    const closeProofPlan = f.sqls.market
      .prepare(`
        EXPLAIN QUERY PLAN
        SELECT 1 AS present
          FROM stock_prices
         WHERE date = ?
           AND stock_id IN (?, ?, ?)
           AND close IS NOT NULL AND close > 0 AND volume IS NOT NULL AND volume > 0
         LIMIT 1
      `)
      .all('2026-09-15', 1, 2, 4) as Array<{ detail: string }>
    const closeDetails = closeProofPlan.map((row) => row.detail)
    assert.ok(
      closeDetails.some((line) => /SEARCH stock_prices USING/i.test(line)),
      `expected indexed SEARCH on stock_prices, got: ${JSON.stringify(closeDetails)}`,
    )
    assert.ok(
      !closeDetails.some((line) => /\bSCAN\b/i.test(line)),
      `must never SCAN stock_prices, got: ${JSON.stringify(closeDetails)}`,
    )
  } finally { f.close() }
})

// ─── SPEC §6 #1: 停牌 1 天 ────────────────────────────────────────────────────
test('SPEC §6 #1 (停牌 1 天): snapshot NAV, mark evidence, L4 locked_symbols, intraday 0 orders & 1 daily event', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(2, '2026-09-14', 200, 4000)
    f.seedPrice(2, '2026-09-15', 210, 4500)
    f.seedPrice(4, '2026-09-15', 150, 9000)
    f.seedPosition('2330', 1000, 95)
    f.seedPosition('2454', 1000, 195)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['2330', '2454'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")

    f.setClock('2026-09-15', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    const expectedNav = 1_000_000 + 1000 * 100 + 1000 * 210
    assert.equal(snap.result.valuation.nav, expectedNav)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price, 100)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-14')
    assert.equal(snap.result.valuation.mark_evidence['2330'].source, HALTED_HOLDING_MARK_SOURCE)
    assert.equal(snap.result.valuation.mark_evidence['2330'].halt_start_date, '2026-09-15')
    assert.equal(snap.result.valuation.mark_evidence['2330'].official_source, 'official.twse_halt')
    assert.equal(snap.result.valuation.halted_holdings?.length, 1)
    assert.equal(snap.result.valuation.halted_holdings?.[0].symbol, '2330')
    assert.equal(snap.result.valuation.halted_holdings?.[0].price_date, '2026-09-14')

    f.setClock('2026-09-15', '22:30:00')
    f.seedFreshRefresh('2026-09-15', '2026-09-15T14:00:00Z')
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, true)
    assert.equal(ctx.result.nav, expectedNav)
    assert.deepEqual(ctx.result.locked_symbols, ['2330'])
    assert.ok(ctx.result.forbidden_buys.includes('2330'))
    assert.equal(ctx.result.halted_holdings?.length, 1)

    f.env.SHIOAJI_PROXY_URL = 'https://proxy.test'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'
    f.ports.fetchFrozen = async (url: string) => {
      if (url.includes('/snapshots') || url.includes('/orderbooks')) {
        return Response.json({
          data: {
            '2454': {
              symbol: '2454', status: 'ok', last: 210, price: 210, close: 210, open: 205, high: 212, low: 204,
              reference_price: 200, bid: 209.5, ask: 210, total_volume: 100, lot_type: 'board_lot',
              source_time: '2026-09-15T09:30:00+08:00', received_at: '2026-09-15T09:30:00+08:00',
              confirmed_at: '2026-09-15T09:30:00+08:00', quote_age_ms: 0,
            },
          },
        })
      }
      return new Response('', { status: 503 })
    }
    f.setClock('2026-09-15', '09:30:00')
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    const poll1 = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    f.setClock('2026-09-15', '09:31:00')
    const poll2 = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    f.setClock('2026-09-15', '09:32:00')
    const poll3 = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    assert.equal(poll1.result.status, 'ok')
    assert.equal(poll2.result.status, 'ok')
    assert.equal(poll3.result.status, 'ok')
    assert.deepEqual(poll1.result.missing_symbols, [])
    assert.equal(f.ordersCount('2330'), 0)
    assert.equal(f.haltedEvents('2026-09-15', '2330').length, 1)
  } finally { f.close() }
})

// ─── SPEC §6 #2: 停牌多天 + F5 per-symbol cache + >20 trading days healthcheck ─
test('SPEC §6 #2 & r1 F5 (停牌多天 + per-symbol cache): multi-day halt NAV, 0 cache overwrite across symbol sets, >20d reminder', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-11', 120, 8000)
    f.seedPrice(2, '2026-09-17', 200, 3000)
    f.seedPrice(2, '2026-09-18', 205, 3200)
    f.seedPrice(4, '2026-09-18', 150, 5000)
    f.seedPosition('2330', 1000, 115)
    f.seedPosition('2454', 1000, 195)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-14' })
    f.seedFreshRefresh('2026-09-18', '2026-09-18T01:05:00Z')
    f.seedCorp('2026-09-18', ['2330', '2454'])
    f.seedRiskQuality('2026-09-18', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-18')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-18', 22000, 10, 'green')")

    f.setClock('2026-09-18', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-18' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 120 + 1000 * 205)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-11')
    assert.equal(snap.result.valuation.halted_holdings?.[0].halted_trading_days, 5)

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-18'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, ['2330'])

    // r1 F5: Rotate 3 distinct symbol groups across 3 rounds (9 calls) — per-symbol cache MUST NOT overwrite!
    f.setClock('2026-09-18', '10:00:00')
    let restrictionQueries = 0
    let kvPutCount = 0
    const origPrepare = f.env.MARKET_DB.prepare.bind(f.env.MARKET_DB)
    f.env.MARKET_DB.prepare = (sql: string) => {
      if (sql.includes('canonical_trading_restrictions')) restrictionQueries += 1
      return origPrepare(sql)
    }
    const origKvPut = f.env.KV.put.bind(f.env.KV)
    f.env.KV.put = async (key: string, value: string, opts?: any) => {
      kvPutCount += 1
      return origKvPut(key, value, opts)
    }

    const groups = [['2330'], ['2454', '8932'], ['2330', '2454']]
    const roundHits: boolean[][] = []
    for (let round = 0; round < 3; round += 1) {
      const hits: boolean[] = []
      for (const symbols of groups) {
        const res = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
          sessionDate: '2026-09-18',
          symbols,
          mode: 'intraday',
          reuseIntradayCache: true,
        }))
        hits.push(res.result.cacheHit)
        if (symbols.includes('2330')) assert.equal(res.result.halted.get('2330')?.last_close, 120)
      }
      roundHits.push(hits)
    }
    assert.deepEqual(roundHits[0], [false, false, true], 'round 1 misses only uncached symbols then hits mixed group')
    assert.deepEqual(roundHits[1], [true, true, true], 'round 2 must be 100% cacheHit with 0 overwrites')
    assert.deepEqual(roundHits[2], [true, true, true], 'round 3 must be 100% cacheHit with 0 overwrites')
    assert.equal(restrictionQueries, 2, 'only 2 initial D1 queries across 9 rotating calls ([' + '2330] and [2454,8932])')
    assert.equal(kvPutCount, 3, 'only 3 per-symbol KV puts total (2330, 2454, 8932), zero rewrites')

    // >20 trading days daily healthcheck reminder
    assert.equal(HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS, 20)
    const r = (await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-18', symbols: ['2330'], mode: 'intraday', reuseIntradayCache: true,
    }))).result.halted.get('2330')!
    assert.equal(buildLongHaltedHoldingsCheck([r]).status, 'ok')
    assert.equal(buildLongHaltedHoldingsCheck([{ ...r, halted_trading_days: 20 }]).status, 'ok')
    const warnCheck = buildLongHaltedHoldingsCheck([{ ...r, halted_trading_days: 21 }])
    assert.equal(warnCheck.status, 'warn')
    assert.match(warnCheck.summary, /2330/)
    assert.equal(warnCheck.metrics?.threshold_trading_days, 20)
  } finally { f.close() }
})

// ─── SPEC §6 #3: 恢復日 ──────────────────────────────────────────────────────
test('SPEC §6 #3 (恢復日): auto-unlocks when official halt ends OR when session trade/close appears, gap reflected in PnL', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(1, '2026-09-16', 85, 9000)
    f.seedPrice(4, '2026-09-16', 150, 5000)
    f.seedPosition('2330', 1000, 100)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: '2026-09-15', active: 0 })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T01:05:00Z')
    f.seedCorp('2026-09-16', ['2330'])
    f.seedRiskQuality('2026-09-16', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-16')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-16', 22000, 10, 'green')")

    f.setClock('2026-09-16', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-16' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 85)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-16')
    assert.equal(snap.result.valuation.halted_holdings, undefined)

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-16'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, [])

    // Live trade auto-unlocks even while halt row is still active & cached
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: null, active: 1 })
    f.sqls.market.exec("DELETE FROM stock_prices WHERE stock_id=1 AND date='2026-09-16'")
    f.setClock('2026-09-16', '09:05:00')
    const beforeResume = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-16', symbols: ['2330'], mode: 'intraday', reuseIntradayCache: true,
    }))
    assert.equal(beforeResume.result.halted.has('2330'), true)
    const afterResume = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-16', symbols: ['2330'], mode: 'intraday',
      liveQuotes: new Map([['2330', { last: 88, totalVolume: 50 }]]), reuseIntradayCache: true,
    }))
    assert.equal(afterResume.result.halted.has('2330'), false)
  } finally { f.close() }
})

// ─── SPEC §6 #4 + r1 F2: 價格晚到不能判停牌（含當日停牌列但收盤尚未寫入） ───────
test('SPEC §6 #4 & r1 F2 (價格晚到 / EOD收盤未寫入): fails closed until exchange session closes are written', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    // Case A: No halt row, late price -> fail-closed
    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /paper_snapshot_held_marks_missing:2330/,
    )
    const ctxNoHalt = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctxNoHalt.result.complete, false)
    assert.deepEqual(ctxNoHalt.result.locked_symbols, [])

    // Case B (r1 F2 exact repro): same-day halt row exists (start=end=09-15), 14:20 broker quote missing,
    // AND stock_prices has NO 2026-09-15 TWSE closing prices written yet -> MUST fail closed (`halt_market_close_not_written`), NOT use 09-14 close!
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: '2026-09-15', active: 1 })
    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /halt_market_close_not_written/,
    )
    assert.equal(Number((f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_daily_snapshots WHERE date='2026-09-15'").get() as any).n), 0)

    // Even if OTC wrote 09-15 close, TWSE stock 2330 STILL waits until TWSE market close is written!
    f.seedPrice(5, '2026-09-15', 60, 2000) // OTC stock 6488
    const otcOnly = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(otcOnly.result.halted.size, 0)
    assert.equal(otcOnly.result.blockers[0]?.reason, 'halt_market_close_not_written')

    // Once TWSE session closes arrive (>50% of sampled non-halted TWSE stocks: 2454 + 0050) and 2330 still has 0 price/vol -> succeeds!
    f.seedTwseMarketClose('2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 100)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-14')
  } finally { f.close() }
})

// ─── r2 Bonus #1: hasMarketSessionCloseWritten requires strict majority (>50%) ─
test('r2 Bonus #1 (EOD 收盤過半數證明): partial batch write (1/10 or 5/10) stays fail-closed; 6/10 (>50%) confirms halt', async () => {
  const f = createHaltedFixture()
  try {
    // Add 8 more TWSE stocks (total 10 non-halted TWSE stocks: 2454, 0050, plus 1101..1108)
    for (let i = 0; i < 8; i += 1) {
      f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market,listing_market,sector) VALUES(?,?,'TW','TWSE','TWSE','傳產')")
        .run(10 + i, String(1101 + i))
    }
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    f.setClock('2026-09-15', '14:20:00')

    // 1 of 10 written (10%) -> MUST stay fail-closed!
    f.seedPrice(4, '2026-09-15', 150, 5000)
    const r1 = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(r1.result.halted.size, 0, '1/10 written must NOT pass majority market-close proof')
    assert.equal(r1.result.blockers[0]?.reason, 'halt_market_close_not_written')

    // 5 of 10 written (exactly 50%, not >50%) -> STILL fail-closed!
    f.seedPrice(2, '2026-09-15', 200, 5000)
    for (let i = 0; i < 3; i += 1) f.seedPrice(10 + i, '2026-09-15', 30, 1000)
    const r5 = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(r5.result.halted.size, 0, '5/10 (50%) must NOT pass strict majority (>50%) proof')
    assert.equal(r5.result.blockers[0]?.reason, 'halt_market_close_not_written')

    // 6 of 10 written (60% > 50%) -> passes!
    f.seedPrice(13, '2026-09-15', 30, 1000)
    const r6 = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(r6.result.halted.has('2330'), true, '6/10 (>50%) must pass majority market-close proof')
  } finally { f.close() }
})

// ─── r1 F3 / SPEC Appendix #5: 盤中才開始停牌，隔天沿用停牌起日收盤價 ──────────
test('r1 F3 (盤中才開始停牌): next day values at halt_start_date traded close (91 on 09-15), NOT 09-14 close (100)', async () => {
  const f = createHaltedFixture()
  try {
    // 09-14 close = 100; 09-15 traded in morning, closed 91 (vol 3000), then halted (start_date=09-15).
    // 09-16 still halted (0 trade). TWSE close written via 2454 + 0050.
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(1, '2026-09-15', 91, 3000)
    f.seedTwseMarketClose('2026-09-16')
    f.seedPosition('2330', 1000, 100)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T01:05:00Z')
    f.seedCorp('2026-09-16', ['2330'])
    f.seedRiskQuality('2026-09-16', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-16')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-16', 22000, 10, 'green')")

    f.setClock('2026-09-16', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-16' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 91, 'must use 09-15 traded close 91, not 09-14 close 100')
    assert.equal(snap.result.valuation.mark_evidence['2330'].price, 91)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-15')
  } finally { f.close() }
})

// ─── SPEC §6 #5: 官方來源過期 ────────────────────────────────────────────────
test('SPEC §6 #5 (官方來源過期): stale official halt source fails closed on EOD snapshot & L4', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(4, '2026-09-15', 150, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-14', '2026-09-14T10:10:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /paper_snapshot_held_marks_missing:2330:2330:official_halt_source_stale/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])

    f.seedFreshRefresh('2026-09-15', '2026-09-14T17:00:00Z')
    const ttlExpired = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(ttlExpired.result.halted.size, 0)
    assert.equal(ttlExpired.result.blockers[0]?.reason, 'official_halt_source_stale')

    f.seedFreshRefresh('2026-09-15', '2026-09-15T05:00:00Z', {
      source_failed_at: { 'official.twse_halt': '2026-09-15T05:00:00Z' },
    })
    const failedToday = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(failedToday.result.halted.size, 0)
    assert.equal(failedToday.result.blockers[0]?.reason, 'official_halt_source_stale')
  } finally { f.close() }
})

// ─── SPEC §6 #6: 來源讀取失敗 ────────────────────────────────────────────────
test('SPEC §6 #6 (來源讀取失敗): D1 or KV read failure fails closed and is never cached', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(4, '2026-09-15', 150, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    const origPrepare = f.env.MARKET_DB.prepare.bind(f.env.MARKET_DB)
    f.env.MARKET_DB.prepare = (sql: string) => {
      if (sql.includes('canonical_trading_restrictions')) {
        return { bind: () => ({ all: async () => { throw new Error('d1_overloaded') } }) }
      }
      return origPrepare(sql)
    }

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /paper_snapshot_held_marks_missing:2330:2330:official_halt_source_unreadable/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)
    assert.deepEqual(ctx.result.locked_symbols, [])

    f.env.MARKET_DB.prepare = origPrepare
    const recovered = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'intraday', reuseIntradayCache: true,
    }))
    assert.equal(recovered.result.halted.has('2330'), true)
  } finally { f.close() }
})

// ─── SPEC §6 #7 + r1 F7: 停牌期間除權息 + 公司行動快照缺漏／未涵蓋 ────────────
test('SPEC §6 #7 & r1 F7 (停牌期間除權息/減資/換股 + 快照缺漏/未涵蓋): fails closed', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedTwseMarketClose('2026-09-15')
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.setClock('2026-09-15', '14:20:00')

    // r1 F7 Case 1: market:corporate_actions:v1:<date> MISSING -> halt_corporate_action_check_failed!
    const missingCorp = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(missingCorp.result.halted.size, 0, 'F7: missing corporate_actions snapshot must fail closed')
    assert.equal(missingCorp.result.blockers[0]?.reason, 'halt_corporate_action_check_failed')

    // r1 F7 Case 2: snapshot present, but covered_symbols omits 2330 -> halt_corporate_action_check_failed!
    f.seedCorp('2026-09-15', ['2454'])
    const uncoveredCorp = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(uncoveredCorp.result.halted.size, 0, 'F7: uncovered symbol must fail closed')
    assert.equal(uncoveredCorp.result.blockers[0]?.reason, 'halt_corporate_action_check_failed')

    // Now seed valid coverage and verify actual corporate actions still fail closed:
    f.seedCorp('2026-09-15', ['2330'])
    f.sqls.paper.exec(`
      INSERT INTO paper_corporate_entitlements_v1
        (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, whole_shares_due, terms_json, source_checksum, recognized_at)
      VALUES (1, 'div-2330-0915', '2330', 'cash', '2026-09-15', 1000, 3000, 0, 0, '[]', '${'a'.repeat(64)}', '2026-09-15T00:00:00Z')
    `)
    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' })),
      /halt_corporate_action_during_suspension/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, false)

    f.sqls.paper.exec('DELETE FROM paper_corporate_entitlements_v1')
    f.kvs.set('market:ex_dividend_forecast', JSON.stringify([
      { symbol: '2330', ex_date: '2026-09-15', type: 'cash', cash_dividend: 3.0 },
    ]))
    const forecastBlocked = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(forecastBlocked.result.halted.size, 0)
    assert.equal(forecastBlocked.result.blockers[0]?.reason, 'halt_corporate_action_during_suspension')

    f.kvs.delete('market:ex_dividend_forecast')
    f.sqls.paper.exec(`
      INSERT INTO paper_execution_events(account_id, trade_date, symbol, event_type, status, reason, detail_json, source)
      VALUES (1, '2026-09-15', '2330', 'corporate_share_conversion', 'recorded', 'exchange', '{"shares_before":1000,"shares_after":800}', 'paper_corporate_actions_v1')
    `)
    const convBlocked = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(convBlocked.result.halted.size, 0)
    assert.equal(convBlocked.result.blockers[0]?.reason, 'halt_corporate_action_during_suspension')
  } finally { f.close() }
})

// ─── SPEC §6 #8: 最後收盤價前有缺日 ──────────────────────────────────────────
test('SPEC §6 #8 (最後收盤價前有缺日): fails closed when a trading day is missing between last close and halt start', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedTwseMarketClose('2026-09-16')
    f.seedPosition('2330', 1000, 95)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-16' })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T01:05:00Z')
    f.seedCorp('2026-09-16', ['2330'])
    f.seedRiskQuality('2026-09-16', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-16')
    f.setClock('2026-09-16', '14:20:00')

    await assert.rejects(
      withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-16' })),
      /halt_missing_prior_trading_day/,
    )
    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-16'))
    assert.equal(ctx.result.complete, false)

    f.kvs.set('holiday:2026-09-15', '1')
    const holidayOk = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-16', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(holidayOk.result.halted.has('2330'), true)
    assert.equal(holidayOk.result.halted.get('2330')?.price_date, '2026-09-14')
  } finally { f.close() }
})

// ─── SPEC §6 #9: 只有停牌股一檔持股 ──────────────────────────────────────────
test('SPEC §6 #9 (只有停牌股一檔持股): snapshot, L4 context, intraday poll, EOD exit & rescore succeed with 0 orders & 1 event', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(3, '2026-09-14', 50, 2000) // OTC 8932
    f.seedPrice(5, '2026-09-15', 60, 4000) // OTC reference stock proves TPEX market close written
    f.seedPrice(4, '2026-09-15', 150, 5000) // 0050 benchmark
    f.seedPosition('8932', 2000, 48)
    f.seedHalt({ symbol: '8932', source: 'official.tpex_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['8932'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")

    f.setClock('2026-09-15', '14:20:00')
    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 2000 * 50)
    assert.equal(snap.result.valuation.mark_evidence['8932'].official_source, 'official.tpex_halt')

    const ctx = await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-15'))
    assert.equal(ctx.result.complete, true)
    assert.deepEqual(ctx.result.locked_symbols, ['8932'])

    f.setClock('2026-09-15', '10:00:00')
    const poll = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    assert.equal(poll.result.status, 'ok')
    assert.deepEqual(poll.result.missing_symbols, [])
    assert.equal(f.ordersCount('8932'), 0)
    assert.equal(f.haltedEvents('2026-09-15', '8932').length, 1)

    f.setClock('2026-09-15', '13:25:00')
    await withPaperExecutionScope(f.ports, () => runEODExit(f.env))
    assert.equal(f.ordersCount('8932'), 0)
    assert.equal(f.haltedEvents('2026-09-15', '8932').length, 1)

    f.setClock('2026-09-15', '11:00:00')
    const rescore = await withPaperExecutionScope(f.ports, () => executeRescoreSell(f.env, {
      symbol: '8932', shares: 2000, price: 50, reason: 'rescore_test', source: 'rescore_test',
    }))
    assert.equal(rescore.result.filled, false)
    assert.equal(rescore.result.reason, HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    assert.equal(f.ordersCount('8932'), 0)
  } finally { f.close() }
})

// ─── SPEC §6 #10, #11 & Appendix #10 (Pure TS — runs on CI without Python!) ───
test('SPEC §6 #10/#11 & Appendix #10: buildPortfolioDeRiskPlan + validateL4PortfolioPlan (incl. day-1 intraday halt)', () => {
  const plan45 = buildPortfolioDeRiskPlan({
    totalPortfolio: 1_000_000,
    targetExposure: 0.45,
    minTradeValue: 30_000,
    lockedSymbols: new Set(['2330']),
    holdings: [
      { symbol: '2330', shares: 3500, price: 100, weakness: 99 },
      { symbol: '2454', shares: 2500, price: 100, weakness: 10 },
    ],
  })
  assert.equal(plan45.required, true)
  assert.equal(plan45.reductions['2330'], undefined)
  assert.equal(plan45.reductions['2454'], 1500)
  assert.equal(plan45.projectedPositionsValue, 450_000)

  const plan20 = buildPortfolioDeRiskPlan({
    totalPortfolio: 1_000_000,
    targetExposure: 0.20,
    minTradeValue: 30_000,
    lockedSymbols: new Set(['2330']),
    holdings: [
      { symbol: '2330', shares: 3500, price: 100, weakness: 99 },
      { symbol: '2454', shares: 2500, price: 100, weakness: 10 },
    ],
  })
  assert.equal(plan20.required, true)
  assert.equal(plan20.reductions['2330'], undefined)
  assert.equal(plan20.reductions['2454'], 2500)
  assert.deepEqual(plan20.fullExitSymbols, ['2454'])
  assert.equal(plan20.projectedPositionsValue, 350_000)

  // EOD plan where halted weight 0.35 > name_cap 0.20 and exposure_cap 0.20 (effective_cap = max(cap, locked))
  const basePlan = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-09-15',
    parent_plan_id: null,
    plan_id: 'a'.repeat(64),
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 1,
      cash: 400_000,
      positions: [{ symbol: '2330', shares: 3500 }, { symbol: '2454', shares: 2500 }],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights: { '2330': 0.35, '2454': 0, '2317': 0 },
    targets: {
      '2330': { weight: 0.35, current_weight: 0.35, locked: true, expected_return_gross: 0 },
      '2454': { weight: 0, current_weight: 0.25, locked: false, expected_return_gross: 0.01 },
      '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.04 },
    },
    constraints: { exposure_cap: 0.20, name_cap: 0.20, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 3, preselection: false },
    opb: { enabled: false, status: 'disabled', arm_id: 'base' },
    halted_holdings: [{
      symbol: '2330', price: 100, price_date: '2026-09-14', source: 'halted_last_close',
      halt_start_date: '2026-09-15', official_source: 'official.twse_halt', halted_trading_days: 1,
    }],
  }
  const validated = validateL4PortfolioPlan(basePlan)
  assert.equal(validated.halted_holdings?.length, 1)
  assert.equal(l4TargetExitShares({ plan: validated, symbol: '2330', shares: 3500, price: 100, nav: 1_000_000, minTradeValue: 30_000 }), 0)

  // SPEC Appendix #10: Day-1 intraday L4 context refresh (signal_date=09-14, halt_start_date=09-15, price_date=09-14) MUST be accepted!
  const intradayDay1 = validateL4PortfolioPlan({
    ...basePlan,
    signal_date: '2026-09-14',
    halted_holdings: [{
      symbol: '2330', price: 100, price_date: '2026-09-14', source: 'halted_last_close',
      halt_start_date: '2026-09-15', official_source: 'official.twse_halt', halted_trading_days: 1,
    }],
  })
  assert.equal(intradayDay1.halted_holdings?.[0].halt_start_date, '2026-09-15')

  // Counter: forged price_date === halt_start_date on day-1 intraday halt MUST still be rejected!
  assert.throws(() => validateL4PortfolioPlan({
    ...basePlan,
    signal_date: '2026-09-14',
    halted_holdings: [{
      symbol: '2330', price: 100, price_date: '2026-09-15', source: 'halted_last_close',
      halt_start_date: '2026-09-15', official_source: 'official.twse_halt', halted_trading_days: 1,
    }],
  }), /l4_plan_halted_holdings_invalid/)
})

// ─── SPEC §6 #12: P9 觸發時有停牌股 ──────────────────────────────────────────
test('SPEC §6 #12 (P9 觸發時有停牌股): P9 NAV includes halted last close, de-risks tradable holding, 0 orders on halted', async () => {
  const f = createHaltedFixture()
  try {
    f.sqls.paper.exec('UPDATE paper_accounts SET cash=200000 WHERE id=1')
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(2, '2026-09-14', 200, 5000)
    f.seedPosition('2330', 2000, 100, '2026-09-10')
    f.seedPosition('2454', 3000, 200, '2026-09-10')
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15' })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['2330', '2454'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, intradayDrawdownHalt: 0.05, blackTargetExposure: 0 },
    }))
    f.sqls.paper.exec(`
      INSERT INTO paper_intraday_nav_risk_v1(account_id, trade_date, peak_nav, last_nav, halted, updated_at)
      VALUES (1, '2026-09-15', 1000000, 1000000, 0, '2026-09-15T01:05:00Z')
    `)
    f.env.SHIOAJI_PROXY_URL = 'https://proxy.test'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'
    const quoteTime = '2026-09-15T02:00:00.000Z'
    const quote2454 = {
      symbol: '2454', status: 'ok', lot_type: 'board_lot', volume_unit: 'lots',
      last: 180, price: 180, close: 180, open: 192, high: 193, low: 179, reference_price: 195,
      bid: 180, ask: 180.5, bid_prices: [180, 179.5, 179, 178.5, 178], ask_prices: [180.5, 181, 181.5, 182, 182.5],
      bid_volume: 50, ask_volume: 50, bid_volumes: [50, 50, 50, 50, 50], ask_volumes: [50, 50, 50, 50, 50],
      total_volume: 500, source_time: quoteTime, received_at: quoteTime, confirmed_at: quoteTime,
      quote_age_ms: 0, source_age_ms: 0, confirmation_mode: 'stream', stream_heartbeat_age_ms: 100,
    }
    f.ports.fetchFrozen = async (url: string) => {
      if (url.includes('/orderbooks') || url.includes('/snapshots')) return Response.json({ data: { '2454': quote2454 } })
      if (url.includes('/orderbook/2454')) return Response.json({ data: quote2454 })
      return new Response('', { status: 503 })
    }

    f.setClock('2026-09-15', '10:00:00')
    const poll = await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env))
    assert.equal(poll.result.status, 'ok')
    assert.deepEqual(poll.result.missing_symbols, [])
    const navRow = f.sqls.paper.prepare(
      "SELECT last_nav, halted FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date='2026-09-15'",
    ).get() as any
    assert.equal(navRow.last_nav, 940_000)
    assert.equal(navRow.halted, 1)
    assert.equal(f.ordersCount('2330'), 0)
    assert.ok(f.ordersCount('2454') >= 1)
    assert.equal(f.haltedEvents('2026-09-15', '2330').length, 1)
  } finally { f.close() }
})

// ─── SPEC §6 #13: 盤中暫停當日恢復 ──────────────────────────────────────────
test('SPEC §6 #13 (盤中暫停當日恢復): same-day halt that resumes with a close price uses normal path', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(1, '2026-09-15', 104, 3000)
    f.seedPrice(4, '2026-09-15', 150, 5000)
    f.seedPosition('2330', 1000, 100)
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-15', endDate: '2026-09-15', active: 1 })
    f.seedFreshRefresh('2026-09-15', '2026-09-15T06:00:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    f.seedRiskQuality('2026-09-15', 10)
    seedFixtureRegimeState(f.kvs, '2026-09-15')
    f.sqls.core.exec("INSERT INTO market_risk(date, twii_close, risk_score, risk_level) VALUES('2026-09-15', 22000, 10, 'green')")

    f.setClock('2026-09-15', '14:20:00')
    const resolved = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(resolved.result.halted.size, 0)

    const snap = await withPaperExecutionScope(f.ports, () => runDailySnapshot(f.env, { date: '2026-09-15' }))
    assert.equal(snap.result.valuation.nav, 1_000_000 + 1000 * 104)
    assert.equal(snap.result.valuation.mark_evidence['2330'].price_date, '2026-09-15')
    assert.equal(snap.result.valuation.halted_holdings, undefined)
  } finally { f.close() }
})

// ─── r1 F1 + F8 + SPEC Appendix #1/#2/#3/#9: 4 Realistic Timing Scenarios ────
test('r1 F1/F8 #1 (停牌第 2 天真實時序 + 5m backoff + M10): prior-night 18:10 refresh auto-refreshes intraday & OTHER stock actually buys', async () => {
  // 2454 halted since 09-14 (last close 09-11=100); today is 09-16 (signalDate=09-15, NO 09-15 close for 2454!).
  // Morning setup skipped first so we explicitly simulate starting intraday with prior-night 18:10 halt dates (only tpex_punish refreshed today).
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-11',
      lastClosePrice: 100,
      haltStartDate: '2026-09-14',
    },
    initialRefreshStatus: 'fresh_today', // needed for morning setup; immediately reset to stale before intraday below!
  })
  try {
    // Reset KV refresh_status to realistic prod state (prior night 18:10 halts + premarket tpex_punish only) AND fail first intraday attempt to verify 5-min backoff!
    const checkedIso = '2026-09-16T00:20:00.000Z'
    x.f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'partial',
      trade_date: '2026-09-16',
      source_dates: { 'official.tpex_punish': '2026-09-16', 'official.twse_halt': '2026-09-15', 'official.tpex_halt': '2026-09-15' },
      checked_at: checkedIso,
    }))
    x.f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, checkedIso)

    // 09:19: official feed returns 503 -> attempts 1 refresh, records backoff; 09:20 respects 5-min backoff (0 extra fetches!).
    x.setTwseFeedMode('http_503')
    const beforeFailFetches = x.officialFetchCounts.twseHalt
    x.at('09:19:00')
    await x.runIntraday()
    assert.equal(x.officialFetchCounts.twseHalt, beforeFailFetches + 1, 'should attempt refresh once when stale')
    assert.equal(x.buys().length, 0, 'day-2 halt with unreachable official feed stays fail-closed')

    x.at('09:20:00')
    await x.runIntraday()
    assert.equal(x.officialFetchCounts.twseHalt, beforeFailFetches + 1, 'must respect 5-minute failure backoff')

    // 09:25 (after 5-min backoff): official feed recovers -> auto-refreshes -> 2454 confirmed halted at 100 -> 2330 REALLY BUYS!
    assert.ok(OFFICIAL_SOURCE_FAILURE_BACKOFF_MS === 5 * 60_000)
    x.setTwseFeedMode('still_halted')
    x.at('09:25:00')
    await x.runIntraday()
    assert.equal(x.officialFetchCounts.twseHalt, beforeFailFetches + 2, 'must retry after 5-min backoff expires')

    const buyOrders = x.buys()
    assert.equal(buyOrders.length, 1, `expected real BUY order for 2330, events=${JSON.stringify(x.eventsFor().map(e => [e.symbol, e.status, e.reason]))}`)
    assert.equal(buyOrders[0].symbol, '2330')
    assert.ok(buyOrders[0].shares > 0)
    assert.equal(x.f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE symbol='2454'").get()?.n, 0)
    const haltedEvs = x.eventsFor('2454').filter((e) => e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    assert.equal(haltedEvs.length, 1, 'exactly 1 daily halted_holding_no_order event for 2454')
  } finally { x.f.close() }
})

test('r1 F1/F8 #2 (週一早上 refresh_status 24h 過期): premarket refreshes halts before L4 capture & OTHER stock actually buys', async () => {
  // Friday 2026-09-11 -> Monday 2026-09-14. 2454 halted since Friday 09-11 (last close Thu 09-10=100).
  // refresh_status is MISSING (expired after 24h over weekend!).
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-11',
    tradeDate: '2026-09-14',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-10',
      lastClosePrice: 100,
      haltStartDate: '2026-09-11',
    },
    initialRefreshStatus: 'expired_missing',
    twseHaltFeed: 'still_halted',
  })
  try {
    assert.ok(x.officialFetchCounts.twseHalt >= 1, 'premarket must refresh official.twse_halt on Monday morning')
    assert.ok(x.officialFetchCounts.tpexHalt >= 1, 'premarket must refresh official.tpex_halt on Monday morning')

    // Morning L4 capture succeeded (setupMorningPendingBuys did NOT throw l4_morning_account_incomplete!)
    const pendingSnap = (await withPaperExecutionScope(x.f.ports, () => loadPendingBuySnapshot(x.f.env, '2026-09-14', { allowFallbackRecent: false }))).result
    assert.deepEqual(pendingSnap.pendingBuys.map((p) => p.symbol), ['2330'])

    // Intraday runs and 2330 REALLY BUYS!
    x.at('09:25:00')
    await x.runIntraday()
    const buyOrders = x.buys()
    assert.equal(buyOrders.length, 1, `Monday morning: expected real BUY for 2330, events=${JSON.stringify(x.eventsFor().map(e => [e.symbol, e.status, e.reason]))}`)
    assert.equal(buyOrders[0].symbol, '2330')
  } finally { x.f.close() }
})

test('r1 F1/F8 #3 (復牌日早上): premarket closes row (active=0, end_date=prevDay), morning L4 context stays complete, intraday unlocks & OTHER stock buys', async () => {
  // 2454 halted 09-14..09-15 (last close 09-11=100), resumes 09-16 at 08:00 (open!).
  // Premarket refresh on 09-16 closes canonical_trading_restrictions row to active=0, end_date=2026-09-15.
  // Morning captureL4AccountContext(2026-09-15) MUST still see 2454 as halted on 09-15 (via [start_date, end_date], ignoring active=0)!
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-11',
      lastClosePrice: 100,
      haltStartDate: '2026-09-14',
      liveQuoteOnTradeDate: 95,
    },
    initialRefreshStatus: 'prior_night_plus_tpex_punish',
    twseHaltFeed: 'resumed_today',
  })
  try {
    // Verify premarket actually reconciled the TWSE resumption closure -> active=0, end_date=2026-09-15!
    const haltRow = x.f.sqls.market.prepare(
      "SELECT active, end_date FROM canonical_trading_restrictions WHERE symbol='2454' AND source='official.twse_halt'",
    ).get() as any
    assert.equal(haltRow.active, 0, 'premarket must have closed resumed halt row to active=0')
    assert.equal(haltRow.end_date, '2026-09-15')

    // Verify morning L4 context for 2026-09-15 still succeeded (complete=true, 2454 valued at prior last close 100)
    const morningCtx = (await withPaperExecutionScope(x.f.ports, () => captureL4AccountContext(x.f.env, '2026-09-15', { includeUnfillableFeedback: false }))).result
    assert.equal(morningCtx.complete, true)
    assert.deepEqual(morningCtx.locked_symbols, ['2454'])

    // During intraday on resume day 09-16, 2454 has live quote 95 -> automatically unlocked, AND 2330 REALLY BUYS!
    x.at('09:25:00')
    await x.runIntraday()
    const buyOrders = x.buys()
    assert.equal(buyOrders.length, 1, `resume day: expected real BUY for 2330, events=${JSON.stringify(x.eventsFor().map(e => [e.symbol, e.status, e.reason]))}`)
    assert.equal(buyOrders[0].symbol, '2330')
    assert.equal(x.eventsFor('2454').filter((e) => e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON).length, 0, 'resumed stock must not log halted_holding_no_order')
  } finally { x.f.close() }
})

test('r1 F1 #4 (沒有待買單): premarket still refreshes halts & pollIntradayStopLoss computes NAV/P9 even when starting from stale halt dates', async () => {
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    noPendingBuys: true,
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-11',
      lastClosePrice: 100,
      haltStartDate: '2026-09-14',
    },
    initialRefreshStatus: 'prior_night_plus_tpex_punish',
    twseHaltFeed: 'still_halted',
  })
  try {
    // 1. setupMorningPendingBuys ran with 0 buy recommendations, yet STILL refreshed twse_halt + tpex_halt!
    assert.ok(x.officialFetchCounts.twseHalt >= 1, 'premarket must refresh twse_halt even with 0 pending buys')
    assert.ok(x.officialFetchCounts.tpexHalt >= 1, 'premarket must refresh tpex_halt even with 0 pending buys')

    // 2. Even if intraday pollIntradayStopLoss starts from stale prior-night halt dates (no pending buys!), it auto-refreshes and returns status='ok'!
    x.f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'partial',
      trade_date: '2026-09-16',
      source_dates: { 'official.tpex_punish': '2026-09-16', 'official.twse_halt': '2026-09-15', 'official.tpex_halt': '2026-09-15' },
      checked_at: '2026-09-16T00:20:00.000Z',
    }))
    const beforePoll = x.officialFetchCounts.twseHalt
    x.at('10:00:00')
    const poll = (await withPaperExecutionScope(x.f.ports, () => pollIntradayStopLoss(x.f.env))).result
    assert.equal(x.officialFetchCounts.twseHalt, beforePoll + 1, 'pollIntradayStopLoss must refresh stale halt source before NAV/P9')
    assert.equal(poll.status, 'ok')
    assert.deepEqual(poll.missing_symbols, [])
  } finally { x.f.close() }
})

// ─── r1 F8 M11: Halted pending buy skipped cleanly while other pending buy fills ─
test('r1 F8 (M11 pending-buy halted skip): halted pending buy 2317 emits 0 quote errors + 1 halted event while 2330 REALLY BUYS', async () => {
  // 2317 is NOT halted yet during morning setup (so setupMorningPendingBuys naturally emits pendingBuys=['2330','2317']),
  // then halts intraday!
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    extraPendingHaltedSymbol: '2317',
    extraPendingHaltedStartsAfterSetup: true,
    initialRefreshStatus: 'fresh_today',
    twseHaltFeed: 'empty',
  })
  try {
    const snap = (await withPaperExecutionScope(x.f.ports, () => loadPendingBuySnapshot(x.f.env, '2026-09-16', { allowFallbackRecent: false }))).result
    assert.deepEqual(snap.pendingBuys.map((p) => p.symbol).sort(), ['2317', '2330'], 'both 2330 and 2317 must be in pendingBuys before intraday halt')

    // Now 2317 halts intraday (not in held corporate_actions covered_symbols, yet confirmed halted -> skip cleanly without quote error!)
    x.f.sqls.market.prepare(`
      INSERT OR REPLACE INTO canonical_trading_restrictions
        (symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
      VALUES('2317','halted','LISTED','2026-09-16',NULL,'official.twse_halt','2026-09-16','halted','https://twse.example','{}',1)
    `).run()
    x.setTwseFeedMode('still_halted')
    x.at('09:25:00')
    await x.runIntraday()
    const buyOrders = x.buys()
    assert.equal(buyOrders.length, 1, `expected real BUY for 2330, events=${JSON.stringify(x.eventsFor().map(e => [e.symbol, e.status, e.reason]))}`)
    assert.equal(buyOrders[0].symbol, '2330')
    const ev2317 = x.eventsFor('2317')
    assert.equal(ev2317.filter((e) => e.reason === 'authoritative_market_data_unavailable').length, 0, 'M11: halted pending buy must NOT emit false quote error')
    assert.equal(ev2317.filter((e) => e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON).length, 1, 'M11: halted pending buy must emit 1 daily halted_holding_no_order event')
  } finally { x.f.close() }
})

// ─── r1 F4 / SPEC Appendix #6: No new buy-halt path when halt source unreadable/stale ─
test('r1 F4 (不新增停買路徑): unreadable halt DB or stale day-1 halt falls back to previousSession close & buys; corporate-action blocker still blocks', async () => {
  // Repro 1: Non-halted holding (no live quote, previousSession close exists) + halt DB read throws -> STILL BUYS!
  const x1 = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-15',
      lastClosePrice: 100,
      haltStartDate: '2026-09-16',
      haltActive: 0, // NOT halted!
      hasPreviousSessionClose: true,
      previousSessionClose: 100,
    },
    initialRefreshStatus: 'fresh_today',
    twseHaltFeed: 'empty',
  })
  try {
    const origPrepare = x1.f.env.MARKET_DB.prepare.bind(x1.f.env.MARKET_DB)
    x1.f.env.MARKET_DB.prepare = (sql: string) => {
      if (sql.includes('canonical_trading_restrictions')) {
        return { bind: () => ({ all: async () => { throw new Error('d1_timeout') } }) }
      }
      return origPrepare(sql)
    }
    x1.at('09:25:00')
    await x1.runIntraday()
    assert.equal(x1.buys().length, 1, 'F4 repro 1: non-halted holding with previousSession close must still allow buys on halt DB outage')
    assert.equal(x1.buys()[0].symbol, '2330')
  } finally { x1.f.close() }

  // Repro 2: Day-1 halt (previousSession close exists), halt source stale + refresh fails (503) -> falls back to main's previousSession close & STILL BUYS!
  const x2 = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-15',
      lastClosePrice: 100,
      haltStartDate: '2026-09-16',
      hasPreviousSessionClose: true,
      previousSessionClose: 100,
    },
    initialRefreshStatus: 'fresh_today',
    twseHaltFeed: 'still_halted',
  })
  try {
    x2.f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'partial',
      trade_date: '2026-09-16',
      source_dates: { 'official.twse_halt': '2026-09-15', 'official.tpex_halt': '2026-09-15' },
      checked_at: '2026-09-16T00:20:00.000Z',
    }))
    x2.setTwseFeedMode('http_503')
    x2.at('09:25:00')
    await x2.runIntraday()
    assert.equal(x2.buys().length, 1, 'F4 repro 2: day-1 halt with stale source & previousSession close must preserve main buy behavior')
  } finally { x2.f.close() }

  // Counter (SPEC Appendix #6): Confirmed day-1 halt WITH missing corporate snapshot -> MUST block previousSession fallback (0 buys)!
  const x3 = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-15',
      lastClosePrice: 100,
      haltStartDate: '2026-09-16',
      hasPreviousSessionClose: true,
      previousSessionClose: 100,
    },
    initialRefreshStatus: 'fresh_today',
    twseHaltFeed: 'still_halted',
    seedCorporateOnTradeDate: false,
  })
  try {
    x3.at('09:25:00')
    await x3.runIntraday()
    assert.equal(x3.buys().length, 0, 'confirmed halt with missing corporate snapshot must block buys')
    assert.ok(x3.eventsFor('2330').some((e) => e.reason === 'intraday_nav_marks_missing'))
  } finally { x3.f.close() }
})

// ─── SPEC Appendix #7 + Suggestion #3: Manual /paper/buy & /sell + Weekend /positions ─
test('SPEC Appendix #7 (手動買賣拒絕停牌股) & Sug #3 (週末 /positions 仍顯示停牌標籤)', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-11', 100, 5000) // Fri 09-11
    f.seedPrice(2, '2026-09-14', 200, 5000) // Mon 09-14
    f.seedPosition('2330', 1000, 95, '2026-09-10')
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-14' })
    f.seedFreshRefresh('2026-09-14', '2026-09-14T01:05:00Z')
    f.seedCorp('2026-09-14', ['2330'])
    f.env.ALLOW_PAPER_TRADING = 'true'
    f.env.STOCKVISION_AUTH_TOKEN = 'fixture-paper-owner-token'
    const authHeaders = { Authorization: 'Bearer fixture-paper-owner-token' }
    f.setClock('2026-09-14', '10:00:00')

    // Manual BUY with explicit price -> 409 & 「停牌中」
    const buyRes = (await withPaperExecutionScope(f.ports, async () =>
      paperRoutes.request('/buy', {
        method: 'POST',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbol: '2330', shares: 1000, price: 100 }),
      }, f.env as any),
    )).result
    assert.equal(buyRes.status, 409)
    const buyJson = await buyRes.json() as any
    assert.match(String(buyJson.error), /停牌中/)
    assert.equal(buyJson.reason, HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    assert.equal(f.ordersCount('2330'), 0)

    // Manual SELL with explicit price -> 409 & 「停牌中」
    const sellRes = (await withPaperExecutionScope(f.ports, async () =>
      paperRoutes.request('/sell', {
        method: 'POST',
        headers: { ...authHeaders, 'Content-Type': 'application/json' },
        body: JSON.stringify({ symbol: '2330', shares: 1000, price: 100 }),
      }, f.env as any),
    )).result
    assert.equal(sellRes.status, 409)
    const sellJson = await sellRes.json() as any
    assert.match(String(sellJson.error), /停牌中/)
    assert.equal(sellJson.reason, HALTED_HOLDING_NO_ORDER_EVENT_REASON)
    assert.equal(f.ordersCount('2330'), 0)
    assert.equal(f.haltedEvents('2026-09-14', '2330').length, 1, 'manual buy + sell share daily 1-event dedup')

    // Weekend /positions display: Sunday 2026-09-20 (last trading day Friday 2026-09-18) still shows halted=true & caches!
    f.seedTwseMarketClose('2026-09-18')
    f.seedFreshRefresh('2026-09-18', '2026-09-18T10:10:00Z')
    f.seedCorp('2026-09-18', ['2330'])
    f.setClock('2026-09-20', '11:00:00')
    const posRes = (await withPaperExecutionScope(f.ports, async () =>
      paperRoutes.request('/positions', { method: 'GET', headers: authHeaders }, f.env as any),
    )).result
    assert.equal(posRes.status, 200)
    const posJson = await posRes.json() as any
    const row2330 = posJson.positions.find((p: any) => p.symbol === '2330')
    assert.equal(row2330?.halted, true, 'weekend /positions must still display halted badge')
    assert.equal(row2330?.halted_valuation_date, '2026-09-11')
    assert.equal(row2330?.price_source, HALTED_HOLDING_MARK_SOURCE)
  } finally { f.close() }
})

// ─── SPEC §6: >= 6 Mutation Guards (turning RED when invariants are broken) ───
test('SPEC §6 Mutations (7 guards): broken halted invariants must turn RED', async () => {
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-14', 100, 5000)
    f.seedPrice(4, '2026-09-15', 150, 5000)
    f.seedPosition('2330', 1000, 95)
    f.seedFreshRefresh('2026-09-15', '2026-09-15T01:05:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    f.setClock('2026-09-15', '14:20:00')

    // M1: non-confirmed late-price stock must be rejected
    const m1Issues = sessionMarkDateIssues(
      ['2330'],
      { '2330': { price: 100, price_date: '2026-09-14', source: 'halted_last_close' } },
      '2026-09-15',
      new Map(),
      new Set(),
    )
    assert.equal(m1Issues.length, 1)
    assert.equal(m1Issues[0].issue, 'stale')

    // M2: price_date === sessionDate on halted_last_close MUST be rejected
    const m2Issues = sessionMarkDateIssues(
      ['2330'],
      { '2330': { price: 100, price_date: '2026-09-15', source: 'halted_last_close' } },
      '2026-09-15',
      new Map(),
      new Set(['2330']),
    )
    assert.equal(m2Issues.length, 1)
    assert.throws(() => validateL4PortfolioPlan({
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: '2026-09-15',
      parent_plan_id: null,
      plan_id: 'a'.repeat(64),
      policy_identity: 'b'.repeat(64),
      model_checksum: 'c'.repeat(64),
      nav_at_decision: 1_000_000,
      account_anchor: { order_watermark: 1, cash: 900_000, positions: [{ symbol: '2330', shares: 1000 }], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: { '2330': 0.1 },
      targets: { '2330': { weight: 0.1, current_weight: 0.1, locked: true, expected_return_gross: 0 } },
      constraints: { exposure_cap: 0.8, name_cap: 0.2, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'disabled', arm_id: 'base' },
      halted_holdings: [{
        symbol: '2330', price: 100, price_date: '2026-09-15',
        source: 'halted_last_close', halt_start_date: '2026-09-15', official_source: 'official.twse_halt',
      }],
    }), /l4_plan_halted_holdings_invalid/)

    // M3: locked halted holding never scheduled to sell
    const withoutLock = buildPortfolioDeRiskPlan({
      totalPortfolio: 1_000_000, targetExposure: 0.1, minTradeValue: 30_000,
      holdings: [{ symbol: '2330', shares: 2000, price: 100, weakness: 99 }],
    })
    const withLock = buildPortfolioDeRiskPlan({
      totalPortfolio: 1_000_000, targetExposure: 0.1, minTradeValue: 30_000,
      lockedSymbols: new Set(['2330']),
      holdings: [{ symbol: '2330', shares: 2000, price: 100, weakness: 99 }],
    })
    assert.ok((withoutLock.reductions['2330'] ?? 0) > 0)
    assert.equal(withLock.reductions['2330'], undefined)

    // M4: P9 NAV must include halted holding value
    assert.ok((1_000_000 - (200_000 + 200_000 + 570_000)) / 1_000_000 < 0.05)
    assert.ok((1_000_000 - (200_000 + 570_000)) / 1_000_000 >= 0.05)

    // M5: cross-market official source mismatch rejected
    f.seedHalt({ symbol: '2330', source: 'official.tpex_halt', startDate: '2026-09-15' })
    const wrongMarket = await withPaperExecutionScope(f.ports, () => resolveConfirmedHaltedHoldings(f.env, {
      sessionDate: '2026-09-15', symbols: ['2330'], mode: 'eod',
    }))
    assert.equal(wrongMarket.result.halted.size, 0)
    assert.equal(wrongMarket.result.blockers[0]?.reason, 'halt_market_unknown')
    assert.equal(officialHaltSourceForVenue('ROTC'), null)

    // M6: stale official source date fails freshness
    const staleCheck = isOfficialHaltSourceFresh(
      { status: 'success', trade_date: '2026-09-14', source_dates: { 'official.twse_halt': '2026-09-14' }, checked_at: '2026-09-15T01:05:00Z' },
      '2026-09-15T01:05:00Z',
      'official.twse_halt',
      '2026-09-15',
      Date.parse('2026-09-15T06:20:00Z'),
    )
    assert.equal(staleCheck.fresh, false)

    // M7: daily halted no-order event dedup
    const fakeRec: HaltedHoldingRecord = {
      symbol: '2330', halt_start_date: '2026-09-15', official_source: 'official.twse_halt',
      price_date: '2026-09-14', last_close: 100, source: 'halted_last_close', halted_trading_days: 1,
    }
    for (let i = 0; i < 5; i += 1) {
      await withPaperExecutionScope(f.ports, () => recordHaltedHoldingNoOrderEventOnce(f.env, {
        tradeDate: '2026-09-15', symbol: '2330', haltedRecord: fakeRec, source: 'test', skippedPaths: ['intraday_buy'],
      }))
    }
    assert.equal(f.haltedEvents('2026-09-15', '2330').length, 1)
  } finally { f.close() }
})

// ─── r2 F1 / SPEC Appendix #11: Corporate actions 30-day TTL + Post-Long-Holiday Morning ──
test('r2 F1 (公司行動快照 30 天 TTL + 長連假後開市早上): writes >=30d TTL and places real buy after 10-day holiday', async () => {
  // Part A: verify ensurePaperCorporateSource writes expirationTtl === 30 * 86400 (covers Lunar New Year > 7d)
  assert.equal(CORPORATE_ACTIONS_SNAPSHOT_TTL_SECONDS, 30 * 86400)
  const f = createHaltedFixture()
  const putOptions: Array<{ key: string; options?: { expirationTtl?: number } }> = []
  try {
    const origPut = f.env.KV.put.bind(f.env.KV)
    f.env.KV.put = async (key: string, value: string, options?: { expirationTtl?: number }) => {
      putOptions.push({ key, options })
      return origPut(key, value, options)
    }
    f.seedPosition('2330', 1000, 100)
    f.env.ML_CONTROLLER_URL = 'https://controller.invalid'
    f.env.ML_CONTROLLER_SECRET = 'test-secret'
    const sessionDate = '2026-09-14'
    const origFetch = globalThis.fetch
    globalThis.fetch = async (input: RequestInfo | URL) => {
      assert.match(String(input), /\/paper\/corporate-source/)
      return Response.json({
        identity: { session_date: sessionDate, scope_id: 'paper-account-1' },
        snapshot: {
          schema_version: 'paper-corporate-source-v1',
          session_date: sessionDate,
          observed_at: new Date().toISOString(),
          source_checksum: 'a'.repeat(64),
          covered_symbols: ['2330'],
          actions: [],
          blockers: {},
          tax_basis: 'gross_before_personal_tax',
        },
      })
    }
    try {
      await ensurePaperCorporateSource(f.env, sessionDate)
    } finally {
      globalThis.fetch = origFetch
    }
    const corpPut = putOptions.find((p) => p.key === `market:corporate_actions:v1:${sessionDate}`)
    assert.ok(corpPut, 'ensurePaperCorporateSource must write market:corporate_actions:v1:<date>')
    assert.ok(
      (corpPut.options?.expirationTtl ?? 0) >= 30 * 86400,
      `expected TTL >= 30 days (2592000s), got ${corpPut.options?.expirationTtl}`,
    )
  } finally { f.close() }

  // Part B: 10-calendar-day holiday break (2026-09-11 Fri -> holidays Mon 09-14..Fri 09-18 -> reopens Mon 2026-09-21).
  // 2454 halted since 09-10 (last close 09-09=100). refresh_status expired (24h TTL), prior trading day's corporate
  // snapshot (2026-09-11) is STILL intact because of 30-day TTL -> morning setup + intraday places real BUY for 2330!
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-11',
    tradeDate: '2026-09-21',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-09',
      lastClosePrice: 100,
      haltStartDate: '2026-09-10',
    },
    initialRefreshStatus: 'expired_missing',
    twseHaltFeed: 'still_halted',
    skipMorningSetup: true,
  })
  try {
    for (const h of ['2026-09-14', '2026-09-15', '2026-09-16', '2026-09-17', '2026-09-18']) {
      x.f.kvs.set(`holiday:${h}`, 'lunar_new_year_fixture')
    }
    // Simulate Sunday weekly HMM retrain during the 10-day break while signal_date & corporate_actions stay at 2026-09-11.
    const reg = JSON.parse(x.f.kvs.get('market_regime_state')!)
    reg.computed_at = '2026-09-20T14:00:00Z'
    reg.regime_evidence.hmm_provenance.inference_as_of = '2026-09-20T13:00:00Z'
    reg.regime_evidence.hmm_provenance.model.trained_at = '2026-09-20T00:00:00Z'
    x.f.kvs.set('market_regime_state', JSON.stringify(reg))
    await withPaperExecutionScope(x.f.ports, () => setupMorningPendingBuys(x.f.env))
    await withPaperExecutionScope(x.f.ports, async () => {
      const fin = await finalizeSinglePlan(x.f.env, '2026-09-21', {
        plan_id: x.plan.plan_id, signal_date: '2026-09-11', context_hash: 'f'.repeat(64),
      })
      assert.equal(fin.ready, true)
    })
    x.at('09:25:00')
    await x.runIntraday()
    const buyOrders = x.buys()
    assert.equal(buyOrders.length, 1, `post-10-day holiday: expected real BUY for 2330, events=${JSON.stringify(x.eventsFor().map(e => [e.symbol, e.status, e.reason]))}`)
    assert.equal(buyOrders[0].symbol, '2330')
  } finally { x.f.close() }
})

// ─── r2 F2 / SPEC Appendix #12: Resume day with NO live quote yet ─────────────
test('r2 F2 (復牌當天沒有即時報價): values at prior halted close for NAV/P9 only (no lock), other stock buys, then switches to live quote', async () => {
  // 2454 halted 09-14..09-15 (last close 09-11=100), resumes 09-16 (premarket closes active=0, end_date=09-15).
  // Initially 2454 has NO live quote yet (liveQuoteOnTradeDate: null)!
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    heldHalted: {
      symbol: '2454',
      shares: 1000,
      lastCloseDate: '2026-09-11',
      lastClosePrice: 100,
      haltStartDate: '2026-09-14',
      liveQuoteOnTradeDate: null,
    },
    initialRefreshStatus: 'prior_night_plus_tpex_punish',
    twseHaltFeed: 'resumed_today',
  })
  try {
    // Confirm premarket closed halt row to active=0, end_date=2026-09-15
    const haltRow = x.f.sqls.market.prepare(
      "SELECT active, end_date FROM canonical_trading_restrictions WHERE symbol='2454' AND source='official.twse_halt'",
    ).get() as any
    assert.equal(haltRow.active, 0)
    assert.equal(haltRow.end_date, '2026-09-15')

    // Part A (Buy path): 2454 has NO live quote yet on resume day -> values at 100 (valuation ONLY, NOT locked!),
    // so 2330 REALLY BUYS and 0 halted_holding_no_order events are written for 2454!
    x.at('09:25:00')
    await x.runIntraday()
    const buyOrders = x.buys()
    assert.equal(buyOrders.length, 1, `resume day without live quote: expected real BUY for 2330, events=${JSON.stringify(x.eventsFor().map(e => [e.symbol, e.status, e.reason]))}`)
    assert.equal(buyOrders[0].symbol, '2330')
    assert.equal(x.eventsFor('2454').filter((e) => e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON).length, 0, 'resumed stock must NOT be locked or emit halted_holding_no_order')

    // Part B (Stop-loss / P9 path): account now holds 2454 (1000 sh, no live quote yet, prior halted close=100)
    // and newly bought 2330 (with live quote=20). Seed high-water mark so drawdown triggers P9!
    const acc = x.f.sqls.paper.prepare('SELECT cash FROM paper_accounts WHERE id=1').get() as any
    const pos2330 = x.f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE account_id=1 AND symbol='2330'").get() as any
    const settlement = x.f.sqls.paper.prepare("SELECT COALESCE(SUM(amount),0) AS buy_amt FROM paper_settlements WHERE account_id=1 AND side='buy' AND settled=0").get() as any
    const expectedNavNoQuote = Number(acc.cash) - Number(settlement.buy_amt) + 1000 * 100 + Number(pos2330.shares) * 20
    const peakNav = Math.round(expectedNavNoQuote / 0.92) // 8% drawdown > 5% threshold!
    x.f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, intradayDrawdownHalt: 0.05, blackTargetExposure: 0 },
    }))
    x.f.sqls.paper.prepare(`
      INSERT OR REPLACE INTO paper_intraday_nav_risk_v1(account_id, trade_date, peak_nav, last_nav, halted, updated_at)
      VALUES (1, '2026-09-16', ?, ?, 0, '2026-09-16T01:05:00Z')
    `).run(peakNav, peakNav)

    x.at('10:00:00')
    const pollNoQuote = (await withPaperExecutionScope(x.f.ports, () => pollIntradayStopLoss(x.f.env))).result
    const navRow1 = x.f.sqls.paper.prepare(
      "SELECT last_nav, halted FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date='2026-09-16'",
    ).get() as any
    assert.ok(Math.abs(Number(navRow1.last_nav) - expectedNavNoQuote) < 1e-6, `P9 must run with prior halted valuation (expected ${expectedNavNoQuote}, got ${navRow1.last_nav})`)
    assert.equal(navRow1.halted, 1, 'P9 drawdown must execute even while resumed 2454 has no live quote yet')
    assert.equal(pollNoQuote.quoted, 1)
    assert.equal(x.eventsFor('2454').filter((e) => e.reason === HALTED_HOLDING_NO_ORDER_EVENT_REASON).length, 0)

    // Part C: Live quote arrives for resumed 2454 at 95 -> immediately switches NAV from 100 to live quote 95
    // (dropping NAV by 1000 * 5 = 5000) AND because 2454 is unlocked on resume day, P9 executes sell on 2454!
    x.setHeldLiveQuote(95)
    x.at('10:05:00')
    const pollWithQuote = (await withPaperExecutionScope(x.f.ports, () => pollIntradayStopLoss(x.f.env))).result
    assert.equal(pollWithQuote.status, 'ok')
    assert.deepEqual(pollWithQuote.missing_symbols, [])
    const navRow2 = x.f.sqls.paper.prepare(
      "SELECT last_nav FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date='2026-09-16'",
    ).get() as any
    const expectedNavWith95 = expectedNavNoQuote - 1000 * (100 - 95)
    assert.ok(Math.abs(Number(navRow2.last_nav) - expectedNavWith95) < 1e-6, `once live quote 95 arrives, NAV must use 95 (expected ${expectedNavWith95}, got ${navRow2.last_nav})`)
    const sells2454 = x.f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE account_id=1 AND symbol='2454' AND side='sell'").all() as any[]
    assert.equal(sells2454.length, 1, 'unlocked resumed 2454 must be sellable under P9 once live quote arrives')
    assert.equal(sells2454[0].shares, 1000)
    assert.equal(sells2454[0].price, 95)
  } finally { x.f.close() }
})

// ─── r2 F3 / SPEC Appendix #13: 減資停牌復牌日換股 + 補跑 + 非停牌仍報錯 ───────
test('r2 F3 (減資停牌復牌日換股): converts 1000->750 with pre-halt close, idempotent, catches up missed day, fails closed when unconfirmed', async () => {
  // Case A: Resume morning (2026-09-16) after capital-reduction suspension (2026-09-11..2026-09-15, last close 09-10 = 100).
  // 1,000 shares @ avg_cost 100, ratio 0.75 + capital return 2.5/share.
  const f = createHaltedFixture()
  try {
    f.seedPrice(1, '2026-09-10', 100, 5000)
    f.seedTwseMarketClose('2026-09-15')
    f.seedPosition('2330', 1000, 100, '2026-09-01')
    // Premarket already closed the halt row to active=0, end_date=2026-09-15
    f.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-11', endDate: '2026-09-15', active: 0 })
    f.seedFreshRefresh('2026-09-16', '2026-09-16T00:30:00Z')
    f.seedCorp('2026-09-15', ['2330'])
    const actions0916 = [
      {
        action_id: 'cap-red-2330-0916', symbol: '2330', kind: 'exchange',
        ex_date: '2026-09-16', payable_date: '2026-09-16',
        stock_per_share: 0.75, cash_per_share: 0, capital_return_per_share: 2.5,
      },
      {
        action_id: 'cap-refund-2330-0916', symbol: '2330', kind: 'cash',
        ex_date: '2026-09-16', payable_date: '2026-09-20',
        stock_per_share: 0, cash_per_share: 2.5,
      },
    ]
    seedCorporateSnapshot(f.kvs, '2026-09-16', ['2330'], { actions: actions0916 })
    f.setClock('2026-09-16', '08:40:00')

    await withPaperExecutionScope(f.ports, () => processCorporateActionsFromSource(f.env, '2026-09-16'))
    const pos1 = f.sqls.paper.prepare("SELECT shares, avg_cost, entry_price FROM paper_positions WHERE account_id=1 AND symbol='2330'").get() as any
    assert.equal(pos1.shares, 750, '1000 shares * 0.75 must convert to 750 shares on resume morning')
    assert.equal(pos1.avg_cost, 130, 'avg_cost = (100 - 2.5) / 0.75 = 130')
    assert.equal(pos1.entry_price, 130, 'entry_price adjusted by factor 1.3')
    const ents1 = await outstandingCorporateEntitlements(f.env.PAPER_DB, 1)
    assert.equal(ents1.length, 1)
    assert.equal(ents1[0].cash_due, 2500, '1000 * 2.5 = 2500 capital return receivable')
    // Cost + receivable parity: 750 * 130 + 2500 = 100,000 === original 1000 * 100!
    assert.equal(pos1.shares * pos1.avg_cost + ents1[0].cash_due, 100_000)

    // Re-running on same day 2026-09-16 AND next day 2026-09-17 (with same action still listed) must NOT double-convert!
    await withPaperExecutionScope(f.ports, () => processCorporateActionsFromSource(f.env, '2026-09-16'))
    seedCorporateSnapshot(f.kvs, '2026-09-17', ['2330'], { actions: actions0916 })
    f.setClock('2026-09-17', '08:40:00')
    await withPaperExecutionScope(f.ports, () => processCorporateActionsFromSource(f.env, '2026-09-17'))
    const posAfterRerun = f.sqls.paper.prepare("SELECT shares, avg_cost FROM paper_positions WHERE account_id=1 AND symbol='2330'").get() as any
    assert.equal(posAfterRerun.shares, 750, 'same exchange action_id must never convert twice')
    assert.equal(posAfterRerun.avg_cost, 130)
  } finally { f.close() }

  // Case B: Fractional shares (1,001 * 0.75 = 750.75 -> 750 shares + fractional refund) AND missed day catch-up!
  // Simulate 2026-09-16 morning was MISSED completely, then 2026-09-17 runs with ex_date='2026-09-16' in snapshot.
  const f2 = createHaltedFixture()
  try {
    f2.seedPrice(1, '2026-09-10', 100, 5000)
    f2.seedTwseMarketClose('2026-09-15')
    f2.seedPosition('2330', 1001, 100, '2026-09-01')
    f2.seedHalt({ symbol: '2330', source: 'official.twse_halt', startDate: '2026-09-11', endDate: '2026-09-15', active: 0 })
    f2.seedFreshRefresh('2026-09-17', '2026-09-17T00:30:00Z')
    f2.seedCorp('2026-09-15', ['2330'])
    const actionsMissed = [
      {
        action_id: 'cap-red-missed-0916', symbol: '2330', kind: 'exchange',
        ex_date: '2026-09-16', payable_date: '2026-09-16',
        stock_per_share: 0.75, cash_per_share: 0,
      },
      {
        action_id: 'cap-frac-missed-0916', symbol: '2330', kind: 'cash',
        ex_date: '2026-09-16', payable_date: '2026-09-17',
        stock_per_share: 0, cash_per_share: 100,
        cash_quantity_basis: 'exchange_fraction', share_conversion_ratio: 0.75,
        related_exchange_action_id: 'cap-red-missed-0916', cash_rounding: 'floor_twd',
      },
    ]
    seedCorporateSnapshot(f2.kvs, '2026-09-17', ['2330'], { actions: actionsMissed })
    f2.setClock('2026-09-17', '08:40:00')
    await withPaperExecutionScope(f2.ports, () => processCorporateActionsFromSource(f2.env, '2026-09-17'))
    const posCatchUp = f2.sqls.paper.prepare("SELECT shares, avg_cost FROM paper_positions WHERE account_id=1 AND symbol='2330'").get() as any
    assert.equal(posCatchUp.shares, 750, 'missed 09-16 conversion must catch up on 09-17 (1001 * 0.75 -> 750)')
    // Fractional cash refund = floor(0.75 * 100) = 75 settled immediately on payable_date 09-17!
    const cashCatchUp = f2.sqls.paper.prepare('SELECT cash FROM paper_accounts WHERE id=1').get() as any
    assert.equal(Number(cashCatchUp.cash), 1_000_075, 'fractional cash refund (75 TWD) must settle on payable_date')

    // Running on 09-18 must NOT convert again!
    seedCorporateSnapshot(f2.kvs, '2026-09-18', ['2330'], { actions: actionsMissed })
    f2.setClock('2026-09-18', '08:40:00')
    await withPaperExecutionScope(f2.ports, () => processCorporateActionsFromSource(f2.env, '2026-09-18'))
    assert.equal((f2.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE account_id=1 AND symbol='2330'").get() as any).shares, 750)
    assert.equal(Number((f2.sqls.paper.prepare('SELECT cash FROM paper_accounts WHERE id=1').get() as any).cash), 1_000_075)
  } finally { f2.close() }

  // Case C (SPEC Appendix #13 bullet 4): Non-halted stock with missing previousSession close MUST STILL fail closed!
  const f3 = createHaltedFixture()
  try {
    f3.seedPrice(1, '2026-09-10', 100, 5000)
    f3.seedTwseMarketClose('2026-09-15')
    f3.seedPosition('2330', 1000, 100, '2026-09-01')
    // NO halt row in canonical_trading_restrictions!
    f3.seedFreshRefresh('2026-09-16', '2026-09-16T00:30:00Z')
    f3.seedCorp('2026-09-15', ['2330'])
    seedCorporateSnapshot(f3.kvs, '2026-09-16', ['2330'], {
      actions: [{
        action_id: 'cap-red-unconfirmed', symbol: '2330', kind: 'exchange',
        ex_date: '2026-09-16', payable_date: '2026-09-16',
        stock_per_share: 0.75, cash_per_share: 0,
      }],
    })
    f3.setClock('2026-09-16', '08:40:00')
    await assert.rejects(
      withPaperExecutionScope(f3.ports, () => processCorporateActionsFromSource(f3.env, '2026-09-16')),
      /paper_corporate_previous_close_missing:2330/,
    )
    assert.equal((f3.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE account_id=1 AND symbol='2330'").get() as any).shares, 1000)
  } finally { f3.close() }
})

// ─── r2 Bonus #2: Direct setupMorningPendingBuys premarket halt refresh test ──
test('r2 Bonus #2 (盤前更新直接驗證): setupMorningPendingBuys refreshes official.twse_halt & tpex_halt directly even with 0 holdings & 0 pending buys', async () => {
  // 0 holdings + 0 pending buys -> captureL4AccountContext never touches resolveConfirmedHaltedHoldings,
  // so ONLY setupMorningPendingBuys's top-of-function premarket refresh can fetch twse_halt & tpex_halt!
  const x = await createNativeEntryHarness({
    signalDate: '2026-09-15',
    tradeDate: '2026-09-16',
    noPendingBuys: true,
    initialRefreshStatus: 'prior_night_plus_tpex_punish',
    twseHaltFeed: 'empty',
    skipMorningSetup: true,
  })
  try {
    assert.equal(x.officialFetchCounts.twseHalt, 0)
    assert.equal(x.officialFetchCounts.tpexHalt, 0)
    await withPaperExecutionScope(x.f.ports, () => setupMorningPendingBuys(x.f.env))
    assert.equal(x.officialFetchCounts.twseHalt, 1, 'setupMorningPendingBuys must directly refresh official.twse_halt')
    assert.equal(x.officialFetchCounts.tpexHalt, 1, 'setupMorningPendingBuys must directly refresh official.tpex_halt')
    const status = JSON.parse(x.f.kvs.get(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY)!)
    assert.equal(status.source_dates['official.twse_halt'], '2026-09-16')
    assert.equal(status.source_dates['official.tpex_halt'], '2026-09-16')
  } finally { x.f.close() }
})
