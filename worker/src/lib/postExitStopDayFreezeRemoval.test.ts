import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { isOnCooldown, onPostExit } from './postExit'
import { captureL4AccountContext } from './l4AccountContext'
import { pollIntradayStopLoss } from './paperExitTasks'
import { runPaperAutoTrade } from './paperWorkerTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { loadPendingBuySnapshot, persistPendingBuyActiveState } from './pendingBuyStore'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { L4_POLICY_V2 } from './l4PolicySchema'
import { hmmLineage } from './hmmLifecycle'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'

const TRADE_DATE = '2026-09-14'
const PREV_DATE = '2026-09-11'

function seedFixtureForHardStop(f: ReturnType<typeof l4NativeFixture>, opts?: { liveShadow?: boolean }) {
  const nowMs = Date.parse(`${TRADE_DATE}T10:15:00+08:00`)
  f.ports.nowMs = nowMs
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
    order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValue: 1_000_000 },
  }))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, computed_at: `${PREV_DATE}T15:00:00+08:00` }))
  f.kvs.set('market:regime_state:current', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market',
    runDate: PREV_DATE,
  })))
  f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${TRADE_DATE}T08:30:00+08:00`)
  f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
    date: TRADE_DATE,
    ok: true,
    checked_at: `${TRADE_DATE}T08:30:00+08:00`,
    sources: { twse: 'ok', tpex: 'ok' },
  }))
  f.kvs.set('market:risk_context:current', JSON.stringify({
    asOf: PREV_DATE,
    level: 'green',
    score: 10,
    targetExposureCap: 0.8,
    deRiskExistingPositions: false,
    reasons: ['healthy'],
    provenance: fixtureProvenance(PREV_DATE),
    quality: fixtureQuality(PREV_DATE, 10),
  }))

  f.sqls.core.exec(`
    INSERT OR REPLACE INTO stocks(id, symbol, name, sector, market)
    VALUES (1, '2330', 'TSMC', 'Semiconductor', 'TWSE'),
           (2, '2317', 'HonHai', 'Electronics', 'TWSE')
  `)
  f.sqls.market.exec(`
    INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, volume)
    VALUES (1, '${PREV_DATE}', 95, 97, 94, 95, 10000),
           (2, '${PREV_DATE}', 50, 51, 49, 50, 10000)
  `)
  f.sqls.paper.exec(`
    UPDATE paper_accounts SET cash = 800000 WHERE id = 1;
    INSERT INTO paper_positions(
      account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
      tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
    ) VALUES (
      1, '2330', 'TSMC', 2000, 100, 100, '${PREV_DATE}',
      92, 92, 100, 1, 105, 110, 0, 2000,
      '${JSON.stringify({
        swing: { policy: 'or15-5m-orl8-20-v1', entryDate: PREV_DATE, entryPrice: 100, entryOrLow: 98 },
      })}'
    )
  `)

  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  const quoteTime = new Date(nowMs).toISOString()
  const quotePayload = {
    symbol: '2330',
    status: 'ok',
    source_time: quoteTime,
    received_at: quoteTime,
    confirmed_at: quoteTime,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: 'board_lot',
    volume_unit: 'lots',
    last: 91,
    price: 91,
    open: 94,
    high: 95,
    low: 91,
    reference_price: 95,
    total_volume: 50000,
    bid: 91,
    ask: 91.5,
    bid_volume: 100,
    ask_volume: 100,
    bid_prices: [91, 90.9, 90.8, 90.7, 90.6],
    bid_volumes: [50, 50, 50, 50, 50],
    ask_prices: [91.5, 91.6, 91.7, 91.8, 91.9],
    ask_volumes: [50, 50, 50, 50, 50],
    session_epoch: 'continuous',
    confirmation_mode: 'stream',
    stream_heartbeat_age_ms: 500,
  }

  const shadowPackets: any[] = []
  if (opts?.liveShadow) {
    ;(f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_GUARD_ENABLED = '0'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper-parity-v1'
    ;(f.env as any).LIVE_EXECUTION_HMAC_SECRET = 'test-hmac-secret'
    ;(f.env as any).ML_CONTROLLER_URL = 'https://gateway.test'
    ;(f.env as any).ML_CONTROLLER_SECRET = 'test-controller-secret'
  }

  f.ports.fetchFrozen = async (input, init) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
    if (url.includes('gateway.test')) {
      shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
      return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
    }
    if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
      return Response.json({ data: { '2330': quotePayload } })
    }
    if (/\/(orderbook|snapshot)\/2330/.test(url)) {
      return Response.json({ data: quotePayload })
    }
    return new Response('not_found', { status: 404 })
  }

  return { shadowPackets }
}

test('Card #1013 A.1: stop-day freeze functions, KV reads/writes, and UI hint are completely removed', () => {
  const postExitSrc = readFileSync(new URL('./postExit.ts', import.meta.url), 'utf8')
  const orchestratorSrc = readFileSync(new URL('./pendingBuyOrchestrator.ts', import.meta.url), 'utf8')
  const accountRiskSrc = readFileSync(new URL('./accountRiskState.ts', import.meta.url), 'utf8')
  const panelSrc = readFileSync(new URL('../../../frontend/src/components/AccountRiskPanel.tsx', import.meta.url), 'utf8')

  for (const [name, src] of [
    ['postExit.ts', postExitSrc],
    ['pendingBuyOrchestrator.ts', orchestratorSrc],
    ['accountRiskState.ts', accountRiskSrc],
    ['AccountRiskPanel.tsx', panelSrc],
  ] as const) {
    assert.ok(!src.includes('markStopDayFreeze'), `${name} must not reference markStopDayFreeze`)
    assert.ok(!src.includes('isStopDayFrozen'), `${name} must not reference isStopDayFrozen`)
    assert.ok(!src.includes('paper:stop_day_freeze:'), `${name} must not read or write paper:stop_day_freeze:*`)
  }
  assert.ok(!panelSrc.includes('停損當日凍結'), 'AccountRiskPanel.tsx must not render stop-day freeze UI hint')
})

test('Card #1013 A.1 parity: HardStop exit produces 100% identical sell/cooldown/L4-context outputs (paper + live shadow) and leaves pre-existing KV keys untouched', async () => {
  async function runScenario(opts: { preSeedOldFreezeKey: boolean; liveShadow: boolean }) {
    const f = l4NativeFixture()
    const freezeKeyOps: string[] = []
    try {
      const { shadowPackets } = seedFixtureForHardStop(f, { liveShadow: opts.liveShadow })
      const legacyFreezeKey = `paper:stop_day_freeze:${TRADE_DATE}`
      const legacyFreezeVal = JSON.stringify({ date: TRADE_DATE, trigger_symbol: '2330', category: 'HardStop' })
      if (opts.preSeedOldFreezeKey) {
        f.kvs.set(legacyFreezeKey, legacyFreezeVal)
      }

      const origGet = f.env.KV.get.bind(f.env.KV)
      const origPut = f.env.KV.put.bind(f.env.KV)
      const origDel = f.env.KV.delete.bind(f.env.KV)
      ;(f.env.KV as any).get = async (key: string, ...rest: any[]) => {
        if (key.startsWith('paper:stop_day_freeze:')) freezeKeyOps.push(`get:${key}`)
        return origGet(key, ...(rest as [any]))
      }
      ;(f.env.KV as any).put = async (key: string, val: any, ...rest: any[]) => {
        if (key.startsWith('paper:stop_day_freeze:')) freezeKeyOps.push(`put:${key}`)
        return origPut(key, val, ...(rest as [any]))
      }
      ;(f.env.KV as any).delete = async (key: string) => {
        if (key.startsWith('paper:stop_day_freeze:')) freezeKeyOps.push(`delete:${key}`)
        return origDel(key)
      }

      const poll = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, {
        halt: false,
        maxPositionPct: 0.25,
        buyConfThreshold: 0.6,
        sellConfThreshold: 0.65,
        targetExposurePct: 0.8,
        deRiskExistingPositions: false,
        marketRiskLevel: 'green',
      }))).result

      const orders = f.sqls.paper.prepare('SELECT symbol, side, shares, price, source FROM paper_orders ORDER BY id').all()
      const positions = f.sqls.paper.prepare('SELECT symbol, shares FROM paper_positions ORDER BY symbol').all()
      const onCooldown2330 = (await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2330'))).result
      const onCooldown2317 = (await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2317'))).result
      const postExitOutcome = (await withPaperExecutionScope(f.ports, () => onPostExit(
        { env: f.env, today: TRADE_DATE, soldSymbol: '2330', exitReason: 'swing_hard_stop_8', exitAction: 'full_sell', accountId: 1 },
        { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
      ))).result
      const l4Ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, PREV_DATE))).result

      const shadowEvents = f.sqls.paper.prepare(
        "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE event_type='live_execution_shadow' ORDER BY id",
      ).all() as any[]
      // Old KV key (if present) must NOT be deleted (expires naturally per SPEC A.1)
      const legacyKeyStillPresent = f.kvs.has(legacyFreezeKey)
      return {
        poll,
        orders,
        positions,
        onCooldown2330,
        onCooldown2317,
        postExitOutcome,
        forbiddenBuys: l4Ctx.forbidden_buys,
        freezeKeyOps,
        legacyKeyStillPresent,
        shadowEvents,
        shadowOrderCount: shadowPackets.length,
        shadowIntentSymbols: shadowPackets.map((p) => p?.packet?.intent?.symbol),
      }
    } finally {
      f.close()
    }
  }

  const cleanPaper = await runScenario({ preSeedOldFreezeKey: false, liveShadow: false })
  const withStaleFreezePaper = await runScenario({ preSeedOldFreezeKey: true, liveShadow: false })
  const withLiveShadow = await runScenario({ preSeedOldFreezeKey: true, liveShadow: true })

  // Zero reads, writes, or deletes of paper:stop_day_freeze:*
  assert.deepEqual(cleanPaper.freezeKeyOps, [])
  assert.deepEqual(withStaleFreezePaper.freezeKeyOps, [])
  assert.deepEqual(withLiveShadow.freezeKeyOps, [])

  // Pre-existing KV key is left untouched (expires naturally)
  assert.equal(withStaleFreezePaper.legacyKeyStillPresent, true)

  // HardStop sold 2330 and set 5d cooldown
  assert.equal(cleanPaper.orders.length, 1)
  assert.equal((cleanPaper.orders[0] as any).symbol, '2330')
  assert.equal((cleanPaper.orders[0] as any).side, 'sell')
  assert.equal(cleanPaper.positions.length, 0)
  assert.equal(cleanPaper.onCooldown2330, true)
  assert.equal(cleanPaper.onCooldown2317, false)
  assert.ok(cleanPaper.forbiddenBuys.includes('2330'))
  assert.equal(cleanPaper.postExitOutcome.cooldown_days, 5)
  assert.equal(cleanPaper.postExitOutcome.rerank_queued, false)

  // 100% parity between clean state and state with leftover stop-day freeze KV key
  assert.deepEqual(withStaleFreezePaper.orders, cleanPaper.orders)
  assert.deepEqual(withStaleFreezePaper.positions, cleanPaper.positions)
  assert.deepEqual(withStaleFreezePaper.forbiddenBuys, cleanPaper.forbiddenBuys)
  assert.deepEqual(withStaleFreezePaper.postExitOutcome, cleanPaper.postExitOutcome)

  // Live shadow path produces identical sell order & relays to execution gateway
  assert.deepEqual(withLiveShadow.orders, cleanPaper.orders)
  assert.equal(withLiveShadow.shadowOrderCount, 1, `shadowEvents=${JSON.stringify(withLiveShadow.shadowEvents)}`)
  assert.deepEqual(withLiveShadow.shadowIntentSymbols, ['2330'])
})

test('Card #1013 SA #3: intraday manual paper-trade rebuilds pending buys without stop-day freeze, yet pre-order cooldown blocks same-day re-buy for BOTH 5-day HardStop AND 1-day de-risk sellout', async () => {
  for (const scenario of [
    {
      name: 'hard_stop_5d',
      sellPrice: 91,
      expectedDays: 5,
      expectedBlockedUntil: '2026-09-21', // Mon 09-14 + 5 TWSE trading days -> next Mon 09-21
      pollRisk: {
        halt: false,
        maxPositionPct: 0.25,
        buyConfThreshold: 0.6,
        sellConfThreshold: 0.65,
        targetExposurePct: 0.8,
        deRiskExistingPositions: false,
        marketRiskLevel: 'green' as const,
      },
    },
    {
      name: 'derisk_sellout_1d',
      sellPrice: 100,
      expectedDays: 1,
      expectedBlockedUntil: '2026-09-15', // Mon 09-14 + 1 TWSE trading day -> Tue 09-15
      pollRisk: {
        halt: false,
        maxPositionPct: 0.25,
        buyConfThreshold: 0.6,
        sellConfThreshold: 0.65,
        targetExposurePct: 0.0,
        deRiskExistingPositions: true,
        marketRiskLevel: 'red' as const,
      },
    },
  ] as const) {
    const f = l4NativeFixture()
    try {
      const nowExitMs = Date.parse(`${TRADE_DATE}T10:15:00+08:00`)
      f.ports.nowMs = nowExitMs
      f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
      f.kvs.set('trading:risk_config', JSON.stringify({
        ...RISK_CONFIG_FIXTURE,
        system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
        order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValue: 1_000_000 },
      }))
      f.kvs.set('ml:adaptive_params', JSON.stringify({
        ...DEFAULT_ADAPTIVE_PARAMS,
        recent_accuracy_30d: 0.6,
        computed_at: `${PREV_DATE}T14:40:00+08:00`,
        provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
      }))
      const regime = buildMarketRegimeState({ label: 'bull_market', runDate: PREV_DATE, computedAt: `${PREV_DATE}T14:00:00Z` })
      f.kvs.set('market_regime_state', JSON.stringify(regime))
      f.sqls.core.exec(`INSERT OR REPLACE INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${PREV_DATE}',30000,10,'green'),('2026-09-10',30000,10,'green')`)
      f.sqls.market.exec(`INSERT OR REPLACE INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${PREV_DATE}',0.6,60)`)
      f.sqls.market.exec(`INSERT OR REPLACE INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('${PREV_DATE}','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','${PREV_DATE}T14:00:00Z')`)
      f.seedRiskQuality(PREV_DATE, 10)
      f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
      const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
      f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
      f.cfg.l4Distribution = {
        policy_schema: L4_POLICY_V2,
        scope: 'private_research',
        constraints: { risk_aversion: 2, alpha_strength: 1, turnover_penalty: 0, l2_penalty: 0, return_history_lookback_sessions: 252, cost_objective: 'entry_round_trip_v1' },
        artifact: { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 },
        opb: { schema_version: 'l4-opb-relative-arms-v2', enabled: false, reward_window_observations: 60, reward_half_life_observations: 20, arms: [{ id: 'base' }] },
      } as any
      f.cfg.circuit = { ...f.cfg.circuit, positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } } } as any
      delete (f.cfg.position as any).maxPctOfPortfolio
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
      f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${TRADE_DATE}T08:30:00+08:00`)
      f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
        date: TRADE_DATE, ok: true, checked_at: `${TRADE_DATE}T08:30:00+08:00`, sources: { twse: 'ok', tpex: 'ok' },
      }))
      f.sqls.core.exec(`
        INSERT OR REPLACE INTO stocks(id, symbol, name, sector, market)
        VALUES (1, '2330', 'TSMC', 'Semiconductor', 'TWSE'),
               (2, '2317', 'HonHai', 'Electronics', 'TWSE')
      `)
      f.sqls.market.exec(`
        INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, avg_price, volume)
        VALUES (1, '${PREV_DATE}', 100, 102, 98, 100, 100, 1000000),
               (2, '${PREV_DATE}', 50, 51, 49, 50, 50, 1000000)
      `)
      f.sqls.paper.exec(`
        UPDATE paper_accounts SET cash = 800000 WHERE id = 1;
        INSERT OR REPLACE INTO paper_daily_snapshots(account_id,date,total_value,cash,positions_value,pnl,pnl_pct)
        VALUES (1,'2026-09-09',1000000,800000,200000,0,0),
               (1,'2026-09-10',1000000,800000,200000,0,0),
               (1,'${PREV_DATE}',1000000,800000,200000,0,0);
        INSERT INTO paper_positions(
          account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
          initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
          tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
        ) VALUES (
          1, '2330', 'TSMC', 2000, 100, 100, '${PREV_DATE}',
          92, 92, 100, 1, 105, 110, 0, 2000,
          '${JSON.stringify({
            swing: { policy: 'or15-5m-orl8-20-v1', entryDate: PREV_DATE, entryPrice: 100, entryOrLow: 98 },
          })}'
        )
      `)
      const lineage = hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!))
      const alphaAlloc = JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: true, hmm_lineage: lineage })
      f.sqls.core.prepare(`
        INSERT OR REPLACE INTO daily_recommendations
          (stock_id, symbol, name, date, rank, score, reason, signal, confidence, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation)
        VALUES (1, '2330', 'TSMC', ?, 1, 90, 'fixture', 'BUY', 0.85, 1, 1, 1, ?),
               (2, '2317', 'HonHai', ?, 2, 85, 'fixture', 'BUY', 0.80, 1, 1, 1, ?)
      `).run(PREV_DATE, alphaAlloc, PREV_DATE, alphaAlloc)

      // Store today's premarket L4 plan targeting BOTH 2330 (to test same-day re-buy block!) and 2317 (to prove paper-trade rebuilds!)
      f.ports.nowMs = Date.parse(`${TRADE_DATE}T08:30:00+08:00`)
      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, PREV_DATE))).result
      f.ports.nowMs = nowExitMs
      const rawPlan: any = {
        execution_scope: 'private_research',
        schema_version: 'l4-portfolio-plan-v1',
        owner: 'l4_distribution',
        parent_plan_id: null,
        account_anchor: account.account_anchor,
        policy_identity: 'd'.repeat(64),
        model_checksum: 'c'.repeat(64),
        l3_identity: l3,
        signal_date: PREV_DATE,
        account_id: 1,
        nav_at_decision: 1_000_000,
        weights: { '2330': 0.2, '2317': 0.2 },
        targets: {
          '2330': { weight: 0.2, current_weight: 0.2, locked: false, expected_return_gross: 0.02 },
          '2317': { weight: 0.2, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        },
        constraints: { exposure_cap: account.risk_limits.exposure_cap, name_cap: account.risk_limits.name_cap, min_weight: 0.03, max_positions: 5 },
        proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2, preselection: false },
        opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
        hmm_lineage: lineage,
      }
      const canonicalPayload = JSON.stringify(rawPlan)
      const plan = { ...rawPlan, plan_id: createHash('sha256').update(canonicalPayload).digest('hex') }
      await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, { plan, canonical_payload: canonicalPayload, allocation_snapshot_id: 'e'.repeat(64) }))

      f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
      const makeQ = (sym: string, px: number, refPx: number, tsMs: number) => {
        const qt = new Date(tsMs).toISOString()
        return {
          symbol: sym, status: 'ok', source_time: qt, received_at: qt, confirmed_at: qt,
          quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
          last: px, price: px, open: refPx, high: Math.max(px, refPx), low: Math.min(px, refPx),
          reference_price: refPx, total_volume: 50000,
          bid: px, ask: px + 0.5, bid_volume: 100, ask_volume: 100,
          bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4], bid_volumes: [50, 50, 50, 50, 50],
          ask_prices: [px + 0.5, px + 0.6, px + 0.7, px + 0.8, px + 0.9], ask_volumes: [50, 50, 50, 50, 50],
          session_epoch: 'continuous', confirmation_mode: 'stream', stream_heartbeat_age_ms: 500,
        }
      }
      f.ports.fetchFrozen = async (input) => {
        const url = String(input)
        if (url.includes('taifex')) return new Response('', { status: 503 })
        const ts = f.ports.nowMs
        const q2330 = makeQ('2330', scenario.sellPrice, 100, ts)
        const q2317 = makeQ('2317', 50, 50, ts)
        if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
          return Response.json({ data: { '2330': q2330, '2317': q2317 } })
        }
        if (/2317/.test(url)) return Response.json({ data: q2317 })
        if (/2330/.test(url)) return Response.json({ data: q2330 })
        return new Response('not_found', { status: 404 })
      }

      // 1) Intraday exit sells out 2330 and writes the expected cooldown record (5d HardStop or 1d de-risk sellout)
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, scenario.pollRisk))
      const sells = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE side='sell'").all() as any[]
      assert.equal(sells.length, 1, `${scenario.name}: 2330 must sell out`)
      assert.equal(sells[0].symbol, '2330')
      assert.equal(sells[0].shares, 2000)

      const cdRaw = f.kvs.get('paper:cooldown:2330')
      assert.ok(cdRaw, `${scenario.name}: cooldown KV must be written for 2330`)
      const cd = JSON.parse(cdRaw!)
      assert.equal(cd.days, scenario.expectedDays, `${scenario.name}: expected ${scenario.expectedDays}-day cooldown`)
      assert.equal(cd.blocked_until_trading_date, scenario.expectedBlockedUntil, `${scenario.name}: blocked_until_trading_date mismatch`)

      // 2) Operator manually triggers intraday `paper-trade` (`runPaperAutoTrade` -> `setupMorningPendingBuys`):
      //    With stop-day freeze removed, it rebuilds pending buys (admitting 2317) while rejecting cooled 2330!
      f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:20:00+08:00`)
      await withPaperExecutionScope(f.ports, () => runPaperAutoTrade(f.env))
      const rebuilt = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, TRADE_DATE, { allowFallbackRecent: false }))).result
      const rebuiltSymbols = rebuilt.pendingBuys.map((p) => p.symbol)
      assert.equal(rebuiltSymbols.includes('2317'), true, `${scenario.name}: manual paper-trade must rebuild pending buys without stop-day freeze`)
      assert.equal(rebuiltSymbols.includes('2330'), false, `${scenario.name}: manual paper-trade must exclude cooled 2330`)
      const outboxRows = f.sqls.paper.prepare('SELECT request_json FROM l4_replan_outbox_v1').all() as any[]
      assert.ok(
        outboxRows.some((r) => {
          const parsed = JSON.parse(String(r.request_json))
          return Array.isArray(parsed.veto_symbols) && parsed.veto_symbols.includes('2330') && parsed.reason === 'pending_setup_hard_veto'
        }),
        `${scenario.name}: manual paper-trade cooldown reject must also enqueue L4 replan veto for 2330`,
      )

      // 3) Even if no replan is pending and 2330 is sitting in active pending_buys (e.g. pre-existing before exit),
      //    intraday pre-order cooldown gate (`runIntradayCheck` -> `checkSymbolCooldown`) STILL blocks same-day re-buy!
      f.sqls.paper.prepare('DELETE FROM l4_replan_outbox_v1').run()
      f.ports.nowMs = Date.parse(`${TRADE_DATE}T10:25:00+08:00`)
      await withPaperExecutionScope(f.ports, () => persistPendingBuyActiveState(f.env, TRADE_DATE, [{
        symbol: '2330',
        name: 'TSMC',
        signal: 'BUY',
        confidence: 0.85,
        ml_entry_price: 100,
        ml_stop_loss: 92,
        ml_target1: 110,
        ml_target2: 120,
        reason: 'same-day re-buy probe',
        debate_verdict: 'skipped',
        risk_pct: 0.015,
        kelly_pct: null,
        watch_points: [`l4_plan:${plan.plan_id}`],
      } as any], { status: 'ready', prev_day: PREV_DATE, l4_plan_id: plan.plan_id }))

      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const buyOrders2330 = f.sqls.paper.prepare("SELECT * FROM paper_orders WHERE side='buy' AND symbol='2330'").all()
      assert.equal(buyOrders2330.length, 0, `${scenario.name}: pre-order cooldown check must block same-day re-buy of 2330`)
      const cdEvents = f.sqls.paper.prepare(
        "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE symbol='2330' AND reason='post_exit_cooldown_active'",
      ).all() as any[]
      assert.ok(cdEvents.length > 0, `${scenario.name}: must record post_exit_cooldown_active block event`)
    } finally {
      f.close()
    }
  }
})
