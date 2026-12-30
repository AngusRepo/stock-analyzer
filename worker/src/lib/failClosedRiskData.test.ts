import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import {
  MOMENTUM_POOL_DEFINITION,
  assessZone,
  readCurrentZone,
  writeMomentumSnapshot,
} from './momentumZone'
import { checkP6Momentum, notifyP6RiskDataUnavailable } from './riskChecks/p6Momentum'
import { expectedP6SnapshotDates, runPortfolioChecks } from './riskChain'
import {
  OFFICIAL_KV_SNAPSHOT_DATE_KEY,
  PREMARKET_RESTRICTIONS_HALT_LABEL,
  assertTradingRestrictionPromotionAuthority,
  evaluateKvRestrictionFallbackFreshness,
  loadTradingRestrictionBuckets,
  notifyTradingRestrictionEvidenceIncomplete,
  readPremarketRestrictionsHaltRun,
} from './tradingRestrictions'
import {
  PREMARKET_CONFIG_DEFAULTS,
  isPastPremarketRestrictionsDeadline,
  resolvePremarketRestrictionsConfig,
  validateTradingConfig,
} from './tradingConfig'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { evaluateL4ExitDecision } from './paperExitTasks'
import { publicMarketRisk } from './marketRiskPublic'
import { attachPremarketStatusIfDegraded } from '../routes/other'
import { loadRestrictedScreenerSymbols } from './marketScreener'
import { checkCanonicalMarketRestriction } from './riskChecks/canonicalMarketRestriction'
import { checkS1KillSwitch } from './riskChecks/s1KillSwitch'
import { premarketWork } from './premarketEventWork'
import { checkCircuitBreakersForDomains } from './pendingBuyOrchestrator'
import { processPremarketEvent } from './premarketEventChain'
import { DEFAULT_RISK_CONFIG } from './riskConfig'
import { assessSwingExit, swingExitRules, SWING_POLICY_VERSION } from './paperSwingPolicy'
import { dispatchSinglePlan, finalizeSinglePlan } from './premarketSinglePlan'
import { captureL4AccountContext } from './l4AccountContext'
import { sendDiscordNotification } from './discordWebhook'
import { checkL4RotationGate } from './l4RotationGate'
import { onPostExit } from './postExit'
import { materializePaperPendingDecision } from './paperMorningRecovery'
import { runIntradayCheck } from './paperEntryTasks'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
import { buildMarketRegimeState } from './marketRegimeState'
import { hmmLineage } from './hmmLifecycle'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'

const deps = {
  defaults: {
    halt: false,
    maxPositionPct: 0.08,
    buyConfThreshold: 0.6,
    sellConfThreshold: 0.65,
  },
  effectiveBuy: 0.6,
  effectiveSell: 0.65,
}

const indicator = (pct_oversold: number) => ({
  avg_5d_return: 0,
  pct_oversold,
  pct_overbought: 0,
  avg_dist_from_high: 0,
  breadth_score: 0,
  candidate_count: 600,
})

function setupReadyMarketRisk(f: ReturnType<typeof l4NativeFixture>, prevDate = '2026-09-11') {
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: prevDate + 'T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.sqls.core.prepare(`
    INSERT OR REPLACE INTO market_risk (date, twii_close, risk_level, risk_score, vix, twii_bias, foreign_net_5d, margin_ratio, limit_down_pct)
    VALUES (?, 30000, 'green', 10, 15, 0.5, 50, 2.5, 0.001), ('2026-09-10', 30000, 'green', 10, 15, 0.5, 50, 2.5, 0.001)
  `).run(prevDate)
  f.sqls.market.prepare(`
    INSERT OR REPLACE INTO market_breadth (date, advance_ratio, bull_alignment_pct)
    VALUES (?, 0.65, 60)
  `).run(prevDate)
  f.sqls.market.prepare(`
    INSERT OR REPLACE INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
    VALUES (?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)
  `).run(prevDate, prevDate + 'T14:00:00Z')
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: prevDate, computedAt: prevDate + 'T14:00:00Z' })))
  f.seedRiskQuality(prevDate, 10)
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
    .run('l3-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))
}

async function seedSimpleL4Plan(f: ReturnType<typeof l4NativeFixture>, scope: 'paper' | 'private_research') {
  const snapId = '0'.repeat(64)
  const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
  const modelChecksum = 'c'.repeat(64)
  const regimeState = JSON.parse(f.kvs.get('market_regime_state')!)
  const unsignedPlan: Record<string, unknown> = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: scope,
    account_id: 1,
    signal_date: '2026-09-11',
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: modelChecksum,
    l3_identity: l3,
    hmm_lineage: hmmLineage(regimeState),
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 0,
      cash: 1_000_000,
      positions: [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights: { '2330': 0.2 },
    targets: { '2330': { weight: 0.2, current_weight: 0, locked: false, expected_return_gross: 0.05 } },
    constraints: { exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
    opb: { enabled: false, status: 'disabled', arm_id: 'base' },
  }
  const canonicalPayload = JSON.stringify(unsignedPlan)
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonicalPayload))
  const planId = Array.from(new Uint8Array(digest)).map((b) => b.toString(16).padStart(2, '0')).join('')
  const plan = { ...unsignedPlan, plan_id: planId }
  f.sqls.paper.prepare(`
    INSERT OR IGNORE INTO allocation_context_manifests_v1 (
      snapshot_id, signal_date, source_run_id, snapshot_kind, manifest_checksum,
      cold_locator, payload_bytes, part_count, prospective, frozen_at
    ) VALUES (?, '2026-09-11', 'fixture-2026-09-11', 'allocation_context', ?, 'gs://bucket/snap', 100, 1, 1, '2026-09-11T14:00:00Z')
  `).run(snapId, snapId)
  f.sqls.paper.prepare(`
    INSERT OR REPLACE INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
    VALUES (?, 1, '2026-09-11', ?, 1, ?, ?)
  `).run(planId, 'b'.repeat(64), snapId, JSON.stringify(plan))
  f.sqls.paper.prepare(`
    INSERT OR REPLACE INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, ?)
  `).run(planId)
  return planId
}

// ── §F.1: P6 Momentum Zone fail-closed tests ─────────────────────────────────

test('§F.1: P6 missing snapshot throws in readCurrentZone and fails closed in checkP6Momentum without RED or exposure drop', async () => {
  const f = l4NativeFixture()
  try {
    setupReadyMarketRisk(f, '2026-09-11')
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')

    await assert.rejects(
      () => readCurrentZone(f.env.MARKET_DB),
      /momentum_zone_snapshot_missing/,
    )

    const p6 = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: ['2026-09-11'] })
    assert.equal(p6?.halt, true)
    assert.equal(p6?.maxPositionPct, 0)
    assert.equal(p6?.momentumZone, undefined, 'must NEVER fabricate RED zone on missing snapshot')
    assert.equal(p6?.haltExposureScale, undefined, 'fail-closed P6 must stay out of E (never sell)')
    assert.match(p6?.reason ?? '', /P6 risk check unavailable:.*momentum_zone_snapshot_missing/)

    const agg = (await withPaperExecutionScope(f.ports, () =>
      runPortfolioChecks({
        paper: f.env.PAPER_DB,
        core: f.env.CORE_DB,
        market: f.env.MARKET_DB,
        learning: f.env.LEARNING_DB,
      }, f.cfg, f.env.KV, deps, { newBuyScale: false }),
    )).result
    assert.equal(agg.halt, true, 'new buys must halt')
    assert.equal(agg.momentumZone, undefined, 'must not fabricate RED zone')
    assert.equal(agg.accountExposureScale, 1, 'fail-closed P6 must NOT scale down targetExposurePct (no forced selling)')
    assert.equal(agg.targetExposurePct, agg.marketTargetExposurePct)
  } finally {
    f.close()
  }
})

test('§F.1: P6 corrupt zone, corrupt date, and corrupt percentile_rank all fail closed (halt buys, no RED)', async () => {
  const f = l4NativeFixture()
  try {
    const cases: Array<[string, string, number | null, RegExp]> = [
      ['2026-09-11', 'PURPLE', 0.5, /momentum_zone_corrupt/],
      ['2026-09-11', '', 0.5, /momentum_zone_corrupt/],
      ['not-a-date', 'GREEN', 0.5, /momentum_zone_date_invalid/],
      ['2026-09-11', 'GREEN', 1.5, /momentum_zone_rank_corrupt/],
    ]
    for (const [date, zone, rank, pattern] of cases) {
      f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
      f.sqls.market.prepare(`
        INSERT INTO screener_momentum_snapshots (date, candidate_count, pct_oversold, percentile_rank, zone, pool_definition)
        VALUES (?, 600, 0.1, ?, ?, ?)
      `).run(date, rank, zone, MOMENTUM_POOL_DEFINITION)

      await assert.rejects(() => readCurrentZone(f.env.MARKET_DB, MOMENTUM_POOL_DEFINITION, { expectedDates: ['2026-09-11'] }), pattern)
      const p6 = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: ['2026-09-11'] })
      assert.equal(p6?.halt, true, `case ${date}/${zone}/${rank} must halt`)
      assert.equal(p6?.momentumZone, undefined, `case ${date}/${zone}/${rank} must not set RED`)
      assert.equal(p6?.haltExposureScale, undefined, `case ${date}/${zone}/${rank} must not scale down E`)
      assert.match(p6?.reason ?? '', pattern)
    }
  } finally {
    f.close()
  }
})

test('§F.1: P6 stale date (2 trading days ago) and future date fail closed; holiday-adjusted previous trading day passes', async () => {
  const f = l4NativeFixture()
  try {
    // 2026-09-14 is Monday; 2026-09-11 is Friday (previous trading day).
    f.ports.nowMs = Date.parse('2026-09-14T09:30:00+08:00')

    // Stale snapshot (Thursday 2026-09-10 instead of Friday 2026-09-11) -> fail closed
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-10', indicator(0.1), {
      zone: 'GREEN', percentile_rank: 0.5, n_history: 100, reason: 'normal',
    })
    const expectedNormal = await expectedP6SnapshotDates(f.env.CORE_DB, f.env.KV, f.ports.nowMs)
    assert.deepEqual(expectedNormal, ['2026-09-11'])
    const staleRes = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: expectedNormal })
    assert.equal(staleRes?.halt, true)
    assert.equal(staleRes?.momentumZone, undefined)
    assert.match(staleRes?.reason ?? '', /momentum_zone_date_stale:got=2026-09-10:expected=2026-09-11/)

    // Future date (today 2026-09-14 during intraday) -> fail closed
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-14', indicator(0.1), {
      zone: 'GREEN', percentile_rank: 0.5, n_history: 100, reason: 'normal',
    })
    const futureRes = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: expectedNormal })
    assert.equal(futureRes?.halt, true)
    assert.match(futureRes?.reason ?? '', /momentum_zone_date_stale:got=2026-09-14/)

    // If Friday 2026-09-11 was a holiday, previous trading day is Thursday 2026-09-10 -> passes!
    f.kvs.set('holiday:2026-09-11', 'Mid-Autumn Festival')
    const expectedWithHoliday = await expectedP6SnapshotDates(f.env.CORE_DB, f.env.KV, f.ports.nowMs)
    assert.deepEqual(expectedWithHoliday, ['2026-09-10'])
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-10', indicator(0.1), {
      zone: 'GREEN', percentile_rank: 0.5, n_history: 100, reason: 'normal',
    })
    const holidayRes = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: expectedWithHoliday })
    assert.equal(holidayRes, null, 'valid previous trading day GREEN snapshot passes')
  } finally {
    f.close()
  }
})

test('§F.1: intentional GREEN with insufficient history (< MIN_HISTORY) still passes when snapshot row exists for previous trading day', async () => {
  const f = l4NativeFixture()
  try {
    const assessment = assessZone(0.95, [0.1, 0.2, 0.3])
    assert.equal(assessment.zone, 'GREEN')
    assert.match(assessment.reason, /^insufficient_history/)
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-11', indicator(0.95), assessment)
    const p6 = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: ['2026-09-11'] })
    assert.equal(p6, null, 'insufficient-history GREEN row for previous trading day remains neutral')
  } finally {
    f.close()
  }
})

test('§F.1: normal GREEN / YELLOW / RED snapshots match baseline scaling behavior identically', async () => {
  const f = l4NativeFixture()
  try {
    for (const [zone, expectedMult] of [['GREEN', null], ['YELLOW', 0.7], ['RED', 0.3]] as const) {
      f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
      await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-11', indicator(0.5), {
        zone, percentile_rank: 0.85, n_history: 100, reason: 'test',
      })
      const p6 = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, { expectedDates: ['2026-09-11'] })
      if (expectedMult === null) {
        assert.equal(p6, null)
      } else {
        assert.equal(p6?.halt, false)
        assert.equal(p6?.momentumZone, zone)
        assert.ok(Math.abs((p6?.maxPositionPct ?? 0) - deps.defaults.maxPositionPct * expectedMult) < 1e-12)
      }
    }
  } finally {
    f.close()
  }
})

// ── §F.2: Trading restrictions fail-closed tests ─────────────────────────────

test('§F.2: assertTradingRestrictionPromotionAuthority blocks live_current DEGRADED_KV_FALLBACK and allows COMPLETE', () => {
  assert.doesNotThrow(() =>
    assertTradingRestrictionPromotionAuthority('2026-09-14', {
      evidenceMode: 'live_current',
      authority: 'LIVE_CURRENT',
      completeness: 'COMPLETE',
      promotionEligible: true,
      reason: null,
    }),
  )
  assert.throws(
    () => assertTradingRestrictionPromotionAuthority('2026-09-14', {
      evidenceMode: 'live_current',
      authority: 'LIVE_CURRENT',
      completeness: 'DEGRADED_KV_FALLBACK',
      promotionEligible: false,
      reason: 'live_restriction_d1_incomplete_using_current_kv_safety_fallback',
    }),
    /trading_restriction_evidence_incomplete/,
  )
  assert.throws(
    () => assertTradingRestrictionPromotionAuthority('2026-09-14', {
      evidenceMode: 'historical_replay',
      authority: 'UNKNOWN_LEGACY',
      completeness: 'DATA_BLOCKED',
      promotionEligible: false,
      reason: 'historical_restriction_rows_lack_verified_available_at_or_append_only_revision_lineage',
    }),
    /trading_restriction_pit_authority_blocked/,
  )
})

test('§F.2: official HTTP refresh failure with readable prior D1 snapshot stays COMPLETE (alert-only, does not halt buys)', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.fetchFrozen = async () => new Response('upstream unavailable', { status: 503 })
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES ('2330', 'punished', 'official.twse_punish', '2026-09-11', '2026-09-10', '2026-09-20', 1, '{}')
    `).run()
    const buckets = (await withPaperExecutionScope(f.ports, () =>
      loadTradingRestrictionBuckets(f.env, '2026-09-14', { refreshOfficialIfStale: true }),
    )).result
    assert.equal(buckets.evidenceStatus.completeness, 'COMPLETE')
    assert.ok(buckets.hardBlockedSymbols.has('2330'), 'prior D1 snapshot still blocks 2330')
  } finally {
    f.close()
  }
})

test('§F.2: finalizeSinglePlan throws premarket_wait and alerts when restriction DB is unreadable (retries next round)', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    setupReadyMarketRisk(f, '2026-09-11')
    const planId = await seedSimpleL4Plan(f, 'paper')
    f.sqls.paper.prepare(`
      INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count)
      VALUES (1, '2026-09-14', '2026-09-11', 'ready', 'skipped', 0)
    `).run()

    // The official refresh before this read may reach the exchange feeds; they are down too.
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    // Break restriction DB table -> DEGRADED_KV_FALLBACK
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    const run = await withPaperExecutionScope(f.ports, async () => {
      await assert.rejects(
        () => finalizeSinglePlan(f.env, '2026-09-14', { plan_id: planId, signal_date: '2026-09-11', context_hash: 'a'.repeat(64) }),
        /premarket_wait:trading_restrictions_unavailable/,
      )
    })
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('停牌／下市名單')))
    const review = f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_daily_plan_reviews_v1').get() as { n: number }
    assert.equal(review.n, 0, 'must not seal daily plan when restriction DB is unreadable')
  } finally {
    f.close()
  }
})

test('§F.2: checkL4RotationGate halts replacement readiness and alerts when restriction DB is unreadable', async () => {
  const f = l4NativeFixture()
  try {
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')

    const plan: any = {
      plan_id: 'plan-rot',
      signal_date: '2026-09-11',
      execution_review: { tradeDate: '2026-09-14', weights: { '2317': 0.2 } },
      targets: {
        '2330': { current_weight: 0.2, weight: 0, locked: false },
        '2317': { current_weight: 0, weight: 0.2, locked: false },
      },
      sealed_execution: {
        exit_rules: {
          '2330': {
            mode: 'selected_ready_or_filled',
            credits: [{ symbol: '2317', credit_start: 0, credit_end: 100_000 }],
          },
        },
      },
    }
    const run = await withPaperExecutionScope(f.ports, () =>
      checkL4RotationGate(f.env, {
        plan,
        symbol: '2330',
        reduceShares: 100,
        positions: [{ symbol: '2330', shares: 100, entry_date: '2026-09-01' }],
        prices: new Map([['2330', 1000], ['2317', 200]]),
        nav: 1_000_000,
        cfg: f.cfg,
        risk: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
      }),
    )
    assert.equal(run.result.satisfied, false)
    assert.equal(run.result.reason, 'trading_restrictions_unavailable')
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('l4_rotation_gate')))
  } finally {
    f.close()
  }
})

test('§F.2: onPostExit re-rank halts re-rank buy and alerts when restriction DB is unreadable', async () => {
  const f = l4NativeFixture()
  try {
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations (
        date, rank, symbol, name, score, signal, confidence, current_price, reason,
        score_components, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation
      ) VALUES (
        '2026-09-14', 1, '2317', '鴻海', 80, 'BUY', 0.8, 200, 'test',
        '{"schema_version":"score_v2","finalScore":80,"components":{"mlEdge":80,"chipFlow":70,"technicalStructure":75}}',
        1, 1, 1, '{"selected":1,"engine":"sparse_tangent_inverse_risk"}'
      )
    `).run()
    f.sqls.market.exec('DROP TABLE stock_trading_restrictions')

    const run = await withPaperExecutionScope(f.ports, () =>
      onPostExit({
        env: f.env,
        today: '2026-09-14',
        soldSymbol: '2330',
        exitReason: 'take_profit',
        exitAction: 'full_sell',
        accountId: 1,
      }, { maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays, enableRerank: true }),
    )
    assert.equal(run.result.rerank_queued, false)
    assert.equal(run.result.reason, 'trading_restrictions_unavailable')
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('post_exit_rerank')))
  } finally {
    f.close()
  }
})

test('§F.2: setupMorningPendingBuys waits and alerts when restriction DB is unreadable, and recovers next round', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    setupReadyMarketRisk(f, '2026-09-11')
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (1, '2330', '台積電', 'TWSE', 1)`).run()
    f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1, '2026-09-11', 1000, 1010, 995, 1000, 1000, 100000)`).run()
    const regimeState = JSON.parse(f.kvs.get('market_regime_state')!)
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations (
        date, rank, stock_id, symbol, name, score, signal, confidence, current_price, reason,
        score_components, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation
      ) VALUES (
        '2026-09-11', 1, 1, '2330', '台積電', 80, 'BUY', 0.8, 1000, 'test',
        '{"schema_version":"score_v2","finalScore":80,"components":{"mlEdge":80,"chipFlow":70,"technicalStructure":75}}',
        1, 1, 1, ?
      )
    `).run(JSON.stringify({
      selected: true,
      engine: 'sparse_tangent_inverse_risk',
      allocation_weight: 0.2,
      hmm_lineage: hmmLineage(regimeState),
    }))
    f.sqls.market.exec('ALTER TABLE canonical_trading_restrictions RENAME TO restrictions_offline')

    const latest = () => f.sqls.paper.prepare(
      `SELECT status, candidate_count, error_message FROM pending_buy_runs WHERE trade_date='2026-09-14' ORDER BY id DESC LIMIT 1`,
    ).get() as any
    const run = await withPaperExecutionScope(f.ports, () =>
      assert.rejects(() => materializePaperPendingDecision(f.env, '2026-09-14'), /premarket_wait:trading_restrictions_unavailable/))
    // A 'halted' (or empty/ready) run would be kept as the whole day's decision.
    assert.ok(!['ready', 'empty', 'halted'].includes(String(latest()?.status)), `one failed read must not decide the day: ${latest()?.status}`)
    // The list is readable again: the next round replaces the failure with a real decision.
    f.sqls.market.exec('ALTER TABLE restrictions_offline RENAME TO canonical_trading_restrictions')
    const recovered = (await withPaperExecutionScope(f.ports, () => materializePaperPendingDecision(f.env, '2026-09-14'))).result
    assert.equal(recovered, 'recovered_missing_morning_decision')
    assert.notEqual(latest()?.status, 'halted')
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('pending_buy_orchestrator')))
  } finally {
    f.close()
  }
})

test('§F.1: runPortfolioChecks passes the expected snapshot date, so a stale P6 row halts buys end to end', async () => {
  const f = l4NativeFixture()
  try {
    setupReadyMarketRisk(f, '2026-09-11')
    const dbs = { paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: f.env.LEARNING_DB }
    const run = async () => (await withPaperExecutionScope(f.ports, () =>
      runPortfolioChecks(dbs, f.cfg, f.env.KV, deps, { newBuyScale: false }))).result
    assert.doesNotMatch(String((await run()).reason), /\[P6\]/)
    f.sqls.market.exec("UPDATE screener_momentum_snapshots SET date='2026-09-10'")
    const stale = await run()
    assert.equal(stale.halt, true)
    assert.match(String(stale.reason), /\[P6\] P6 risk check unavailable: momentum_zone_date_stale/)
    assert.equal(stale.momentumZone, undefined)
  } finally {
    f.close()
  }
})

test('§G.3: a stale TAIFEX night never adjusts the morning entry price; a current one still does', async () => {
  const entryWith = async (cdate: string) => {
    const f = l4NativeFixture()
    try {
      f.ports.fetchFrozen = async (url: any) => String(url).includes('getQuoteList')
        ? Response.json({ RtData: { QuoteList: [{ SymbolID: 'TXF202609-M', CLastPrice: '21000', CRefPrice: '22000', CDate: cdate, CTime: '045959' }] } })
        : new Response('', { status: 503 })
      setupReadyMarketRisk(f, '2026-09-11')
      f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (1, '2330', '台積電', 'TWSE', 1)`).run()
      f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1, '2026-09-11', 1000, 1010, 995, 1000, 1000, 100000)`).run()
      f.sqls.paper.prepare(`INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, producer_run_id, entry_price, stop_loss, target1, target2, forecast_data)
        VALUES ('2026-09-11', 1, 'r', 1000, 900, 1100, 1200, '{}')`).run()
      f.sqls.core.prepare(`
        INSERT INTO daily_recommendations (
          date, rank, stock_id, symbol, name, score, signal, confidence, current_price, reason,
          score_components, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation
        ) VALUES (
          '2026-09-11', 1, 1, '2330', '台積電', 80, 'BUY', 0.8, 1000, 'test',
          '{"schema_version":"score_v2","finalScore":80,"components":{"mlEdge":80,"chipFlow":70,"technicalStructure":75}}',
          1, 1, 1, ?
        )
      `).run(JSON.stringify({ selected: true, engine: 'sparse_tangent_inverse_risk', allocation_weight: 0.2, expected_return_owner: 'l4_distribution', plan_id: 'a'.repeat(64),
        hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)) }))
      await withPaperExecutionScope(f.ports, () => materializePaperPendingDecision(f.env, '2026-09-14'))
      const snapshot = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, '2026-09-14', { allowFallbackRecent: false }))).result
      return snapshot.pendingBuys[0]?.ml_entry_price
    } finally {
      f.close()
    }
  }
  assert.equal(await entryWith('20260901'), 1000)
  assert.ok(Number(await entryWith('20260911')) < 1000)
})

test('§F.2: runIntradayCheck (paperEntryTasks) halts new buys for the round and alerts when restriction DB is unreadable, without selling', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = Date.parse('2026-09-14T09:20:00+08:00')
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
    const nowIso = new Date(f.ports.nowMs).toISOString()
    const quote = {
      symbol: '2330', status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
      quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
      last: 1000, price: 1000, open: 995, high: 1005, low: 990, reference_price: 995, total_volume: 10000,
      bid: 999, ask: 1000, bid_prices: [999, 998, 997, 996, 995], ask_prices: [1000, 1001, 1002, 1003, 1004],
      bid_volume: 10, ask_volume: 10, bid_volumes: [10, 10, 10, 10, 10], ask_volumes: [10, 10, 10, 10, 10],
    }
    f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url.includes('/quotes') || url.includes('/orderbooks') || url.includes('/snapshots')) return Response.json({ data: { '2330': quote } })
      if (url.includes('/l5-market-data')) return Response.json({ status: 'ok', quotes: { '2330': { ...quote, provider: 'shioaji_proxy_orderbook' } } })
      if (url.includes('/kbars/')) return Response.json({ status: 'ok', source: 'streaming_tick_accumulator', completed_only: true, subscribed_at: '2026-09-14T08:55:00.000+08:00', data: [] })
      return new Response('', { status: 503 })
    }
    setupReadyMarketRisk(f, '2026-09-11')
    await withPaperExecutionScope(f.ports, () =>
      replacePendingBuyState(f.env, {
        tradeDate: '2026-09-14',
        sourceRecoDate: '2026-09-11',
        status: 'ready',
        debateStatus: 'skipped',
        pendingBuys: [{
          symbol: '2330',
          name: '台積電',
          signal: 'BUY',
          confidence: 0.8,
          ml_entry_price: 1000,
          ml_stop_loss: 900,
          ml_target1: 1100,
          ml_target2: 1200,
          reason: 'test',
          debate_verdict: 'skipped',
          risk_pct: 0.01,
          kelly_pct: null,
        } as any],
      }),
    )
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')

    const run = await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    assert.equal(run.result.status, 'healthy_empty', 'holding poll still completes cleanly')
    const buyOrders = f.sqls.paper.prepare(`SELECT COUNT(*) AS n FROM paper_orders WHERE side='buy'`).get() as { n: number }
    assert.equal(buyOrders.n, 0, 'must NOT place any new buy orders when restriction DB is unreadable')
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('paper_entry_tasks')))
    // SA #4: buy-halt reason must be persisted into pending buys list (matching P8/P9 UI visibility)
    const snap = (await withPaperExecutionScope(f.ports, () =>
      loadPendingBuySnapshot(f.env, '2026-09-14', { allowFallbackRecent: false }),
    )).result
    assert.equal(snap.pendingBuys[0]?.execution_status, 'checked_waiting')
    assert.ok(
      snap.pendingBuys[0]?.watch_points?.some((wp) => wp.startsWith('execution:checked_waiting:trading_restrictions_unavailable')),
      `expected trading_restrictions_unavailable watch_point, got: ${JSON.stringify(snap.pendingBuys[0]?.watch_points)}`,
    )
    const gateEvent = f.sqls.paper.prepare(
      `SELECT status, reason, source FROM paper_execution_events WHERE symbol='2330' AND source='trading_restrictions_gate' ORDER BY id DESC LIMIT 1`,
    ).get() as any
    assert.equal(gateEvent?.status, 'blocked')
    assert.equal(gateEvent?.reason, 'trading_restrictions_unavailable')
  } finally {
    f.close()
  }
})

// ── SA #1: Premarket P1-P8 unreadable -> retryable wait (recover next round), genuine risk -> halted ──

test('SA #1: premarket P1-P8 data unreadable throws premarket_wait (not halted) and recovers next round, while genuine risk trigger writes halted', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    setupReadyMarketRisk(f, '2026-09-11')
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (1, '2330', '台積電', 'TWSE', 1)`).run()
    f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1, '2026-09-11', 1000, 1010, 995, 1000, 1000, 100000)`).run()
    const regimeState = JSON.parse(f.kvs.get('market_regime_state')!)
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations (
        date, rank, stock_id, symbol, name, score, signal, confidence, current_price, reason,
        score_components, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation
      ) VALUES (
        '2026-09-11', 1, 1, '2330', '台積電', 80, 'BUY', 0.8, 1000, 'test',
        '{"schema_version":"score_v2","finalScore":80,"components":{"mlEdge":80,"chipFlow":70,"technicalStructure":75}}',
        1, 1, 1, ?
      )
    `).run(JSON.stringify({
      selected: true,
      engine: 'sparse_tangent_inverse_risk',
      allocation_weight: 0.2,
      hmm_lineage: hmmLineage(regimeState),
    }))

    const latest = () => f.sqls.paper.prepare(
      `SELECT status, candidate_count, error_message FROM pending_buy_runs WHERE trade_date='2026-09-14' ORDER BY id DESC LIMIT 1`,
    ).get() as any

    // 1) Make P6 snapshot missing -> premarket must throw retryable wait, NOT write permanent 'halted', and emit P6 alert!
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    const waitRun = await withPaperExecutionScope(f.ports, () =>
      assert.rejects(
        () => materializePaperPendingDecision(f.env, '2026-09-14'),
        /premarket_wait:risk_data_unavailable:P6/,
      ))
    assert.ok(!['ready', 'empty', 'halted'].includes(String(latest()?.status)), `unreadable P6 must not write halted/day-long decision: ${latest()?.status}`)
    assert.ok(waitRun.notifications.some((n) => n.channel === 'discord' && n.message.includes('P6')))

    // 2) Restore P6 snapshot -> next round recovers and emits real plan (not halted)
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-11', indicator(0.1), {
      zone: 'GREEN', percentile_rank: 0.5, n_history: 100, reason: 'recovered',
    })
    const recovered = (await withPaperExecutionScope(f.ports, () => materializePaperPendingDecision(f.env, '2026-09-14'))).result
    assert.equal(recovered, 'recovered_missing_morning_decision')
    assert.notEqual(latest()?.status, 'halted')
    assert.ok(['ready', 'empty'].includes(String(latest()?.status)))

    // 3) Genuine risk trigger (P1 MDD drawdown 20% > 15% halt threshold) MUST still write permanent 'halted'
    f.sqls.paper.exec(`DELETE FROM pending_buy_runs`)
    f.sqls.paper.prepare(`
      INSERT OR REPLACE INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
      VALUES (1, '2026-09-09', 1000000, 0, 1000000, 0, 0),
             (1, '2026-09-10', 900000, 0, 900000, -100000, -0.1),
             (1, '2026-09-11', 800000, 0, 800000, -200000, -0.2)
    `).run()
    const genuineHalt = (await withPaperExecutionScope(f.ports, () => materializePaperPendingDecision(f.env, '2026-09-14'))).result
    assert.equal(genuineHalt, 'recovered_missing_morning_decision')
    assert.equal(latest()?.status, 'halted', 'genuine P1 drawdown trigger must write halted')
    assert.match(String(latest()?.error_message ?? ''), /\[P1\]/)
  } finally {
    f.close()
  }
})

test('SA #1: premarket risk data still unreadable at deadline writes no-decision error (no buys) and emits Discord alert', async () => {
  const f = l4NativeFixture()
  try {
    const date = '2026-09-14'
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.sqls.ops.prepare(`
      INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, attempt_count, last_error)
      VALUES (?, 'premarket_v3:allocate', ?, 'waiting', '{}', 1, 'Error: premarket_wait:risk_data_unavailable:P6:momentum_zone_snapshot_missing')
    `).run(date, `${date}:premarket-v3`)

    const pastDeadlineMs = Date.parse(`${date}T08:46:00+08:00`)
    f.ports.nowMs = pastDeadlineMs
    const run = await withPaperExecutionScope(f.ports, () =>
      processPremarketEvent(
        f.env,
        { type: 'premarket_stage', cursor: 0, triggerTime: date, runId: `${date}:premarket-v3`, premarketStage: 'allocate' },
        async () => { throw new Error('should not execute past deadline') },
        pastDeadlineMs,
      ))
    const pendingRun = f.sqls.paper.prepare(
      `SELECT status, candidate_count, error_message FROM pending_buy_runs WHERE trade_date=? ORDER BY id DESC LIMIT 1`,
    ).get(date) as any
    assert.equal(pendingRun?.status, 'error')
    assert.equal(pendingRun?.candidate_count, 0)
    assert.match(String(pendingRun?.error_message ?? ''), /premarket_no_decision:allocate:premarket_session_expired:Error: premarket_wait:risk_data_unavailable:P6/)
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('盤前停買') && n.message.includes('今日沒有正式計畫') && n.message.includes('P6') && n.message.includes('賣出照常')))
    assert.ok(f.kvs.has(`alert:premarket_risk_wait_expired:${date}`), 'dedup marker set after successful alert')
  } finally {
    f.close()
  }
})

test('SA #2: L4 account reads that kept failing until the deadline also raise the no-plan alert', async () => {
  const f = l4NativeFixture()
  try {
    const date = '2026-09-14'
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.sqls.ops.prepare(`
      INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, attempt_count, last_error)
      VALUES (?, 'premarket_v3:allocate', ?, 'error', '{}', 1, 'Error: premarket_redispatch_limit_exhausted:3:l4_distribution_worker_http_failed:503')
    `).run(date, `${date}:premarket-v3`)
    const pastDeadlineMs = Date.parse(`${date}T08:46:00+08:00`)
    f.ports.nowMs = pastDeadlineMs
    const run = await withPaperExecutionScope(f.ports, () => processPremarketEvent(
      f.env,
      { type: 'premarket_stage', cursor: 0, triggerTime: date, runId: `${date}:premarket-v3`, premarketStage: 'allocate' },
      async () => { throw new Error('should not execute past deadline') },
      pastDeadlineMs,
    ))
    assert.ok(run.notifications.some((n) => n.channel === 'discord' && n.message.includes('今日沒有正式計畫')
      && n.message.includes('l4_distribution_worker_http_failed:503')))
  } finally {
    f.close()
  }
})

// ── SA #2 & CR必修 6: Webhook failure must NOT burn dedup marker ──────────────

test('SA #2: P6 unreadable Discord alert writes dedup marker ONLY after webhook delivery succeeds (failed webhook retries next round)', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  const tradeDate = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const dedupKey = `paper:alert:p6_risk_data_unavailable:${tradeDate}`
  let webhookCalls = 0
  let mode: 'http500' | 'throw' | 'ok' = 'http500'
  globalThis.fetch = (async () => {
    webhookCalls++
    if (mode === 'http500') return new Response('webhook error', { status: 500 })
    if (mode === 'throw') throw new Error('network reset')
    return new Response(null, { status: 204 })
  }) as typeof fetch
  try {
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')

    // 1) Webhook HTTP 500 -> fails closed, does NOT burn dedup marker
    const r1 = await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, {
      expectedDates: ['2026-09-11'],
      kv: f.env.KV,
      discordWebhookUrl: 'https://discord.test/p6-hook',
    })
    assert.equal(r1?.halt, true)
    assert.equal(r1?.dataUnavailable, true)
    assert.equal(webhookCalls, 1)
    assert.equal(f.kvs.get(dedupKey), undefined, 'HTTP 500 must NOT burn P6 dedup marker')

    // 2) Webhook network throw -> still does NOT burn dedup marker
    mode = 'throw'
    await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, {
      expectedDates: ['2026-09-11'],
      kv: f.env.KV,
      discordWebhookUrl: 'https://discord.test/p6-hook',
    })
    assert.equal(webhookCalls, 2)
    assert.equal(f.kvs.get(dedupKey), undefined, 'network error must NOT burn P6 dedup marker')

    // 3) Webhook HTTP 204 -> succeeds and writes dedup marker
    mode = 'ok'
    await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, {
      expectedDates: ['2026-09-11'],
      kv: f.env.KV,
      discordWebhookUrl: 'https://discord.test/p6-hook',
    })
    assert.equal(webhookCalls, 3)
    assert.ok(f.kvs.get(dedupKey), 'successful webhook must write P6 dedup marker')

    // 4) Subsequent call same day -> deduped (0 extra webhook calls)
    await checkP6Momentum(f.env.MARKET_DB, deps, f.cfg.circuit, {
      expectedDates: ['2026-09-11'],
      kv: f.env.KV,
      discordWebhookUrl: 'https://discord.test/p6-hook',
    })
    assert.equal(webhookCalls, 3, 'same-day P6 alert must be deduped after delivery')

    // Also verify missing webhook URL returns false and does not write dedup key
    const sentMissing = await notifyP6RiskDataUnavailable({ kv: f.env.KV, discordWebhookUrl: undefined }, 'test', '2026-09-15')
    assert.equal(sentMissing, false)
    assert.equal(f.kvs.get('paper:alert:p6_risk_data_unavailable:2026-09-15'), undefined)
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('CR必修 6: restriction-unavailable Discord alert does NOT burn dedup marker on webhook failure', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  const dedupKey = 'paper:alert:trading_restrictions_unavailable:2026-09-14:paper_entry_tasks'
  let webhookCalls = 0
  let ok = false
  globalThis.fetch = (async () => {
    webhookCalls++
    return ok ? new Response(null, { status: 204 }) : new Response('down', { status: 503 })
  }) as typeof fetch
  try {
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/restrict-hook'
    // 1) Webhook fails -> dedup key must stay unset
    await notifyTradingRestrictionEvidenceIncomplete(f.env, '2026-09-14', 'paper_entry_tasks', 'd1_down', 'READ_ERROR')
    assert.equal(webhookCalls, 1)
    assert.equal(f.kvs.get(dedupKey), undefined, 'failed webhook must NOT burn restriction dedup key')

    // 2) Webhook recovers -> delivers & sets dedup key
    ok = true
    await notifyTradingRestrictionEvidenceIncomplete(f.env, '2026-09-14', 'paper_entry_tasks', 'd1_down', 'READ_ERROR')
    assert.equal(webhookCalls, 2)
    assert.ok(f.kvs.get(dedupKey), 'successful webhook must set restriction dedup key')

    // 3) Third call same day -> deduped
    await notifyTradingRestrictionEvidenceIncomplete(f.env, '2026-09-14', 'paper_entry_tasks', 'd1_down', 'READ_ERROR')
    assert.equal(webhookCalls, 2, 'deduped after successful delivery')
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

// ── SA #3: Night screener restriction-list KV fallback (3 cases) ─────────────

test('SA #3 (a): night screener uses valid recent KV fallback (>= prev trading day) and alerts when restriction D1 is unreadable', async () => {
  const f = l4NativeFixture()
  try {
    // 2026-09-14 is Monday; previous trading day is Friday 2026-09-11
    f.ports.nowMs = Date.parse('2026-09-14T22:20:00+08:00')
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/screener-hook'
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    f.kvs.set('market:punished_stocks', JSON.stringify([{ symbol: '2330', end_date: '2026-09-20' }]))
    f.kvs.set('market:tpex_punished_stocks', JSON.stringify([{ symbol: '6488', end_date: '2026-09-20' }]))
    f.kvs.set('market:attention_stocks', JSON.stringify(['2317']))
    f.kvs.set(OFFICIAL_KV_SNAPSHOT_DATE_KEY, JSON.stringify({ source_dates: { 'official.twse_punish': '2026-09-11', 'official.tpex_punish': '2026-09-11' } }))

    const run = await withPaperExecutionScope(f.ports, () =>
      loadRestrictedScreenerSymbols(f.env, '2026-09-14', 'live_current', f.cfg))
    assert.ok(run.result.hardBlockedSymbols.has('2330'), 'TWSE KV fallback symbol must remain hard-blocked')
    assert.ok(run.result.hardBlockedSymbols.has('6488'), 'TPEX KV fallback symbol must remain hard-blocked')
    assert.ok(run.result.riskEvidenceSymbols.has('2317'), 'attention KV fallback symbol must remain in riskEvidence')
    assert.ok(
      run.notifications.some((n) => n.channel === 'discord' && n.message.includes('選股備援') && n.message.includes('2026-09-11')),
      'must emit Discord alert when night screener uses KV fallback',
    )
    const summary = JSON.parse(f.kvs.get('market:trading_restrictions:summary:2026-09-14') ?? '{}')
    assert.equal(summary.kv_fallback_used, true)
    assert.equal(summary.kv_fallback_snapshot_date, '2026-09-11')
  } finally {
    f.close()
  }
})

test('SA #3 (b): night screener errors into backfill when restriction D1 is unreadable and no KV fallback exists', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = Date.parse('2026-09-14T22:20:00+08:00')
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    // No KV lists seeded at all

    await withPaperExecutionScope(f.ports, () =>
      assert.rejects(
        () => loadRestrictedScreenerSymbols(f.env, '2026-09-14', 'live_current', f.cfg),
        /trading_restriction_evidence_incomplete/,
      ))
  } finally {
    f.close()
  }
})

test('SA #3 (c): night screener errors into backfill when restriction D1 is unreadable and KV fallback is stale (< prev trading day)', async () => {
  const f = l4NativeFixture()
  try {
    // 2026-09-14 is Monday; prev trading day is Friday 2026-09-11; snapshot is Thursday 2026-09-10 (stale!)
    f.ports.nowMs = Date.parse('2026-09-14T22:20:00+08:00')
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    f.kvs.set('market:punished_stocks', JSON.stringify([{ symbol: '2330', end_date: '2026-09-20' }]))
    f.kvs.set('market:tpex_punished_stocks', JSON.stringify([]))
    f.kvs.set(OFFICIAL_KV_SNAPSHOT_DATE_KEY, JSON.stringify({ source_dates: { 'official.twse_punish': '2026-09-10', 'official.tpex_punish': '2026-09-10' } }))

    await withPaperExecutionScope(f.ports, () =>
      assert.rejects(
        () => loadRestrictedScreenerSymbols(f.env, '2026-09-14', 'live_current', f.cfg),
        /trading_restriction_evidence_incomplete/,
      ))
  } finally {
    f.close()
  }
})

// ── §F.3: Comments-only contract check (no renames, no deletions) ────────────

test('§F.3: unused riskConfig fields and legacy swing exit reason strings remain intact', () => {
  assert.equal(DEFAULT_RISK_CONFIG.system.quoteStalenessTolerance, 120)
  assert.equal(DEFAULT_RISK_CONFIG.system.dailyDataStalenessTolerance, 86400)
  assert.equal(DEFAULT_RISK_CONFIG.system.haltOnProxyFailure, true)
  assert.equal(DEFAULT_RISK_CONFIG.system.clockSkewTolerance, 30)

  const rules = swingExitRules({ exit: { swingHardStopPct: -0.10, swingMaxHoldSessions: 10 } })
  const state = { policy: 'or15-5m-orl8-20-v1' as const, entryDate: '2026-09-01', entryPrice: 100, entryOrLow: 98 }
  assert.equal(
    assessSwingExit(state, { date: '2026-09-02', nowMs: Date.parse('2026-09-02T10:00:00+08:00'), price: 89, calendar: ['2026-09-01', '2026-09-02'] }, rules).reason,
    'swing_hard_stop_8',
  )
  const cal = Array.from({ length: 11 }, (_, i) => `2026-09-${String(i + 1).padStart(2, '0')}`)
  assert.equal(
    assessSwingExit(state, { date: cal[10], nowMs: Date.parse(`${cal[10]}T13:24:00+08:00`), price: 105, calendar: cal }, rules).reason,
    'swing_20_sessions',
  )
})

test('SA #3: the KV fallback is dated by the two disposition lists themselves, not by a COMPLETE summary or one fresh board', async () => {
  const f = l4NativeFixture()
  const check = () => evaluateKvRestrictionFallbackFreshness(f.env.KV, '2026-09-11')
  const dates = (twse: string, tpex: string) => f.kvs.set(OFFICIAL_KV_SNAPSHOT_DATE_KEY,
    JSON.stringify({ source_dates: { 'official.twse_punish': twse, 'official.tpex_punish': tpex, 'official.twse_halt': '2026-09-14' } }))
  try {
    // Last night's D1 read was complete, but no disposition list is in KV.
    f.kvs.set('market:trading_restrictions:summary:2026-09-11', JSON.stringify({ evidence_status: { completeness: 'COMPLETE' } }))
    f.kvs.set('market:trading_restrictions:checked_at', '2026-09-14T00:00:00.000Z')
    f.kvs.set('market:attention_stocks', JSON.stringify(['2317']))
    assert.equal((await check()).reason, 'kv_snapshot_missing')
    f.kvs.set('market:punished_stocks', JSON.stringify([{ symbol: '2330', end_date: '2026-09-20' }]))
    assert.equal((await check()).reason, 'kv_snapshot_missing')
    f.kvs.set('market:tpex_punished_stocks', JSON.stringify([]))
    assert.equal((await check()).reason, 'kv_snapshot_date_missing')
    // Only one board was refreshed this morning; the other list is from 09/02.
    dates('2026-09-02', '2026-09-14')
    assert.deepEqual(await check(), { valid: false, snapshotDate: '2026-09-02', reason: 'kv_snapshot_stale:got=2026-09-02:min=2026-09-11' })
    dates('2026-09-11', '2026-09-14')
    assert.deepEqual(await check(), { valid: true, snapshotDate: '2026-09-11', reason: null })
  } finally {
    f.close()
  }
})

test('SA #1: an unreadable kill switch halts the round as missing data, a switched-on one stays a genuine halt', async () => {
  const f = l4NativeFixture()
  try {
    setupReadyMarketRisk(f, '2026-09-11')
    const check = async () => (await withPaperExecutionScope(f.ports, () =>
      checkCircuitBreakersForDomains(f.env, f.cfg, f.env.KV, { newBuyScale: false }))).result
    assert.equal((await check()).halt, false)
    const get = f.env.KV.get
    f.env.KV.get = async (key: string, type?: string) => {
      if (key === 'trading:risk_config') throw new Error('kv blip')
      return get(key, type)
    }
    const blip = await check()
    assert.equal(blip.halt, true)
    assert.equal(blip.dataUnavailable, true, `one failed KV read must not look like a genuine halt: ${blip.genuineHaltLayers}`)
    assert.ok(blip.unavailableLayers?.includes('S1'))
    f.env.KV.get = get
    f.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE, system: { ...(RISK_CONFIG_FIXTURE as any).system, killSwitch: true } }))
    assert.equal((await checkS1KillSwitch(f.env.KV, deps))?.dataUnavailable, undefined)
    const on = await check()
    assert.equal(on.halt, true)
    assert.equal(on.dataUnavailable, undefined)
    assert.deepEqual(on.genuineHaltLayers, ['S1'])
  } finally {
    f.close()
  }
})

test('SA #1: the L4 plan is not dispatched while risk data is unreadable (it would seal buys_halted for the day)', async () => {
  const f = l4NativeFixture()
  try {
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    setupReadyMarketRisk(f, '2026-09-11')
    let dispatched = 0
    const work = premarketWork(f.env, '2026-09-14', {
      dispatchSinglePlan: async () => { dispatched++; return 'plan' },
      recoverPaperMorningSetup: async () => 'preserved_existing_decision',
    })
    const allocate = async () => (await withPaperExecutionScope(f.ports, () =>
      work('allocate', { signal_date: '2026-09-11' }, async () => {}))).result
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    await assert.rejects(allocate, /premarket_wait:risk_data_unavailable:P6/)
    assert.equal(dispatched, 0)
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-11', indicator(0.1), {
      zone: 'GREEN', percentile_rank: 0.5, n_history: 100, reason: 'recovered',
    })
    assert.equal((await allocate()).next, 'publish:0')
    assert.equal(dispatched, 1)
    // A genuine halt is the day's decision: it still dispatches.
    f.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE, system: { ...(RISK_CONFIG_FIXTURE as any).system, killSwitch: true } }))
    await allocate()
    assert.equal(dispatched, 2)
  } finally {
    f.close()
  }
})

test('SA #1: P1, P4 and P5 read failures are missing data; missing data next to a genuine halt stays a genuine halt', async () => {
  const f = l4NativeFixture()
  try {
    setupReadyMarketRisk(f, '2026-09-11')
    const check = async (cfg = f.cfg) => (await withPaperExecutionScope(f.ports, () =>
      checkCircuitBreakersForDomains(f.env, cfg, f.env.KV, { newBuyScale: false }))).result
    const badP5 = { ...f.cfg, circuit: { ...f.cfg.circuit, lossGuard: { ...f.cfg.circuit.lossGuard!, lookbackSessions: 0 } } }
    const p5 = await check(badP5)
    assert.equal(p5.dataUnavailable, true)
    assert.deepEqual(p5.unavailableLayers, ['P5'])

    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    f.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE, system: { ...(RISK_CONFIG_FIXTURE as any).system, killSwitch: true } }))
    const mixed = await check()
    assert.deepEqual([mixed.halt, mixed.dataUnavailable, mixed.unavailableLayers, mixed.genuineHaltLayers], [true, undefined, ['P6'], ['S1']])
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

    f.sqls.paper.exec('DROP TABLE paper_daily_snapshots')
    f.sqls.market.exec('DELETE FROM market_breadth')
    const missing = await check()
    assert.equal(missing.dataUnavailable, true)
    for (const layer of ['P1', 'P3', 'P6']) assert.ok(missing.unavailableLayers?.includes(layer), layer)

    const noScales = { ...f.cfg, circuit: { ...f.cfg.circuit, positionScales: undefined } } as any
    const black = await checkCanonicalMarketRestriction(
      { status: 'ready', level: 'black', breadthLevel: 'red', reasons: ['x'], blockers: [], targetExposureCap: 0 } as any, noScales, deps)
    assert.equal(black?.halt, true)
    assert.equal(black?.dataUnavailable, undefined, 'a black market is a genuine halt even when P4 is unavailable')
  } finally {
    f.close()
  }
})

// ── SA #2 (r2): Short window between pre-dispatch risk check and controller account read ──

test('SA #2 (Worker): captureL4AccountContext marks risk_data_unavailable on unreadable P6/S1, not on genuine halt or healthy read', async () => {
  const f = l4NativeFixture()
  try {
    setupReadyMarketRisk(f, '2026-09-11')
    f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
    const capture = async () => (await withPaperExecutionScope(f.ports, () =>
      captureL4AccountContext(f.env, '2026-09-11'))).result

    const healthy = await capture()
    assert.equal(healthy.risk_limits.buys_halted, false)
    assert.equal((healthy as any).risk_data_unavailable, undefined)

    // P6 missing during the short window after allocate's pre-check passed:
    f.sqls.market.exec('DELETE FROM screener_momentum_snapshots')
    const missingP6 = await capture()
    assert.equal(missingP6.risk_limits.buys_halted, true, 'fail-closed callers still see buys_halted=true')
    assert.equal((missingP6 as any).risk_data_unavailable, true)
    assert.ok((missingP6 as any).risk_unavailable_layers?.includes('P6'))

    // Genuine halt (killSwitch=true) alongside missing P6 MUST NOT be marked risk_data_unavailable:
    f.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE, system: { ...(RISK_CONFIG_FIXTURE as any).system, killSwitch: true } }))
    const genuineWithMissingP6 = await capture()
    assert.equal(genuineWithMissingP6.risk_limits.buys_halted, true)
    assert.equal((genuineWithMissingP6 as any).risk_data_unavailable, undefined)

    // Unreadable trading:risk_config (KV blip) MUST be marked risk_data_unavailable:
    await writeMomentumSnapshot(f.env.MARKET_DB, '2026-09-11', indicator(0.1), {
      zone: 'GREEN', percentile_rank: 0.5, n_history: 100, reason: 'recovered',
    })
    const origGet = f.env.KV.get
    f.env.KV.get = async (key: string, type?: string) => {
      if (key === 'trading:risk_config') throw new Error('kv_transient_blip')
      return origGet(key, type)
    }
    const kvBlip = await capture()
    f.env.KV.get = origGet
    assert.equal(kvBlip.risk_limits.buys_halted, true)
    assert.equal((kvBlip as any).risk_data_unavailable, true)
    assert.ok((kvBlip as any).risk_unavailable_layers?.includes('S1'))
    assert.ok((kvBlip as any).risk_unavailable_layers?.includes('risk_config'))
  } finally {
    f.close()
  }
})

test('SA #2 (Worker): dispatchSinglePlan retries on controller risk_data_unavailable without sealing buys_halted', async () => {
  const f = l4NativeFixture()
  try {
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.ML_CONTROLLER_URL = 'https://controller.test'
    f.env.ML_CONTROLLER_SECRET = 'test-secret'
    const receipt = { run_id: 'run-sa2', run_date: '2026-09-11', checksum: 'a'.repeat(64) }
    const morningContext = { trade_date: '2026-09-14', checksum: 'b'.repeat(64) }
    f.sqls.ops.prepare(`
      INSERT OR REPLACE INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status)
      VALUES ('2026-09-11', 'pipeline_execution', 'run-sa2', 'waiting')
    `).run()

    let resumeCalls = 0
    f.ports.fetchFrozen = async (input) => {
      const url = String(input)
      if (url.includes('/pipeline/v2/premarket-state')) {
        return new Response(JSON.stringify({ status: 'sealed', publication: null }), { status: 200 })
      }
      if (url.includes('/pipeline/v2/premarket-resume')) {
        resumeCalls += 1
        if (resumeCalls === 1) {
          return new Response(JSON.stringify({
            status: 'risk_data_unavailable',
            reason: 'premarket_risk_data_unavailable:P6:momentum_zone_snapshot_missing',
          }), { status: 200 })
        }
        return new Response(JSON.stringify({ status: 'dispatched' }), { status: 200 })
      }
      throw new Error(`unexpected fetch: ${url}`)
    }

    const call = () => withPaperExecutionScope(f.ports, () =>
      dispatchSinglePlan(f.env, { l3_receipt: receipt, morning_context: morningContext }))
    await assert.rejects(call, /premarket_wait:risk_data_unavailable:premarket_risk_data_unavailable:P6/)
    // No halted pending_buy_runs or daily plan head persisted on retryable wait:
    const haltedRuns = f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM pending_buy_runs').get() as { n: number }
    assert.equal(haltedRuns.n, 0)
    // Next poll dispatches normally once controller reports dispatched:
    await assert.rejects(call, /premarket_wait:l4_completion/)
    assert.equal(resumeCalls, 2)
  } finally {
    f.close()
  }
})

test('CR r2 suggestion: sendDiscordNotification enforces timeout and aborts stalled webhook', async () => {
  const origFetch = globalThis.fetch
  let sawSignal = false
  let aborted = false
  globalThis.fetch = (async (_input, init) => {
    sawSignal = Boolean(init?.signal)
    return await new Promise((_resolve, reject) => {
      init?.signal?.addEventListener('abort', () => {
        aborted = true
        reject(new Error('aborted'))
      })
    })
  }) as typeof fetch
  try {
    const result = await sendDiscordNotification('https://discord.test/slow', 'timeout test', { timeoutMs: 30 })
    assert.equal(sawSignal, true)
    assert.equal(aborted, true)
    assert.equal(result, false)
  } finally {
    globalThis.fetch = origFetch
  }
})

// ── SA 12/28 ruling (PR #998 r4 + PR #926 rebase): L4 account read unreadable trading restrictions -> retry ──

test('SA 12/28 (Worker L4 account read): unreadable trading restrictions on premarket read marks risk_data_unavailable, alerts via paper:alert:, respects genuine halt, evening skip, and genuine exclusions', async () => {
  const f = l4NativeFixture()
  try {
    setupReadyMarketRisk(f, '2026-09-11')
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.ports.nowMs = Date.parse('2026-09-14T07:30:00+08:00')

    // 1. Healthy D1 with genuine non-held disposition symbol ('2330') still excludes '2330' without marking unavailable.
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES ('2330', 'disposition', 'official.tpex_punish', '2026-09-14', '2026-09-14', '2026-09-14', 1, '{}')
    `).run()
    const healthy = (await withPaperExecutionScope(f.ports, () =>
      captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.equal((healthy as any).risk_data_unavailable, undefined)
    assert.equal(healthy.risk_limits.buys_halted, false)
    assert.ok(healthy.forbidden_buys.includes('2330'), 'genuine restricted non-held symbol must be excluded pre-L4')
    assert.equal(healthy.forbidden_buy_reasons['2330'], 'trading_restriction')

    // 2. Break canonical_trading_restrictions -> DEGRADED_KV_FALLBACK -> morning L4 read MUST mark risk_data_unavailable.
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    const unreadableRun = await withPaperExecutionScope(f.ports, () =>
      captureL4AccountContext(f.env, '2026-09-11'))
    const unreadable = unreadableRun.result
    assert.equal((unreadable as any).risk_data_unavailable, true)
    assert.deepEqual((unreadable as any).risk_unavailable_layers, ['trading_restrictions'])
    assert.match(String((unreadable as any).risk_unavailable_reason ?? ''), /^trading_restrictions_unavailable:/)
    assert.equal(unreadable.risk_limits.buys_halted, true, 'non-premarket fail-closed callers see buys_halted=true')
    assert.ok(
      f.kvs.has('paper:alert:trading_restrictions_unavailable:2026-09-14:l4_account_context'),
      'dedup key must use paper:alert: prefix (allowed in paired-nav isolation)',
    )
    assert.ok(
      unreadableRun.notifications.some((n) => n.channel === 'discord' && n.message.includes('l4_account_context')),
      'Discord alert sent on unreadable restrictions during L4 account read',
    )

    // 3. Genuine halt (killSwitch=true) alongside unreadable restrictions MUST NOT be marked risk_data_unavailable.
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      system: { ...(RISK_CONFIG_FIXTURE as any).system, killSwitch: true },
    }))
    const genuineHalt = (await withPaperExecutionScope(f.ports, () =>
      captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.equal(genuineHalt.risk_limits.buys_halted, true)
    assert.equal((genuineHalt as any).risk_data_unavailable, undefined)
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

    // 4. Evening call (signalDate === todayTw) skips restriction load per PR #926 and stays unaffected.
    const evening = (await withPaperExecutionScope(f.ports, () =>
      captureL4AccountContext(f.env, '2026-09-14'))).result
    assert.equal((evening as any).risk_data_unavailable, undefined)
    assert.equal(evening.risk_limits.buys_halted, false)
  } finally {
    f.close()
  }
})

test('SA 12/28 (Worker pre-dispatch gate): premarketWork allocate waits on unreadable trading restrictions and dispatches once readable', async () => {
  const f = l4NativeFixture()
  try {
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    setupReadyMarketRisk(f, '2026-09-11')
    f.ports.nowMs = Date.parse('2026-09-14T07:35:00+08:00')
    let dispatched = 0
    const work = premarketWork(f.env, '2026-09-14', {
      dispatchSinglePlan: async () => { dispatched++; return 'plan-sa1228' },
      recoverPaperMorningSetup: async () => 'preserved_existing_decision',
    })
    const allocate = async () => (await withPaperExecutionScope(f.ports, () =>
      work('allocate', { signal_date: '2026-09-11' }, async () => {}))).result

    // Break restriction table -> pre-dispatch gate waits instead of launching L4
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    await assert.rejects(allocate, /premarket_wait:trading_restrictions_unavailable/)
    assert.equal(dispatched, 0)

    // Restore restriction table with a valid restricted symbol -> allocate dispatches normally
    f.sqls.market.exec(`
      CREATE TABLE canonical_trading_restrictions (
        symbol TEXT NOT NULL,
        restriction_type TEXT NOT NULL,
        market_segment TEXT,
        start_date TEXT,
        end_date TEXT,
        source TEXT NOT NULL,
        source_date TEXT NOT NULL,
        title TEXT,
        source_url TEXT,
        lineage_json TEXT,
        active INTEGER NOT NULL DEFAULT 1,
        updated_at TEXT
      )
    `)
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES ('2330', 'disposition', 'official.tpex_punish', '2026-09-14', '2026-09-14', '2026-09-14', 1, '{}')
    `).run()
    assert.equal((await allocate()).next, 'publish:0')
    assert.equal(dispatched, 1)
  } finally {
    f.close()
  }
})

test('SA 12/28 (Worker 08:45 deadline cutoff): exhausted trading_restrictions retries stop at 08:45, write premarket_no_decision, and alert', async () => {
  const f = l4NativeFixture()
  try {
    const date = '2026-09-14'
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.sqls.ops.prepare(`
      INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, attempt_count, last_error)
      VALUES (?, 'premarket_v3:allocate', ?, 'error', '{}', 3,
        'Error: premarket_redispatch_limit_exhausted:3:premarket_risk_data_unavailable:trading_restrictions:trading_restrictions_unavailable:DEGRADED_KV_FALLBACK')
    `).run(date, `${date}:premarket-v3`)
    const pastDeadlineMs = Date.parse(`${date}T08:46:00+08:00`)
    f.ports.nowMs = pastDeadlineMs
    let executedPastDeadline = false
    const run = await withPaperExecutionScope(f.ports, () => processPremarketEvent(
      f.env,
      { type: 'premarket_stage', cursor: 0, triggerTime: date, runId: `${date}:premarket-v3`, premarketStage: 'allocate' },
      async () => { executedPastDeadline = true; return { next: null, receipt: {} } },
      pastDeadlineMs,
    ))
    assert.equal(executedPastDeadline, false, 'retries must never execute past 08:45 deadline')
    const pendingRun = f.sqls.paper.prepare('SELECT status, error_message FROM pending_buy_runs WHERE trade_date = ?')
      .get(date) as { status: string; error_message: string } | undefined
    assert.equal(pendingRun?.status, 'error')
    assert.match(String(pendingRun?.error_message ?? ''), /premarket_no_decision:allocate:.*trading_restrictions/)
    assert.ok(
      run.notifications.some((n) => n.channel === 'discord'
        && n.message.includes('今日沒有正式計畫')
        && n.message.includes('trading_restrictions')),
      'must emit no-plan Discord alert naming trading_restrictions',
    )
  } finally {
    f.close()
  }
})

test('CR r6 必修 2: exhausted trading_restrictions_halt_persist_failed retries past 08:45 also emit no-plan Discord alert', async () => {
  const f = l4NativeFixture()
  try {
    const date = '2026-09-14'
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.sqls.ops.prepare(`
      INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, attempt_count, last_error)
      VALUES (?, 'premarket_v3:allocate', ?, 'error', '{}', 3,
        'Error: premarket_wait:trading_restrictions_halt_persist_failed:D1_overloaded')
    `).run(date, `${date}:premarket-v3`)
    const pastDeadlineMs = Date.parse(`${date}T08:46:00+08:00`)
    f.ports.nowMs = pastDeadlineMs
    const run = await withPaperExecutionScope(f.ports, () => processPremarketEvent(
      f.env,
      { type: 'premarket_stage', cursor: 0, triggerTime: date, runId: `${date}:premarket-v3`, premarketStage: 'allocate' },
      async () => ({ next: null, receipt: {} }),
      pastDeadlineMs,
    ))
    assert.ok(
      run.notifications.some((n) => n.channel === 'discord'
        && n.message.includes('今日沒有正式計畫')
        && n.message.includes('trading_restrictions_halt_persist_failed')),
      'must emit no-plan Discord alert on trading_restrictions_halt_persist_failed past 08:45',
    )
  } finally {
    f.close()
  }
})

test('SA 12/28 (Rebase PR #926 + PR #998): finalizeSinglePlan returns already-finalized review even if restrictions D1 later breaks, while unfinalized still waits', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    setupReadyMarketRisk(f, '2026-09-11')
    f.ports.nowMs = Date.parse('2026-09-14T08:10:00+08:00')
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    const planId = await seedSimpleL4Plan(f, 'paper')
    const contextHash = 'a'.repeat(64)
    f.sqls.paper.prepare(`
      INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count)
      VALUES (1, '2026-09-14', '2026-09-11', 'ready', 'skipped', 0)
    `).run()

    // First finalize with healthy D1 -> seals daily review cleanly.
    const first = (await withPaperExecutionScope(f.ports, () =>
      finalizeSinglePlan(f.env, '2026-09-14', {
        plan_id: planId,
        signal_date: '2026-09-11',
        context_hash: contextHash,
      }))).result
    assert.equal(first.ready, true)

    // Now break canonical_trading_restrictions -> retry on already-finalized plan returns immediately (PR #926 CR r1 F2).
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    const retry = (await withPaperExecutionScope(f.ports, () =>
      finalizeSinglePlan(f.env, '2026-09-14', {
        plan_id: planId,
        signal_date: '2026-09-11',
        context_hash: contextHash,
      }))).result
    assert.equal(retry.ready, true)
    assert.equal(retry.review_checksum, first.review_checksum)
  } finally {
    f.close()
  }
})

test('CR r4: a genuine halt still seals the daily plan (exits keep their target) while the restriction list is unreadable', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    setupReadyMarketRisk(f, '2026-09-11')
    f.ports.nowMs = Date.parse('2026-09-14T08:10:00+08:00')
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    const planId = await seedSimpleL4Plan(f, 'paper')
    f.sqls.paper.prepare(`
      INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count)
      VALUES (1, '2026-09-14', '2026-09-11', 'halted', 'skipped', 0)
    `).run()
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')
    const sealed = (await withPaperExecutionScope(f.ports, () =>
      finalizeSinglePlan(f.env, '2026-09-14', { plan_id: planId, signal_date: '2026-09-11', context_hash: 'a'.repeat(64) }))).result
    assert.equal(sealed.ready, true)
    assert.equal(sealed.pending_status, 'halted')
    const review = JSON.parse(String((f.sqls.paper.prepare('SELECT payload_json FROM paper_daily_plan_reviews_v1').get() as any).payload_json))
    assert.equal(review.weights['2330'], 0, 'a genuine halt still buys nothing new')

    // The pre-dispatch gate has the same exception: a genuine halt does not wait on the list.
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      system: { ...(RISK_CONFIG_FIXTURE as any).system, killSwitch: true },
    }))
    let dispatched = 0
    const work = premarketWork(f.env, '2026-09-14', {
      dispatchSinglePlan: async () => { dispatched++; return planId },
      recoverPaperMorningSetup: async () => 'preserved_existing_decision',
    })
    await withPaperExecutionScope(f.ports, () => work('allocate', { signal_date: '2026-09-11' }, async () => {}))
    assert.equal(dispatched, 1)
  } finally {
    f.close()
  }
})

// ── SA 12/29 ruling (PR #998 r5): normal-day restriction wait deadline (default 08:30 TW in trading:config) ──

async function seedBuyAndSellL4Plan(
  f: ReturnType<typeof l4NativeFixture>,
  opts: { signalDate?: string; buyWeight?: number; heldWeight?: number; heldTargetWeight?: number } = {},
) {
  const signalDate = opts.signalDate ?? '2026-09-11'
  const buyWeight = opts.buyWeight ?? 0.2
  const heldWeight = opts.heldWeight ?? 0.2
  const heldTargetWeight = opts.heldTargetWeight ?? 0
  const snapId = '0'.repeat(64)
  const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
  const modelChecksum = 'c'.repeat(64)
  const regimeState = JSON.parse(f.kvs.get('market_regime_state')!)
  const unsignedPlan: Record<string, unknown> = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'paper',
    account_id: 1,
    signal_date: signalDate,
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: modelChecksum,
    l3_identity: l3,
    hmm_lineage: hmmLineage(regimeState),
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 0,
      cash: 800_000,
      positions: [{ symbol: '2317', shares: 1000 }],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights: { '2317': heldTargetWeight, '2330': buyWeight },
    targets: {
      '2317': { weight: heldTargetWeight, current_weight: heldWeight, locked: false, expected_return_gross: -0.02 },
      '2330': { weight: buyWeight, current_weight: 0, locked: false, expected_return_gross: 0.05 },
    },
    constraints: { exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2, preselection: false },
    opb: { enabled: false, status: 'disabled', arm_id: 'base' },
  }
  const canonicalPayload = JSON.stringify(unsignedPlan)
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonicalPayload))
  const planId = Array.from(new Uint8Array(digest)).map((b) => b.toString(16).padStart(2, '0')).join('')
  const plan = { ...unsignedPlan, plan_id: planId }
  f.sqls.paper.prepare(`
    INSERT OR IGNORE INTO allocation_context_manifests_v1 (
      snapshot_id, signal_date, source_run_id, snapshot_kind, manifest_checksum,
      cold_locator, payload_bytes, part_count, prospective, frozen_at
    ) VALUES (?, ?, ?, 'allocation_context', ?, 'gs://bucket/snap', 100, 1, 1, ?)
  `).run(snapId, signalDate, `fixture-${signalDate}`, snapId, `${signalDate}T14:00:00Z`)
  f.sqls.paper.prepare(`
    INSERT OR REPLACE INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
    VALUES (?, 1, ?, ?, 1, ?, ?)
  `).run(planId, signalDate, 'b'.repeat(64), snapId, JSON.stringify(plan))
  f.sqls.paper.prepare('INSERT OR REPLACE INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, ?)').run(planId)
  return planId
}

test('SA 12/29 config: trading:config.premarket.restrictionsDeadlineTw defaults to 08:30 TW, validates [06:45, 08:35], and overrides wait cutoff', () => {
  const f = l4NativeFixture()
  try {
    assert.equal(PREMARKET_CONFIG_DEFAULTS.restrictionsDeadlineTw, '08:30')
    assert.deepEqual(resolvePremarketRestrictionsConfig(null), {
      restrictionsDeadlineTw: '08:30',
      deadlineMinutes: 8 * 60 + 30,
      fromKv: false,
    })
    assert.deepEqual(resolvePremarketRestrictionsConfig({ premarket: { restrictionsDeadlineTw: '08:20' } }), {
      restrictionsDeadlineTw: '08:20',
      deadlineMinutes: 8 * 60 + 20,
      fromKv: true,
    })
    assert.equal(
      isPastPremarketRestrictionsDeadline('2026-09-14', Date.parse('2026-09-14T08:29:59+08:00'), null).past,
      false,
    )
    assert.equal(
      isPastPremarketRestrictionsDeadline('2026-09-14', Date.parse('2026-09-14T08:30:00+08:00'), null).past,
      true,
    )
    // Custom KV deadline 08:15 overrides default 08:30 (not hardcoded).
    const custom = { premarket: { restrictionsDeadlineTw: '08:15' } }
    assert.equal(isPastPremarketRestrictionsDeadline('2026-09-14', Date.parse('2026-09-14T08:14:59+08:00'), custom).past, false)
    assert.equal(isPastPremarketRestrictionsDeadline('2026-09-14', Date.parse('2026-09-14T08:15:00+08:00'), custom).past, true)

    // Validation bounds [06:45, 08:35] (SA 12/29 #5: max lowered from 08:40 to 08:35 so L4 fits before 08:45)
    assert.deepEqual(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: '06:45' } }), [])
    assert.deepEqual(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: '08:35' } }), [])
    assert.ok(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: '06:44' } }).length > 0)
    assert.ok(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: '08:36' } }).length > 0)
    assert.ok(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: '08:40' } }).length > 0)
    assert.ok(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: '09:00' } }).length > 0)
    assert.ok(validateTradingConfig({ ...f.cfg, premarket: { restrictionsDeadlineTw: 'bad' } }).length > 0)
    // Invalid KV falls back to default 08:30.
    assert.deepEqual(resolvePremarketRestrictionsConfig({ premarket: { restrictionsDeadlineTw: '08:36' } }), {
      restrictionsDeadlineTw: '08:30',
      deadlineMinutes: 8 * 60 + 30,
      fromKv: false,
    })
  } finally {
    f.close()
  }
})

test('SA 12/29 full lifecycle: before deadline waits & recovers to normal buys; past deadline halts today buys only, seals plan with sells executing, alerts once, shows homepage badge, ignores late recovery, and restores normal trading next day', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    setupReadyMarketRisk(f, '2026-09-11')
    // Seed a held position 2317 (1000 shares @ 200 = 200k / 1M NAV = 20% weight) that today's plan wants to sell (target weight 0).
    f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (1, '2330', '台積電', 'TWSE', 1), (2, '2317', '鴻海', 'TWSE', 1)`).run()
    f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1, '2026-09-11', 1000, 1010, 995, 1000, 1000, 100000), (2, '2026-09-11', 200, 202, 198, 200, 200, 100000)`).run()
    f.sqls.paper.prepare(`UPDATE paper_accounts SET cash = 800000 WHERE id = 1`).run()
    f.sqls.paper.prepare(`INSERT INTO paper_positions (account_id, symbol, shares, avg_cost, entry_date) VALUES (1, '2317', 1000, 190, '2026-09-01')`).run()

    // Use custom KV deadline 08:25 to prove trading:config drives all 3 places (not hardcoded 08:30).
    f.kvs.set('trading:config', JSON.stringify({ ...f.cfg, premarket: { restrictionsDeadlineTw: '08:25' } }))
    const planIdDay1 = await seedBuyAndSellL4Plan(f, { signalDate: '2026-09-11', buyWeight: 0.2, heldWeight: 0.2, heldTargetWeight: 0 })
    f.sqls.paper.prepare(`
      INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count)
      VALUES (1, '2026-09-14', '2026-09-11', 'ready', 'skipped', 1)
    `).run()

    // ── Phase 1: BEFORE deadline (08:20 < 08:25) with unreadable restrictions -> all 3 places WAIT ──
    f.ports.nowMs = Date.parse('2026-09-14T08:20:00+08:00')
    f.sqls.market.exec('ALTER TABLE canonical_trading_restrictions RENAME TO restrictions_offline')
    let dispatched = 0
    const workDay1 = premarketWork(f.env, '2026-09-14', {
      dispatchSinglePlan: async () => { dispatched++; return planIdDay1 },
      recoverPaperMorningSetup: async () => 'preserved_existing_decision',
    })
    await withPaperExecutionScope(f.ports, async () => {
      await assert.rejects(() => workDay1('allocate', { signal_date: '2026-09-11' }, async () => {}), /premarket_wait:trading_restrictions_unavailable/)
      assert.equal(dispatched, 0)
      const acctBefore = await captureL4AccountContext(f.env, '2026-09-11')
      assert.equal((acctBefore as any).risk_data_unavailable, true, 'Place 2 must retry before deadline')
      assert.deepEqual((acctBefore as any).risk_unavailable_layers, ['trading_restrictions'])
      await assert.rejects(
        () => finalizeSinglePlan(f.env, '2026-09-14', { plan_id: planIdDay1, signal_date: '2026-09-11', context_hash: 'a'.repeat(64) }),
        /premarket_wait:trading_restrictions_unavailable/,
      )
    })
    assert.equal(await readPremarketRestrictionsHaltRun(f.env, '2026-09-14'), null, 'no D1 halt run before deadline')

    // ── Phase 2: Recover BEFORE deadline (08:22 < 08:25) -> normal allocation & buys allowed ──
    f.ports.nowMs = Date.parse('2026-09-14T08:22:00+08:00')
    f.sqls.market.exec('ALTER TABLE restrictions_offline RENAME TO canonical_trading_restrictions')
    const recoveredBefore = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.equal((recoveredBefore as any).risk_data_unavailable, undefined)
    assert.equal(recoveredBefore.risk_limits.buys_halted, false, 'recovery before deadline allows normal buys')

    // ── Phase 3: Break again and reach deadline (08:25 >= 08:25) -> all 3 places treat TODAY ONLY as buys halted ──
    f.ports.nowMs = Date.parse('2026-09-14T08:25:00+08:00')
    f.sqls.market.exec('ALTER TABLE canonical_trading_restrictions RENAME TO restrictions_offline')
    const deadlineRun = await withPaperExecutionScope(f.ports, async () => {
      // Place 1: pre-dispatch proceeds (does NOT wait)
      const allocRes = await workDay1('allocate', { signal_date: '2026-09-11' }, async () => {})
      assert.equal(allocRes.next, 'publish:0')
      assert.equal(dispatched, 1)

      // Place 2: L4 account read returns buys_halted=true WITHOUT risk_data_unavailable (controller proceeds!)
      const acctPast = await captureL4AccountContext(f.env, '2026-09-11')
      assert.equal((acctPast as any).risk_data_unavailable, undefined, 'past deadline must not retry controller')
      assert.equal(acctPast.risk_limits.buys_halted, true, 'past deadline halts new buys for today')
      assert.ok(acctPast.risk_limits.exposure_cap > 0, 'normal exposure_cap preserved (not holdOnly)')

      // Place 3: finalizeSinglePlan seals formal plan with new buys zeroed (2330=0) and sell target intact (2317=0 from 0.2)
      const sealed = await finalizeSinglePlan(f.env, '2026-09-14', {
        plan_id: planIdDay1,
        signal_date: '2026-09-11',
        context_hash: 'a'.repeat(64),
      })
      assert.equal(sealed.ready, true)
      assert.equal(sealed.pending_status, 'halted')
      assert.deepEqual(sealed.symbols, [])
      return sealed
    })

    // Verify EXACTLY ONE deadline Discord alert across all 3 places!
    const deadlineDiscordAlerts = deadlineRun.notifications.filter(
      (n) => n.channel === 'discord' && n.message.includes('超過停牌／處置名單等待期限'),
    )
    assert.equal(deadlineDiscordAlerts.length, 1, 'must alert Discord exactly once across all 3 places')
    assert.ok(deadlineDiscordAlerts[0].message.includes('08:25'), 'alert includes configured KV deadline')
    // No duplicate per-caller pre-deadline alerts emitted after deadline.
    const postDeadlineRetryAlerts = deadlineRun.notifications.filter(
      (n) => n.channel === 'discord' && n.message.includes('本輪暫停新買'),
    )
    assert.equal(postDeadlineRetryAlerts.length, 0)

    // Verify sealed daily review: new buy 2330 === 0, held sell 2317 === 0 (from 0.20)
    const sealedPlan = (await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env, undefined, '2026-09-14'))).result
    assert.equal(sealedPlan?.execution_review?.weights['2330'], 0, 'new buy 2330 must be zeroed')
    assert.equal(sealedPlan?.execution_review?.weights['2317'], 0, 'held sell 2317 target weight stays 0')

    // Verify plan-driven sell ACTUALLY EXECUTES on the sealed plan even while restriction table is still down!
    const exitDecision = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: '2026-09-14',
      symbol: '2317',
      shares: 1000,
      originalShares: 1000,
      currentPrice: 200,
      l4CurrentNav: 1_000_000,
      applicableL4Plan: sealedPlan,
      riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' },
      positions: [{ symbol: '2317', shares: 1000, entry_date: '2026-09-01' }],
      prices: new Map([['2317', 200]]),
      cfg: f.cfg,
      risk: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
    }))).result
    assert.ok(exitDecision, 'plan-driven sell must execute on sealed plan')
    assert.equal(exitDecision!.action, 'full_sell')
    assert.equal(exitDecision!.sellShares, 1000)

    // Verify homepage (/api/market/risk) displays exact SA 12/29 message: 「停牌名單讀不到，今天停買」
    const homeRiskDay1 = publicMarketRisk(
      (await withPaperExecutionScope(f.ports, () => attachPremarketStatusIfDegraded(f.env, { date: '2026-09-11', risk_level: 'green' }))).result,
    ) as any
    assert.equal(homeRiskDay1.premarketStatus?.restrictions_buy_halted, true)
    assert.equal(homeRiskDay1.premarketStatus?.restrictions_halt_label, PREMARKET_RESTRICTIONS_HALT_LABEL)
    assert.equal(homeRiskDay1.premarketStatus?.restrictions_halt_label, '停牌名單讀不到，今天停買')
    assert.equal(homeRiskDay1.premarketStatus?.restrictions_deadline_tw, '08:25')

    // Verify account halt state (trading:risk_config killSwitch) was NOT mutated!
    const storedRiskCfg = JSON.parse(f.kvs.get('trading:risk_config')!)
    assert.equal(storedRiskCfg.system.killSwitch, false, 'today-only halt must NEVER write account killSwitch')

    // ── Phase 4: Restrictions recover AFTER deadline & sealing (08:35) -> do NOT redo today's plan, stay halted ──
    f.ports.nowMs = Date.parse('2026-09-14T08:35:00+08:00')
    f.sqls.market.exec('ALTER TABLE restrictions_offline RENAME TO canonical_trading_restrictions')
    const afterRecovery = (await withPaperExecutionScope(f.ports, () => finalizeSinglePlan(f.env, '2026-09-14', {
      plan_id: planIdDay1,
      signal_date: '2026-09-11',
      context_hash: 'a'.repeat(64),
    }))).result
    assert.equal(afterRecovery.ready, true)
    assert.equal(afterRecovery.review_checksum, deadlineRun.result.review_checksum, 'must keep already-sealed plan without redoing')
    assert.equal(afterRecovery.pending_status, 'halted')
    const afterRecoveryPlan = (await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env, undefined, '2026-09-14'))).result
    assert.equal(afterRecoveryPlan?.execution_review?.weights['2330'], 0, 'new buy stays 0 after late recovery')

    // ── Phase 5: NEXT trading day (2026-09-15 08:10) -> completely normal, no leftover halt or homepage badge ──
    f.ports.nowMs = Date.parse('2026-09-15T08:10:00+08:00')
    setupReadyMarketRisk(f, '2026-09-14')
    f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1, '2026-09-14', 1000, 1010, 995, 1000, 1000, 100000), (2, '2026-09-14', 200, 202, 198, 200, 200, 100000)`).run()
    f.sqls.ops.prepare(`INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES('2026-09-14','pipeline_execution','fixture-2026-09-14','success')`).run()

    assert.ok(await readPremarketRestrictionsHaltRun(f.env, '2026-09-14'), 'day 1 D1 halt run exists only for day 1')
    assert.equal(await readPremarketRestrictionsHaltRun(f.env, '2026-09-15'), null, 'day 2 has no D1 halt run')
    assert.equal(
      [...f.kvs.keys()].some((k) => k.startsWith('paper:premarket_restrictions_halt:')),
      false,
      'halt state must live ONLY in D1 pending_buy_runs, never in KV',
    )

    const acctDay2 = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-14'))).result
    assert.equal((acctDay2 as any).risk_data_unavailable, undefined)
    assert.equal(acctDay2.risk_limits.buys_halted, false, 'next trading day buys_halted must be false')

    const planIdDay2 = await seedBuyAndSellL4Plan(f, { signalDate: '2026-09-14', buyWeight: 0.2, heldWeight: 0.2, heldTargetWeight: 0.2 })
    f.sqls.paper.prepare(`
      INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count)
      VALUES (99, '2026-09-15', '2026-09-14', 'ready', 'skipped', 1)
    `).run()
    const sealedDay2 = (await withPaperExecutionScope(f.ports, () => finalizeSinglePlan(f.env, '2026-09-15', {
      plan_id: planIdDay2,
      signal_date: '2026-09-14',
      context_hash: 'b'.repeat(64),
    }))).result
    assert.equal(sealedDay2.ready, true)
    assert.equal(sealedDay2.pending_status, 'ready')
    const day2Plan = (await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env, undefined, '2026-09-15'))).result
    assert.equal(day2Plan?.execution_review?.weights['2330'], 0.2, 'next day buys proceed normally')

    const homeRiskDay2 = publicMarketRisk(
      (await withPaperExecutionScope(f.ports, () => attachPremarketStatusIfDegraded(f.env, { date: '2026-09-14', risk_level: 'green' }))).result,
    ) as any
    assert.equal(homeRiskDay2.premarketStatus, undefined, 'next day homepage has no leftover restriction halt badge')
  } finally {
    f.close()
  }
})

test('SA 12/29 paired-eval & morning-setup safety: privateL4ResearchAllowed still marks risk_data_unavailable past 08:30, and live setupMorningPendingBuys past 08:30 writes halted instead of waiting', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.fetchFrozen = async () => new Response('', { status: 503 })
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
    setupReadyMarketRisk(f, '2026-09-11')
    f.ports.nowMs = Date.parse('2026-09-14T08:31:00+08:00')
    f.sqls.market.exec('DROP TABLE canonical_trading_restrictions')

    // 1. In private_research (paired evaluation), unreadable restrictions past 08:30 MUST STILL mark risk_data_unavailable (never quietly halt).
    f.ports.allocateL4Private = async () => ({})
    const privateAcct = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.equal((privateAcct as any).risk_data_unavailable, true, 'paired eval must fail cell rather than silently halting')
    assert.deepEqual((privateAcct as any).risk_unavailable_layers, ['trading_restrictions'])
    assert.equal(await readPremarketRestrictionsHaltRun(f.env, '2026-09-14'), null)
    delete f.ports.allocateL4Private

    // 2. Live setupMorningPendingBuys past 08:30 writes today-only halted run instead of throwing premarket_wait forever.
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (1, '2330', '台積電', 'TWSE', 1)`).run()
    f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1, '2026-09-11', 1000, 1010, 995, 1000, 1000, 100000)`).run()
    const regimeState = JSON.parse(f.kvs.get('market_regime_state')!)
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations (
        date, rank, stock_id, symbol, name, score, signal, confidence, current_price, reason,
        score_components, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation
      ) VALUES (
        '2026-09-11', 1, 1, '2330', '台積電', 80, 'BUY', 0.8, 1000, 'test',
        '{"schema_version":"score_v2","finalScore":80,"components":{"mlEdge":80,"chipFlow":70,"technicalStructure":75}}',
        1, 1, 1, ?
      )
    `).run(JSON.stringify({
      selected: true,
      engine: 'sparse_tangent_inverse_risk',
      allocation_weight: 0.2,
      hmm_lineage: hmmLineage(regimeState),
    }))
    const setupRun = await withPaperExecutionScope(f.ports, () => materializePaperPendingDecision(f.env, '2026-09-14'))
    assert.equal(setupRun.result, 'recovered_missing_morning_decision')
    const latestRun = f.sqls.paper.prepare(
      `SELECT status, candidate_count, error_message FROM pending_buy_runs WHERE trade_date='2026-09-14' ORDER BY id DESC LIMIT 1`,
    ).get() as any
    assert.equal(latestRun?.status, 'halted')
    assert.equal(latestRun?.candidate_count, 0)
    assert.equal(latestRun?.error_message, 'trading_restrictions_unavailable_deadline')
    assert.equal((await readPremarketRestrictionsHaltRun(f.env, '2026-09-14'))?.label, '停牌名單讀不到，今天停買')
  } finally {
    f.close()
  }
})
