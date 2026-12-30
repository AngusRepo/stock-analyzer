/**
 * Card #1018 SA 12/29 #1–#6 & CR r5 regression suite (converted from 998r5-crx.test.ts.keep).
 *
 * Covers:
 * - S1:  Pre-deadline unreadable restrictions wait & recover to normal buys
 * - S2:  All-day unreadable restrictions past deadline -> D1 pending_buy_runs halted, 0 new buys, sells intact, 1 alert
 * - S2b: L4 OK before deadline, list dies before finalize -> finalize persists D1 halted + seals 0 buys, ignores late recovery
 * - S3:  List recovers between pre-dispatch (08:31) and L4 read -> D1 halted holds, L4 & finalize stay halted (0 new buys)
 * - S4a: Pre-dispatch D1 write failure -> waits next round without alerting or dispatching; recovers cleanly next round
 * - S4b/S5/S5b: KV put failure / stale KV negative-cache null -> D1 pending_buy_runs still enforces halted across L4, finalize, setup, homepage
 * - S6:  Alert dedup KV unreadable -> best-effort alert without breaking D1 halt or plan sealing
 * - S7/S7b: Finalize D1 write failure -> never swallowed, never supersedes old run, never seals prematurely, retries cleanly (no intraday reference mismatch)
 * - S8:  Post-finalize ad-hoc account read failure (10:00) -> never flips today to halted, 0 deadline alerts, homepage stays clean
 * - S8b: Stray/candidate account read fails once at 08:31 between L4 and finalize -> read-only, zero impact on official plan
 * - S8c: Official L4-only read fails past deadline (buys_halted plan), list recovers before finalize -> finalize backfills D1 halted + sends 1 alert
 * - S9:  Swap/rotation gate waits when replacement buy was zeroed
 * - S10: Discord webhook fails at 08:31 alloc -> dedup NOT burned -> delivered once at 08:33 pub -> 0 extra on 08:35 repeat
 * - SA #3: Past deadline retries 3 reads separated by 5s (5000ms) in the same check; recovery on attempt 2 or 3 proceeds normally; before deadline does 1 read with 0 sleeps
 * - Mutation guard: setupMorningPendingBuys stays halted after D1 halt even when restriction list recovers
 */
import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { hmmLineage } from './hmmLifecycle'
import { captureL4AccountContext } from './l4AccountContext'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { l4TargetExecutionDecision } from './l4PortfolioPlan'
import { checkL4RotationGate } from './l4RotationGate'
import { buildMarketRegimeState } from './marketRegimeState'
import { publicMarketRisk } from './marketRiskPublic'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { runIntradayCheck } from './paperEntryTasks'
import { withPaperExecutionScope } from './paperExecutionScope'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
import { premarketWork } from './premarketEventWork'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import {
  notifyPremarketRestrictionsDeadlineHalt,
  PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS,
  PREMARKET_RESTRICTIONS_HALT_LABEL,
  PREMARKET_RESTRICTIONS_HALT_REASON,
  readPremarketRestrictionsHaltRun,
} from './tradingRestrictions'
import { attachPremarketStatusIfDegraded } from '../routes/other'

const T = '2026-09-14'
const SIGNAL_DATE = '2026-09-11'
const at = (hm: string) => Date.parse(`${T}T${hm}:00+08:00`)
const BREAK = 'ALTER TABLE canonical_trading_restrictions RENAME TO restrictions_offline'
const FIX = 'ALTER TABLE restrictions_offline RENAME TO canonical_trading_restrictions'

function setupReadyMarketRisk(f: ReturnType<typeof l4NativeFixture>, prevDate = SIGNAL_DATE) {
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

async function seedBuyAndSellL4Plan(
  f: ReturnType<typeof l4NativeFixture>,
  opts: {
    signalDate?: string
    buyWeight?: number
    heldWeight?: number
    heldTargetWeight?: number
    buysHalted?: boolean
  } = {},
) {
  const signalDate = opts.signalDate ?? SIGNAL_DATE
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
    ...(opts.buysHalted
      ? {
          forbidden_buys: ['2317', '2330'],
          forbidden_buy_reasons: { '2317': 'held_no_add', '2330': 'buys_halted' },
        }
      : {}),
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

const latestPendingRun = (f: ReturnType<typeof l4NativeFixture>) => f.sqls.paper.prepare(
  `SELECT id, status, candidate_count, error_message FROM pending_buy_runs WHERE trade_date=? AND status!='superseded' ORDER BY id DESC LIMIT 1`,
).get(T) as { id: number; status: string; candidate_count: number; error_message: string | null } | undefined

async function createWorld() {
  const f = l4NativeFixture()
  f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
  f.ports.fetchFrozen = async () => new Response('', { status: 503 })
  setupReadyMarketRisk(f, SIGNAL_DATE)
  f.sqls.core.prepare(`INSERT OR IGNORE INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (1,'2330','a','TWSE',1),(2,'2317','b','TWSE',1)`).run()
  f.sqls.market.prepare(`INSERT OR REPLACE INTO stock_prices (stock_id, date, open, high, low, close, avg_price, volume) VALUES (1,'2026-09-11',1000,1010,995,1000,1000,100000),(2,'2026-09-11',200,202,198,200,200,100000)`).run()
  f.sqls.paper.prepare(`UPDATE paper_accounts SET cash=800000 WHERE id=1`).run()
  f.sqls.paper.prepare(`INSERT INTO paper_positions (account_id,symbol,shares,avg_cost,entry_date) VALUES (1,'2317',1000,190,'2026-09-01')`).run()

  const st: { acct: any; planId: string | null; alerts: string[]; sleeps: number[]; dispatches: number } = {
    acct: null,
    planId: null,
    alerts: [],
    sleeps: [],
    dispatches: 0,
  }
  f.ports.sleep = async (ms: number) => {
    st.sleeps.push(ms)
  }

  const work = (between?: () => void) => premarketWork(f.env, T, {
    dispatchSinglePlan: async () => {
      st.dispatches += 1
      between?.()
      st.acct = await captureL4AccountContext(f.env, SIGNAL_DATE)
      if ((st.acct as any).risk_data_unavailable) throw new Error('premarket_wait:l4_completion')
      st.planId = await seedBuyAndSellL4Plan(f, {
        buyWeight: st.acct.risk_limits.buys_halted ? 0 : 0.2,
        buysHalted: Boolean(st.acct.risk_limits.buys_halted),
      })
      return st.planId
    },
    recoverPaperMorningSetup: async () => {
      if (latestPendingRun(f)?.status === 'halted') return 'preserved_existing_decision'
      const buy = !st.acct.risk_limits.buys_halted
      await replacePendingBuyState(f.env, {
        tradeDate: T,
        sourceRecoDate: SIGNAL_DATE,
        status: buy ? 'ready' : 'empty',
        debateStatus: 'skipped',
        pendingBuys: buy
          ? [{ symbol: '2330', name: 'a', signal: 'BUY', confidence: 0.8, ml_entry_price: 1000, reason: 't', watch_points: ['l4_plan:' + st.planId], debate_verdict: 'l4_distribution', risk_pct: 0 } as any]
          : [],
      })
      return 'preserved_existing_decision'
    },
  })

  const step = async <R>(hm: string, fn: () => Promise<R>): Promise<{ ok?: R; err?: string }> => {
    f.ports.nowMs = at(hm)
    const r = await withPaperExecutionScope(f.ports, async () => {
      try {
        return { ok: await fn() }
      } catch (e) {
        return { err: String(e) }
      }
    })
    st.alerts.push(...r.notifications.filter((n) => n.channel === 'discord').map((n) => `${hm} ${n.message}`))
    return r.result
  }

  const alloc = (hm: string, between?: () => void) =>
    step(hm, () => work(between)('allocate', { signal_date: SIGNAL_DATE, context_hash: 'a'.repeat(64) }, async () => {}))
  const pub = (hm: string) =>
    step(hm, () => work()('publish:0', { signal_date: SIGNAL_DATE, context_hash: 'a'.repeat(64), plan_id: st.planId }, async () => {}))

  const final = async () => {
    let plan: any = null
    try {
      plan = (await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env, undefined, T))).result
    } catch {
      plan = null
    }
    const snap = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, T, { allowFallbackRecent: false }))).result
    const buy = plan
      ? (await withPaperExecutionScope(f.ports, async () => l4TargetExecutionDecision({
          plan,
          symbol: '2330',
          holdings: [{ symbol: '2317', shares: 1000, avgCost: 190, lastPrice: 200 } as any],
          nav: 1e6,
          cash: 8e5,
          dailyRemaining: 1e6,
          riskExposureCap: 0.8,
          nameCap: 0.25,
          maxPositions: 5,
          hardVeto: false,
          feeRate: 0.001425,
          minCommission: 20,
          minPositionValue: 30000,
          hardNameCap: 0.25,
        }))).result
      : null
    const haltRun = await readPremarketRestrictionsHaltRun(f.env, T)
    const home = publicMarketRisk(
      (await withPaperExecutionScope(f.ports, () => attachPremarketStatusIfDegraded(f.env, { date: SIGNAL_DATE, risk_level: 'green' }))).result,
    ) as any
    return {
      w: plan?.execution_review?.weights as Record<string, number> | undefined,
      pending: snap.meta?.status as string | undefined,
      pendingError: snap.meta?.error_message as string | undefined,
      items: snap.pendingBuys.length,
      buy: buy?.action,
      halt: Boolean(haltRun),
      homepageBadge: home.premarketStatus?.restrictions_halt_label ?? null,
      alerts: st.alerts.filter((a) => a.includes('盤前停買')).length,
      allAlerts: st.alerts.length,
    }
  }

  return { f, st, alloc, pub, final, step }
}

test('CRX S1: unreadable at 08:20 waits with 0 sleeps, recovers at 08:22 -> normal buys', async () => {
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    const a = await w.alloc('08:20')
    assert.match(String(a.err), /premarket_wait:trading_restrictions_unavailable/)
    assert.deepEqual(w.st.sleeps, [], 'before deadline must not sleep 3x5s')
    w.f.sqls.market.exec(FIX)
    const a2 = await w.alloc('08:22')
    assert.equal(a2.err, undefined)
    const p = await w.pub('08:23')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'ready')
    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0.2 })
    assert.equal(res.pending, 'ready')
    assert.equal(res.items, 1)
    assert.equal(res.buy, 'buy')
    assert.equal(res.halt, false)
    assert.equal(res.homepageBadge, null)
    assert.equal(res.alerts, 0)
  } finally {
    w.f.close()
  }
})

test('CRX S2: unreadable all day -> waits before 08:30, then 3x5s retries past 08:30, persists D1 halted, 0 buys, sells intact, 1 alert', async () => {
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    assert.match(String((await w.alloc('08:20')).err), /premarket_wait:trading_restrictions_unavailable/)
    assert.match(String((await w.alloc('08:26')).err), /premarket_wait:trading_restrictions_unavailable/)
    assert.deepEqual(w.st.sleeps, [])

    const a3 = await w.alloc('08:31')
    assert.equal(a3.err, undefined)
    assert.deepEqual(w.st.sleeps, [PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS, PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS])
    const p = await w.pub('08:33')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')
    await w.pub('08:35')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.pendingError, PREMARKET_RESTRICTIONS_HALT_REASON)
    assert.equal(res.items, 0)
    assert.equal(res.buy, 'skip')
    assert.equal(res.halt, true)
    assert.equal(res.homepageBadge, PREMARKET_RESTRICTIONS_HALT_LABEL)
    assert.equal(res.alerts, 1)
  } finally {
    w.f.close()
  }
})

test('CRX S2b: L4 OK at 08:25, list dies before 08:31 finalize -> finalize persists D1 halted + seals 0 buys, ignores 08:33 recovery', async () => {
  const w = await createWorld()
  try {
    assert.equal((await w.alloc('08:25')).err, undefined)
    w.f.sqls.market.exec(BREAK)
    const p = await w.pub('08:31')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')
    assert.deepEqual(w.st.sleeps, [PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS, PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS])
    w.f.sqls.market.exec(FIX)
    const q = await w.pub('08:33')
    assert.equal((q.ok as any)?.receipt?.pending_status, 'halted')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.items, 0)
    assert.equal(res.buy, 'skip')
    assert.equal(res.halt, true)
    assert.equal(res.homepageBadge, PREMARKET_RESTRICTIONS_HALT_LABEL)
    assert.equal(res.alerts, 1)
  } finally {
    w.f.close()
  }
})

test('CRX S3: list recovers between 08:31 pre-dispatch and L4 read -> D1 halted persists, new buys stay 0, 1 alert', async () => {
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    const a = await w.alloc('08:31', () => w.f.sqls.market.exec(FIX))
    assert.equal(a.err, undefined)
    assert.equal(w.st.acct?.risk_limits?.buys_halted, true, 'L4 account read must read D1 pending_buy_runs halted even after list recovery')
    const p = await w.pub('08:33')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.items, 0)
    assert.equal(res.buy, 'skip')
    assert.equal(res.halt, true)
    assert.equal(res.homepageBadge, PREMARKET_RESTRICTIONS_HALT_LABEL)
    assert.equal(res.alerts, 1)
  } finally {
    w.f.close()
  }
})

test('CRX S4a (SA #2): pre-dispatch D1 halted write fails -> waits without alerting or dispatching; succeeds on retry and keeps 0 buys', async () => {
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    const db = w.f.env.PAPER_DB
    const origPrepare = db.prepare
    let failInsert = true
    db.prepare = (q: string) => {
      if (failInsert && /INSERT INTO pending_buy_runs/.test(q)) throw new Error('D1 overloaded')
      return origPrepare(q)
    }

    const failedAlloc = await w.alloc('08:31', () => w.f.sqls.market.exec(FIX))
    assert.match(String(failedAlloc.err), /premarket_wait:trading_restrictions_halt_persist_failed:D1 overloaded/)
    assert.equal(w.st.dispatches, 0, 'must NOT dispatch L4 when D1 halt write fails')
    assert.equal(w.st.alerts.filter((a) => a.includes('盤前停買')).length, 0, 'must NOT send halt alert before D1 write succeeds')
    assert.equal(await readPremarketRestrictionsHaltRun(w.f.env, T), null)

    // D1 recovers -> next round writes D1 halted FIRST, then alerts once and dispatches; even if list recovers right after pre-dispatch, buys stay 0.
    failInsert = false
    const okAlloc = await w.alloc('08:33', () => w.f.sqls.market.exec(FIX))
    assert.equal(okAlloc.err, undefined)
    assert.equal(w.st.dispatches, 1)
    const p = await w.pub('08:34')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.items, 0)
    assert.equal(res.buy, 'skip')
    assert.equal(res.halt, true)
    assert.equal(res.alerts, 1)
  } finally {
    w.f.close()
  }
})

test('CRX S4b/S5/S5b (SA #1): stale KV negative-cache null and KV alert-put failures never bypass D1 pending_buy_runs halt', async () => {
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    const origGet = w.f.env.KV.get
    const origPut = w.f.env.KV.put
    // Simulate KV returning stale null for every paper:* key and failing alert dedup put.
    w.f.env.KV.get = async (k: string, t?: string) => (k.startsWith('paper:') ? null : origGet(k, t))
    w.f.env.KV.put = async (k: string, v: string) => {
      if (k.startsWith('paper:alert:')) throw new Error('KV PUT failed: 429')
      return origPut(k, v)
    }

    const a = await w.alloc('08:31', () => w.f.sqls.market.exec(FIX))
    assert.equal(a.err, undefined)
    const p = await w.pub('08:32')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.items, 0)
    assert.equal(res.buy, 'skip')
    assert.equal(res.halt, true)
    assert.equal(res.homepageBadge, PREMARKET_RESTRICTIONS_HALT_LABEL)
  } finally {
    w.f.close()
  }
})

test('CRX S6: alert dedup KV unreadable -> best-effort alerts without breaking D1 halt or sealing', async () => {
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    const origGet = w.f.env.KV.get
    w.f.env.KV.get = async (k: string, t?: string) => {
      if (k.startsWith('paper:')) throw new Error('KV GET failed')
      return origGet(k, t)
    }
    assert.equal((await w.alloc('08:31')).err, undefined)
    const p = await w.pub('08:33')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.items, 0)
    assert.equal(res.halt, true)
    assert.ok(res.alerts >= 1, 'best-effort alert still sent when dedup KV throws')
  } finally {
    w.f.close()
  }
})

test('CRX S7 & S7b (SA #2 & CR 必修 #2): finalize D1 halted write fails -> never swallowed, old run intact, no premature seal, retry succeeds cleanly', async () => {
  const w = await createWorld()
  try {
    assert.equal((await w.alloc('08:25')).err, undefined)
    w.f.sqls.market.exec(BREAK)
    const db = w.f.env.PAPER_DB
    const origPrepare = db.prepare
    let failInsert = true
    db.prepare = (q: string) => {
      if (failInsert && /INSERT INTO pending_buy_runs/.test(q)) throw new Error('D1 overloaded')
      return origPrepare(q)
    }

    const p = await w.pub('08:31')
    assert.match(String(p.err), /premarket_wait:trading_restrictions_halt_persist_failed:D1 overloaded/)

    // Mid-state: old ready run MUST NOT be superseded, plan MUST NOT be prematurely sealed, 0 halt alerts sent!
    const mid = await w.final()
    assert.equal(mid.w, undefined, 'daily plan must NOT be sealed before halted pending_buy_runs commits')
    assert.equal(mid.pending, 'ready', 'old active pending_buy_runs row must stay intact on failed INSERT')
    assert.equal(mid.items, 1)
    assert.equal(mid.alerts, 0, 'must NOT alert before halted run commits')

    // S7b: Intraday check before retry sees daily_plan_not_finalized, NEVER daily_plan_pending_reference_mismatch.
    failInsert = false
    w.f.kvs.set('trading:config', JSON.stringify({ ...w.f.cfg }))
    const intradayBeforeRetry = await w.step('09:30', () => runIntradayCheck(w.f.env))
    assert.doesNotMatch(String(intradayBeforeRetry.err ?? ''), /daily_plan_pending_reference_mismatch/)

    // Retry finalize at 08:33 -> succeeds cleanly, commits D1 halted + seals plan + alerts once!
    const q = await w.pub('08:33')
    assert.equal(q.err, undefined)
    assert.equal((q.ok as any)?.receipt?.pending_status, 'halted')

    const end = await w.final()
    assert.deepEqual(end.w, { '2317': 0, '2330': 0 })
    assert.equal(end.pending, 'halted')
    assert.equal(end.pendingError, PREMARKET_RESTRICTIONS_HALT_REASON)
    assert.equal(end.items, 0)
    assert.equal(end.buy, 'skip')
    assert.equal(end.halt, true)
    assert.equal(end.homepageBadge, PREMARKET_RESTRICTIONS_HALT_LABEL)
    assert.equal(end.alerts, 1)
  } finally {
    w.f.close()
  }
})

test('CRX S8 (SA #4): late account read failure after a normal finalize never flips today to halted or sends halt alert', async () => {
  const w = await createWorld()
  try {
    assert.equal((await w.alloc('08:25')).err, undefined)
    const p = await w.pub('08:27')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'ready')
    w.f.sqls.market.exec(BREAK)

    // 08:50 (premarket post-finalize): captureL4AccountContext completes without mutating state or sending any alert.
    const c = await w.step('08:50', () => captureL4AccountContext(w.f.env, SIGNAL_DATE))
    assert.equal(c.err, undefined)
    assert.equal((c.ok as any)?.risk_data_unavailable, true)
    assert.deepEqual((c.ok as any)?.risk_unavailable_layers, ['trading_restrictions'])
    assert.deepEqual(w.st.sleeps, [], 'already finalized day must not sleep 3x5s on ad-hoc account read')

    // 10:00 (intraday post-finalize): even when intraday quote fetch fails, state & alerts stay untouched.
    await w.step('10:00', () => captureL4AccountContext(w.f.env, SIGNAL_DATE))

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0.2 })
    assert.equal(res.pending, 'ready')
    assert.equal(res.items, 1)
    assert.equal(res.buy, 'buy')
    assert.equal(res.halt, false)
    assert.equal(res.homepageBadge, null)
    assert.equal(res.alerts, 0)
    assert.equal(res.allAlerts, 0)
  } finally {
    w.f.close()
  }
})

test('CRX S8b (SA #1 read-only L4): stray/candidate account read failing at 08:31 between L4 and finalize never mutates official flow', async () => {
  const w = await createWorld()
  try {
    assert.equal((await w.alloc('08:30')).err, undefined)
    w.f.sqls.market.exec(BREAK)
    const stray = await w.step('08:31', () => captureL4AccountContext(w.f.env, SIGNAL_DATE))
    assert.equal(stray.ok?.risk_limits?.buys_halted, true)
    assert.equal((stray.ok as any)?.risk_data_unavailable, undefined)
    assert.equal(await readPremarketRestrictionsHaltRun(w.f.env, T), null, 'L4 account read must be read-only (no D1 write)')
    assert.equal(w.st.alerts.length, 0, 'L4 account read must be read-only (no Discord alert)')

    w.f.sqls.market.exec(FIX)
    const p = await w.pub('08:33')
    assert.equal((p.ok as any)?.receipt?.pending_status, 'ready')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0.2 })
    assert.equal(res.pending, 'ready')
    assert.equal(res.items, 1)
    assert.equal(res.buy, 'buy')
    assert.equal(res.halt, false)
    assert.equal(res.homepageBadge, null)
    assert.equal(res.alerts, 0)
  } finally {
    w.f.close()
  }
})

test('CRX S8c (CR 必修 #1): official L4 read fails past deadline (read-only), list recovers before finalize -> finalize detects buys_halted plan, persists D1 halted + alerts once', async () => {
  const w = await createWorld()
  try {
    // Pre-dispatch at 08:31 sees healthy list; list breaks right before official L4 read inside dispatchSinglePlan!
    const a = await w.alloc('08:31', () => w.f.sqls.market.exec(BREAK))
    assert.equal(a.err, undefined)
    assert.equal(w.st.acct?.risk_limits?.buys_halted, true)
    assert.equal(await readPremarketRestrictionsHaltRun(w.f.env, T), null, 'L4 read stays read-only before finalize')
    assert.equal(w.st.alerts.filter((m) => m.includes('盤前停買')).length, 0, 'L4 read does not alert')

    // List recovers BEFORE finalize at 08:33 -> finalize inspects plan.forbidden_buy_reasons (`buys_halted`), persists D1 halted + alerts once!
    w.f.sqls.market.exec(FIX)
    const p = await w.pub('08:33')
    assert.equal(p.err, undefined)
    assert.equal((p.ok as any)?.receipt?.pending_status, 'halted')

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.pendingError, PREMARKET_RESTRICTIONS_HALT_REASON)
    assert.equal(res.items, 0)
    assert.equal(res.halt, true)
    assert.equal(res.homepageBadge, PREMARKET_RESTRICTIONS_HALT_LABEL)
    assert.equal(res.alerts, 1)
  } finally {
    w.f.close()
  }
})

test('CRX S9: swap/rotation gate waits when replacement buy was zeroed by restriction deadline halt', async () => {
  const w = await createWorld()
  try {
    assert.equal((await w.alloc('08:25')).err, undefined)
    w.f.sqls.market.exec(BREAK)
    assert.equal((await w.pub('08:31')).err, undefined)
    w.f.sqls.market.exec(FIX)

    const plan = (await withPaperExecutionScope(w.f.ports, () => readL4ExecutionPlan(w.f.env, undefined, T))).result as any
    plan.sealed_execution = {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '2317': {
          mode: 'selected_ready_or_filled',
          expiry: 'retain_until_next_seal',
          credits: [{ symbol: '2330', credit_start: 0, credit_end: 200000 }],
        },
      },
    }
    w.f.ports.nowMs = at('09:30')
    const g = (await withPaperExecutionScope(w.f.ports, () => checkL4RotationGate(w.f.env, {
      plan,
      symbol: '2317',
      reduceShares: 1000,
      positions: [{ symbol: '2317', shares: 1000, entry_date: '2026-09-01' }],
      prices: new Map([['2317', 200], ['2330', 1000]]),
      nav: 1e6,
      cfg: w.f.cfg,
      risk: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
    }))).result as any
    assert.equal(g.satisfied, false)
    assert.equal(g.coverage, 0)
    assert.equal(g.reason, 'sealed_selected_entry_readiness')
    assert.equal(g.evidence?.['2330']?.skip_stage, 'no_pending_candidate')
  } finally {
    w.f.close()
  }
})

test('CRX S10: Discord webhook failure does not burn dedup; next checkpoint delivers alert once and repeat sends 0 extra', async () => {
  // Part A: real fetch HTTP 500 & network throw (outside paperExecutionScope notification capture) must NOT burn dedup key.
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  const dedupKey = `paper:alert:premarket_restrictions_deadline_halt:${T}`
  let webhookCalls = 0
  let mode: 'http500' | 'throw' | 'ok' = 'http500'
  globalThis.fetch = (async () => {
    webhookCalls += 1
    if (mode === 'http500') return new Response('webhook error', { status: 500 })
    if (mode === 'throw') throw new Error('network reset')
    return new Response(null, { status: 204 })
  }) as typeof fetch
  try {
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/deadline-hook'
    const r1 = await notifyPremarketRestrictionsDeadlineHalt(f.env, {
      date: T,
      deadlineTw: '08:30',
      caller: 'premarket_pre_dispatch',
      reason: 'd1_down',
      completeness: 'DEGRADED_KV_FALLBACK',
    })
    assert.equal(r1.alerted, false)
    assert.equal(webhookCalls, 1)
    assert.equal(f.kvs.has(dedupKey), false, 'HTTP 500 must NOT burn deadline-halt dedup key')

    mode = 'throw'
    const r2 = await notifyPremarketRestrictionsDeadlineHalt(f.env, {
      date: T,
      deadlineTw: '08:30',
      caller: 'premarket_pre_dispatch',
      reason: 'd1_down',
      completeness: 'DEGRADED_KV_FALLBACK',
    })
    assert.equal(r2.alerted, false)
    assert.equal(webhookCalls, 2)
    assert.equal(f.kvs.has(dedupKey), false, 'network throw must NOT burn deadline-halt dedup key')

    mode = 'ok'
    const r3 = await notifyPremarketRestrictionsDeadlineHalt(f.env, {
      date: T,
      deadlineTw: '08:30',
      caller: 'premarket_single_plan',
      reason: 'd1_down',
      completeness: 'DEGRADED_KV_FALLBACK',
    })
    assert.equal(r3.alerted, true)
    assert.equal(webhookCalls, 3)
    assert.equal(f.kvs.has(dedupKey), true, 'HTTP 204 must record dedup key')

    const r4 = await notifyPremarketRestrictionsDeadlineHalt(f.env, {
      date: T,
      deadlineTw: '08:30',
      caller: 'premarket_single_plan',
      reason: 'd1_down',
      completeness: 'DEGRADED_KV_FALLBACK',
    })
    assert.equal(r4.alerted, false)
    assert.equal(webhookCalls, 3, 'deduped repeat must make 0 extra webhook calls')
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }

  // Part B: end-to-end checkpoint retry — if 08:31 alloc left dedup unset (simulating failed delivery),
  // 08:33 pub retries & delivers once, and 08:35 repeat sends 0 extra.
  const w = await createWorld()
  try {
    w.f.sqls.market.exec(BREAK)
    assert.equal((await w.alloc('08:31')).err, undefined)
    // Simulate undelivered 08:31 alert by clearing captured alert & dedup key.
    w.st.alerts.length = 0
    w.f.kvs.delete(dedupKey)

    assert.equal((await w.pub('08:33')).err, undefined)
    assert.equal((await w.pub('08:35')).err, undefined)

    const res = await w.final()
    assert.deepEqual(res.w, { '2317': 0, '2330': 0 })
    assert.equal(res.pending, 'halted')
    assert.equal(res.halt, true)
    assert.equal(res.alerts, 1, 'alert must be retried on pub and delivered exactly once')
    assert.equal(w.f.kvs.has(dedupKey), true)
  } finally {
    w.f.close()
  }
})

test('SA #3: past deadline retries 3 reads (5s apart); recovery on attempt 2 or 3 proceeds normally without halting', async () => {
  for (const recoverOnAttempt of [2, 3] as const) {
    const w = await createWorld()
    try {
      w.f.sqls.market.exec(BREAK)
      let sleepsSeen = 0
      w.f.ports.sleep = async (ms: number) => {
        w.st.sleeps.push(ms)
        sleepsSeen += 1
        // Attempt 1 failed before first sleep; sleep #1 precedes attempt 2, sleep #2 precedes attempt 3.
        if (sleepsSeen === recoverOnAttempt - 1) {
          w.f.sqls.market.exec(FIX)
        }
      }

      const a = await w.alloc('08:31')
      assert.equal(a.err, undefined, `recovering on attempt ${recoverOnAttempt} must succeed`)
      assert.deepEqual(
        w.st.sleeps,
        Array(recoverOnAttempt - 1).fill(PREMARKET_RESTRICTIONS_DEADLINE_RETRY_DELAY_MS),
        `expected ${recoverOnAttempt - 1} sleeps of 5000ms`,
      )
      const p = await w.pub('08:33')
      assert.equal((p.ok as any)?.receipt?.pending_status, 'ready')

      const res = await w.final()
      assert.deepEqual(res.w, { '2317': 0, '2330': 0.2 }, `recovering on attempt ${recoverOnAttempt} must keep normal buys`)
      assert.equal(res.pending, 'ready')
      assert.equal(res.items, 1)
      assert.equal(res.halt, false)
      assert.equal(res.alerts, 0)
    } finally {
      w.f.close()
    }
  }
})

test('Mutation guard: setupMorningPendingBuys stays halted on D1 restriction halt even after restriction list recovers', async () => {
  const w = await createWorld()
  try {
    w.f.kvs.set('trading:config', JSON.stringify(w.f.cfg))
    const regimeState = JSON.parse(w.f.kvs.get('market_regime_state')!)
    w.f.sqls.core.prepare(`
      INSERT INTO daily_recommendations (
        date, rank, stock_id, symbol, name, score, signal, confidence, current_price, reason,
        score_components, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, alpha_allocation
      ) VALUES (
        ?, 1, 1, '2330', '台積電', 80, 'BUY', 0.8, 1000, 'test',
        '{"schema_version":"score_v2","finalScore":80,"components":{"mlEdge":80,"chipFlow":70,"technicalStructure":75}}',
        1, 1, 1, ?
      )
    `).run(SIGNAL_DATE, JSON.stringify({
      selected: true,
      engine: 'sparse_tangent_inverse_risk',
      allocation_weight: 0.2,
      hmm_lineage: hmmLineage(regimeState),
    }))

    // Pre-dispatch writes D1 halted at 08:31, then restriction list recovers before direct setupMorningPendingBuys runs.
    w.f.sqls.market.exec(BREAK)
    assert.equal((await w.alloc('08:31', () => w.f.sqls.market.exec(FIX))).err, undefined)
    assert.equal(latestPendingRun(w.f)?.status, 'halted')

    await w.step('08:33', () => setupMorningPendingBuys(w.f.env))
    const run = latestPendingRun(w.f)
    assert.equal(run?.status, 'halted', 'setupMorningPendingBuys must preserve D1 restriction halt even after list recovery')
    assert.equal(run?.error_message, PREMARKET_RESTRICTIONS_HALT_REASON)
    assert.equal(run?.candidate_count, 0)
  } finally {
    w.f.close()
  }
})

test('CR r6 必修 1 (X1): two concurrent replacePendingBuyState writers never mutually supersede each other', async () => {
  const f = l4NativeFixture()
  const buyItem = (symbol: string) => ({
    symbol,
    name: symbol,
    signal: 'BUY' as const,
    confidence: 0.8,
    ml_entry_price: 1000,
    reason: 'test',
    watch_points: ['l4_plan:p'],
    debate_verdict: 'l4_distribution',
    risk_pct: 0,
  })
  const makeArgs = (list: ReturnType<typeof buyItem>[]) => ({
    tradeDate: T,
    sourceRecoDate: SIGNAL_DATE,
    status: 'ready' as const,
    debateStatus: 'skipped' as const,
    pendingBuys: list,
  })
  try {
    await replacePendingBuyState(f.env, makeArgs([buyItem('1101')]))
    // Interleave every D1 statement across the two concurrent writers as happens over network I/O.
    const db = f.env.PAPER_DB
    const origPrepare = db.prepare.bind(db)
    db.prepare = (q: string) => {
      const stmt = origPrepare(q)
      const wrap = (st: any): any => ({
        ...st,
        bind: (...a: any[]) => wrap(st.bind(...a)),
        first: async (...a: any[]) => {
          await new Promise((r) => setTimeout(r, 1))
          return st.first(...a)
        },
        run: async () => {
          await new Promise((r) => setTimeout(r, 1))
          return st.run()
        },
        all: async () => {
          await new Promise((r) => setTimeout(r, 1))
          return st.all()
        },
      })
      return wrap(stmt)
    }
    const results = await Promise.allSettled([
      replacePendingBuyState(f.env, makeArgs([buyItem('2330')])),
      replacePendingBuyState(f.env, makeArgs([buyItem('2330'), buyItem('2317')])),
    ])
    assert.equal(results.every((r) => r.status === 'fulfilled'), true)
    const runIdA = (results[0] as PromiseFulfilledResult<number | null>).value
    const runIdB = (results[1] as PromiseFulfilledResult<number | null>).value
    assert.ok(runIdA != null && runIdB != null && runIdA !== runIdB)
    const newestId = Math.max(runIdA, runIdB)
    const expectedSymbols = newestId === runIdB ? ['2317', '2330'] : ['2330']
    const snap = await loadPendingBuySnapshot(f.env, T, { allowFallbackRecent: false })
    assert.equal(snap.source, 'd1', 'newest concurrent writer must remain active in D1, never superseded by older writer')
    assert.equal(snap.meta?.run_id, newestId)
    assert.deepEqual(snap.pendingBuys.map((p) => p.symbol).sort(), expectedSymbols)
  } finally {
    f.close()
  }
})
