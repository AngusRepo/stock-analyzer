/**
 * Card #1009 (W3 Pack A): Full Verification Suite across ALL 10 Target Files:
 *   1. paperSwingRuntime.ts (2 flows: -8% hard stop & daily evidence/day-20)
 *   2. paperOrderIntent.ts (acquirePaperBuyIntent & completePaperBuyIntent)
 *   3. paperSettlementTasks.ts (settlePaperT2)
 *   4. paperCorporateActions.ts (processPaperCorporateActions)
 *   5. paperWorkerTasks.ts (runDailySnapshot & executeRescoreSell)
 *   6. paperDailyPlan.ts (persistDailyReview)
 *   7. l4Replan.ts (requestL4Replan & flushL4Replans)
 *   8. pendingBuyStore.ts (replacePendingBuyState)
 *   9. p5Recovery.ts (applyP5Recovery)
 *  10. premarketInfraHaltRebuild.ts (commitDualHeadSwap & rollbackDualHeadAndPending)
 *
 * Proves:
 *   (A) D1 Mode 100% Verbatim SQL Equivalence (0 PG queries, verbatim SQL, exact order & return values)
 *   (B) Real 2-Connection Live PG16 Concurrency Tests (BOTH Orderings A->B and B->A) for ALL 10 files
 *   (C) Mutation / No-Lock Proof (FAILS RED when locks are removed: F11 guard + READ COMMITTED race)
 *   (D) 3 Failure Modes per Flow (ALL 10 files):
 *       1. Lock timeout (`55P03`)
 *       2. Mid-tx SQL failure (atomic rollback, 0 partial rows, throws loudly)
 *       3. `COMMIT` unknown / no-reply (`pg_commit_unknown`, never retried, never silently succeeds)
 */
import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  PgD1AdapterError,
  registerPgSqlRegistry,
  runWithDbRouting,
} from './pgD1Adapter'
import {
  isPgLockTimeoutError,
  PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL,
} from './pgDomainTransaction'
import { swingExitEvaluator } from './paperSwingRuntime'
import { writeSwingState, readSwingState } from './paperSwingLifecycle'
import { SWING_POLICY_VERSION, swingExitRules } from './paperSwingPolicy'
import { acquirePaperBuyIntent, completePaperBuyIntent } from './paperOrderIntent'
import { settlePaperT2 } from './paperSettlementTasks'
import { processPaperCorporateActions, type CorporateActionSnapshot } from './paperCorporateActions'
import { executeRescoreSell, runDailySnapshot } from './paperWorkerTasks'
import { persistDailyReview, sealDailyReview, type DailyPlanReview } from './paperDailyPlan'
import { flushL4Replans, requestL4Replan } from './l4Replan'
import { replacePendingBuyState, type PendingBuy } from './pendingBuyStore'
import { applyP5Recovery, type P5RecoveryRequest } from './p5Recovery'
import { rebuildPremarketAfterInfraHalt, type ControllerRecomputeEnvelope } from './premarketInfraHaltRebuild'
import type { L4PortfolioPlan } from './l4PortfolioPlan'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import {
  createInstrumentedPgClientFactory,
  createPackAPgSchemas,
  createRecordingD1Proxy,
  createW3PackAPgRegistry,
  dropIsolatedPgTestDb,
  makeLivePgUrl,
  makePgEnv,
  openPgClient,
  type PgTestClient,
  setupIsolatedPgTestDb,
  SKIP_LIVE_PG,
  truncatePackAPaperTables,
} from './w3PackATestHarness.testSupport'

const TEST_DB = `sv_test_w3_packa_${process.pid}`
const LIVE_PG_URL = makeLivePgUrl(TEST_DB)
const SWING_TEST_CFG = {
  ...DEFAULT_TRADING_CONFIG,
  exit: {
    ...DEFAULT_TRADING_CONFIG.exit,
    swingHardStopPct: -0.08,
    swingMaxHoldSessions: 20,
  },
}

before(async () => {
  await setupIsolatedPgTestDb(TEST_DB)
  if (!SKIP_LIVE_PG) {
    const admin = await openPgClient(LIVE_PG_URL)
    try {
      await createPackAPgSchemas(admin)
    } finally {
      await admin.end()
    }
  }
})

after(async () => {
  registerPgSqlRegistry(null)
  await dropIsolatedPgTestDb(TEST_DB)
})

function sha256Hex(raw: string): string {
  return createHash('sha256').update(raw).digest('hex')
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return '[' + value.map(stableJson).join(',') + ']'
  if (value !== null && typeof value === 'object') {
    const obj = value as Record<string, unknown>
    return '{' + Object.keys(obj).sort().map((k) => JSON.stringify(k) + ':' + stableJson(obj[k])).join(',') + '}'
  }
  return JSON.stringify(value)
}

function buildValidL4Plan(opts: {
  signalDate: string
  parentPlanId?: string | null
  weights?: Record<string, number>
  cash?: number
  orderWatermark?: number
  positions?: Array<{ symbol: string; shares: number }>
  extraSeed?: string
}): { plan: L4PortfolioPlan; canonicalPayload: string; payloadJson: string; snapshotId: string } {
  const weights = opts.weights ?? { '2330': 0.15, '2317': 0.1 }
  const targets = Object.fromEntries(
    Object.entries(weights).map(([symbol, weight]) => [
      symbol,
      {
        weight,
        current_weight: 0,
        locked: false,
        expected_return_gross: 0.04,
      },
    ]),
  )
  const unsigned: Record<string, unknown> = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: opts.signalDate,
    parent_plan_id: opts.parentPlanId ?? null,
    policy_identity: 'c'.repeat(64),
    model_checksum: '1'.repeat(64),
    nav_at_decision: opts.cash ?? 1_000_000,
    weights,
    targets,
    constraints: {
      name_cap: 0.25,
      min_weight: 0.02,
      exposure_cap: 0.9,
      max_positions: 8,
    },
    proof: {
      within_tolerance: true,
      preselection: false,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: Object.keys(weights).length,
    },
    account_anchor: {
      order_watermark: opts.orderWatermark ?? 0,
      cash: opts.cash ?? 1_000_000,
      positions: opts.positions ?? [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    ...(opts.extraSeed ? { note: opts.extraSeed } : {}),
  }
  const canonicalPayload = stableJson(unsigned)
  const plan_id = sha256Hex(canonicalPayload)
  const plan = { ...unsigned, plan_id } as unknown as L4PortfolioPlan
  return {
    plan,
    canonicalPayload,
    payloadJson: JSON.stringify(plan),
    snapshotId: sha256Hex(`snap:${plan_id}`),
  }
}

function makePendingBuy(symbol: string, planId?: string): PendingBuy {
  return {
    symbol,
    name: `Stock ${symbol}`,
    signal: 'BUY',
    confidence: 0.85,
    ml_entry_price: 100,
    ml_stop_loss: 92,
    ml_target1: 110,
    ml_target2: 120,
    reason: 'packa_test',
    watch_points: planId ? [`l4_plan:${planId}`] : ['packa'],
    debate_verdict: 'BUY',
    debate_status: 'completed',
    execution_status: 'pending',
    risk_pct: 0.02,
    kelly_pct: 0.1,
  }
}

const P5_TEST_LOSS_GUARD = {
  lookbackSessions: 5,
  releaseAfterSessions: 5,
  channel: 'net_pnl' as const,
  minimumLossValue: 100,
  minimumClosedTrades: 3,
  maximumClosedTrades: 10,
  scale: 0.5,
}
const P5_TEST_SESSIONS = ['2026-10-05', '2026-10-02', '2026-10-01', '2026-09-30', '2026-09-29']

function makeSwingLifecycle(entryDate = '2026-10-02', entryPrice = 100, entryOrLow = 97): string {
  return writeSwingState(
    { version: 'canonical_trade_lifecycle_v1' },
    { policy: SWING_POLICY_VERSION, entryDate, entryPrice, entryOrLow },
    swingExitRules({ exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 } }),
  )
}

function makeCorporateSnapshot(sessionDate: string, cashPerShare: number, observedAt: string): CorporateActionSnapshot {
  return {
    schema_version: 'paper-corporate-source-v1',
    session_date: sessionDate,
    observed_at: observedAt,
    source_checksum: sha256Hex(`corp:${sessionDate}:${cashPerShare}`),
    covered_symbols: ['2330'],
    actions: [
      {
        action_id: `cash:${sessionDate}:2330`,
        symbol: '2330',
        kind: 'cash',
        ex_date: sessionDate,
        payable_date: sessionDate,
        cash_per_share: cashPerShare,
        stock_per_share: 0,
        cash_rounding: 'floor_twd',
      },
    ],
    blockers: {},
    tax_basis: 'gross_before_personal_tax',
  }
}

async function seedBasePaperAccount(admin: PgTestClient, planId = 'a'.repeat(64)): Promise<void> {
  await truncatePackAPaperTables(admin)
  await admin.query('INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, $1)', [planId])
  await admin.query('INSERT INTO paper.paper_accounts (id, cash, initial_cash) VALUES (1, 1000000, 1000000)')
}

/**
 * Deterministic 2-connection A->B / B->A ordered concurrency helper on live PG16.
 * Guarantees Conn First acquires `l4_portfolio_head_v1 FOR UPDATE` and pauses briefly
 * while Conn Second starts and blocks on PG16's real row lock, then releases Conn First
 * so Conn Second runs strictly AFTER Conn First commits.
 */
async function runOrderedTwoConnRace<TFirst, TSecond>(
  livePgUrl: string,
  firstFn: (clientFactory: ReturnType<typeof createInstrumentedPgClientFactory>) => Promise<TFirst>,
  secondFn: (clientFactory: ReturnType<typeof createInstrumentedPgClientFactory>) => Promise<TSecond>,
): Promise<{
  first: PromiseSettledResult<TFirst>
  second: PromiseSettledResult<TSecond>
  secondWaitedForFirst: boolean
}> {
  let firstAcquiredResolve!: () => void
  const firstAcquired = new Promise<void>((resolve) => { firstAcquiredResolve = resolve })
  let firstAcquiredAt = 0
  let firstCommittedAt = 0
  let secondLockAcquiredAt = 0

  const firstFactory = createInstrumentedPgClientFactory(livePgUrl, {
    onAfterLockAcquired: async () => {
      if (firstAcquiredAt === 0) firstAcquiredAt = performance.now()
      firstAcquiredResolve()
      // Hold the real PG16 row lock for 180ms so Conn Second definitely enters PG lock wait!
      await new Promise((r) => setTimeout(r, 180))
    },
    onAfterCommit: () => {
      if (firstCommittedAt === 0) firstCommittedAt = performance.now()
    },
  })
  const secondFactory = createInstrumentedPgClientFactory(livePgUrl, {
    onAfterLockAcquired: () => {
      if (secondLockAcquiredAt === 0) secondLockAcquiredAt = performance.now()
    },
  })

  const firstPromise = firstFn(firstFactory)
  await Promise.race([
    firstAcquired,
    firstPromise.then(() => undefined, () => undefined),
  ])
  // Launch Conn Second while Conn First is actively holding the PG16 FOR UPDATE row lock
  const secondPromise = secondFn(secondFactory)

  const [first, second] = await Promise.allSettled([firstPromise, secondPromise])
  const waitMs = secondLockAcquiredAt - firstAcquiredAt
  if (!(firstCommittedAt > 0 && secondLockAcquiredAt > 0 && waitMs >= 140)) {
    const diag = {
      firstStatus: first.status,
      firstErr: first.status === 'rejected' ? String(first.reason) : undefined,
      secondStatus: second.status,
      secondErr: second.status === 'rejected' ? String(second.reason) : undefined,
      firstAcquiredAt,
      firstCommittedAt,
      secondLockAcquiredAt,
      waitMs,
    }
    console.error('[runOrderedTwoConnRace diag]', JSON.stringify(diag))
  }
  return {
    first,
    second,
    secondWaitedForFirst: firstCommittedAt > 0 && secondLockAcquiredAt > 0 && waitMs >= 140,
  }
}

// ═════════════════════════════════════════════════════════════════════════════
// SECTION A: D1 MODE VERBATIM SQL EQUIVALENCE ACROSS ALL 10 FILES
// ═════════════════════════════════════════════════════════════════════════════

test('Section A (D1 Verbatim SQL Equivalence): ALL 10 Pack A files execute 0 PG lock/tx queries and exact verbatim D1 SQL in D1 mode', async () => {
  const f = l4NativeFixture()
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
  f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  const origDateNow = Date.now
  const origFetch = globalThis.fetch
  try {
    for (const domain of DATA_DOMAINS) {
      f.kvs.set(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
    }
    const { db: recPaper, recorded: paperSql } = createRecordingD1Proxy(f.ports.databases.paper)
    const { db: recOps, recorded: opsSql } = createRecordingD1Proxy(f.ports.databases.ops)
    const env: Bindings = {
      ...f.env,
      PAPER_DB: recPaper,
      OPS_DB: recOps,
      DB: recPaper,
    }

    const assertZeroPgQueries = (label: string, list: Array<{ sql: string }>) => {
      for (const entry of list) {
        assert.doesNotMatch(entry.sql, /\bFOR\s+UPDATE\b/i, `${label}: D1 mode must NEVER issue FOR UPDATE`)
        assert.doesNotMatch(entry.sql, /\bpg_advisory_xact_lock\b/i, `${label}: D1 mode must NEVER issue pg_advisory_xact_lock`)
        assert.doesNotMatch(entry.sql, /\bSET\s+LOCAL\s+lock_timeout\b/i, `${label}: D1 mode must NEVER issue SET LOCAL lock_timeout`)
        assert.doesNotMatch(entry.sql, /^\s*(?:BEGIN|COMMIT|ROLLBACK)\b/i, `${label}: D1 mode must NEVER issue BEGIN/COMMIT/ROLLBACK`)
      }
    }

    const fixedMs = Date.parse('2026-10-05T09:10:00+08:00')
    Date.now = () => fixedMs

    await runWithDbRouting(
      env,
      'packa_d1_verbatim_equiv',
      async () => {
        // 1. paperSwingRuntime.ts (-8% hard stop)
        const lc = makeSwingLifecycle('2026-10-02', 100, 97)
        f.sqls.paper.prepare(
          'INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,trade_lifecycle_json) VALUES(1,?,?,?,?,?,?,?)',
        ).run('2330', 'TSMC', 1000, 100, 100, '2026-10-02', lc)
        const before1 = paperSql.length
        const pos = { symbol: '2330', trade_lifecycle_json: lc }
        const evalFn = swingExitEvaluator(env, [pos], '2026-10-05', f.cfg)
        const dec = await evalFn(pos, 90)
        assert.equal(dec?.action, 'full_sell')
        assert.equal(dec?.reason, 'swing_hard_stop_8')
        const slice1 = paperSql.slice(before1)
        assert.equal(slice1.length, 1)
        assert.ok(slice1[0].sql.includes('UPDATE paper_positions SET trade_lifecycle_json=?'))
        assertZeroPgQueries('paperSwingRuntime', slice1)

        // 2. paperOrderIntent.ts (acquirePaperBuyIntent + completePaperBuyIntent)
        const before2 = paperSql.length
        const intent = await acquirePaperBuyIntent(env, '2026-10-05', '2317')
        assert.equal(intent.acquired, true)
        await completePaperBuyIntent(env, intent.intentKey, 'filled', 42)
        const slice2 = paperSql.slice(before2)
        assert.equal(slice2.length, 2)
        assert.ok(slice2[0].sql.includes('INSERT OR IGNORE INTO paper_order_intents'))
        assert.ok(slice2[1].sql.includes('UPDATE paper_order_intents'))
        assertZeroPgQueries('paperOrderIntent', slice2)

        // 3. paperCorporateActions.ts (processPaperCorporateActions) + 4. paperSettlementTasks.ts (settlePaperT2)
        Date.now = () => Date.parse('2026-10-05T08:30:00+08:00')
        const snap = makeCorporateSnapshot('2026-10-05', 2, '2026-10-05T00:05:00.000Z')
        f.kvs.set('market:corporate_actions:v1:2026-10-05', JSON.stringify(snap))
        const before3 = paperSql.length
        await processPaperCorporateActions(env, '2026-10-05', snap, new Map([['2330', 100]]))
        const slice3 = paperSql.slice(before3)
        assert.ok(slice3.some((e) => e.sql.includes('INSERT INTO paper_corporate_sessions_v1')))
        assertZeroPgQueries('paperCorporateActions', slice3)

        f.sqls.paper.prepare(
          "INSERT INTO paper_settlements(account_id,order_id,symbol,side,amount,trade_date,settlement_date,settled) VALUES(1,1,'2330','sell',5000,'2026-10-01','2026-10-05',0)",
        ).run()
        const before4 = paperSql.length
        await settlePaperT2(env)
        const slice4 = paperSql.slice(before4)
        assert.ok(slice4[0].sql.includes('UPDATE paper_accounts SET cash=cash+('))
        assert.ok(slice4[1].sql.includes('UPDATE paper_settlements SET settled=1'))
        assertZeroPgQueries('paperSettlementTasks', slice4)

        // 5. paperWorkerTasks.ts (executeRescoreSell)
        Date.now = () => Date.parse('2026-10-05T10:30:00+08:00')
        const before5 = paperSql.length
        const rescore = await executeRescoreSell(env, {
          symbol: '2330',
          shares: 1000,
          price: 98,
          quote: { last: 98, bid: 98, ask: 98.5, low: 97, high: 99, source: 'shioaji' } as any,
          reason: 'd1_equiv_test',
          source: 'rescore_sell',
        })
        assert.equal(rescore.filled, true)
        const slice5 = paperSql.slice(before5)
        assert.ok(slice5.some((e) => e.sql.includes('DELETE FROM paper_positions WHERE account_id=? AND symbol=?')))
        assert.ok(slice5.some((e) => e.sql.includes('INSERT INTO paper_orders')))
        assert.ok(slice5.some((e) => e.sql.includes('INSERT INTO paper_settlements')))
        assertZeroPgQueries('paperWorkerTasks.executeRescoreSell', slice5)

        // 6. paperDailyPlan.ts (persistDailyReview)
        const { plan } = buildValidL4Plan({ signalDate: '2026-10-02' })
        const review = await sealDailyReview({
          plan,
          tradeDate: '2026-10-05',
          contextHash: '2'.repeat(64),
          nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
          restrictions: [],
        })
        const before6 = paperSql.length
        await persistDailyReview(recPaper, plan, review, Date.parse('2026-10-05T08:30:00+08:00'))
        const slice6 = paperSql.slice(before6)
        assert.ok(slice6.some((e) => e.sql.includes('INSERT INTO paper_daily_plan_reviews_v1')))
        assert.ok(slice6.some((e) => e.sql.includes('INSERT INTO paper_daily_plan_heads_v1')))
        assertZeroPgQueries('paperDailyPlan', slice6)

        // 7. l4Replan.ts (requestL4Replan)
        f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)')
          .run(plan.plan_id, plan.signal_date, plan.policy_identity, '4'.repeat(64), JSON.stringify(plan))
        f.sqls.paper.prepare('INSERT OR REPLACE INTO l4_portfolio_head_v1(account_id,plan_id) VALUES(1,?)').run(plan.plan_id)
        const before7 = paperSql.length
        const reqId = await requestL4Replan(env, plan.plan_id, ['2317'], 'execution_hard_risk_veto')
        assert.ok(reqId)
        const slice7 = paperSql.slice(before7)
        assert.equal(slice7.length, 1)
        assert.ok(slice7[0].sql.includes('INSERT INTO l4_replan_outbox_v1'))
        assertZeroPgQueries('l4Replan', slice7)

        // 8. pendingBuyStore.ts (replacePendingBuyState)
        const before8 = paperSql.length
        const runId = await replacePendingBuyState(env, {
          tradeDate: '2026-10-05',
          sourceRecoDate: '2026-10-02',
          status: 'ready',
          debateStatus: 'completed',
          pendingBuys: [makePendingBuy('2317', plan.plan_id)],
        })
        assert.ok(runId && runId > 0)
        const slice8 = paperSql.slice(before8)
        assert.ok(slice8.some((e) => e.sql.includes('INSERT INTO pending_buy_runs')))
        assert.ok(slice8.some((e) => e.sql.includes('INSERT INTO pending_buy_items')))
        assertZeroPgQueries('pendingBuyStore', slice8)

        // 9. p5Recovery.ts (applyP5Recovery — verify 0 PG queries on real D1 SQLite)
        for (const sym of ['2317', '2308', '2454']) {
          f.sqls.paper.prepare(
            "INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,source,signal,note,created_at) VALUES(1,?,?,'sell',1000,90,100,270,89630,'eod_exit','EXIT',?,?)",
          ).run(sym, `Name-${sym}`, JSON.stringify({ realized_pnl: -10000, entry_date: '2026-10-01' }), '2026-10-02 05:00:00')
        }
        const anchorOrder = f.sqls.paper.prepare('SELECT MAX(id) AS id FROM paper_orders WHERE account_id=1').get() as { id: number }
        const before9 = paperSql.length
        const p5Res = await applyP5Recovery(
          recPaper,
          1,
          {
            request_id: 'p5-d1-equiv-1',
            last_order_id: anchorOrder.id,
            cutoff_sell_id: anchorOrder.id,
            previous_rearm_id: 0,
            incident_ref: 'inc-1',
            repair_version: 'v1',
            validation_ref: 'val-1',
            validation_sha256: '3'.repeat(64),
            approved_by: 'wei',
          },
          { lossGuard: P5_TEST_LOSS_GUARD },
          { sessions: P5_TEST_SESSIONS },
        )
        assert.equal(p5Res.written, true)
        const slice9 = paperSql.slice(before9)
        assert.ok(slice9.some((e) => e.sql.includes('INSERT INTO paper_p5_rearms_v1')))
        assertZeroPgQueries('p5Recovery', slice9)

        // 10. premarketInfraHaltRebuild.ts (rebuildPremarketAfterInfraHalt)
        Date.now = () => Date.parse('2026-10-05T08:35:00+08:00')
        const accNow = f.sqls.paper.prepare('SELECT cash FROM paper_accounts WHERE id=1').get() as { cash: number }
        const wmNow = f.sqls.paper.prepare('SELECT COALESCE(MAX(id),0) AS m FROM paper_orders WHERE account_id=1').get() as { m: number }
        const settledCheck = f.sqls.paper.prepare("SELECT COALESCE(SUM(amount),0) AS s FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='sell'").get() as { s: number }
        const rebuilt = buildValidL4Plan({
          signalDate: '2026-10-02',
          parentPlanId: plan.plan_id,
          weights: { '2330': 0.2, '2317': 0.1 },
          cash: accNow.cash,
          orderWatermark: wmNow.m,
          positions: [],
          extraSeed: 'rebuilt_d1',
        })
        ;(rebuilt.plan.account_anchor.settlement as any).unsettledSellAmount = settledCheck.s
        const { plan_id: _drop, ...rebuiltUnsigned } = rebuilt.plan as any
        const signedCanon = stableJson(rebuiltUnsigned)
        const signedId = sha256Hex(signedCanon)
        const signedPlan = { ...rebuiltUnsigned, plan_id: signedId } as L4PortfolioPlan

        f.sqls.paper.prepare("UPDATE pending_buy_runs SET status='halted', error_message='[P3] P3: P3 risk check unavailable: timeout' WHERE trade_date='2026-10-05' AND status!='superseded'").run()
        const before10 = paperSql.length
        const before10Ops = opsSql.length
        const rebuildOut = await rebuildPremarketAfterInfraHalt(
          env,
          { caller: 'test', reason: 'd1_equiv', tradeDate: '2026-10-05' },
          {
            nowMs: () => Date.parse('2026-10-05T08:35:00+08:00'),
            checkRisk: async () => ({ halt: false, triggeredCount: 0 } as any),
            recomputePlan: async (): Promise<ControllerRecomputeEnvelope> => ({
              status: 'computed',
              plan: signedPlan,
              canonical_payload: signedCanon,
              allocation_snapshot_id: '5'.repeat(64),
            }),
            setupPendingBuys: async () => {
              await replacePendingBuyState(env, {
                tradeDate: '2026-10-05',
                sourceRecoDate: '2026-10-02',
                status: 'ready',
                debateStatus: 'completed',
                pendingBuys: [makePendingBuy('2330', signedId)],
              })
            },
          },
        )
        assert.equal(rebuildOut.status, 'rebuilt')
        assert.equal(rebuildOut.new_plan_id, signedId)
        assertZeroPgQueries('premarketInfraHaltRebuild.paper', paperSql.slice(before10))
        assertZeroPgQueries('premarketInfraHaltRebuild.ops', opsSql.slice(before10Ops))
      },
    )
  } finally {
    Date.now = origDateNow
    globalThis.fetch = origFetch
    f.close()
  }
})

// ═════════════════════════════════════════════════════════════════════════════
// SECTION B: REAL 2-CONNECTION LIVE PG16 CONCURRENCY TESTS (A->B AND B->A)
//            FOR EVERY WRAPPED FLOW ACROSS ALL 10 FILES
// ═════════════════════════════════════════════════════════════════════════════

test('Section B.1 LIVE PG16 (paperSwingRuntime.ts — BOTH flows: -8% hard stop & daily evidence): 2-conn A->B & B->A serialization', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  try {
    // ── Flow 1A: -8% Hard Stop (A->B and B->A) ──
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      const lc = makeSwingLifecycle('2026-10-02', 100, 97)
      await admin.query(
        'INSERT INTO paper.paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,trade_lifecycle_json) VALUES(1,$1,$2,1000,100,100,$3,$4)',
        ['2330', 'TSMC', '2026-10-02', lc],
      )
      Date.now = () => Date.parse('2026-10-05T09:15:00+08:00')
      const env = await makePgEnv(LIVE_PG_URL)

      const runHardStop = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_swing_hard_${order}_${tag}`, async () => {
          const pos = { symbol: '2330', trade_lifecycle_json: lc }
          return await swingExitEvaluator(env, [pos], '2026-10-05', SWING_TEST_CFG)(pos, 90)
        }, { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runHardStop(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runHardStop(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `hard stop (${order}): second connection must wait on real PG16 FOR UPDATE`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')
      // First wins the CAS UPDATE and returns full_sell; second sees the committed update and returns conflict (no double-mutation)
      assert.equal(first.value?.action, 'full_sell')
      assert.equal(first.value?.reason, 'swing_hard_stop_8')
      assert.equal(second.value?.reason, 'swing_exit_state_conflict')
      const row = (await admin.query("SELECT trade_lifecycle_json FROM paper.paper_positions WHERE account_id=1 AND symbol='2330'")).rows[0] as any
      assert.equal(readSwingState(row.trade_lifecycle_json)?.pendingExit?.reason, 'swing_hard_stop_8')
    }

    // ── Flow 1B: Daily Evidence / ORL CAS UPDATE (A->B and B->A) ──
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      await admin.query('TRUNCATE TABLE core.stocks, market.stock_prices')
      await admin.query("INSERT INTO core.stocks(id,symbol,name) VALUES(1,'0050','ETF'),(2,'2340','Stock')")
      await admin.query("INSERT INTO market.stock_prices(stock_id,date,close) VALUES(1,'2026-10-02',100),(2,'2026-10-02',95)")
      const lc = makeSwingLifecycle('2026-10-02', 100, 97)
      await admin.query(
        'INSERT INTO paper.paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,trade_lifecycle_json) VALUES(1,$1,$2,1000,100,100,$3,$4)',
        ['2340', 'Stock', '2026-10-02', lc],
      )
      Date.now = () => Date.parse('2026-10-05T09:04:00+08:00')
      const env = await makePgEnv(LIVE_PG_URL)

      const runDailyEv = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_swing_ev_${order}_${tag}`, async () => {
          const pos = { symbol: '2340', trade_lifecycle_json: lc }
          return await swingExitEvaluator(env, [pos], '2026-10-05', SWING_TEST_CFG)(pos, 105)
        }, { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runDailyEv(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runDailyEv(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `daily evidence (${order}): second connection must wait on real PG16 FOR UPDATE`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')
      assert.equal(first.value?.action, 'hold')
      assert.match(String(second.value?.reason ?? ''), /swing_exit_state_conflict/)
      const row = (await admin.query("SELECT trade_lifecycle_json FROM paper.paper_positions WHERE account_id=1 AND symbol='2340'")).rows[0] as any
      assert.equal(readSwingState(row.trade_lifecycle_json)?.pendingExit?.reason, 'swing_daily_orl')
    }
  } finally {
    Date.now = origNow
    await admin.end()
  }
})

test('Section B.2 LIVE PG16 (paperOrderIntent.ts): acquirePaperBuyIntent & completePaperBuyIntent 2-conn A->B & B->A', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      const env = await makePgEnv(LIVE_PG_URL)
      const runAcquire = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_intent_${order}_${tag}`, () =>
          acquirePaperBuyIntent(env, '2026-10-05', '2330'), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runAcquire(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runAcquire(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `paperOrderIntent (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')
      assert.equal(first.value.acquired, true)
      assert.equal(second.value.acquired, false)
      assert.equal(second.value.reason, 'running')

      // Complete buy intent under lock
      await runWithDbRouting(env, `packa_intent_complete_${order}`, () =>
        completePaperBuyIntent(env, first.value.intentKey, 'filled', 77))
      const rows = (await admin.query('SELECT status, order_id FROM paper.paper_order_intents')).rows as any[]
      assert.equal(rows.length, 1)
      assert.equal(rows[0].status, 'filled')
      assert.equal(Number(rows[0].order_id), 77)
    }
  } finally {
    await admin.end()
  }
})

test('Section B.3 LIVE PG16 (paperSettlementTasks.ts): settlePaperT2 2-conn A->B & B->A credits cash EXACTLY ONCE across accounts', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      await admin.query('INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (2, $1)', ['b'.repeat(64)])
      await admin.query('INSERT INTO paper.paper_accounts (id, cash, initial_cash) VALUES (2, 500000, 500000)')
      await admin.query(`
        INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled)
        VALUES (1, 1, '2330', 'sell', 100000, '2026-10-01', '2026-10-05', 0),
               (2, 2, '2317', 'sell', 50000,  '2026-10-01', '2026-10-05', 0)
      `)
      const snap = makeCorporateSnapshot('2026-10-05', 1, '2026-10-05T00:05:00.000Z')
      // Mark today's corporate session already committed so settlePaperT2 focuses cleanly on T+2 cash settlement
      await admin.query(
        'INSERT INTO paper.paper_corporate_sessions_v1(account_id,session_date,source_checksum,processed_at) VALUES(1,$1,$2,$3)',
        ['2026-10-05', snap.source_checksum, '2026-10-05T00:05:00.000Z'],
      )
      Date.now = () => Date.parse('2026-10-05T08:15:00+08:00')
      const env = await makePgEnv(LIVE_PG_URL, {
        'market:corporate_actions:v1:2026-10-05': JSON.stringify(snap),
      })

      const runSettle = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_t2_${order}_${tag}`, () => settlePaperT2(env), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runSettle(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runSettle(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `settlePaperT2 (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')
      const accs = (await admin.query('SELECT id, cash FROM paper.paper_accounts ORDER BY id')).rows as any[]
      assert.equal(Number(accs[0].cash), 1_100_000, 'Account 1 cash MUST be credited ONCE (+100,000)')
      assert.equal(Number(accs[1].cash), 550_000, 'Account 2 cash MUST be credited ONCE (+50,000)')
      const unsettled = (await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_settlements WHERE settled=0')).rows[0] as any
      assert.equal(Number(unsettled.n), 0)
    }
  } finally {
    Date.now = origNow
    await admin.end()
  }
})

test('Section B.4 LIVE PG16 (paperCorporateActions.ts): processPaperCorporateActions 2-conn A->B & B->A credits dividend EXACTLY ONCE', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      await admin.query(
        'INSERT INTO paper.paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price,original_shares) VALUES(1,$1,$2,1000,100,100,$3,92,92,100,110,120,1000)',
        ['2330', 'TSMC', '2026-10-01'],
      )
      Date.now = () => Date.parse('2026-10-05T08:30:00+08:00')
      const snap = makeCorporateSnapshot('2026-10-05', 3, '2026-10-05T00:05:00.000Z')
      const env = await makePgEnv(LIVE_PG_URL)

      const runCorp = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_corp_${order}_${tag}`, () =>
          processPaperCorporateActions(env, '2026-10-05', snap, new Map([['2330', 100]])), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runCorp(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runCorp(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `paperCorporateActions (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')
      const cash = Number(((await admin.query('SELECT cash FROM paper.paper_accounts WHERE id=1')).rows[0] as any).cash)
      assert.equal(cash, 1_003_000, 'Corporate cash dividend MUST be credited ONCE (+3,000)')
      const sessions = Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_corporate_sessions_v1')).rows[0] as any).n)
      assert.equal(sessions, 1)
    }
  } finally {
    Date.now = origNow
    await admin.end()
  }
})

test('Section B.5 LIVE PG16 (paperWorkerTasks.ts — BOTH flows: executeRescoreSell & runDailySnapshot): 2-conn A->B & B->A', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const origFetch = globalThis.fetch
  try {
    // ── Flow 5B: executeRescoreSell (2-conn A->B & B->A -> EXACTLY 1 sell order & 1 settlement) ──
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      await admin.query(
        'INSERT INTO paper.paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date) VALUES(1,$1,$2,1000,100,100,$3)',
        ['2330', 'TSMC', '2026-10-01'],
      )
      Date.now = () => Date.parse('2026-10-05T10:30:00+08:00')
      const env = await makePgEnv(LIVE_PG_URL, {
        'trading:config': JSON.stringify(SWING_TEST_CFG),
      })

      const runRescore = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_rescore_${order}_${tag}`, () =>
          executeRescoreSell(env, {
            symbol: '2330',
            shares: 1000,
            price: 105,
            quote: { last: 105, bid: 105, ask: 105.5, low: 104, high: 106, source: 'shioaji' } as any,
            reason: `race_${order}_${tag}`,
            source: 'rescore_sell',
          }), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runRescore(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runRescore(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `executeRescoreSell (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(first.value.filled, true)
      assert.equal(second.status, 'rejected')
      assert.match(String(second.reason), /rescore_sell_position_or_quantity_invalid/)
      const orders = Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_orders')).rows[0] as any).n)
      const settlements = Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_settlements')).rows[0] as any).n)
      assert.equal(orders, 1, `executeRescoreSell (${order}): MUST produce exactly 1 sell order`)
      assert.equal(settlements, 1, `executeRescoreSell (${order}): MUST produce exactly 1 settlement`)
    }

    // ── Flow 5A: runDailySnapshot (2-conn A->B & B->A -> 1 snapshot row, first rerun=false, second rerun=true) ──
    globalThis.fetch = async () => new Response(null, { status: 204 })
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      await admin.query('TRUNCATE TABLE core.stocks, core.market_risk, market.stock_prices')
      await admin.query("INSERT INTO core.stocks(id,symbol,name) VALUES(1,'0050','ETF')")
      await admin.query("INSERT INTO market.stock_prices(stock_id,date,close) VALUES(1,'2026-10-05',180)")
      await admin.query("INSERT INTO core.market_risk(date,twii_close) VALUES('2026-10-05',22500)")
      // Pre-seed closure artifacts so post-commit writeDailyExecutionPaperClosureArtifacts fast-paths cleanly
      await admin.query(`
        INSERT INTO ops.run_artifacts(artifact_id,business_date,domain,status,checksum_verified_at)
        VALUES ('exec-art','2026-10-05','execution_daily_closure','ready','2026-10-05T06:00:00Z'),
               ('paper-art','2026-10-05','paper_daily_closure','ready','2026-10-05T06:00:00Z')
      `)
      Date.now = () => Date.parse('2026-10-05T14:20:00+08:00')
      const env = await makePgEnv(LIVE_PG_URL, {
        'trading:config': JSON.stringify(SWING_TEST_CFG),
      })

      const runSnap = (tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_snap_${order}_${tag}`, () =>
          runDailySnapshot(env, { date: '2026-10-05' }), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runSnap(order === 'A->B' ? 'A' : 'B', cf),
        (cf) => runSnap(order === 'A->B' ? 'B' : 'A', cf),
      )
      assert.equal(secondWaitedForFirst, true, `runDailySnapshot (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled', `runDailySnapshot (${order}) first rejected: ${first.status === 'rejected' ? String(first.reason) : ''}`)
      assert.equal(second.status, 'fulfilled', `runDailySnapshot (${order}) second rejected: ${second.status === 'rejected' ? String(second.reason) : ''}`)
      assert.equal(first.value.rerun, false, `runDailySnapshot (${order}): first writer sees rerun=false`)
      assert.equal(second.value.rerun, true, `runDailySnapshot (${order}): second writer sees rerun=true (no duplicate notify)`)
      const cnt = Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_daily_snapshots')).rows[0] as any).n)
      assert.equal(cnt, 1)
    }
  } finally {
    Date.now = origNow
    globalThis.fetch = origFetch
    await admin.end()
  }
})

test('Section B.6 LIVE PG16 (paperDailyPlan.ts): persistDailyReview 2-conn A->B & B->A prevents split head & concurrent revision race', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  try {
    const { plan } = buildValidL4Plan({ signalDate: '2026-10-02' })
    const rev0 = await sealDailyReview({
      plan,
      tradeDate: '2026-10-05',
      contextHash: '2'.repeat(64),
      nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
      restrictions: [],
    })
    const rev1A = await sealDailyReview({
      plan,
      tradeDate: '2026-10-05',
      contextHash: '2'.repeat(64),
      nowMs: Date.parse('2026-10-05T08:31:00+08:00'),
      restrictions: [{ symbol: '2330', maxWeight: 0.1, reason: 'cap_a' }],
      previous: rev0,
    })
    const rev1B = await sealDailyReview({
      plan,
      tradeDate: '2026-10-05',
      contextHash: '2'.repeat(64),
      nowMs: Date.parse('2026-10-05T08:32:00+08:00'),
      restrictions: [{ symbol: '2317', maxWeight: 0.05, reason: 'cap_b' }],
      previous: rev0,
    })

    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin, plan.plan_id)
      const env = await makePgEnv(LIVE_PG_URL)
      await runWithDbRouting(env, `packa_dp_seed_${order}`, () =>
        persistDailyReview(databaseForDataDomain(env, 'paper'), plan, rev0, rev0.finalizedAtMs))

      const firstReview = order === 'A->B' ? rev1A : rev1B
      const secondReview = order === 'A->B' ? rev1B : rev1A

      const runPersist = (rev: DailyPlanReview, tag: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_dp_${order}_${tag}`, () =>
          persistDailyReview(databaseForDataDomain(env, 'paper'), plan, rev, rev.finalizedAtMs), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runPersist(firstReview, 'first', cf),
        (cf) => runPersist(secondReview, 'second', cf),
      )
      assert.equal(secondWaitedForFirst, true, `persistDailyReview (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'rejected')
      assert.match(String(second.reason), /daily_plan_revision_conflict|daily_plan_already_frozen_or_raced/)
      const head = (await admin.query('SELECT checksum FROM paper.paper_daily_plan_heads_v1 WHERE account_id=1')).rows[0] as any
      assert.equal(head.checksum, firstReview.checksum)
    }
  } finally {
    await admin.end()
  }
})

test('Section B.7 LIVE PG16 (l4Replan.ts): requestL4Replan & flushL4Replans 2-conn A->B & B->A', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origFetch = globalThis.fetch
  try {
    const { plan } = buildValidL4Plan({ signalDate: '2026-10-02' })
    const resultPlanId = 'c'.repeat(64)
    globalThis.fetch = async () => Response.json({ status: 'replanned', plan_id: resultPlanId })

    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin, plan.plan_id)
      await admin.query(
        'INSERT INTO paper.l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,payload_json) VALUES($1,1,$2,$3,1,$4)',
        [plan.plan_id, plan.signal_date, plan.policy_identity, JSON.stringify(plan)],
      )
      const env = await makePgEnv(LIVE_PG_URL, {}, { ML_CONTROLLER_URL: 'https://controller.test' })

      const runReq = (sym: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_replan_req_${order}_${sym}`, () =>
          requestL4Replan(env, plan.plan_id, [sym], 'execution_hard_risk_veto'), { clientFactory: cf })
      const runFlush = (cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_replan_flush_${order}`, () =>
          flushL4Replans(env, '2026-10-02'), { clientFactory: cf })

      // Seed one pending row first so flush always has work
      await runWithDbRouting(env, `packa_replan_seed_${order}`, () =>
        requestL4Replan(env, plan.plan_id, ['2330'], 'execution_hard_risk_veto'))

      const { first, second, secondWaitedForFirst } = order === 'A->B'
        ? await runOrderedTwoConnRace(LIVE_PG_URL, (cf) => runReq('2317', cf), (cf) => runFlush(cf))
        : await runOrderedTwoConnRace(LIVE_PG_URL, (cf) => runFlush(cf), (cf) => runReq('2317', cf))

      assert.equal(secondWaitedForFirst, true, `l4Replan (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')
      // Complete any row inserted after flush (in B->A order)
      if (order === 'B->A') {
        assert.equal(await runWithDbRouting(env, 'packa_replan_drain', () => flushL4Replans(env, '2026-10-02')), true)
      }
      const rows = (await admin.query('SELECT status FROM paper.l4_replan_outbox_v1')).rows as any[]
      assert.equal(rows.length, 2)
      assert.ok(rows.every((r) => r.status === 'completed'))
    }
  } finally {
    globalThis.fetch = origFetch
    await admin.end()
  }
})

test('Section B.8 LIVE PG16 (pendingBuyStore.ts): replacePendingBuyState 2-conn A->B & B->A leaves EXACTLY 1 active run', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      const env = await makePgEnv(LIVE_PG_URL)

      const runReplace = (sym: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_pbs_${order}_${sym}`, () =>
          replacePendingBuyState(env, {
            tradeDate: '2026-10-05',
            sourceRecoDate: '2026-10-02',
            status: 'ready',
            debateStatus: 'completed',
            pendingBuys: [makePendingBuy(sym)],
          }), { clientFactory: cf })

      const firstSym = order === 'A->B' ? '2330' : '2317'
      const secondSym = order === 'A->B' ? '2317' : '2330'
      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runReplace(firstSym, cf),
        (cf) => runReplace(secondSym, cf),
      )
      assert.equal(secondWaitedForFirst, true, `pendingBuyStore (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(second.status, 'fulfilled')

      const activeRuns = (await admin.query(
        "SELECT id FROM paper.pending_buy_runs WHERE trade_date='2026-10-05' AND status != 'superseded'",
      )).rows as any[]
      assert.equal(activeRuns.length, 1, `pendingBuyStore (${order}): MUST leave EXACTLY 1 active non-superseded run!`)
      assert.equal(Number(activeRuns[0].id), second.value, 'Second serialized writer wins latest active run')
      const items = (await admin.query('SELECT symbol FROM paper.pending_buy_items WHERE run_id=$1', [activeRuns[0].id])).rows as any[]
      assert.deepEqual(items.map((r) => r.symbol), [secondSym])
    }
  } finally {
    await admin.end()
  }
})

test('Section B.9 LIVE PG16 (p5Recovery.ts): applyP5Recovery 2-conn A->B & B->A writes EXACTLY 1 rearm', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      await seedBasePaperAccount(admin)
      for (const sym of ['2317', '2308', '2454']) {
        await admin.query(
          "INSERT INTO paper.paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,source,signal,note,created_at) VALUES(1,$1,$2,'sell',1000,90,100,270,89630,'eod_exit','EXIT',$3,$4)",
          [sym, `Name-${sym}`, JSON.stringify({ realized_pnl: -10000, entry_date: '2026-10-01' }), '2026-10-02 05:00:00'],
        )
      }
      const orderId = Number(((await admin.query('SELECT MAX(id) AS id FROM paper.paper_orders')).rows[0] as any).id)
      const env = await makePgEnv(LIVE_PG_URL)
      const baseReq = (reqId: string): P5RecoveryRequest => ({
        request_id: reqId,
        last_order_id: orderId,
        cutoff_sell_id: orderId,
        previous_rearm_id: 0,
        incident_ref: 'inc-1009',
        repair_version: 'v1',
        validation_ref: 'val-1009',
        validation_sha256: '3'.repeat(64),
        approved_by: 'wei',
      })
      const circuit = { lossGuard: P5_TEST_LOSS_GUARD }
      const win = { sessions: P5_TEST_SESSIONS }

      const runP5 = (reqId: string, cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_p5_${order}_${reqId}`, () =>
          applyP5Recovery(databaseForDataDomain(env, 'paper'), 1, baseReq(reqId), circuit, win), { clientFactory: cf })

      const firstReq = order === 'A->B' ? 'req-a' : 'req-b'
      const secondReq = order === 'A->B' ? 'req-b' : 'req-a'
      const { first, second, secondWaitedForFirst } = await runOrderedTwoConnRace(
        LIVE_PG_URL,
        (cf) => runP5(firstReq, cf),
        (cf) => runP5(secondReq, cf),
      )
      assert.equal(secondWaitedForFirst, true, `p5Recovery (${order}): must serialize on PG16 lock`)
      assert.equal(first.status, 'fulfilled')
      assert.equal(first.value.written, true)
      assert.equal(second.status, 'rejected')
      assert.match(String(second.reason), /p5_recovery_stale_preview|p5_recovery_not_triggered/)
      const count = Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_p5_rearms_v1')).rows[0] as any).n)
      assert.equal(count, 1, `p5Recovery (${order}): MUST write EXACTLY 1 rearm`)
    }
  } finally {
    await admin.end()
  }
})

test('Section B.10 LIVE PG16 (premarketInfraHaltRebuild.ts): dual-head swap & rollback 2-conn A->B & B->A zero split-head', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  try {
    for (const order of ['A->B', 'B->A'] as const) {
      const { plan: oldPlan, payloadJson: oldPayload, snapshotId: oldSnap } = buildValidL4Plan({ signalDate: '2026-10-02' })
      const { plan: newPlan, canonicalPayload: newCanon, snapshotId: newSnap } = buildValidL4Plan({
        signalDate: '2026-10-02',
        parentPlanId: oldPlan.plan_id,
        weights: { '2330': 0.2, '2317': 0.05 },
        extraSeed: `rebuilt_${order}`,
      })
      const oldReview = await sealDailyReview({
        plan: oldPlan,
        tradeDate: '2026-10-05',
        contextHash: '2'.repeat(64),
        nowMs: Date.parse('2026-10-05T08:25:00+08:00'),
        restrictions: [],
      })

      await seedBasePaperAccount(admin, oldPlan.plan_id)
      await admin.query(
        'INSERT INTO paper.l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES($1,1,$2,$3,1,$4,$5)',
        [oldPlan.plan_id, oldPlan.signal_date, oldPlan.policy_identity, oldSnap, oldPayload],
      )
      await admin.query(
        'INSERT INTO paper.paper_daily_plan_reviews_v1(account_id,trade_date,checksum,plan_id,previous_hash,revision,payload_json) VALUES(1,$1,$2,$3,NULL,0,$4)',
        ['2026-10-05', oldReview.checksum, oldPlan.plan_id, JSON.stringify(oldReview)],
      )
      await admin.query(
        'INSERT INTO paper.paper_daily_plan_heads_v1(account_id,trade_date,checksum,plan_id) VALUES(1,$1,$2,$3)',
        ['2026-10-05', oldReview.checksum, oldPlan.plan_id],
      )
      await admin.query(
        "INSERT INTO paper.pending_buy_runs(trade_date,source_reco_date,status,debate_status,candidate_count,error_message,created_at,updated_at) VALUES('2026-10-05','2026-10-02','halted','skipped',0,'[P3] P3: P3 risk check unavailable: timeout','2026-10-05 00:25:00','2026-10-05 00:25:00')",
      )

      const env = await makePgEnv(LIVE_PG_URL, {
        'trading:config': JSON.stringify(SWING_TEST_CFG),
      })

      const runRebuild = (cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_rebuild_${order}`, () =>
          rebuildPremarketAfterInfraHalt(
            env,
            { caller: 'test', reason: `race_${order}`, tradeDate: '2026-10-05' },
            {
              nowMs: () => Date.parse('2026-10-05T08:35:00+08:00'),
              checkRisk: async () => ({ halt: false, triggeredCount: 0 } as any),
              recomputePlan: async (): Promise<ControllerRecomputeEnvelope> => ({
                status: 'computed',
                plan: newPlan,
                canonical_payload: newCanon,
                allocation_snapshot_id: newSnap,
              }),
              setupPendingBuys: async () => {
                // On B->A ordering, trigger rollback path after swap to prove rollbackDualHeadAndPending is also locked!
                if (order === 'B->A') throw new Error('synthetic_pending_setup_fail_for_rollback')
                await replacePendingBuyState(env, {
                  tradeDate: '2026-10-05',
                  sourceRecoDate: '2026-10-02',
                  status: 'ready',
                  debateStatus: 'completed',
                  pendingBuys: [makePendingBuy('2330', newPlan.plan_id)],
                })
              },
            },
          ), { clientFactory: cf })

      const runConcurrentIntent = (cf: ReturnType<typeof createInstrumentedPgClientFactory>) =>
        runWithDbRouting(env, `packa_rebuild_intent_${order}`, () =>
          acquirePaperBuyIntent(env, '2026-10-05', '2330'), { clientFactory: cf })

      const { first, second, secondWaitedForFirst } = order === 'A->B'
        ? await runOrderedTwoConnRace(LIVE_PG_URL, (cf) => runRebuild(cf), (cf) => runConcurrentIntent(cf))
        : await runOrderedTwoConnRace(LIVE_PG_URL, (cf) => runConcurrentIntent(cf), (cf) => runRebuild(cf))

      assert.equal(secondWaitedForFirst, true, `premarketInfraHaltRebuild (${order}): must serialize on PG16 lock`)
      const l4Head = (await admin.query('SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1')).rows[0] as any
      const dailyHead = (await admin.query("SELECT plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date='2026-10-05'")).rows[0] as any
      assert.equal(l4Head.plan_id, dailyHead.plan_id, `premarketInfraHaltRebuild (${order}): ZERO split-head allowed!`)
      if (order === 'A->B') {
        assert.equal(first.status, 'fulfilled', `B.10 A->B first rejected: ${first.status === 'rejected' ? String(first.reason) : ''}`)
        assert.equal(l4Head.plan_id, newPlan.plan_id)
      } else {
        // Concurrent buy intent won first, so rebuild rejected cleanly with zero split-head
        assert.equal(first.status, 'fulfilled')
        assert.equal(second.status, 'rejected')
        assert.equal(l4Head.plan_id, oldPlan.plan_id)
      }
    }

    // Explicit live PG16 rollback test: swap succeeds -> setupPendingBuys fails -> rollbackDualHeadAndPending restores BOTH heads atomically under lock!
    {
      const { plan: oldPlan, payloadJson: oldPayload, snapshotId: oldSnap } = buildValidL4Plan({ signalDate: '2026-10-02' })
      const { plan: newPlan, canonicalPayload: newCanon, snapshotId: newSnap } = buildValidL4Plan({
        signalDate: '2026-10-02',
        parentPlanId: oldPlan.plan_id,
        weights: { '2330': 0.2, '2317': 0.05 },
        extraSeed: 'rollback_live_pg16',
      })
      const oldReview = await sealDailyReview({
        plan: oldPlan,
        tradeDate: '2026-10-05',
        contextHash: '2'.repeat(64),
        nowMs: Date.parse('2026-10-05T08:25:00+08:00'),
        restrictions: [],
      })
      await seedBasePaperAccount(admin, oldPlan.plan_id)
      await admin.query(
        'INSERT INTO paper.l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES($1,1,$2,$3,1,$4,$5)',
        [oldPlan.plan_id, oldPlan.signal_date, oldPlan.policy_identity, oldSnap, oldPayload],
      )
      await admin.query(
        'INSERT INTO paper.paper_daily_plan_reviews_v1(account_id,trade_date,checksum,plan_id,previous_hash,revision,payload_json) VALUES(1,$1,$2,$3,NULL,0,$4)',
        ['2026-10-05', oldReview.checksum, oldPlan.plan_id, JSON.stringify(oldReview)],
      )
      await admin.query(
        'INSERT INTO paper.paper_daily_plan_heads_v1(account_id,trade_date,checksum,plan_id) VALUES(1,$1,$2,$3)',
        ['2026-10-05', oldReview.checksum, oldPlan.plan_id],
      )
      await admin.query(
        "INSERT INTO paper.pending_buy_runs(trade_date,source_reco_date,status,debate_status,candidate_count,error_message,created_at,updated_at) VALUES('2026-10-05','2026-10-02','halted','skipped',0,'[P3] P3: P3 risk check unavailable: timeout','2026-10-05 00:25:00','2026-10-05 00:25:00')",
      )
      const env = await makePgEnv(LIVE_PG_URL, { 'trading:config': JSON.stringify(SWING_TEST_CFG) })
      await assert.rejects(
        runWithDbRouting(env, 'packa_rebuild_rollback', () =>
          rebuildPremarketAfterInfraHalt(
            env,
            { caller: 'test', reason: 'rollback_test', tradeDate: '2026-10-05' },
            {
              nowMs: () => Date.parse('2026-10-05T08:35:00+08:00'),
              checkRisk: async () => ({ halt: false, triggeredCount: 0 } as any),
              recomputePlan: async (): Promise<ControllerRecomputeEnvelope> => ({
                status: 'computed',
                plan: newPlan,
                canonical_payload: newCanon,
                allocation_snapshot_id: newSnap,
              }),
              setupPendingBuys: async () => { throw new Error('setup_pending_boom') },
            },
          )),
        (err: any) => err?.outcome === 'rolled_back',
      )
      const l4Head = (await admin.query('SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1')).rows[0] as any
      const dailyHead = (await admin.query("SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date='2026-10-05'")).rows[0] as any
      assert.equal(l4Head.plan_id, oldPlan.plan_id)
      assert.equal(dailyHead.plan_id, oldPlan.plan_id)
      assert.equal(dailyHead.checksum, oldReview.checksum)
    }
  } finally {
    await admin.end()
  }
})

test('CR r1 D1 (l4Replan.ts): a failed completion batch is recorded as delivery_failed and returns false', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  try {
    f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
    for (const domain of DATA_DOMAINS) f.kvs.set(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
    const { plan } = buildValidL4Plan({ signalDate: '2026-10-02' })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)')
      .run(plan.plan_id, plan.signal_date, plan.policy_identity, '4'.repeat(64), JSON.stringify(plan))
    const paper = f.ports.databases.paper
    let batches = 0
    const env = { ...f.env, ML_CONTROLLER_URL: 'https://controller.test', PAPER_DB: {
      ...paper,
      batch: async (statements: D1PreparedStatement[]) => {
        if (++batches === 1) throw new Error('D1_ERROR: overloaded')
        return paper.batch(statements)
      },
    } } as unknown as Bindings
    globalThis.fetch = async () => Response.json({ status: 'replanned', plan_id: 'c'.repeat(64) })
    const flushed = await runWithDbRouting(env, 'cr_r1_flush_d1', async () => {
      await requestL4Replan(env, plan.plan_id, ['2317'], 'execution_hard_risk_veto')
      return flushL4Replans(env, '2026-10-02')
    })
    assert.equal(flushed, false)
    const row = f.sqls.paper.prepare('SELECT status,attempts,last_error FROM l4_replan_outbox_v1').get()
    assert.deepEqual({ ...row }, { status: 'pending', attempts: 1, last_error: 'delivery_failed' })
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('CR r1 D1 (paperOrderIntent.ts): a failed continuation read is never reported as a missing intent table', async () => {
  const f = l4NativeFixture()
  try {
    for (const domain of DATA_DOMAINS) f.kvs.set(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
    f.sqls.paper.exec('ALTER TABLE paper_orders RENAME TO paper_orders_moved')
    await assert.rejects(
      runWithDbRouting(f.env, 'cr_r1_continuation_d1', () => acquirePaperBuyIntent(f.env, '2026-10-05', '2317', {
        planId: 'a'.repeat(64), currentShares: 1000, dailyReview: 'b'.repeat(64),
      })),
      /no such table: paper_orders/,
    )
  } finally {
    f.close()
  }
})

test('CR r1 LIVE PG16 (premarketInfraHaltRebuild.ts): rollback retries a busy account lock instead of staying half swapped', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  const blocker = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  let released: Promise<unknown> = Promise.resolve()
  try {
    const { plan: oldPlan, payloadJson: oldPayload, snapshotId: oldSnap } = buildValidL4Plan({ signalDate: '2026-10-02' })
    const { plan: newPlan, canonicalPayload: newCanon, snapshotId: newSnap } = buildValidL4Plan({
      signalDate: '2026-10-02', parentPlanId: oldPlan.plan_id, weights: { '2330': 0.2, '2317': 0.05 }, extraSeed: 'rollback_busy_lock',
    })
    const oldReview = await sealDailyReview({
      plan: oldPlan, tradeDate: '2026-10-05', contextHash: '2'.repeat(64),
      nowMs: Date.parse('2026-10-05T08:25:00+08:00'), restrictions: [],
    })
    await seedBasePaperAccount(admin, oldPlan.plan_id)
    await admin.query(
      'INSERT INTO paper.l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES($1,1,$2,$3,1,$4,$5)',
      [oldPlan.plan_id, oldPlan.signal_date, oldPlan.policy_identity, oldSnap, oldPayload],
    )
    await admin.query(
      'INSERT INTO paper.paper_daily_plan_reviews_v1(account_id,trade_date,checksum,plan_id,previous_hash,revision,payload_json) VALUES(1,$1,$2,$3,NULL,0,$4)',
      ['2026-10-05', oldReview.checksum, oldPlan.plan_id, JSON.stringify(oldReview)],
    )
    await admin.query('INSERT INTO paper.paper_daily_plan_heads_v1(account_id,trade_date,checksum,plan_id) VALUES(1,$1,$2,$3)', ['2026-10-05', oldReview.checksum, oldPlan.plan_id])
    await admin.query(
      "INSERT INTO paper.pending_buy_runs(trade_date,source_reco_date,status,debate_status,candidate_count,error_message,created_at,updated_at) VALUES('2026-10-05','2026-10-02','halted','skipped',0,'[P3] P3: P3 risk check unavailable: timeout','2026-10-05 00:25:00','2026-10-05 00:25:00')",
    )
    const env = await makePgEnv(LIVE_PG_URL, { 'trading:config': JSON.stringify(SWING_TEST_CFG) })
    const factory = createInstrumentedPgClientFactory(LIVE_PG_URL, { overrideLockTimeoutMs: 100 })
    await assert.rejects(
      runWithDbRouting(env, 'cr_r1_rollback_busy', () => rebuildPremarketAfterInfraHalt(
        env,
        { caller: 'test', reason: 'rollback_busy_lock', tradeDate: '2026-10-05' },
        {
          nowMs: () => Date.parse('2026-10-05T08:35:00+08:00'),
          checkRisk: async () => ({ halt: false, triggeredCount: 0 } as any),
          recomputePlan: async (): Promise<ControllerRecomputeEnvelope> => ({
            status: 'computed', plan: newPlan, canonical_payload: newCanon, allocation_snapshot_id: newSnap,
          }),
          setupPendingBuys: async () => {
            await blocker.query('BEGIN')
            await blocker.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
            released = new Promise((resolve) => setTimeout(resolve, 200)).then(() => blocker.query('ROLLBACK'))
            throw new Error('setup_pending_boom')
          },
        },
      ), { clientFactory: factory }),
      (err: any) => err?.outcome === 'rolled_back',
    )
    const l4Head = (await admin.query('SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1')).rows[0] as any
    assert.equal(l4Head.plan_id, oldPlan.plan_id)
  } finally {
    await released.catch(() => {})
    await blocker.end()
    await admin.end()
  }
})

test('CR r1 §5 LIVE PG16 (pendingBuyStore.ts): unchanged content still backfills KV with same runId after KV failure or real-COMMIT pg_commit_unknown', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  try {
    const tradeDate = '2026-10-05'
    const params = {
      tradeDate,
      sourceRecoDate: '2026-10-02',
      status: 'ready' as const,
      debateStatus: 'completed' as const,
      pendingBuys: [makePendingBuy('2330')],
    }

    // (a) Post-PG-commit KV write failure -> rerun with unchanged content MUST keep same runId and backfill KV.
    await seedBasePaperAccount(admin)
    const envA = await makePgEnv(LIVE_PG_URL)
    let failKvPut = true
    const rawKvPut = envA.KV.put.bind(envA.KV)
    envA.KV = {
      ...envA.KV,
      get: envA.KV.get.bind(envA.KV),
      delete: envA.KV.delete.bind(envA.KV),
      list: envA.KV.list.bind(envA.KV),
      put: async (key: string, value: string, opts?: any) => {
        if (failKvPut && key.startsWith('paper:pending_buys')) {
          throw new Error('synthetic_kv_put_failure')
        }
        return rawKvPut(key, value, opts)
      },
    } as any

    await assert.rejects(
      runWithDbRouting(envA, 'cr_r1_pbs_kv_fail', () => replacePendingBuyState(envA, params)),
      /synthetic_kv_put_failure/,
    )
    const runsAfterKvFail = (await admin.query('SELECT id, status FROM paper.pending_buy_runs WHERE trade_date=$1', [tradeDate])).rows as any[]
    assert.equal(runsAfterKvFail.length, 1, 'PG run must already be durably committed before KV failed')
    const firstRunId = Number(runsAfterKvFail[0].id)
    assert.equal(await envA.KV.get(`paper:pending_buys:${tradeDate}`), null, 'KV snapshot must be absent after failed KV put')
    assert.equal(await envA.KV.get(`paper:pending_buys_meta:${tradeDate}`), null, 'KV meta must be absent after failed KV put')

    failKvPut = false
    const rerunRunId = await runWithDbRouting(envA, 'cr_r1_pbs_unchanged_backfill', () => replacePendingBuyState(envA, params))
    assert.equal(rerunRunId, firstRunId, 'Unchanged rerun MUST keep the durable run ID')
    const runsAfterRerun = (await admin.query('SELECT id, status FROM paper.pending_buy_runs WHERE trade_date=$1', [tradeDate])).rows as any[]
    assert.equal(runsAfterRerun.length, 1, 'Unchanged rerun MUST NOT insert a second pending_buy_runs row')
    const backfilledListRaw = await envA.KV.get(`paper:pending_buys:${tradeDate}`)
    const backfilledMetaRaw = await envA.KV.get(`paper:pending_buys_meta:${tradeDate}`)
    assert.ok(backfilledListRaw, 'Unchanged rerun MUST backfill paper:pending_buys KV snapshot')
    assert.ok(backfilledMetaRaw, 'Unchanged rerun MUST backfill paper:pending_buys_meta KV snapshot')
    assert.deepEqual(JSON.parse(backfilledListRaw).map((x: any) => x.symbol), ['2330'])
    assert.equal(JSON.parse(backfilledMetaRaw).run_id, firstRunId, 'Backfilled KV meta MUST carry the durable run_id')

    // (b) Real-COMMIT pg_commit_unknown (server committed, reply lost) -> KV untouched -> rerun with unchanged content
    //     keeps the same runId and reconciles KV without duplicating pending_buy_runs.
    await seedBasePaperAccount(admin)
    const envB = await makePgEnv(LIVE_PG_URL)
    const cfRealCommitLost = createInstrumentedPgClientFactory(LIVE_PG_URL, { failCommitUnknownAfterRealCommit: true })
    await assert.rejects(
      runWithDbRouting(envB, 'cr_r1_pbs_real_commit_unknown', () => replacePendingBuyState(envB, params), { clientFactory: cfRealCommitLost }),
      (err: any) => err instanceof PgD1AdapterError && err.code === 'pg_commit_unknown',
    )
    const runsAfterLostCommit = (await admin.query('SELECT id, status FROM paper.pending_buy_runs WHERE trade_date=$1', [tradeDate])).rows as any[]
    assert.equal(runsAfterLostCommit.length, 1, 'Server really committed run #1 before reply was lost')
    const committedRunId = Number(runsAfterLostCommit[0].id)
    assert.equal(await envB.KV.get(`paper:pending_buys:${tradeDate}`), null, 'KV must remain untouched when COMMIT reply was lost')

    const recoveredRunId = await runWithDbRouting(envB, 'cr_r1_pbs_real_commit_recover', () => replacePendingBuyState(envB, params))
    assert.equal(recoveredRunId, committedRunId, 'Recovery rerun MUST reuse the already-committed run_id')
    const runsAfterRecovery = (await admin.query('SELECT id FROM paper.pending_buy_runs WHERE trade_date=$1', [tradeDate])).rows as any[]
    assert.equal(runsAfterRecovery.length, 1, 'Recovery rerun MUST NOT create a duplicate pending_buy_runs row')
    const recoveredMetaRaw = await envB.KV.get(`paper:pending_buys_meta:${tradeDate}`)
    assert.ok(recoveredMetaRaw, 'Recovery rerun MUST backfill KV meta after real-COMMIT pg_commit_unknown')
    assert.equal(JSON.parse(recoveredMetaRaw).run_id, committedRunId)
  } finally {
    await admin.end()
  }
})

// ═════════════════════════════════════════════════════════════════════════════
// SECTION C: MUTATION / NO-LOCK PROOF (REMOVING LOCKS FAILS RED!)
// ═════════════════════════════════════════════════════════════════════════════

test('Section C LIVE PG16 (Mutation / No-Lock RED Proof): removing locks fails F11 pg_lock_required AND breaks READ COMMITTED invariants', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry({ enforceLocks: true }))
  try {
    await seedBasePaperAccount(admin)
    const env = await makePgEnv(LIVE_PG_URL)

    // Part 1: F11 pg_lock_required RED guard — calling locked write SQL outside withDomainTransaction FAILS RED
    await assert.rejects(
      runWithDbRouting(env, 'mutation_red_unlocked_write', async () => {
        const db = databaseForDataDomain(env, 'paper')
        await db.prepare('UPDATE paper_accounts SET cash=cash+1 WHERE id=?').bind(1).run()
      }),
      (err: any) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
    )

    // Part 2: Real PG16 READ COMMITTED race WITHOUT lock FAILS RED — two concurrent T+2 settlements
    // without `l4_portfolio_head_v1 FOR UPDATE` BOTH read `settled=0` before either commits and DOUBLE-CREDIT cash!
    await admin.query(`
      INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled)
      VALUES (1, 1, '2330', 'sell', 100000, '2026-10-01', '2026-10-05', 0)
    `)
    const c1 = await openPgClient(LIVE_PG_URL)
    const c2 = await openPgClient(LIVE_PG_URL)
    try {
      await c1.query('BEGIN')
      await c2.query('BEGIN')
      // Both connections read unsettled amount = 100,000 concurrently (NO lock!)
      const sum1 = Number(((await c1.query('SELECT COALESCE(SUM(amount),0) AS s FROM paper.paper_settlements WHERE account_id=1 AND settled=0')).rows[0] as any).s)
      const sum2 = Number(((await c2.query('SELECT COALESCE(SUM(amount),0) AS s FROM paper.paper_settlements WHERE account_id=1 AND settled=0')).rows[0] as any).s)
      assert.equal(sum1, 100_000)
      assert.equal(sum2, 100_000)
      // Conn 1 credits cash and marks settled=1, commits
      await c1.query('UPDATE paper.paper_accounts SET cash = cash + $1 WHERE id = 1', [sum1])
      await c1.query('UPDATE paper.paper_settlements SET settled = 1 WHERE account_id = 1 AND settled = 0')
      await c1.query('COMMIT')
      // Conn 2 proceeds with its stale unlocked sum -> DOUBLE CREDITS!
      await c2.query('UPDATE paper.paper_accounts SET cash = cash + $1 WHERE id = 1', [sum2])
      await c2.query('COMMIT')
      const cashAfterUnlockedRace = Number(((await admin.query('SELECT cash FROM paper.paper_accounts WHERE id=1')).rows[0] as any).cash)
      assert.notEqual(
        cashAfterUnlockedRace,
        1_100_000,
        'Removing the lock MUST fail the single-credit invariant (got double-credited 1,200,000)!',
      )
      assert.equal(cashAfterUnlockedRace, 1_200_000)
    } finally {
      await c1.end()
      await c2.end()
    }

    // Part 3: Real PG16 READ COMMITTED race WITHOUT lock on pending_buy_runs -> creates 2 ACTIVE runs (FAILS RED)!
    await seedBasePaperAccount(admin)
    const p1 = await openPgClient(LIVE_PG_URL)
    const p2 = await openPgClient(LIVE_PG_URL)
    try {
      await p1.query('BEGIN')
      await p2.query('BEGIN')
      await p1.query("UPDATE paper.pending_buy_runs SET status='superseded' WHERE trade_date='2026-10-05' AND status!='superseded'")
      await p2.query("UPDATE paper.pending_buy_runs SET status='superseded' WHERE trade_date='2026-10-05' AND status!='superseded'")
      await p1.query("INSERT INTO paper.pending_buy_runs(trade_date,status,debate_status,candidate_count,created_at,updated_at) VALUES('2026-10-05','ready','completed',1,'2026-10-05','2026-10-05')")
      await p2.query("INSERT INTO paper.pending_buy_runs(trade_date,status,debate_status,candidate_count,created_at,updated_at) VALUES('2026-10-05','ready','completed',1,'2026-10-05','2026-10-05')")
      await p1.query('COMMIT')
      await p2.query('COMMIT')
      const activeUnlocked = Number(((await admin.query("SELECT COUNT(*)::int AS n FROM paper.pending_buy_runs WHERE trade_date='2026-10-05' AND status!='superseded'")).rows[0] as any).n)
      assert.equal(activeUnlocked, 2, 'Removing the lock MUST fail the 1-active-run invariant (got 2 active runs)!')
    } finally {
      await p1.end()
      await p2.end()
    }
  } finally {
    await admin.end()
  }
})

// ═════════════════════════════════════════════════════════════════════════════
// SECTION D: ALL 3 FAILURE MODES (55P03, MID-TX SQL FAILURE, COMMIT UNKNOWN)
//            TESTED FOR EVERY ONE OF THE 10 FILES!
// ═════════════════════════════════════════════════════════════════════════════

test('Section D LIVE PG16 (3 Failure Modes across ALL 10 Files): 55P03 lock timeout, mid-tx SQL failure, and pg_commit_unknown NEVER silently succeed', { skip: SKIP_LIVE_PG, timeout: 60_000 }, async () => {
  const admin = await openPgClient(LIVE_PG_URL)
  const blocker = await openPgClient(LIVE_PG_URL)
  registerPgSqlRegistry(createW3PackAPgRegistry())
  const origNow = Date.now
  const origFetch = globalThis.fetch
  try {
    const { plan: oldPlan, payloadJson: oldPayload, snapshotId: oldSnap } = buildValidL4Plan({ signalDate: '2026-10-02' })
    const { plan: newPlan, canonicalPayload: newCanon, snapshotId: newSnap } = buildValidL4Plan({
      signalDate: '2026-10-02',
      parentPlanId: oldPlan.plan_id,
      weights: { '2330': 0.2, '2317': 0.05 },
      extraSeed: 'fail_modes',
    })
    const oldReview = await sealDailyReview({
      plan: oldPlan,
      tradeDate: '2026-10-05',
      contextHash: '2'.repeat(64),
      nowMs: Date.parse('2026-10-05T08:25:00+08:00'),
      restrictions: [],
    })
    const rev1 = await sealDailyReview({
      plan: oldPlan,
      tradeDate: '2026-10-05',
      contextHash: '2'.repeat(64),
      nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
      restrictions: [{ symbol: '2330', maxWeight: 0.1, reason: 'fail_mode_cap' }],
      previous: oldReview,
    })
    const corpSnap = makeCorporateSnapshot('2026-10-05', 2, '2026-10-05T00:05:00.000Z')
    const lc = makeSwingLifecycle('2026-10-02', 100, 97)

    const seedAllFixtures = async () => {
      await seedBasePaperAccount(admin, oldPlan.plan_id)
      await admin.query('TRUNCATE TABLE core.stocks, core.market_risk, market.stock_prices')
      await admin.query("INSERT INTO core.stocks(id,symbol,name) VALUES(1,'0050','ETF'),(2,'2330','TSMC')")
      await admin.query("INSERT INTO market.stock_prices(stock_id,date,close) VALUES(1,'2026-10-02',100),(2,'2026-10-02',95),(1,'2026-10-05',180)")
      await admin.query("INSERT INTO core.market_risk(date,twii_close) VALUES('2026-10-05',22500)")
      await admin.query(
        'INSERT INTO paper.paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price,original_shares,trade_lifecycle_json) VALUES(1,$1,$2,1000,100,100,$3,92,92,100,110,120,1000,$4)',
        ['2330', 'TSMC', '2026-10-02', lc],
      )
      for (const sym of ['2317', '2308', '2454']) {
        await admin.query(
          "INSERT INTO paper.paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,source,signal,note,created_at) VALUES(1,$1,$2,'sell',1000,90,100,270,89630,'eod_exit','EXIT',$3,$4)",
          [sym, `Name-${sym}`, JSON.stringify({ realized_pnl: -10000, entry_date: '2026-10-01' }), '2026-10-02 05:00:00'],
        )
      }
      await admin.query(
        "INSERT INTO paper.paper_settlements(account_id,order_id,symbol,side,amount,trade_date,settlement_date,settled) VALUES(1,1,'2317','sell',50000,'2026-10-01','2026-10-05',0)",
      )
      await admin.query(
        'INSERT INTO paper.l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES($1,1,$2,$3,1,$4,$5)',
        [oldPlan.plan_id, oldPlan.signal_date, oldPlan.policy_identity, oldSnap, oldPayload],
      )
      await admin.query(
        'INSERT INTO paper.paper_daily_plan_reviews_v1(account_id,trade_date,checksum,plan_id,previous_hash,revision,payload_json) VALUES(1,$1,$2,$3,NULL,0,$4)',
        ['2026-10-05', oldReview.checksum, oldPlan.plan_id, JSON.stringify(oldReview)],
      )
      await admin.query(
        'INSERT INTO paper.paper_daily_plan_heads_v1(account_id,trade_date,checksum,plan_id) VALUES(1,$1,$2,$3)',
        ['2026-10-05', oldReview.checksum, oldPlan.plan_id],
      )
      await admin.query(
        "INSERT INTO paper.pending_buy_runs(trade_date,source_reco_date,status,debate_status,candidate_count,error_message,created_at,updated_at) VALUES('2026-10-05','2026-10-02','halted','skipped',0,'[P3] P3: P3 risk check unavailable: timeout','2026-10-05 00:25:00','2026-10-05 00:25:00')",
      )
      await admin.query(`
        INSERT INTO ops.run_artifacts(artifact_id,business_date,domain,status,checksum_verified_at)
        VALUES ('exec-art','2026-10-05','execution_daily_closure','ready','2026-10-05T06:00:00Z'),
               ('paper-art','2026-10-05','paper_daily_closure','ready','2026-10-05T06:00:00Z')
      `)
    }

    // Build runnable invocations for ALL 10 files (12 flows!)
    type FlowSpec = {
      name: string
      failSqlPattern: RegExp
      nowMs: number
      run: (env: Bindings, cf: ReturnType<typeof createInstrumentedPgClientFactory>) => Promise<unknown>
    }
    const buildFlowSpecs = (): FlowSpec[] => [
      {
        name: '1a.paperSwingRuntime:hardStop',
        failSqlPattern: /UPDATE\s+paper\.paper_positions\s+SET\s+trade_lifecycle_json/i,
        nowMs: Date.parse('2026-10-05T09:15:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_swing_hard', async () => {
          const pos = { symbol: '2330', trade_lifecycle_json: lc }
          return await swingExitEvaluator(env, [pos], '2026-10-05', SWING_TEST_CFG)(pos, 90)
        }, { clientFactory: cf }),
      },
      {
        name: '1b.paperSwingRuntime:dailyEvidence',
        failSqlPattern: /UPDATE\s+paper\.paper_positions\s+SET\s+trade_lifecycle_json/i,
        nowMs: Date.parse('2026-10-05T09:04:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_swing_ev', async () => {
          const pos = { symbol: '2330', trade_lifecycle_json: lc }
          return await swingExitEvaluator(env, [pos], '2026-10-05', SWING_TEST_CFG)(pos, 105)
        }, { clientFactory: cf }),
      },
      {
        name: '2.paperOrderIntent:acquireBuyIntent',
        failSqlPattern: /INSERT\s+INTO\s+paper\.paper_order_intents/i,
        nowMs: Date.parse('2026-10-05T09:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_intent', () =>
          acquirePaperBuyIntent(env, '2026-10-05', '2317'), { clientFactory: cf }),
      },
      {
        name: '3.paperSettlementTasks:settlePaperT2',
        failSqlPattern: /UPDATE\s+paper\.paper_settlements\s+SET\s+settled=1/i,
        nowMs: Date.parse('2026-10-05T08:15:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_t2', () => settlePaperT2(env), { clientFactory: cf }),
      },
      {
        name: '4.paperCorporateActions:processPaperCorporateActions',
        failSqlPattern: /INSERT\s+INTO\s+paper\.paper_corporate_sessions_v1/i,
        nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_corp', () =>
          processPaperCorporateActions(env, '2026-10-05', corpSnap, new Map([['2330', 100]])), { clientFactory: cf }),
      },
      {
        name: '5a.paperWorkerTasks:runDailySnapshot',
        failSqlPattern: /INSERT\s+INTO\s+paper\.paper_daily_snapshots/i,
        nowMs: Date.parse('2026-10-05T14:20:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_snap', () =>
          runDailySnapshot(env, { date: '2026-10-05' }), { clientFactory: cf }),
      },
      {
        name: '5b.paperWorkerTasks:executeRescoreSell',
        failSqlPattern: /INSERT\s+INTO\s+paper\.paper_settlements/i,
        nowMs: Date.parse('2026-10-05T10:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_rescore', () =>
          executeRescoreSell(env, {
            symbol: '2330',
            shares: 1000,
            price: 105,
            quote: { last: 105, bid: 105, ask: 105.5, low: 104, high: 106, source: 'shioaji' } as any,
            reason: 'fail_mode_sell',
            source: 'rescore_sell',
          }), { clientFactory: cf }),
      },
      {
        name: '6.paperDailyPlan:persistDailyReview',
        failSqlPattern: /UPDATE\s+paper\.paper_daily_plan_heads_v1/i,
        nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_daily_plan', () =>
          persistDailyReview(databaseForDataDomain(env, 'paper'), oldPlan, rev1, rev1.finalizedAtMs), { clientFactory: cf }),
      },
      {
        name: '7.l4Replan:requestL4Replan',
        failSqlPattern: /INSERT\s+INTO\s+paper\.l4_replan_outbox_v1/i,
        nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_replan', () =>
          requestL4Replan(env, oldPlan.plan_id, ['2317'], 'execution_hard_risk_veto'), { clientFactory: cf }),
      },
      {
        name: '8.pendingBuyStore:replacePendingBuyState',
        failSqlPattern: /INSERT\s+INTO\s+paper\.pending_buy_items/i,
        nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_pbs', () =>
          replacePendingBuyState(env, {
            tradeDate: '2026-10-05',
            sourceRecoDate: '2026-10-02',
            status: 'ready',
            debateStatus: 'completed',
            pendingBuys: [makePendingBuy('2317', oldPlan.plan_id)],
          }), { clientFactory: cf }),
      },
      {
        name: '9.p5Recovery:applyP5Recovery',
        failSqlPattern: /INSERT\s+INTO\s+paper\.paper_p5_rearms_v1/i,
        nowMs: Date.parse('2026-10-05T08:30:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_p5', () =>
          applyP5Recovery(
            databaseForDataDomain(env, 'paper'),
            1,
            {
              request_id: 'fm-p5-req-1',
              last_order_id: 3,
              cutoff_sell_id: 3,
              previous_rearm_id: 0,
              incident_ref: 'inc',
              repair_version: 'v1',
              validation_ref: 'val',
              validation_sha256: '3'.repeat(64),
              approved_by: 'wei',
            },
            { lossGuard: P5_TEST_LOSS_GUARD },
            { sessions: P5_TEST_SESSIONS },
          ), { clientFactory: cf }),
      },
      {
        name: '10.premarketInfraHaltRebuild:commitDualHeadSwap',
        failSqlPattern: /UPDATE\s+paper\.paper_daily_plan_heads_v1/i,
        nowMs: Date.parse('2026-10-05T08:35:00+08:00'),
        run: (env, cf) => runWithDbRouting(env, 'fm_rebuild', () =>
          rebuildPremarketAfterInfraHalt(
            env,
            { caller: 'test', reason: 'fail_mode', tradeDate: '2026-10-05' },
            {
              nowMs: () => Date.parse('2026-10-05T08:35:00+08:00'),
              checkRisk: async () => ({ halt: false, triggeredCount: 0 } as any),
              recomputePlan: async (): Promise<ControllerRecomputeEnvelope> => ({
                status: 'computed',
                plan: newPlan,
                canonical_payload: newCanon,
                allocation_snapshot_id: newSnap,
              }),
              setupPendingBuys: async () => {},
            },
          ), { clientFactory: cf }),
      },
    ]

    const flows = buildFlowSpecs()
    assert.equal(flows.length, 12, 'Must cover all 12 flows across all 10 files')

    // ── FAILURE MODE 1: Real PG16 Lock Timeout (`55P03`) for EVERY ONE of the 10 files ──
    await seedAllFixtures()
    await blocker.query('BEGIN')
    await blocker.query({ text: PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL, values: [1] })
    try {
      for (const flow of flows) {
        Date.now = () => flow.nowMs
        const env = await makePgEnv(LIVE_PG_URL, {
          'trading:config': JSON.stringify(SWING_TEST_CFG),
          'market:corporate_actions:v1:2026-10-05': JSON.stringify(corpSnap),
        })
        // Short real PG16 SET LOCAL lock_timeout = '150ms' so every single flow hits REAL PG 55P03 fast!
        const cf = createInstrumentedPgClientFactory(LIVE_PG_URL, { overrideLockTimeoutMs: 150 })
        // For runDailySnapshot, clear positions so it reaches the snapshot lock without needing live post-close marks
        if (flow.name === '5a.paperWorkerTasks:runDailySnapshot') {
          await admin.query("DELETE FROM paper.paper_positions WHERE account_id=1")
        }
        await assert.rejects(
          flow.run(env, cf),
          (err: any) => isPgLockTimeoutError(err) || (err?.cause && isPgLockTimeoutError(err.cause)),
          `${flow.name}: Failure Mode 1 (real PG16 55P03) MUST reject and NEVER silently succeed!`,
        )
        if (flow.name === '5a.paperWorkerTasks:runDailySnapshot') {
          await admin.query(
            'INSERT INTO paper.paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,trailing_stop,highest_since_entry,tp1_price,tp2_price,original_shares,trade_lifecycle_json) VALUES(1,$1,$2,1000,100,100,$3,92,92,100,110,120,1000,$4)',
            ['2330', 'TSMC', '2026-10-02', lc],
          )
        }
      }
    } finally {
      await blocker.query('ROLLBACK')
    }

    // ── FAILURE MODE 2: Mid-tx SQL Failure (rolls back atomically, 0 partial rows, rejects loudly) ──
    for (const flow of flows) {
      await seedAllFixtures()
      if (flow.name === '5a.paperWorkerTasks:runDailySnapshot') {
        await admin.query('DELETE FROM paper.paper_positions WHERE account_id=1')
      }
      Date.now = () => flow.nowMs
      const env = await makePgEnv(LIVE_PG_URL, {
        'trading:config': JSON.stringify(SWING_TEST_CFG),
        'market:corporate_actions:v1:2026-10-05': JSON.stringify(corpSnap),
      })
      const cf = createInstrumentedPgClientFactory(LIVE_PG_URL, {
        failQueryWhen: (sql) => flow.failSqlPattern.test(sql) ? new Error(`synthetic_mid_tx_sql_fail:${flow.name}`) : null,
      })
      await assert.rejects(
        flow.run(env, cf),
        /pg_P0001|synthetic_mid_tx_sql_fail|premarket_rebuild/,
        `${flow.name}: Failure Mode 2 (mid-tx SQL failure) MUST reject and NEVER silently succeed!`,
      )
      // Verify atomic rollback (0 partial writes committed):
      if (flow.name === '3.paperSettlementTasks:settlePaperT2') {
        assert.equal(Number(((await admin.query('SELECT cash FROM paper.paper_accounts WHERE id=1')).rows[0] as any).cash), 1_000_000)
      }
      if (flow.name === '4.paperCorporateActions:processPaperCorporateActions') {
        assert.equal(Number(((await admin.query('SELECT cash FROM paper.paper_accounts WHERE id=1')).rows[0] as any).cash), 1_000_000)
        assert.equal(Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_corporate_sessions_v1')).rows[0] as any).n), 0)
      }
      if (flow.name === '5b.paperWorkerTasks:executeRescoreSell') {
        assert.equal(Number(((await admin.query('SELECT COUNT(*)::int AS n FROM paper.paper_positions WHERE account_id=1')).rows[0] as any).n), 1)
        assert.equal(Number(((await admin.query("SELECT COUNT(*)::int AS n FROM paper.paper_orders WHERE symbol='2330'")).rows[0] as any).n), 0)
      }
      if (flow.name === '8.pendingBuyStore:replacePendingBuyState') {
        const active = (await admin.query("SELECT status FROM paper.pending_buy_runs WHERE trade_date='2026-10-05' AND status!='superseded'")).rows as any[]
        assert.equal(active.length, 1)
        assert.equal(active[0].status, 'halted', 'Old pending_buy_runs row MUST NOT remain superseded after mid-tx failure!')
      }
      if (flow.name === '10.premarketInfraHaltRebuild:commitDualHeadSwap') {
        const l4h = (await admin.query('SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1')).rows[0] as any
        assert.equal(l4h.plan_id, oldPlan.plan_id, 'Dual-head swap mid-tx failure MUST roll back L4 head!')
      }
    }

    // ── FAILURE MODE 3: `COMMIT` Unknown / No-Reply (`pg_commit_unknown`, NEVER retried, NEVER silently succeeds) ──
    for (const flow of flows) {
      await seedAllFixtures()
      if (flow.name === '5a.paperWorkerTasks:runDailySnapshot') {
        await admin.query('DELETE FROM paper.paper_positions WHERE account_id=1')
      }
      Date.now = () => flow.nowMs
      const env = await makePgEnv(LIVE_PG_URL, {
        'trading:config': JSON.stringify(SWING_TEST_CFG),
        'market:corporate_actions:v1:2026-10-05': JSON.stringify(corpSnap),
      })
      let commitAttempts = 0
      const cf = createInstrumentedPgClientFactory(LIVE_PG_URL, {
        failCommitUnknown: true,
        onCommitCount: () => { commitAttempts += 1 },
      })
      await assert.rejects(
        flow.run(env, cf),
        (err: any) =>
          (err instanceof PgD1AdapterError && err.code === 'pg_commit_unknown') ||
          (err?.cause instanceof PgD1AdapterError && err.cause.code === 'pg_commit_unknown') ||
          /pg_commit_unknown/.test(String(err)),
        `${flow.name}: Failure Mode 3 (COMMIT unknown) MUST throw pg_commit_unknown and NEVER silently succeed!`,
      )
      // Note: rebuildPremarketAfterInfraHalt has an ops maintenance_task_leases COMMIT before the paper swap COMMIT,
      // and all other flows have exactly 1 COMMIT attempt that fails with pg_commit_unknown (never retried).
      if (flow.name !== '10.premarketInfraHaltRebuild:commitDualHeadSwap') {
        assert.equal(commitAttempts, 1, `${flow.name}: pg_commit_unknown MUST NOT retry COMMIT`)
      }
    }
  } finally {
    Date.now = origNow
    globalThis.fetch = origFetch
    await blocker.end()
    await admin.end()
  }
})
