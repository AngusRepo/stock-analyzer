import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope, advancePaperExecutionClock } from './paperExecutionScope'
import { persistDailyReview, sealDailyReview } from './paperDailyPlan'
import { readL4ExecutionPlan, restrictDailyExecutionPlan } from './paperDailyPlanRuntime'
import { replacePendingBuyState } from './pendingBuyStore'
import {
  isInfraUnavailableHaltReason,
  PREMARKET_INFRA_REBUILD_AUDIT_CRON,
  PremarketRebuildError,
  premarketRebuildErrorPayload,
  rebuildPremarketAfterInfraHalt,
} from './premarketInfraHaltRebuild'
import { adminControlRoutes } from '../routes/adminControlRoutes'

const TRADE_DATE = '2026-12-10'
const SIGNAL_DATE = '2026-12-09'
const SNAPSHOT_ID = 'e'.repeat(64)
const CONTEXT_HASH = 'c'.repeat(64)
const POLICY_ID = 'b'.repeat(64)
const MODEL_SHA = 'd'.repeat(64)
const atTw = (hhmmss: string) => Date.parse(`${TRADE_DATE}T${hhmmss}+08:00`)

function stable(value: unknown): string {
  if (Array.isArray(value)) return '[' + value.map(stable).join(',') + ']'
  if (value !== null && typeof value === 'object') {
    const obj = value as Record<string, unknown>
    return '{' + Object.keys(obj).sort().map((k) => JSON.stringify(k) + ':' + stable(obj[k])).join(',') + '}'
  }
  return JSON.stringify(value)
}

async function signPlan(unsigned: Record<string, unknown>) {
  const canonical_payload = stable(unsigned)
  const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonical_payload))
  const plan_id = Array.from(new Uint8Array(bytes)).map((b) => b.toString(16).padStart(2, '0')).join('')
  return {
    plan: { ...unsigned, plan_id },
    canonical_payload,
    allocation_snapshot_id: SNAPSHOT_ID,
  }
}

async function buildOldAndNewPlans() {
  const baseUnsigned = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: SIGNAL_DATE,
    policy_identity: POLICY_ID,
    model_checksum: MODEL_SHA,
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 0,
      cash: 1_000_000,
      positions: [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: 2,
      preselection: false,
    },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
  }

  const oldSigned = await signPlan({
    ...baseUnsigned,
    parent_plan_id: null,
    forbidden_buys: ['2330', '2454'],
    weights: { '2330': 0, '2454': 0 },
    targets: {
      '2330': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2454': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.025 },
    },
    constraints: { exposure_cap: 0, name_cap: 0.2, min_weight: 0.03, max_positions: 5 },
  })

  const newSigned = await signPlan({
    ...baseUnsigned,
    parent_plan_id: oldSigned.plan.plan_id,
    forbidden_buys: [],
    weights: { '2330': 0.1, '2454': 0.1 },
    targets: {
      '2330': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2454': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.025 },
    },
    constraints: { exposure_cap: 0.2, name_cap: 0.2, min_weight: 0.03, max_positions: 5 },
  })

  return { oldSigned, newSigned }
}

async function seedHaltedPremarket(options: {
  haltReason: string
  nowMs?: number
  pendingStatus?: 'halted' | 'ready' | 'empty'
}) {
  const f = l4NativeFixture()
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.STOCKVISION_AUTH_TOKEN = 'test-service-token'
  f.ports.nowMs = options.nowMs ?? atTw('08:20:00')
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))

  const { oldSigned, newSigned } = await buildOldAndNewPlans()
  f.sqls.paper.prepare(`
    INSERT INTO l4_portfolio_plans_v1(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
    VALUES(?, 1, ?, ?, 1, ?, ?)
  `).run(oldSigned.plan.plan_id, SIGNAL_DATE, POLICY_ID, SNAPSHOT_ID, JSON.stringify(oldSigned.plan))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(oldSigned.plan.plan_id)

  const oldReview = await sealDailyReview({
    plan: oldSigned.plan as any,
    tradeDate: TRADE_DATE,
    contextHash: CONTEXT_HASH,
    nowMs: atTw('07:33:30'),
    restrictions: [
      { symbol: '2330', maxWeight: 0, reason: 'premarket_halted' },
      { symbol: '2454', maxWeight: 0, reason: 'premarket_halted' },
    ],
  })
  await persistDailyReview(f.env.PAPER_DB, oldSigned.plan as any, oldReview, atTw('07:33:30'))

  const oldRunId = await replacePendingBuyState(f.env, {
    tradeDate: TRADE_DATE,
    sourceRecoDate: null,
    status: options.pendingStatus ?? 'halted',
    debateStatus: 'completed',
    errorMessage: options.haltReason,
    pendingBuys: [],
  })

  return { f, oldSigned, newSigned, oldReview, oldRunId: Number(oldRunId) }
}

function makeReadySetupPending(newPlanId: string) {
  return async (env: any) => {
    await replacePendingBuyState(env, {
      tradeDate: TRADE_DATE,
      sourceRecoDate: SIGNAL_DATE,
      status: 'ready',
      debateStatus: 'pending',
      pendingBuys: [
        {
          symbol: '2330',
          name: 'TSMC',
          signal: 'BUY',
          confidence: 0.82,
          ml_entry_price: 1000,
          ml_stop_loss: 950,
          ml_target1: 1100,
          ml_target2: 1150,
          reason: 'rebuilt_from_l4',
          watch_points: [`l4_plan:${newPlanId}`],
          debate_verdict: 'PENDING',
          risk_pct: 0.1,
          kelly_pct: 0.1,
        },
      ],
    })
  }
}

const healthyRisk = async () => ({
  halt: false,
  haltReasons: [],
  maxPositionPct: 0.08,
  buyConfThreshold: 0.6,
  sellConfThreshold: 0.6,
  triggeredLayers: [],
  reason: '',
  targetExposurePct: 0.2,
  marketTargetExposurePct: 0.2,
  accountExposureScale: 1,
  exposureInputs: {},
  exposureOwner: 'test',
  newBuyNameScale: 1,
  accountRiskAsOf: { snapshotsBefore: '', sellsBefore: '' },
  deRiskExistingPositions: false,
  marketRiskLevel: 'green' as const,
  marketRiskScore: 10,
  marketRiskDate: SIGNAL_DATE,
  marketRiskStatus: 'ready' as const,
  marketRiskReasons: [],
  marketRiskBlockers: [],
  marketRiskHmmLineage: null,
})

test('isInfraUnavailableHaltReason admits only infrastructure risk-check-unavailable halts', () => {
  assert.equal(
    isInfraUnavailableHaltReason('[P7] P7 risk check unavailable: D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.'),
    true,
  )
  assert.equal(
    isInfraUnavailableHaltReason('[P5] P5 risk check unavailable: timeout | [P7] P7 risk check unavailable: D1 overloaded'),
    true,
  )
  assert.equal(
    isInfraUnavailableHaltReason('[P3] P3: P3 risk check unavailable: canonical_market_risk_blocked'),
    true,
  )
  assert.equal(
    isInfraUnavailableHaltReason('[P3] P3: canonical market risk black: score>=80'),
    false,
    'P3 black-light must be rejected',
  )
  assert.equal(
    isInfraUnavailableHaltReason('[P3] P3: canonical market risk black: score>=80 | [P7] P7 risk check unavailable: D1 overloaded'),
    false,
    'mixed P3 black-light + P7 infra halt must be rejected',
  )
  assert.equal(isInfraUnavailableHaltReason('[S1] 【S1】Kill switch active (manual emergency stop)'), false)
  assert.equal(isInfraUnavailableHaltReason('[P1] 30日回撤 15.0% 超過 12% 上限'), false)
  assert.equal(isInfraUnavailableHaltReason('[P7] R33 3 個不重疊批次中 3 批 Ê>成本選股的實現超額低於池平均 0'), false)
  assert.equal(isInfraUnavailableHaltReason('[P8] 【P8】2026-12-10 vs 2026-12-09 當日虧損 -50000 NT$'), false)
  assert.equal(isInfraUnavailableHaltReason('circuit_breaker'), false)
  assert.equal(isInfraUnavailableHaltReason(''), false)
  assert.equal(isInfraUnavailableHaltReason(null), false)
})

test('(1) halted(infra) before 08:45 atomically swaps both heads, preserves old plan, regenerates pending buys, re-seals revision+1, and writes audit', async () => {
  const { f, oldSigned, newSigned, oldReview, oldRunId } = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.',
    nowMs: atTw('08:20:00'),
  })
  try {
    await withPaperExecutionScope(f.ports, async () => {
      const result = await rebuildPremarketAfterInfraHalt(
        f.env,
        { caller: 'wei-admin', reason: 'P7 D1 overload recovered at 08:20' },
        {
          checkRisk: healthyRisk as any,
          recomputePlan: async () => ({
            status: 'computed',
            ...newSigned,
            request_id: 'f'.repeat(64),
          }),
          setupPendingBuys: async (env) => {
            // M1 invariant: even while setupPendingBuys is running, BOTH heads already point consistently to newPlan
            // and readL4ExecutionPlan succeeds without daily_plan_base_missing.
            const midExec = await readL4ExecutionPlan(env, undefined, TRADE_DATE)
            assert.equal(midExec?.plan_id, newSigned.plan.plan_id)
            assert.equal(midExec?.execution_review?.revision, 1)
            await makeReadySetupPending(newSigned.plan.plan_id)(env)
          },
        },
      )

      assert.equal(result.status, 'rebuilt')
      assert.equal(result.audit_pending, false)
      assert.equal(result.old_plan_id, oldSigned.plan.plan_id)
      assert.equal(result.new_plan_id, newSigned.plan.plan_id)
      assert.equal(result.old_revision, 0)
      assert.equal(result.new_revision, 1)
      assert.equal(result.old_review_checksum, oldReview.checksum)
      assert.notEqual(result.new_review_checksum, oldReview.checksum)
      assert.equal(result.pending_status, 'ready')
      assert.deepEqual(result.pending_symbols, ['2330'])

      // Old plan retained (never deleted) with activated=0; new plan activated=1; head moved to new plan.
      const oldRow = f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(oldSigned.plan.plan_id) as { activated: number } | undefined
      const newRow = f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(newSigned.plan.plan_id) as { activated: number } | undefined
      const headRow = f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1')
        .get() as { plan_id: string }
      assert.equal(oldRow?.activated, 0, 'old plan must remain stored with activated=0')
      assert.equal(newRow?.activated, 1, 'new plan must be activated=1')
      assert.equal(headRow.plan_id, newSigned.plan.plan_id)

      // Daily seal advanced to revision+1 with previousHash pointing to old checksum; old review preserved.
      const reviews = f.sqls.paper.prepare(
        'SELECT checksum, plan_id, previous_hash, revision FROM paper_daily_plan_reviews_v1 WHERE account_id=1 AND trade_date=? ORDER BY revision',
      ).all(TRADE_DATE) as Array<{ checksum: string; plan_id: string; previous_hash: string | null; revision: number }>
      assert.equal(reviews.length, 2)
      assert.equal(reviews[0].checksum, oldReview.checksum)
      assert.equal(reviews[0].revision, 0)
      assert.equal(reviews[1].checksum, result.new_review_checksum)
      assert.equal(reviews[1].plan_id, newSigned.plan.plan_id)
      assert.equal(reviews[1].previous_hash, oldReview.checksum)
      assert.equal(reviews[1].revision, 1)

      // Runtime execution reader validates the rebuilt plan & review cleanly.
      const activeExec = await readL4ExecutionPlan(f.env, undefined, TRADE_DATE)
      assert.equal(activeExec?.plan_id, newSigned.plan.plan_id)
      assert.equal(activeExec?.execution_review?.revision, 1)
      assert.equal(activeExec?.execution_review?.previousHash, oldReview.checksum)
      assert.deepEqual(activeExec?.execution_review?.weights, { '2330': 0.1, '2454': 0.1 })

      // Audit log persisted in ops.system_logs with caller, old/new plan_id, reason.
      const auditRow = f.sqls.ops.prepare(
        'SELECT level, cron_name, meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1',
      ).get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { level: string; cron_name: string; meta: string } | undefined
      assert.ok(auditRow, 'audit record must be written to ops.system_logs')
      assert.equal(auditRow.level, 'info')
      const meta = JSON.parse(auditRow.meta)
      assert.equal(meta.caller, 'wei-admin')
      assert.equal(meta.caller_self_reported, true)
      assert.equal(meta.reason, 'P7 D1 overload recovered at 08:20')
      assert.equal(meta.old_plan_id, oldSigned.plan.plan_id)
      assert.equal(meta.new_plan_id, newSigned.plan.plan_id)
      assert.equal(meta.old_pending_run_id, oldRunId)
      assert.equal(meta.status, 'rebuilt')

      // Re-invoking rebuild after recovery must be rejected (no longer halted) and audited as rejected.
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          f.env,
          { caller: 'wei-admin', reason: 'duplicate call' },
          { checkRisk: healthyRisk as any },
        ),
        (err: unknown) => err instanceof PremarketRebuildError && err.code === 'premarket_rebuild_not_halted',
      )
      const rejAudit = f.sqls.ops.prepare(
        'SELECT level, meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1',
      ).get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { level: string; meta: string }
      assert.equal(rejAudit.level, 'warn')
      assert.equal(JSON.parse(rejAudit.meta).status, 'rejected')
      assert.equal(JSON.parse(rejAudit.meta).error_code, 'premarket_rebuild_not_halted')
    })
  } finally {
    f.close()
  }
})

test('(1b / B1) ops audit failure (DROP TABLE system_logs) after seal commit does NOT roll back or split heads; readL4ExecutionPlan stays healthy', async () => {
  const { f, oldSigned, newSigned, oldReview } = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: D1 DB is overloaded.',
    nowMs: atTw('08:20:00'),
  })
  // Simulate ops DB audit write failure (e.g., overloaded or missing table) while paper DB commits cleanly.
  f.sqls.ops.exec('DROP TABLE system_logs')
  try {
    await withPaperExecutionScope(f.ports, async () => {
      const result = await rebuildPremarketAfterInfraHalt(
        f.env,
        { caller: 'wei-admin', reason: 'B1 ops audit failure resilience test' },
        {
          checkRisk: healthyRisk as any,
          recomputePlan: async () => ({
            status: 'computed',
            ...newSigned,
            request_id: 'f'.repeat(64),
          }),
          setupPendingBuys: makeReadySetupPending(newSigned.plan.plan_id),
        },
      )

      assert.equal(result.status, 'rebuilt')
      assert.equal(result.audit_pending, true, 'must flag audit_pending=true when ops audit write fails post-commit')
      assert.equal(result.new_plan_id, newSigned.plan.plan_id)

      // Both heads and activated flags remain 100% consistent on newPlan / newReview.
      const l4Head = f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { checksum: string; plan_id: string }
      const oldAct = f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(oldSigned.plan.plan_id) as { activated: number }
      const newAct = f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(newSigned.plan.plan_id) as { activated: number }
      assert.equal(l4Head.plan_id, newSigned.plan.plan_id)
      assert.equal(dHead.plan_id, newSigned.plan.plan_id)
      assert.equal(dHead.checksum, result.new_review_checksum)
      assert.notEqual(dHead.checksum, oldReview.checksum)
      assert.equal(oldAct.activated, 0)
      assert.equal(newAct.activated, 1)

      // Critical B1 invariant: readL4ExecutionPlan MUST succeed (never daily_plan_base_missing).
      const execView = await readL4ExecutionPlan(f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, newSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.checksum, result.new_review_checksum)
    })
  } finally {
    f.close()
  }
})

test('(2) halted(P3 black-light) and genuine risk halts are rejected without calling controller or mutating state, and audited (m2)', async () => {
  for (const genuineReason of [
    '[P3] P3: canonical market risk black: stress>=80',
    '[P3] P3: canonical market risk black: stress>=80 | [P7] P7 risk check unavailable: D1 overloaded',
    '[S1] 【S1】Kill switch active (manual emergency stop)',
    '[P7] R33 3 個不重疊批次中 3 批 Ê>成本選股的實現超額低於池平均 0',
  ]) {
    const { f, oldSigned, oldReview } = await seedHaltedPremarket({
      haltReason: genuineReason,
      nowMs: atTw('08:20:00'),
    })
    let controllerCalled = false
    try {
      await withPaperExecutionScope(f.ports, async () => {
        await assert.rejects(
          rebuildPremarketAfterInfraHalt(
            f.env,
            { caller: 'wei-admin', reason: 'should fail' },
            {
              checkRisk: healthyRisk as any,
              recomputePlan: async () => {
                controllerCalled = true
                throw new Error('must not be called')
              },
            },
          ),
          (err: unknown) => err instanceof PremarketRebuildError && err.status === 409 && err.code === 'premarket_rebuild_not_infra_halt',
        )
        assert.equal(controllerCalled, false, 'controller must not be called for genuine risk halt')
        const head = f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
          .get(TRADE_DATE) as { checksum: string; plan_id: string }
        assert.equal(head.checksum, oldReview.checksum)
        assert.equal(head.plan_id, oldSigned.plan.plan_id)

        const audit = f.sqls.ops.prepare('SELECT level, meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
          .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { level: string; meta: string } | undefined
        assert.ok(audit, 'rejected attempt must write an audit row')
        assert.equal(audit.level, 'warn')
        const meta = JSON.parse(audit.meta)
        assert.equal(meta.status, 'rejected')
        assert.equal(meta.error_code, 'premarket_rebuild_not_infra_halt')
        assert.equal(meta.caller, 'wei-admin')
      })
    } finally {
      f.close()
    }
  }
})

test('(2b / m1) liveRisk still halted rejects with 409 premarket_rebuild_risk_still_halted, 0 controller calls, 0 writes, and writes rejected audit', async () => {
  const { f, oldSigned, oldReview } = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: D1 DB is overloaded.',
    nowMs: atTw('08:20:00'),
  })
  let controllerCalled = false
  try {
    await withPaperExecutionScope(f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          f.env,
          { caller: 'wei-admin', reason: 'retry while P7 still down' },
          {
            checkRisk: async () => ({
              ...(await healthyRisk()),
              halt: true,
              haltReasons: ['[P7] P7 risk check unavailable: D1_ERROR: still overloaded'],
              reason: '[P7] P7 risk check unavailable: D1_ERROR: still overloaded',
            }) as any,
            recomputePlan: async () => {
              controllerCalled = true
              throw new Error('must not be called when live risk is still halted')
            },
          },
        ),
        (err: unknown) => err instanceof PremarketRebuildError && err.status === 409 && err.code === 'premarket_rebuild_risk_still_halted',
      )

      assert.equal(controllerCalled, false, 'controller must not be called while live risk is halted')
      const l4Head = f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { checksum: string; plan_id: string }
      assert.equal(l4Head.plan_id, oldSigned.plan.plan_id)
      assert.equal(dHead.checksum, oldReview.checksum)
      assert.equal(dHead.plan_id, oldSigned.plan.plan_id)

      const audit = f.sqls.ops.prepare('SELECT level, meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { level: string; meta: string } | undefined
      assert.ok(audit)
      assert.equal(audit.level, 'warn')
      assert.equal(JSON.parse(audit.meta).status, 'rejected')
      assert.equal(JSON.parse(audit.meta).error_code, 'premarket_rebuild_risk_still_halted')
    })
  } finally {
    f.close()
  }
})

test('(3) past 08:45 premarketPublicationCutoff is rejected (both before start and if clock crosses 08:45 mid-recompute) and audited', async () => {
  // 3a. Called at exact 08:45:00 cutoff -> rejected immediately
  const s1 = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:45:00'),
  })
  try {
    await withPaperExecutionScope(s1.f.ports, async () => {
      let called = false
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s1.f.env,
          { caller: 'wei-admin', reason: 'late rebuild' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => {
              called = true
              return { status: 'computed', ...s1.newSigned }
            },
          },
        ),
        (err: unknown) => err instanceof PremarketRebuildError && err.status === 409 && err.code === 'premarket_rebuild_past_cutoff',
      )
      assert.equal(called, false)
      const audit = s1.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string } | undefined
      assert.ok(audit)
      assert.equal(JSON.parse(audit.meta).error_code, 'premarket_rebuild_past_cutoff')
    })
  } finally {
    s1.f.close()
  }

  // 3b. Started at 08:44:40, controller took 25s -> crossed 08:45:05 before commit -> rejected, 0 DB writes
  const s2 = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:44:40'),
  })
  try {
    await withPaperExecutionScope(s2.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s2.f.env,
          { caller: 'wei-admin', reason: 'crosses cutoff' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => {
              advancePaperExecutionClock(atTw('08:45:05'))
              return { status: 'computed', ...s2.newSigned }
            },
          },
        ),
        (err: unknown) => err instanceof PremarketRebuildError && err.status === 409 && err.code === 'premarket_rebuild_past_cutoff',
      )
      const head = s2.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dhead = s2.f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { checksum: string; plan_id: string }
      assert.equal(head.plan_id, s2.oldSigned.plan.plan_id)
      assert.equal(dhead.checksum, s2.oldReview.checksum)
    })
  } finally {
    s2.f.close()
  }
})

test('(4) mid-rebuild failure atomically rolls back BOTH heads, activated flags, pending run, and KV to exact pre-rebuild state', async () => {
  // 4a. Failure during setupMorningPendingBuys (after atomic dual-head swap) -> atomic dual-head rollback
  const s1 = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  const origKvBefore = await s1.f.env.KV.get(`paper:pending_buys:${TRADE_DATE}`)
  try {
    await withPaperExecutionScope(s1.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s1.f.env,
          { caller: 'wei-admin', reason: 'test mid-rebuild pending failure' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...s1.newSigned }),
            setupPendingBuys: async () => {
              throw new Error('simulated_pending_buy_write_failure')
            },
          },
        ),
        /simulated_pending_buy_write_failure/,
      )

      // Old plan restored to activated=1 at head; new plan activated=0.
      const oldPlanRow = s1.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s1.oldSigned.plan.plan_id) as { activated: number }
      const newPlanRow = s1.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s1.newSigned.plan.plan_id) as { activated: number }
      const headRow = s1.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1')
        .get() as { plan_id: string }
      assert.equal(oldPlanRow.activated, 1, 'old plan must be restored to activated=1')
      assert.equal(newPlanRow.activated, 0, 'failed new plan must be deactivated')
      assert.equal(headRow.plan_id, s1.oldSigned.plan.plan_id, 'l4 head must remain on old plan')

      // Daily seal rolled back to revision 0 and rev 1 removed cleanly.
      const dhead = s1.f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { checksum: string; plan_id: string }
      const revCount = s1.f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_daily_plan_reviews_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { n: number }
      assert.equal(dhead.checksum, s1.oldReview.checksum)
      assert.equal(dhead.plan_id, s1.oldSigned.plan.plan_id)
      assert.equal(revCount.n, 1)

      // Old halted pending run and KV preserved.
      const activeRun = s1.f.sqls.paper.prepare("SELECT id, status FROM pending_buy_runs WHERE trade_date=? AND status!='superseded' ORDER BY id DESC LIMIT 1")
        .get(TRADE_DATE) as { id: number; status: string }
      assert.equal(activeRun.id, s1.oldRunId)
      assert.equal(activeRun.status, 'halted')
      assert.equal(await s1.f.env.KV.get(`paper:pending_buys:${TRADE_DATE}`), origKvBefore)

      // Execution reader still resolves old plan + old review cleanly.
      const execView = await readL4ExecutionPlan(s1.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, s1.oldSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.checksum, s1.oldReview.checksum)

      // Rollback audit entry recorded.
      const audit = s1.f.sqls.ops.prepare('SELECT level, meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { level: string; meta: string }
      assert.equal(audit.level, 'warn')
      assert.equal(JSON.parse(audit.meta).status, 'rolled_back')
    })
  } finally {
    s1.f.close()
  }

  // 4b. Cutoff elapsed during setupPendingBuys (after pending_buy_runs already replaced) -> atomic rollback restores both heads + old halted run + KV
  const s2 = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:44:50'),
  })
  const origKvBefore2 = await s2.f.env.KV.get(`paper:pending_buys:${TRADE_DATE}`)
  try {
    await withPaperExecutionScope(s2.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s2.f.env,
          { caller: 'wei-admin', reason: 'test cutoff elapsed during pending regen' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...s2.newSigned }),
            setupPendingBuys: async (env) => {
              await makeReadySetupPending(s2.newSigned.plan.plan_id)(env)
              advancePaperExecutionClock(atTw('08:45:02'))
            },
          },
        ),
        (err: unknown) => err instanceof PremarketRebuildError && err.code === 'premarket_rebuild_past_cutoff',
      )

      // Old plan, head, daily seal, pending run, and KV all rolled back cleanly.
      const headRow = s2.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dhead = s2.f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { checksum: string; plan_id: string }
      const activeRun = s2.f.sqls.paper.prepare("SELECT id, status FROM pending_buy_runs WHERE trade_date=? AND status!='superseded' ORDER BY id DESC LIMIT 1")
        .get(TRADE_DATE) as { id: number; status: string }
      assert.equal(headRow.plan_id, s2.oldSigned.plan.plan_id)
      assert.equal(dhead.checksum, s2.oldReview.checksum)
      assert.equal(dhead.plan_id, s2.oldSigned.plan.plan_id)
      assert.equal(activeRun.id, s2.oldRunId, 'old halted pending_buy_runs row must be restored as active')
      assert.equal(activeRun.status, 'halted')
      assert.equal(await s2.f.env.KV.get(`paper:pending_buys:${TRADE_DATE}`), origKvBefore2)

      const execView = await readL4ExecutionPlan(s2.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, s2.oldSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.checksum, s2.oldReview.checksum)
    })
  } finally {
    s2.f.close()
  }
})

test('admin route POST /api/internal/premarket/infra-halt-rebuild requires service token and validates inputs', async () => {
  const { f } = await seedHaltedPremarket({
    haltReason: '[P3] P3: canonical market risk black: stress>=80',
    nowMs: atTw('08:20:00'),
  })
  try {
    await withPaperExecutionScope(f.ports, async () => {
      // Missing auth -> 401
      const unauth = await adminControlRoutes.fetch(
        new Request('https://worker.test/api/internal/premarket/infra-halt-rebuild', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ caller: 'wei', reason: 'test' }),
        }),
        f.env,
      )
      assert.equal(unauth.status, 401)

      // Valid auth + missing reason -> 400
      const badReq = await adminControlRoutes.fetch(
        new Request('https://worker.test/api/internal/premarket/infra-halt-rebuild', {
          method: 'POST',
          headers: { Authorization: 'Bearer test-service-token', 'Content-Type': 'application/json' },
          body: JSON.stringify({ caller: 'wei' }),
        }),
        f.env,
      )
      assert.equal(badReq.status, 400)
      const badReqBody = await badReq.json() as any
      assert.equal(badReqBody.error, 'premarket_rebuild_reason_required')
      assert.equal(badReqBody.outcome, 'rejected')

      // Valid auth + P3 black-light halt -> 409 premarket_rebuild_not_infra_halt
      const p3Denied = await adminControlRoutes.fetch(
        new Request('https://worker.test/api/internal/premarket/infra-halt-rebuild', {
          method: 'POST',
          headers: { Authorization: 'Bearer test-service-token', 'Content-Type': 'application/json' },
          body: JSON.stringify({ caller: 'wei', reason: 'check p3 guard' }),
        }),
        f.env,
      )
      assert.equal(p3Denied.status, 409)
      const p3DeniedBody = await p3Denied.json() as any
      assert.equal(p3DeniedBody.error, 'premarket_rebuild_not_infra_halt')
      assert.equal(p3DeniedBody.outcome, 'rejected')
    })
  } finally {
    f.close()
  }
})

test('(N1-a / Probe A) concurrent daily-head restriction during recomputePlan fails CAS all-or-nothing without touching L4 head or activated', async () => {
  const s = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  try {
    await withPaperExecutionScope(s.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s.f.env,
          { caller: 'wei-admin', reason: 'probe A concurrent daily head advance' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => {
              await restrictDailyExecutionPlan(s.f.env, s.oldSigned.plan.plan_id, [
                { symbol: '2330', maxWeight: 0, reason: 'concurrent_restriction' },
              ])
              return { status: 'computed', ...s.newSigned }
            },
            setupPendingBuys: makeReadySetupPending(s.newSigned.plan.plan_id),
          },
        ),
        (err: unknown) => err instanceof PremarketRebuildError && err.status === 409 && err.code === 'premarket_rebuild_plan_swap_conflict',
      )

      const l4Head = s.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = s.f.sqls.paper.prepare('SELECT plan_id, checksum FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { plan_id: string; checksum: string }
      const oldAct = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.oldSigned.plan.plan_id) as { activated: number }
      const newRow = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.newSigned.plan.plan_id) as { activated: number } | undefined
      assert.equal(l4Head.plan_id, s.oldSigned.plan.plan_id, 'L4 head must remain on old plan when daily-head CAS fails')
      assert.equal(dHead.plan_id, s.oldSigned.plan.plan_id, 'daily head must remain on old plan')
      assert.equal(oldAct.activated, 1, 'old plan must stay activated=1')
      assert.equal(newRow?.activated ?? 0, 0, 'new plan must never be activated on CAS conflict')

      const execView = await readL4ExecutionPlan(s.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, s.oldSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.revision, 1, 'concurrent restriction rev1 on old plan remains readable')

      const audit = s.f.sqls.ops.prepare('SELECT level, meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { level: string; meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(audit.level, 'warn')
      assert.equal(meta.status, 'rejected')
      assert.equal(meta.error_code, 'premarket_rebuild_plan_swap_conflict')
    })
  } finally {
    s.f.close()
  }
})

test('(N1-b / Probe B) mid-batch trigger abort on paper_daily_plan_heads_v1 rolls back entire dual-head swap atomically', async () => {
  const s = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  s.f.sqls.paper.exec("CREATE TRIGGER probe_abort BEFORE UPDATE ON paper_daily_plan_heads_v1 BEGIN SELECT RAISE(ABORT,'probe_daily_head_abort'); END")
  try {
    await withPaperExecutionScope(s.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s.f.env,
          { caller: 'wei-admin', reason: 'probe B mid-batch abort' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...s.newSigned }),
            setupPendingBuys: makeReadySetupPending(s.newSigned.plan.plan_id),
          },
        ),
        /probe_daily_head_abort/,
      )
      s.f.sqls.paper.exec('DROP TRIGGER probe_abort')

      const l4Head = s.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = s.f.sqls.paper.prepare('SELECT plan_id, checksum FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { plan_id: string; checksum: string }
      const oldAct = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.oldSigned.plan.plan_id) as { activated: number }
      const newRow = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.newSigned.plan.plan_id) as { activated: number } | undefined
      const revCount = s.f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_daily_plan_reviews_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { n: number }
      assert.equal(l4Head.plan_id, s.oldSigned.plan.plan_id, 'L4 head must be rolled back with daily head in same batch')
      assert.equal(dHead.plan_id, s.oldSigned.plan.plan_id)
      assert.equal(dHead.checksum, s.oldReview.checksum)
      assert.equal(oldAct.activated, 1)
      assert.equal(newRow, undefined, 'aborted single batch must leave no inserted new plan row')
      assert.equal(revCount.n, 1, 'aborted single batch must leave no inserted rev1 review row')

      const execView = await readL4ExecutionPlan(s.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, s.oldSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.revision, 0)

      const audit = s.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      assert.equal(JSON.parse(audit.meta).status, 'rejected')
    })
  } finally {
    s.f.close()
  }
})

test('(N2 / Probe C) rollback TOCTOU with concurrent rev2 on newPlan stays all-or-nothing no-op without splitting heads', async () => {
  const s = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  const dbs = s.f.ports.databases
  const origPrepare = dbs.paper.prepare
  let armed = false
  dbs.paper.prepare = (q: string, a?: any[]) => {
    const st = origPrepare(q, a)
    if (armed && q === 'SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?') {
      return {
        ...st,
        bind: (...v: any[]) => {
          const b = st.bind(...v)
          return {
            ...b,
            first: async () => {
              const r = await b.first()
              armed = false
              // Concurrent restriction advances daily head to rev2 on newPlan right after catch readback,
              // before rollbackDualHeadAndPending runs.
              await restrictDailyExecutionPlan(s.f.env, s.newSigned.plan.plan_id, [
                { symbol: '2330', maxWeight: 0.05, reason: 'concurrent_cap_toctou' },
              ])
              return r
            },
          }
        },
      }
    }
    return st
  }
  try {
    await withPaperExecutionScope(s.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          s.f.env,
          { caller: 'wei-admin', reason: 'probe C rollback TOCTOU' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...s.newSigned }),
            setupPendingBuys: async () => {
              armed = true
              throw new Error('probe_pending_failure')
            },
          },
        ),
        /probe_pending_failure/,
      )
      dbs.paper.prepare = origPrepare

      // Rollback daily-head CAS must match 0 rows and gate EVERY statement -> both heads stay on newPlan rev2.
      const l4Head = s.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = s.f.sqls.paper.prepare('SELECT plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { plan_id: string }
      const newAct = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.newSigned.plan.plan_id) as { activated: number }
      assert.equal(l4Head.plan_id, s.newSigned.plan.plan_id, 'L4 head must NOT revert while daily head is on rev2')
      assert.equal(dHead.plan_id, s.newSigned.plan.plan_id)
      assert.equal(newAct.activated, 1, 'new plan must remain activated=1 so execution never breaks')

      const execView = await readL4ExecutionPlan(s.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, s.newSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.revision, 2)

      const audit = s.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'rollback_skipped', 'audit must report rollback_skipped when rollback CAS was a no-op')
      assert.equal(meta.observed_l4_plan_id, s.newSigned.plan.plan_id)
      assert.equal(meta.observed_daily_plan_id, s.newSigned.plan.plan_id)
    })
  } finally {
    dbs.paper.prepare = origPrepare
    s.f.close()
  }
})

test('(N3 / Probe C2 + Probe D + KV isolation) catch classifies actual DB heads accurately and KV failure never masks primary error or audit', async () => {
  // Probe C2: concurrent rev2 during setupPendingBuys before catch read -> rollback skipped, audit='rollback_skipped'
  const c2 = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  try {
    await withPaperExecutionScope(c2.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          c2.f.env,
          { caller: 'wei-admin', reason: 'probe C2' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...c2.newSigned }),
            setupPendingBuys: async () => {
              await restrictDailyExecutionPlan(c2.f.env, c2.newSigned.plan.plan_id, [
                { symbol: '2330', maxWeight: 0.05, reason: 'concurrent_cap_c2' },
              ])
              throw new Error('probe_c2_pending_failure')
            },
          },
        ),
        /probe_c2_pending_failure/,
      )
      const execView = await readL4ExecutionPlan(c2.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, c2.newSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.revision, 2)
      const audit = c2.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'rollback_skipped')
      assert.equal(meta.observed_l4_plan_id, c2.newSigned.plan.plan_id)
      assert.equal(meta.observed_daily_plan_id, c2.newSigned.plan.plan_id)
    })
  } finally {
    c2.f.close()
  }

  // Probe D: D1 readback fails after commitDualHeadSwap batch already committed -> audit='commit_ambiguous', NOT 'rejected'
  const d = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  const dbs = d.f.ports.databases
  const origPrepare = dbs.paper.prepare
  dbs.paper.prepare = (q: string, a?: any[]) => {
    const st = origPrepare(q, a)
    if (q === 'SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1') {
      return {
        ...st,
        first: async () => {
          throw new Error('D1_ERROR: probe overloaded on readback')
        },
      }
    }
    return st
  }
  try {
    await withPaperExecutionScope(d.f.ports, async () => {
      let probeDErr: unknown
      try {
        await rebuildPremarketAfterInfraHalt(
          d.f.env,
          { caller: 'wei-admin', reason: 'probe D readback error' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...d.newSigned }),
            setupPendingBuys: makeReadySetupPending(d.newSigned.plan.plan_id),
          },
        )
      } catch (err) {
        probeDErr = err
      }
      assert.ok(probeDErr instanceof PremarketRebuildError)
      assert.equal(probeDErr.status, 500)
      assert.equal(probeDErr.code, 'premarket_rebuild_commit_ambiguous')
      assert.match(probeDErr.message, /probe overloaded on readback/)
      assert.equal(probeDErr.outcome, 'commit_ambiguous')
      assert.deepEqual(probeDErr.observed, { l4_plan_id: null, daily_plan_id: null, daily_checksum: null })
      assert.deepEqual(premarketRebuildErrorPayload(probeDErr), {
        error: 'premarket_rebuild_commit_ambiguous',
        detail: probeDErr.message,
        outcome: 'commit_ambiguous',
        observed: { l4_plan_id: null, daily_plan_id: null, daily_checksum: null },
      })
      dbs.paper.prepare = origPrepare

      // Both heads committed consistently on newPlan rev1; audit must be commit_ambiguous (not rejected).
      const execView = await readL4ExecutionPlan(d.f.env, undefined, TRADE_DATE)
      assert.equal(execView?.plan_id, d.newSigned.plan.plan_id)
      assert.equal(execView?.execution_review?.revision, 1)
      const audit = d.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'commit_ambiguous')
      assert.equal(meta.new_plan_id, d.newSigned.plan.plan_id)
    })
  } finally {
    dbs.paper.prepare = origPrepare
    d.f.close()
  }

  // KV restore error during rollback must NOT mask primary failure or skip rolled_back audit.
  const kvFail = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  const origKvPut = kvFail.f.env.KV.put
  try {
    await withPaperExecutionScope(kvFail.f.ports, async () => {
      await assert.rejects(
        rebuildPremarketAfterInfraHalt(
          kvFail.f.env,
          { caller: 'wei-admin', reason: 'kv restore failure isolation' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...kvFail.newSigned }),
            setupPendingBuys: async () => {
              kvFail.f.env.KV.put = async () => {
                throw new Error('KV_ERROR: simulated kv put down')
              }
              throw new Error('primary_pending_failure')
            },
          },
        ),
        /primary_pending_failure/,
        'KV restore failure must never mask the primary rebuild error',
      )
      const audit = kvFail.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      assert.equal(JSON.parse(audit.meta).status, 'rolled_back')
    })
  } finally {
    kvFail.f.env.KV.put = origKvPut
    kvFail.f.close()
  }
})

test('(N4 / Probe P2) headsSwapped + ready run + cutoff elapsed + catch readback D1 error still executes gated rollback', async () => {
  const s = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:44:50'),
  })
  const origKvBefore = await s.f.env.KV.get(`paper:pending_buys:${TRADE_DATE}`)
  const dbs = s.f.ports.databases
  const origPrepare = dbs.paper.prepare
  let armed = false
  dbs.paper.prepare = (q: string, a?: any[]) => {
    const st = origPrepare(q, a)
    if (armed && q === 'SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1') {
      armed = false
      return {
        ...st,
        first: async () => {
          throw new Error('D1_ERROR: overloaded (catch readback)')
        },
      }
    }
    return st
  }
  const ready = makeReadySetupPending(s.newSigned.plan.plan_id)
  try {
    await withPaperExecutionScope(s.f.ports, async () => {
      let caught: unknown
      try {
        await rebuildPremarketAfterInfraHalt(
          s.f.env,
          { caller: 'wei-admin', reason: 'probe P2 catch readback failure after cutoff' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...s.newSigned }),
            setupPendingBuys: async (env) => {
              await ready(env)
              armed = true
              advancePaperExecutionClock(atTw('08:45:02'))
            },
          },
        )
      } catch (err) {
        caught = err
      }
      assert.ok(caught instanceof PremarketRebuildError)
      assert.equal(caught.status, 409)
      assert.equal(caught.code, 'premarket_rebuild_past_cutoff')
      assert.equal(caught.outcome, 'rolled_back')
      assert.deepEqual(caught.observed, {
        l4_plan_id: s.oldSigned.plan.plan_id,
        daily_plan_id: s.oldSigned.plan.plan_id,
        daily_checksum: s.oldReview.checksum,
      })

      // Both heads, activated flags, pending runs (ready superseded, old halted restored), and KV rolled back.
      const l4Head = s.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = s.f.sqls.paper.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { checksum: string; plan_id: string }
      const activeRuns = s.f.sqls.paper.prepare("SELECT id, status FROM pending_buy_runs WHERE trade_date=? AND status!='superseded' ORDER BY id")
        .all(TRADE_DATE) as Array<{ id: number; status: string }>
      assert.equal(l4Head.plan_id, s.oldSigned.plan.plan_id)
      assert.equal(dHead.plan_id, s.oldSigned.plan.plan_id)
      assert.equal(dHead.checksum, s.oldReview.checksum)
      assert.deepEqual(
        activeRuns.map((r) => ({ id: r.id, status: r.status })),
        [{ id: s.oldRunId, status: 'halted' }],
      )
      assert.equal(await s.f.env.KV.get(`paper:pending_buys:${TRADE_DATE}`), origKvBefore)

      const audit = s.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'rolled_back')
      assert.equal(meta.error_code, 'premarket_rebuild_past_cutoff')
      assert.equal(meta.observed_l4_plan_id, s.oldSigned.plan.plan_id)
      assert.equal(meta.observed_daily_plan_id, s.oldSigned.plan.plan_id)
    })
  } finally {
    dbs.paper.prepare = origPrepare
    s.f.close()
  }
})

test('(N4 / Probe P1 + post-rollback readback failure) rollback errors never mask primary error and always write commit_ambiguous audit', async () => {
  // P1: rollback batch itself throws D1_ERROR: overloaded
  const p1 = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  const p1Db = p1.f.ports.databases.paper
  const origBatch = p1Db.batch
  let batchCount = 0
  p1Db.batch = async (stmts: any[]) => {
    batchCount += 1
    if (batchCount === 2) throw new Error('D1_ERROR: overloaded (rollback batch)')
    return origBatch(stmts)
  }
  try {
    await withPaperExecutionScope(p1.f.ports, async () => {
      let caught: unknown
      try {
        await rebuildPremarketAfterInfraHalt(
          p1.f.env,
          { caller: 'wei-admin', reason: 'probe P1 rollback batch throw' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...p1.newSigned }),
            setupPendingBuys: async () => {
              throw new Error('primary_pending_failure')
            },
          },
        )
      } catch (err) {
        caught = err
      }
      assert.ok(caught instanceof PremarketRebuildError)
      assert.equal(caught.status, 500)
      assert.equal(caught.code, 'premarket_rebuild_commit_ambiguous')
      assert.match(caught.message, /primary_pending_failure/, 'rollback batch error must NOT mask original error')
      assert.equal(caught.outcome, 'commit_ambiguous')
      assert.equal(caught.observed?.l4_plan_id, p1.newSigned.plan.plan_id)
      assert.equal(caught.observed?.daily_plan_id, p1.newSigned.plan.plan_id)

      const payload = premarketRebuildErrorPayload(caught)
      assert.equal(payload.error, 'premarket_rebuild_commit_ambiguous')
      assert.equal(payload.outcome, 'commit_ambiguous')
      assert.equal(payload.observed?.l4_plan_id, p1.newSigned.plan.plan_id)

      const audit = p1.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'commit_ambiguous')
      assert.match(meta.error, /primary_pending_failure/)
      assert.match(meta.rollback_error, /rollback batch/)
      assert.equal(meta.observed_l4_plan_id, p1.newSigned.plan.plan_id)
      assert.equal(meta.observed_daily_plan_id, p1.newSigned.plan.plan_id)
    })
  } finally {
    p1Db.batch = origBatch
    p1.f.close()
  }

  // P1b: rollback batch succeeds, then post-rollback head readback throws D1_ERROR -> unknown -> commit_ambiguous with null observed (not stale pre-rollback heads)
  const p1b = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  const p1bDb = p1b.f.ports.databases.paper
  const origPrepare = p1bDb.prepare
  let l4SelectCount = 0
  let failPostRollbackRead = false
  p1bDb.prepare = (q: string, a?: any[]) => {
    const st = origPrepare(q, a)
    if (failPostRollbackRead && q === 'SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1') {
      l4SelectCount += 1
      if (l4SelectCount === 2) {
        return {
          ...st,
          first: async () => {
            throw new Error('D1_ERROR: overloaded (post-rollback readback)')
          },
        }
      }
    }
    return st
  }
  try {
    await withPaperExecutionScope(p1b.f.ports, async () => {
      let caught: unknown
      try {
        await rebuildPremarketAfterInfraHalt(
          p1b.f.env,
          { caller: 'wei-admin', reason: 'probe P1b post-rollback readback failure' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...p1b.newSigned }),
            setupPendingBuys: async () => {
              failPostRollbackRead = true
              throw new PremarketRebuildError(409, 'premarket_rebuild_pending_not_ready', 'status=halted')
            },
          },
        )
      } catch (err) {
        caught = err
      }
      assert.ok(caught instanceof PremarketRebuildError)
      assert.equal(caught.status, 409, 'original PremarketRebuildError status must be preserved')
      assert.equal(caught.code, 'premarket_rebuild_pending_not_ready')
      assert.equal(caught.outcome, 'commit_ambiguous')
      assert.deepEqual(caught.observed, { l4_plan_id: null, daily_plan_id: null, daily_checksum: null })

      const audit = p1b.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'commit_ambiguous')
      assert.equal(meta.error_code, 'premarket_rebuild_pending_not_ready')
      assert.match(meta.rollback_error, /post-rollback readback/)
      assert.equal(meta.observed_l4_plan_id, null)
      assert.equal(meta.observed_daily_plan_id, null)
    })
  } finally {
    p1bDb.prepare = origPrepare
    p1b.f.close()
  }
})

test('(N6 / Probe P5 + N5) independent L4 head advance makes rollback a full no-op and exposes rollback_skipped outcome on error payload', async () => {
  const s = await seedHaltedPremarket({
    haltReason: '[P7] P7 risk check unavailable: D1_ERROR: overloaded',
    nowMs: atTw('08:20:00'),
  })
  try {
    await withPaperExecutionScope(s.f.ports, async () => {
      let caught: unknown
      try {
        await rebuildPremarketAfterInfraHalt(
          s.f.env,
          { caller: 'wei-admin', reason: 'probe P5 independent L4 head advance' },
          {
            checkRisk: healthyRisk as any,
            recomputePlan: async () => ({ status: 'computed', ...s.newSigned }),
            setupPendingBuys: async () => {
              s.f.sqls.paper.prepare(`
                INSERT INTO l4_portfolio_plans_v1(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
                VALUES('zzzzzzzz', 1, ?, ?, 1, ?, '{}')
              `).run(SIGNAL_DATE, POLICY_ID, SNAPSHOT_ID)
              s.f.sqls.paper.prepare("UPDATE l4_portfolio_head_v1 SET plan_id='zzzzzzzz' WHERE account_id=1").run()
              throw new Error('primary_p5')
            },
          },
        )
      } catch (err) {
        caught = err
      }
      assert.ok(caught instanceof PremarketRebuildError)
      assert.equal(caught.status, 500)
      assert.equal(caught.code, 'premarket_rebuild_rollback_skipped')
      assert.match(caught.message, /primary_p5/)
      assert.equal(caught.outcome, 'rollback_skipped')
      assert.equal(caught.observed?.l4_plan_id, 'zzzzzzzz')
      assert.equal(caught.observed?.daily_plan_id, s.newSigned.plan.plan_id)

      const payload = premarketRebuildErrorPayload(caught)
      assert.equal(payload.outcome, 'rollback_skipped')
      assert.equal(payload.observed?.l4_plan_id, 'zzzzzzzz')
      assert.equal(payload.observed?.daily_plan_id, s.newSigned.plan.plan_id)

      // Full no-op: daily head stays on newPlan rev1, oldPlan stays activated=0, newPlan stays activated=1, rev1 retained.
      const l4Head = s.f.sqls.paper.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').get() as { plan_id: string }
      const dHead = s.f.sqls.paper.prepare('SELECT plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { plan_id: string }
      const oldAct = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.oldSigned.plan.plan_id) as { activated: number }
      const newAct = s.f.sqls.paper.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .get(s.newSigned.plan.plan_id) as { activated: number }
      const revCount = s.f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_daily_plan_reviews_v1 WHERE account_id=1 AND trade_date=?')
        .get(TRADE_DATE) as { n: number }
      assert.equal(l4Head.plan_id, 'zzzzzzzz')
      assert.equal(dHead.plan_id, s.newSigned.plan.plan_id, 'daily head must NOT revert when L4 head moved independently')
      assert.equal(oldAct.activated, 0, 'old plan must remain deactivated on full no-op')
      assert.equal(newAct.activated, 1, 'new plan must remain activated on full no-op')
      assert.equal(revCount.n, 2, 'rev1 review must NOT be deleted on full no-op')

      const audit = s.f.sqls.ops.prepare('SELECT meta FROM system_logs WHERE cron_name=? ORDER BY id DESC LIMIT 1')
        .get(PREMARKET_INFRA_REBUILD_AUDIT_CRON) as { meta: string }
      const meta = JSON.parse(audit.meta)
      assert.equal(meta.status, 'rollback_skipped')
      assert.equal(meta.observed_l4_plan_id, 'zzzzzzzz')
      assert.equal(meta.observed_daily_plan_id, s.newSigned.plan.plan_id)
    })
  } finally {
    s.f.close()
  }
})
