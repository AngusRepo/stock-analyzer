import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { previewP5Recovery, applyP5Recovery, p5WindowSessions, type P5RecoveryCircuit, type P5RecoveryWindow } from './p5Recovery'
import { checkP5Losses, type P5LossGuardPolicy } from './riskChecks/p5Losses'
import { checkP1Mdd } from './riskChecks/p1Mdd'
import { checkP8DailyPnl } from './riskChecks/p8DailyPnl'
import { checkS1KillSwitch } from './riskChecks/s1KillSwitch'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { adminConfigCoreRoutes } from '../routes/adminConfigCoreRoutes'
import { withPaperExecutionScope } from './paperExecutionScope'
import { R33_LOSS_GUARD } from './r33LossGuard.testSupport'

const deps = { defaults: { halt: false, maxPositionPct: .3, buyConfThreshold: .6, sellConfThreshold: .4 }, effectiveBuy: .6, effectiveSell: .4 }
const CONFIRMED_LOSS_GUARD: P5LossGuardPolicy = structuredClone(R33_LOSS_GUARD)

let sellSeq = 0
function sell(f: ReturnType<typeof l4NativeFixture>, account = 1, pnl = -100) {
  sellSeq += 1
  const symbol = String(2300 + sellSeq)
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(?,?,'sell',100,90,9000,?,'2026-09-11 05:00:00')`).run(
    account,
    symbol,
    JSON.stringify({ realized_pnl: pnl, exit_category: 'hard_stop', entry_date: '2026-08-20' }),
  )
}
async function p5Window(f: ReturnType<typeof l4NativeFixture>) {
  const policy = structuredClone(CONFIRMED_LOSS_GUARD)
  const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
  return { policy, sessions }
}
function windowSell(
  f: ReturnType<typeof l4NativeFixture>,
  symbol: string,
  entryDate: string,
  createdAt: string,
  pnl: number,
  exitCategory: 'hard_stop' | 'structural_stop' | 'model_rotation' = 'hard_stop',
  account = 1,
) {
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(?,?,'sell',100,90,9000,?,?)`).run(
    account,
    symbol,
    JSON.stringify({ realized_pnl: pnl, exit_category: exitCategory, entry_date: entryDate }),
    createdAt,
  )
}
async function request(f: ReturnType<typeof l4NativeFixture>, circuit: P5RecoveryCircuit = f.cfg.circuit, window?: P5RecoveryWindow) {
  const win = window ?? await p5Window(f)
  return { ...await previewP5Recovery(f.env.PAPER_DB, 1, circuit, win), request_id: 'incident-july-rearm',
    incident_ref: 'incident/july', repair_version: 'test-repaired-version', validation_ref: 'audits/repair.json',
    validation_sha256: 'a'.repeat(64), approved_by: 'test-operator' }
}

test('old losses scale without halting; explicit re-arm preserves history; three new losses scale again', async () => {
  const f = l4NativeFixture()
  try {
    const win = await p5Window(f)
    for (let i=0;i<3;i++) sell(f)
    const orders = f.sqls.paper.prepare('SELECT * FROM paper_orders').all()
    const accounts = f.sqls.paper.prepare('SELECT * FROM paper_accounts').all()
    const scaled = (await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result
    assert.equal(scaled?.halt, false)
    assert.equal(scaled?.maxPositionPct, .15)
    const body = await request(f, f.cfg.circuit, win)
    assert.equal((await applyP5Recovery(f.env.PAPER_DB, 1, body, f.cfg.circuit, win)).written, true)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result, null)
    assert.deepEqual(f.sqls.paper.prepare('SELECT * FROM paper_orders').all(), orders)
    assert.deepEqual(f.sqls.paper.prepare('SELECT * FROM paper_accounts').all(), accounts)
    assert.equal((await applyP5Recovery(f.env.PAPER_DB, 1, body, f.cfg.circuit, win)).written, false)
    await assert.rejects(applyP5Recovery(f.env.PAPER_DB, 1, { ...body, repair_version: 'different' }, f.cfg.circuit, win), /request_id_conflict/)
    assert.throws(() => f.sqls.paper.exec('DELETE FROM paper_p5_rearms_v1'), /append_only/)
    assert.throws(() => f.sqls.paper.exec("UPDATE paper_p5_rearms_v1 SET approved_by='changed'"), /append_only/)
    sell(f); sell(f)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result, null)
    sell(f)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result?.maxPositionPct, .15)
    // Retrying a completed old approval cannot forgive subsequent losses.
    assert.equal((await applyP5Recovery(f.env.PAPER_DB, 1, body, f.cfg.circuit, win)).written, false)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result?.maxPositionPct, .15)
  } finally { f.close() }
})

test('rejects missing repair evidence and stale previews; atomic INSERT catches an intervening sell', async () => {
  const f = l4NativeFixture()
  try {
    const win = await p5Window(f)
    for (let i=0;i<3;i++) sell(f)
    const body = await request(f, f.cfg.circuit, win)
    await assert.rejects(applyP5Recovery(f.env.PAPER_DB, 1, { ...body, validation_ref: '' }, f.cfg.circuit, win), /invalid_evidence/)
    sell(f)
    await assert.rejects(applyP5Recovery(f.env.PAPER_DB, 1, body, f.cfg.circuit, win), /stale_preview/)
    const fresh = await request(f, f.cfg.circuit, win)
    const base = f.env.PAPER_DB
    const racing = { prepare(sql: string) {
      const stmt = base.prepare(sql)
      if (!sql.startsWith('INSERT INTO paper_p5_rearms_v1')) return stmt
      return { bind(...args: any[]) { return { run: async () => { sell(f); return stmt.bind(...args).run() } } } }
    } } as D1Database
    await assert.rejects(applyP5Recovery(racing, 1, fresh, f.cfg.circuit, win), /stale_preview/)
    assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_p5_rearms_v1').get()?.n, 0)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(base, deps, win, null))).result?.maxPositionPct, .15)
  } finally { f.close() }
})

test('account isolation and all other loss/kill-switch controls survive P5 re-arm', async () => {
  const f = l4NativeFixture()
  try {
    const win = await p5Window(f)
    f.sqls.paper.exec('INSERT INTO paper_accounts(id,cash,initial_cash) VALUES(2,1000000,1000000)')
    for (let i=0;i<3;i++) { sell(f,1); sell(f,2) }
    await applyP5Recovery(f.env.PAPER_DB, 1, await request(f, f.cfg.circuit, win), f.cfg.circuit, win)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result, null)
    const other = await withPaperExecutionScope({ ...f.ports, accountId: 2 }, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))
    assert.equal(other.result?.halt, false)
    assert.equal(other.result?.maxPositionPct, .15)
    for (const [date,nav] of [['2026-09-01',1000000],['2026-09-02',900000],['2026-09-03',500000]]) {
      f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(date,nav,nav)
    }
    assert.equal((await checkP1Mdd(f.env.PAPER_DB, f.cfg, deps, null, RISK_CONFIG_FIXTURE))?.halt, true)
    assert.equal((await checkP8DailyPnl(f.env.PAPER_DB, RISK_CONFIG_FIXTURE, deps,
      {tradeDate:'2026-09-03',previousSession:'2026-09-02',currentNav:500000,netExternalFlow:0}))?.halt, true)
    f.kvs.set('trading:risk_config', JSON.stringify({ ...RISK_CONFIG_FIXTURE, system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: true } }))
    assert.equal((await checkS1KillSwitch(f.env.KV, deps))?.halt, true)
  } finally { f.close() }
})

test('admin route requires service authentication, defaults to preview, and requires explicit apply confirmation', async () => {
  const f = l4NativeFixture()
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'test-service-token'
    for (let i=0;i<3;i++) sell(f)
    const url='/api/admin/risk-config/p5-rearm'
    const headers={ Authorization: 'Bearer test-service-token', 'Content-Type': 'application/json' }
    await withPaperExecutionScope(f.ports, async () => {
      assert.equal((await adminConfigCoreRoutes.request(url, { method:'POST' }, f.env)).status,401)
      assert.equal((await adminConfigCoreRoutes.request(url, {method:'POST',headers,body:'null'}, f.env)).status,400)
      const preview = await adminConfigCoreRoutes.request(url, {method:'POST',headers,body:'{}'}, f.env)
      assert.equal(preview.status,200)
      const previewBody = await preview.json() as any
      assert.equal(previewBody.p5_halted,false)
      assert.equal(previewBody.p5_triggered,true)
      assert.equal(previewBody.position_scale,.5)
      assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_p5_rearms_v1').get()?.n,0)
      const body={...await request(f),dry_run:false}
      assert.equal((await adminConfigCoreRoutes.request(url,{method:'POST',headers,body:JSON.stringify(body)},f.env)).status,400)
      const applied=await adminConfigCoreRoutes.request(url,{method:'POST',headers:{...headers,'X-Confirm-P5-Rearm':'true'},body:JSON.stringify(body)},f.env)
      assert.equal(applied.status,200,await applied.clone().text())
      assert.equal(((await applied.json()) as any).mode,'persisted')
      const retry=await adminConfigCoreRoutes.request(url,{method:'POST',headers:{...headers,'X-Confirm-P5-Rearm':'true'},body:JSON.stringify(body)},f.env)
      assert.equal(((await retry.json()) as any).mode,'no_op')
    })
  } finally { f.close() }
})


test('frozen July five-sell PnLs reproduce 4/5 scaling; re-arm preserves the original loss ledger', async () => {
  const f = l4NativeFixture()
  try {
    const win = await p5Window(f)
    // Captured 2026-09-14 account, ascending IDs 89..93. Historical sample, not current production.
    for (const pnl of [-861, -19983, -10590, -5441, 16961]) sell(f, 1, pnl)
    const before = await previewP5Recovery(f.env.PAPER_DB, 1, f.cfg.circuit, win)
    assert.equal(before.summary.losses, 4)
    assert.equal(before.summary.total, 5)
    assert.equal(before.p5_halted, false)
    assert.equal(before.p5_triggered, true)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result?.maxPositionPct, .15)
    const body = await request(f, f.cfg.circuit, win)
    await applyP5Recovery(f.env.PAPER_DB, 1, body, f.cfg.circuit, win)
    assert.equal((await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, win, null))).result, null)
    const retained = f.sqls.paper.prepare(`SELECT SUM(json_extract(note,'$.realized_pnl')) AS pnl FROM paper_orders`).get()
    assert.equal(retained?.pnl, -19914)
  } finally { f.close() }
})

// #241 regression: window triggers (3 losing hard_stops in release window) while legacy latest-5-sells does not (3 later rotations push 1 stopout out of latest 5).
test('lossGuard window triggered when legacy latest-five-sells is not triggered (#241)', async () => {
  const f = l4NativeFixture()
  try {
    const policy = structuredClone(CONFIRMED_LOSS_GUARD)
    const circuit: P5RecoveryCircuit = { ...f.cfg.circuit, lossGuard: policy }
    const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
    const window = { policy, sessions }
    // 3 losing hard_stops inside release window (age 1..3), then 3 model_rotation sells so latest 5 has only 2 stopouts.
    windowSell(f, '2330', '2026-08-20', '2026-09-09 05:00:00', -500, 'hard_stop')
    windowSell(f, '2317', '2026-08-21', '2026-09-10 05:00:00', -600, 'hard_stop')
    windowSell(f, '2454', '2026-08-22', '2026-09-11 05:00:00', -700, 'hard_stop')
    windowSell(f, '2308', '2026-08-25', '2026-09-11 05:10:00', 300, 'model_rotation')
    windowSell(f, '2881', '2026-08-26', '2026-09-11 05:20:00', 400, 'model_rotation')
    windowSell(f, '2882', '2026-08-27', '2026-09-11 05:30:00', 500, 'model_rotation')

    const riskCheck = await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, window, null))
    assert.notEqual(riskCheck.result, null)

    const preview = await previewP5Recovery(f.env.PAPER_DB, 1, circuit, window)
    assert.equal(preview.p5_triggered, true)
    assert.equal(preview.rule, 'loss_guard_window')
    assert.equal(preview.policy, 'circuit.lossGuard')
    assert.equal(preview.position_scale, policy.scale)
    assert.equal(preview.summary.losses, 3)
    assert.equal(preview.summary.total, 3)
    assert.equal(preview.summary.channel, 'stopouts')

    const body = await request(f, circuit, window)
    const applied = await applyP5Recovery(f.env.PAPER_DB, 1, body, circuit, window)
    assert.equal(applied.written, true)

    const afterCheck = await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, window, null))
    assert.equal(afterCheck.result, null)
  } finally { f.close() }
})

// Prod 11/06-12/01 case: legacy latest-5-sells would trigger (4 losing hard_stops, no newer sells), but window released (>= releaseAfterSessions).
test('lossGuard released window rejects re-arm even when legacy latest-five-sells would trigger', async () => {
  const f = l4NativeFixture()
  try {
    const policy = structuredClone(CONFIRMED_LOSS_GUARD)
    const circuit: P5RecoveryCircuit = { ...f.cfg.circuit, lossGuard: policy }
    const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
    const window = { policy, sessions }
    // Newest losing hard_stop is at sessions[releaseAfterSessions] (age === releaseAfterSessions), inside lookbackSessions.
    for (const [i, sym] of ['2330', '2317', '2454', '2308'].entries()) {
      const sellDate = sessions[policy.releaseAfterSessions + i]
      windowSell(f, sym, '2026-08-01', `${sellDate} 05:00:00`, -800, 'hard_stop')
    }

    const preview = await previewP5Recovery(f.env.PAPER_DB, 1, circuit, window)
    assert.equal(preview.rule, 'loss_guard_window')
    assert.equal(preview.p5_triggered, false)
    assert.equal(preview.position_scale, 1)

    const body = await request(f, circuit, window)
    await assert.rejects(applyP5Recovery(f.env.PAPER_DB, 1, body, circuit, window), /p5_recovery_not_triggered/)
    assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_p5_rearms_v1').get()?.n, 0)
  } finally { f.close() }
})

// Parity: off-hours (sellsBefore = null), preview.p5_triggered === (checkP5Losses !== null) across 5 distinct fixtures.
test('previewP5Recovery matches checkP5Losses off-hours across lossGuard parity fixtures', async () => {
  const cases: Array<{
    name: string
    expected: boolean
    policyOverride?: Partial<P5LossGuardPolicy>
    seed: (f: ReturnType<typeof l4NativeFixture>, sessions: string[], policy: P5LossGuardPolicy) => void
  }> = [
    {
      name: '2.1 window triggered, legacy not triggered (3 stops + 3 rotations)',
      expected: true,
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
        windowSell(f, '2308', '2026-08-25', `${sessions[1]} 05:10:00`, 300, 'model_rotation')
        windowSell(f, '2881', '2026-08-26', `${sessions[1]} 05:20:00`, 400, 'model_rotation')
        windowSell(f, '2882', '2026-08-27', `${sessions[1]} 05:30:00`, 500, 'model_rotation')
      },
    },
    {
      name: '2.2 aged stops past releaseAfterSessions',
      expected: false,
      seed: (f, sessions, policy) => {
        for (const [i, sym] of ['2330', '2317', '2454', '2308'].entries()) {
          windowSell(f, sym, '2026-08-01', `${sessions[policy.releaseAfterSessions + i]} 05:00:00`, -800, 'hard_stop')
        }
      },
    },
    {
      name: 'three losing stop-outs inside window',
      expected: true,
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'structural_stop')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
      },
    },
    {
      name: 'channel net_pnl with three losing rotations',
      expected: true,
      policyOverride: { channel: 'net_pnl' },
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'model_rotation')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'model_rotation')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'model_rotation')
      },
    },
    {
      name: 'partially sold symbol still held in paper_positions is excluded from closed trades',
      expected: false,
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
        // 2454 with entry_date 2026-08-22 still has remaining shares > 0, so only 2 closed trades remain.
        f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,shares,avg_cost,entry_date)
          VALUES(1,'2454',100,100,'2026-08-22')`).run()
      },
    },
  ]

  for (const tc of cases) {
    const f = l4NativeFixture()
    try {
      const policy: P5LossGuardPolicy = { ...structuredClone(CONFIRMED_LOSS_GUARD), ...(tc.policyOverride ?? {}) }
      const circuit: P5RecoveryCircuit = { ...f.cfg.circuit, lossGuard: policy }
      const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
      const window = { policy, sessions }
      tc.seed(f, sessions, policy)

      const preview = await previewP5Recovery(f.env.PAPER_DB, 1, circuit, window)
      const riskCheck = await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, window, null))
      assert.equal(preview.p5_triggered, tc.expected, tc.name)
      assert.equal(preview.p5_triggered, riskCheck.result !== null, tc.name)
    } finally { f.close() }
  }
})

// Single owner: lossGuard.scale takes precedence over circuit.positionScales.lossStreak.
test('lossGuard.scale owns position_scale when different from positionScales.lossStreak', async () => {
  const f = l4NativeFixture()
  try {
    const policy: P5LossGuardPolicy = { ...structuredClone(CONFIRMED_LOSS_GUARD), scale: 0.4 }
    const circuit: P5RecoveryCircuit = {
      ...f.cfg.circuit,
      positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 },
      lossGuard: policy,
    }
    const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
    windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
    windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
    windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')

    const preview = await previewP5Recovery(f.env.PAPER_DB, 1, circuit, { sessions })
    assert.equal(preview.p5_triggered, true)
    assert.equal(preview.position_scale, 0.4)
  } finally { f.close() }
})

// Route end-to-end with KV trading:config carrying lossGuard.
test('admin route uses KV lossGuard for dry-run preview, persisted apply, and idempotent no_op retry', async () => {
  const f = l4NativeFixture()
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'test-service-token'
    const policy = structuredClone(CONFIRMED_LOSS_GUARD)
    const cfgWithGuard = { ...f.cfg, circuit: { ...f.cfg.circuit, lossGuard: policy } }
    f.kvs.set('trading:config', JSON.stringify(cfgWithGuard))

    const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
    // Same 2.1 ledger: 3 losing hard_stops in window + 3 later rotations (legacy would fail to trigger).
    windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
    windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
    windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
    windowSell(f, '2308', '2026-08-25', `${sessions[1]} 05:10:00`, 300, 'model_rotation')
    windowSell(f, '2881', '2026-08-26', `${sessions[1]} 05:20:00`, 400, 'model_rotation')
    windowSell(f, '2882', '2026-08-27', `${sessions[1]} 05:30:00`, 500, 'model_rotation')

    const url = '/api/admin/risk-config/p5-rearm'
    const headers = { Authorization: 'Bearer test-service-token', 'Content-Type': 'application/json' }
    await withPaperExecutionScope(f.ports, async () => {
      const dryRunRes = await adminConfigCoreRoutes.request(url, { method: 'POST', headers, body: '{}' }, f.env)
      assert.equal(dryRunRes.status, 200, await dryRunRes.clone().text())
      const dryRunBody = await dryRunRes.json() as any
      assert.equal(dryRunBody.mode, 'dry_run')
      assert.equal(dryRunBody.rule, 'loss_guard_window')
      assert.equal(dryRunBody.p5_triggered, true)
      assert.equal(dryRunBody.position_scale, policy.scale)

      const applyBody = {
        ...dryRunBody,
        dry_run: false,
        request_id: 'incident-241-window-rearm',
        incident_ref: 'incident/241',
        repair_version: 'test-repaired-version',
        validation_ref: 'audits/repair.json',
        validation_sha256: 'b'.repeat(64),
        approved_by: 'test-operator',
      }
      const applyRes = await adminConfigCoreRoutes.request(
        url,
        { method: 'POST', headers: { ...headers, 'X-Confirm-P5-Rearm': 'true' }, body: JSON.stringify(applyBody) },
        f.env,
      )
      assert.equal(applyRes.status, 200, await applyRes.clone().text())
      assert.equal(((await applyRes.json()) as any).mode, 'persisted')

      const retryRes = await adminConfigCoreRoutes.request(
        url,
        { method: 'POST', headers: { ...headers, 'X-Confirm-P5-Rearm': 'true' }, body: JSON.stringify(applyBody) },
        f.env,
      )
      assert.equal(retryRes.status, 200, await retryRes.clone().text())
      assert.equal(((await retryRes.json()) as any).mode, 'no_op')
    })
  } finally { f.close() }
})

// Fail closed when lossGuard is missing, window sessions are missing, or lookbackSessions is invalid.
test('previewP5Recovery and p5WindowSessions fail closed on missing lossGuard, missing window, or invalid lookbackSessions', async () => {
  const f = l4NativeFixture()
  try {
    const policy = structuredClone(CONFIRMED_LOSS_GUARD)
    const circuitNoGuard: P5RecoveryCircuit = { positionScales: f.cfg.circuit.positionScales }
    await assert.rejects(previewP5Recovery(f.env.PAPER_DB, 1, circuitNoGuard), /p5_recovery_loss_guard_missing/)
    const circuit: P5RecoveryCircuit = { ...f.cfg.circuit, lossGuard: policy }
    await assert.rejects(previewP5Recovery(f.env.PAPER_DB, 1, circuit), /p5_recovery_window_sessions_required/)
    await assert.rejects(previewP5Recovery(f.env.PAPER_DB, 1, circuit, { sessions: [] }), /p5_recovery_window_sessions_required/)
    await assert.rejects(p5WindowSessions(f.env.CORE_DB, f.env.KV, { ...policy, lookbackSessions: 0 }, f.ports.nowMs), /p5_window_policy_invalid/)
    await assert.rejects(p5WindowSessions(f.env.CORE_DB, f.env.KV, { ...policy, lookbackSessions: 61 }, f.ports.nowMs), /p5_window_policy_invalid/)
  } finally { f.close() }
})
