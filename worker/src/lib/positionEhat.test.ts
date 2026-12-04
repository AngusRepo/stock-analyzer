import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { paper } from '../routes/paper'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { SWING_POLICY_VERSION, type SwingPositionState } from './paperSwingPolicy'
import { costHurdle, decayState, ehatFromPlanRow, entryEhat, entryPlanRefs, nextDecayCheck, COST_HURDLE_OWNER } from './positionEhat'
import { decisionFees } from './tradingConfig'

const A = 'a'.repeat(64), B = 'b'.repeat(64)
const row = (target: unknown, extra: Partial<{ r33: string | null; signal_date: string; payload_signal_date: unknown; plan_id: string }> = {}) =>
  ({ plan_id: A, signal_date: '2026-12-02', payload_signal_date: '2026-12-02', r33: 'object', symbol: '2330',
    target: target === undefined ? null : JSON.stringify(target), ...extra })

test('Ê comes from swingDecayEvidence: a value, or the same skip reason the decay exit records', () => {
  assert.deepEqual(ehatFromPlanRow(row({ expected_return_gross: -0.004, ehat_missing_reason: null }), '2330'),
    { status: 'ok', value: -0.004, signal_date: '2026-12-02', plan_id: A })
  const missing = (r: ReturnType<typeof row> | null) => ehatFromPlanRow(r, '2330')
  assert.deepEqual(missing(null), { status: 'missing', reason: 'ehat_plan_missing', signal_date: null, plan_id: null })
  assert.equal((missing(row({ expected_return_gross: 0.01 }, { r33: null })) as any).reason, 'ehat_plan_not_r33')
  assert.equal((missing(row(undefined)) as any).reason, 'ehat_target_missing')
  assert.equal((missing(row({ expected_return_gross: null, ehat_missing_reason: 'prediction_missing' })) as any).reason, 'prediction_missing')
  assert.equal((missing(row({ expected_return_gross: null, ehat_missing_reason: null })) as any).reason, 'ehat_value_missing')
  // Same verdicts as the runtime for a non-object target and a payload dated differently from its row.
  assert.equal((missing(row(5)) as any).reason, 'ehat_value_missing')
  assert.equal((missing(row('x')) as any).reason, 'ehat_value_missing')
  assert.equal((missing(row(0)) as any).reason, 'ehat_target_missing')
  assert.equal((missing(row({ expected_return_gross: 0.01 }, { payload_signal_date: '2026-12-01' })) as any).reason, 'ehat_plan_signal_date_mismatch')
  assert.equal((ehatFromPlanRow(row({ expected_return_gross: 0.01 }), '23"30') as any).reason, 'ehat_symbol_invalid')
  assert.equal((entryEhat('23"30', { plan_id: A }, new Map()) as any).reason, 'ehat_symbol_invalid')
  // A missing reading still says which plan and date it looked at.
  assert.deepEqual(missing(row(undefined)), { status: 'missing', reason: 'ehat_target_missing', signal_date: '2026-12-02', plan_id: A })
})

test('entry plan is the l4_plan_id on the buys of the entry date (TW), never another day or a guess', () => {
  const orders = [
    { symbol: '2330', created_at: '2026-12-03 02:20:19', note: JSON.stringify({ l4_plan_id: A }) },
    { symbol: '2330', created_at: '2026-12-03 01:50:00', note: JSON.stringify({ l4_plan_id: A }) },
    { symbol: '2330', created_at: '2026-11-20 02:00:00', note: JSON.stringify({ l4_plan_id: B }) }, // earlier holding
    { symbol: '2317', created_at: '2026-12-02 16:30:00', note: JSON.stringify({ l4_plan_id: A }) }, // 12/3 00:30 TW
    { symbol: '2317', created_at: '2026-12-03 02:00:00', note: JSON.stringify({ l4_plan_id: B }) },
    { symbol: '1101', created_at: '2026-12-03 02:00:00', note: JSON.stringify({ reason: 'legacy' }) },
  ]
  const refs = entryPlanRefs(orders, new Map([['2330', '2026-12-03'], ['2317', '2026-12-03'], ['1101', '2026-12-03'],
    ['2454', '2026-12-03'], ['3008', null]]))
  assert.deepEqual(refs.get('2330'), { plan_id: A })
  assert.deepEqual(refs.get('2317'), { reason: 'ehat_entry_plan_ambiguous' })
  assert.deepEqual(refs.get('1101'), { reason: 'ehat_entry_plan_reference_missing' })
  assert.deepEqual(refs.get('2454'), { reason: 'ehat_entry_order_missing' })
  assert.deepEqual(refs.get('3008'), { reason: 'ehat_entry_date_missing' })
  assert.deepEqual(entryEhat('2330', { plan_id: A }, new Map()),
    { status: 'missing', reason: 'ehat_plan_missing', signal_date: null, plan_id: A })
})

test('decay state is the stored swing state plus the swingExitRules decay flag', () => {
  const state: SwingPositionState = { policy: SWING_POLICY_VERSION, entryDate: '2026-11-27', entryPrice: 40, entryOrLow: 39,
    decayCheckedSignalDate: '2026-12-02', pendingExit: { reason: 'swing_ehat_decay', notBeforeMs: Date.parse('2026-12-03T09:05:00+08:00') } }
  const exit = { swingHardStopPct: -0.1, swingMaxHoldSessions: 10 }
  const checks = [{ signal_date: '2026-12-02', date: '2026-12-03', action: 'skip', reason: 'ehat_plan_ambiguous' },
    { signal_date: '2026-12-01', date: '2026-12-02', action: 'hold', reason: 'swing_ehat_positive' }]
  assert.deepEqual(decayState(state, { l4Distribution: { operating_mode: 'r33_roster_isotonic_v1' }, exit },
    { date: '2026-12-04', signal_date: '2026-12-03', exit_not_before_ms: Date.parse('2026-12-04T09:05:00+08:00') }, checks), {
    active: true, inactive_reason: null, entry_date: '2026-11-27', checked_signal_date: '2026-12-02', last_check: checks[0],
    pending_exit: { reason: 'swing_ehat_decay', not_before_ms: Date.parse('2026-12-03T09:05:00+08:00') },
    next_check_date: '2026-12-04', next_check_signal_date: '2026-12-03', next_check_exit_not_before_ms: Date.parse('2026-12-04T09:05:00+08:00') })
  assert.equal(decayState(state, { l4Distribution: { operating_mode: 'l4_mlp_v1' }, exit }).inactive_reason, 'orl_mode')
  assert.equal(decayState(state, null).active, null)
  assert.match(String(decayState(state, { exit: {} }).inactive_reason), /^swing_exit_rules_invalid/)
  assert.deepEqual(decayState(null, null, { date: '2026-12-04', signal_date: '2026-12-03', exit_not_before_ms: 0 }), { active: false,
    inactive_reason: 'not_swing_position', entry_date: null, checked_signal_date: null, last_check: null, pending_exit: null,
    next_check_date: null, next_check_signal_date: null, next_check_exit_not_before_ms: null })
})

test('next decay check: today while the session is open, else the next open day; it reads the session before', async () => {
  const holidays = new Set(['2026-12-25'])
  const closed = async (d: string) => [0, 6].includes(new Date(d + 'T12:00:00Z').getUTCDay()) || holidays.has(d)
  const at = async (iso: string, options = {}) => {
    const r = await nextDecayCheck(Date.parse(iso), closed, options)
    return r && [r.date, r.signal_date]
  }
  assert.deepEqual(await at('2026-12-03T08:00:00+08:00'), ['2026-12-03', '2026-12-02'])
  // The 13:30 intraday-check minute (UTC cron 0-30 5) can still run the check, through 13:30:59.
  assert.deepEqual(await at('2026-12-03T13:29:00+08:00'), ['2026-12-03', '2026-12-02'])
  assert.deepEqual(await at('2026-12-03T13:30:00+08:00'), ['2026-12-03', '2026-12-02'])
  assert.deepEqual(await at('2026-12-03T13:30:59+08:00'), ['2026-12-03', '2026-12-02'])
  assert.deepEqual(await at('2026-12-03T13:31:00+08:00'), ['2026-12-04', '2026-12-03'])
  // A delayed close keeps the window through 13:33.
  assert.deepEqual(await at('2026-12-03T13:33:59+08:00', { delayedClose: true }), ['2026-12-03', '2026-12-02'])
  assert.deepEqual(await at('2026-12-03T13:34:00+08:00', { delayedClose: true }), ['2026-12-04', '2026-12-03'])
  assert.deepEqual(await at('2026-12-03T13:33:00+08:00'), ['2026-12-04', '2026-12-03'])
  // Friday evening and Saturday: Monday's check reads Friday's plan.
  assert.deepEqual(await at('2026-12-04T20:00:00+08:00'), ['2026-12-07', '2026-12-04'])
  assert.deepEqual(await at('2026-12-05T10:00:00+08:00'), ['2026-12-07', '2026-12-04'])
  // Monday before the open reads Friday; a holiday is skipped on both sides.
  assert.deepEqual(await at('2026-12-07T08:00:00+08:00'), ['2026-12-07', '2026-12-04'])
  assert.deepEqual(await at('2026-12-24T20:00:00+08:00'), ['2026-12-28', '2026-12-24'])
  // A decay found by that check may sell from the runtime's applySwingDecay openMs.
  assert.equal((await nextDecayCheck(Date.parse('2026-12-04T20:00:00+08:00'), closed))?.exit_not_before_ms,
    Date.parse('2026-12-07T09:05:00+08:00'))
  assert.equal(await nextDecayCheck(Date.parse('2026-12-03T08:00:00+08:00'), async () => true), null)
})

test('cost hurdle is the decision buy_cost + sell_cost from trading:config.fees; no fees, no hurdle', () => {
  const fees = { commission: 0.002, tax: 0.004 }
  // No commissionDiscountFactor: the full commission, as before the fees link.
  assert.deepEqual(costHurdle({ fees }), { round_trip_cost: 0.002 + (0.002 + 0.004), owner: COST_HURDLE_OWNER, ...fees,
    commission_discount_factor: 1 })
  // With the factor: the same legs as decisionFees (L4 and R33 serving decide on these).
  const rebated = { ...fees, commissionDiscountFactor: 0.25 }
  const legs = decisionFees(rebated as any)
  assert.deepEqual(costHurdle({ fees: rebated }), { round_trip_cost: legs.buy_cost + legs.sell_cost, owner: COST_HURDLE_OWNER,
    ...fees, commission_discount_factor: 0.25 })
  assert.equal(costHurdle({ fees: { commission: 0.001425, tax: 0.003, commissionDiscountFactor: 0.25 } })!.round_trip_cost,
    0.001425 * 0.25 + (0.001425 * 0.25 + 0.003))
  assert.equal(costHurdle({ fees: { ...fees, commissionDiscountFactor: 0 } }), null)
  assert.equal(costHurdle(null), null)
  assert.equal(costHurdle({ fees: { commission: 0.001425 } }), null)
  assert.equal(costHurdle({ fees: { commission: 0, tax: 0 } }), null)
  // Same legs the L4 allocator receives.
  assert.ok(readFileSync(new URL('./l4AccountContext.ts', import.meta.url), 'utf8').includes('fees:decisionFees(cfg.fees)'))
})

test('positions API returns ehat_latest / ehat_entry / decay_state / cost_hurdle with reasons for every gap', async () => {
  const f = l4NativeFixture()
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'
    const swing = (entryDate: string, extra = {}) => JSON.stringify({ version: 'canonical_trade_lifecycle_v1',
      swing: { policy: SWING_POLICY_VERSION, entryPrice: 20, entryOrLow: 19, entryDate, ...extra } })
    const insertPos = f.sqls.paper.prepare('INSERT INTO paper_positions(account_id,symbol,shares,avg_cost,entry_date,trade_lifecycle_json) VALUES(1,?,?,?,?,?)')
    insertPos.run('2330', 1000, 20, '2026-09-11', swing('2026-09-11', { decayCheckedSignalDate: '2026-09-11' }))
    f.sqls.paper.prepare("INSERT INTO exit_shadow_log(ts,date,caller,symbol,regime,actual_action,actual_reason,hypothetical_order,hypothetical_mult) VALUES(?,?,?,?,?,?,?,?,?)")
      .run('2026-09-14T01:00:00Z', '2026-09-14', 'r33-ehat-decay-stop-age-v1', '2330', 'not_applicable', 'skip', 'exit_skip_reason:ehat_plan_ambiguous', '{}',
        JSON.stringify({ signal_date: '2026-09-11', ehat: null }))
    insertPos.run('2317', 1000, 20, '2026-09-11', swing('2026-09-11'))
    insertPos.run('2454', 1000, 20, null, null)
    const insertOrder = f.sqls.paper.prepare("INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'buy',1000,20,20000,?,?)")
    insertOrder.run('2330', JSON.stringify({ l4_plan_id: A }), '2026-09-11 02:20:00')
    insertOrder.run('2317', JSON.stringify({ reason: 'no plan' }), '2026-09-11 02:30:00')
    const plan = (signal: string, targets: Record<string, unknown>) =>
      JSON.stringify({ signal_date: signal, r33_projection: {}, targets })
    const insertPlan = f.sqls.paper.prepare("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,'p',1,'s',?)")
    insertPlan.run(A, '2026-09-10', plan('2026-09-10', { 2330: { expected_return_gross: 0.012, ehat_missing_reason: null } }))
    insertPlan.run(B, '2026-09-11', plan('2026-09-11', {
      2330: { expected_return_gross: -0.002, ehat_missing_reason: null },
      2317: { expected_return_gross: null, ehat_missing_reason: 'prediction_missing' } }))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(B)

    const res = await paper.request('/positions', { headers: { Authorization: 'Bearer fixture-only' } }, f.env)
    assert.equal(res.status, 200, await res.clone().text())
    const out = await res.json() as any
    const by = Object.fromEntries(out.positions.map((p: any) => [p.symbol, p]))
    assert.deepEqual(by['2330'].ehat_latest, { status: 'ok', value: -0.002, signal_date: '2026-09-11', plan_id: B })
    assert.deepEqual(by['2330'].ehat_entry, { status: 'ok', value: 0.012, signal_date: '2026-09-10', plan_id: A })
    assert.equal(by['2330'].decay_state.checked_signal_date, '2026-09-11')
    assert.equal(by['2330'].decay_state.entry_date, '2026-09-11')
    assert.deepEqual(by['2330'].decay_state.last_check, { signal_date: '2026-09-11', date: '2026-09-14', action: 'skip', reason: 'ehat_plan_ambiguous' })
    // next check comes from the recorded calendar (weekends at least); its plan date is the session before it.
    assert.match(by['2330'].decay_state.next_check_date, /^\d{4}-\d{2}-\d{2}$/)
    assert.ok(by['2330'].decay_state.next_check_signal_date < by['2330'].decay_state.next_check_date)
    assert.equal(by['2330'].decay_state.pending_exit, null)
    // The fixture config is pre-R33 (no l4Distribution): the decay exit is reported off, with why.
    assert.deepEqual([by['2330'].decay_state.active, by['2330'].decay_state.inactive_reason], [false, 'orl_mode'])
    assert.deepEqual(by['2317'].ehat_latest, { status: 'missing', reason: 'prediction_missing', signal_date: '2026-09-11', plan_id: B })
    assert.deepEqual(by['2317'].ehat_entry, { status: 'missing', reason: 'ehat_entry_plan_reference_missing', signal_date: null, plan_id: null })
    assert.equal(by['2454'].ehat_latest.reason, 'ehat_target_missing')
    assert.equal(by['2454'].ehat_entry.reason, 'ehat_entry_date_missing')
    assert.equal(by['2454'].decay_state.inactive_reason, 'not_swing_position')
    for (const p of out.positions) {
      for (const key of ['ehat_latest', 'ehat_entry'])
        assert.ok(p[key].status === 'ok' ? Number.isFinite(p[key].value) : typeof p[key].reason === 'string' && p[key].reason, `${p.symbol} ${key}`)
      assert.deepEqual(p.cost_hurdle, { round_trip_cost: f.cfg.fees.commission * 2 + f.cfg.fees.tax, owner: COST_HURDLE_OWNER,
        commission: f.cfg.fees.commission, tax: f.cfg.fees.tax, commission_discount_factor: 1 })
    }

    // No head plan: every latest reading says so.
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=NULL WHERE account_id=1').run()
    const none = await (await paper.request('/positions', { headers: { Authorization: 'Bearer fixture-only' } }, f.env)).json() as any
    for (const p of none.positions) assert.equal(p.ehat_latest.reason, 'ehat_plan_missing')
  } finally { f.close() }
})
