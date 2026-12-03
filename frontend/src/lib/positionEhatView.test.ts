import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { costText, ehatReasonText, positionEhatView, type EhatPosition } from './positionEhatView'

const A = 'a'.repeat(64), B = 'b'.repeat(64)
const ok = (value: number, signal_date: string, plan_id = B) => ({ status: 'ok' as const, value, signal_date, plan_id })
const at = (iso: string) => Date.parse(iso)
const r33 = { active: true, inactive_reason: null, entry_date: '2026-11-27', checked_signal_date: '2026-12-01', last_check: null,
  pending_exit: null, next_check_date: '2026-12-03', next_check_signal_date: '2026-12-02',
  next_check_exit_not_before_ms: Date.parse('2026-12-03T09:05:00+08:00') }
const cost = { round_trip_cost: 0.00585 }
const base = (over: Partial<EhatPosition> = {}): EhatPosition => ({
  ehat_latest: ok(0.0123, '2026-12-02'), ehat_entry: ok(0.0189, '2026-11-26', A), decay_state: r33, cost_hurdle: cost,
  swing_exit: { sessions_held: 4, max_hold_sessions: 10 }, ...over })
const decay = (over: Partial<typeof r33> & Record<string, unknown>) => ({ ...r33, ...over }) as EhatPosition['decay_state']

test('latest Ê is a signed 2-decimal % with its plan date; entry Ê and the change in percentage points', () => {
  const v = positionEhatView(base(), at('2026-12-03T10:00:00+08:00'))
  assert.equal(v.latestText, '+1.23%')
  assert.equal(v.latestValue, 0.0123)
  assert.equal(v.latestPlan, '12/2 計畫')
  assert.equal(v.latestMissing, null)
  assert.equal(v.entryText, '進場 +1.89%')
  assert.equal(v.entryPlan, '11/26 計畫')
  assert.equal(v.entryMissing, null)
  assert.equal(v.changeText, '較進場 -0.66 百分點')
  assert.ok(Math.abs(v.changeValue! + 0.0066) < 1e-12)
  assert.equal(v.status, null, 'Ê above the round trip needs no extra line')
})

test('stored swing_ehat_decay is the exit line: tomorrow, today, or already triggered', () => {
  const pending = (ms: number) => base({ ehat_latest: ok(-0.001, '2026-12-02'),
    decay_state: decay({ pending_exit: { reason: 'swing_ehat_decay', not_before_ms: ms } }) })
  const tomorrow = at('2026-12-04T09:05:00+08:00')
  assert.deepEqual(positionEhatView(pending(tomorrow), at('2026-12-03T20:00:00+08:00')).status,
    { tone: 'fail', text: 'Ê ≤ 0：明日開盤衰退出場' })
  assert.equal(positionEhatView(pending(tomorrow), at('2026-12-04T08:30:00+08:00')).status?.text, 'Ê ≤ 0：今日開盤衰退出場')
  assert.equal(positionEhatView(pending(tomorrow), at('2026-12-04T09:06:00+08:00')).status?.text, 'Ê ≤ 0：衰退出場已觸發，等待賣出')
  assert.equal(positionEhatView(pending(at('2026-12-07T09:05:00+08:00')), at('2026-12-04T20:00:00+08:00')).status?.text,
    'Ê ≤ 0：12/7 開盤衰退出場')
  // Even with a positive head-plan Ê the stored exit is not cancelled ("反彈不取消").
  const stored = { ...pending(tomorrow), ehat_latest: ok(0.02, '2026-12-03') }
  assert.equal(positionEhatView(stored, at('2026-12-03T20:00:00+08:00')).status?.tone, 'fail')
  // Another exit already scheduled: no decay claim.
  assert.equal(positionEhatView(base({ ehat_latest: ok(-0.002, '2026-12-02'),
    decay_state: decay({ pending_exit: { reason: 'swing_hard_stop_8', not_before_ms: 0 } }) }), at('2026-12-03T10:00:00+08:00')).status, null)
})

test('an exit is promised only for the plan the next runtime check reads, unchecked, dated on/after entry', () => {
  const v = (over: Partial<EhatPosition>, now: string) => positionEhatView(base(over), at(now)).status
  // Thu 12/3 before the open: today's check reads the 12/2 plan.
  assert.deepEqual(v({ ehat_latest: ok(0, '2026-12-02') }, '2026-12-03T08:00:00+08:00'), { tone: 'fail', text: 'Ê ≤ 0：今日開盤衰退出場' })
  // Thu 12/3 evening with the 12/3 plan as head: Fri's check reads it.
  assert.equal(v({ ehat_latest: ok(-0.002, '2026-12-03'),
    decay_state: decay({ next_check_date: '2026-12-04', next_check_signal_date: '2026-12-03',
      next_check_exit_not_before_ms: Date.parse('2026-12-04T09:05:00+08:00') }) }, '2026-12-03T20:00:00+08:00')?.text,
  'Ê ≤ 0：明日開盤衰退出場')
  // Decay off (pre-R33 ORL mode): nothing about decay.
  assert.equal(v({ ehat_latest: ok(-0.002, '2026-12-02'), decay_state: decay({ active: false, inactive_reason: 'orl_mode' }) },
    '2026-12-03T08:00:00+08:00'), null)
})

test('check day is today and 09:05 has passed: the sell goes out on the next intraday poll (今日盤中)', () => {
  const v = (now: string) => positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-02') }), at(now)).status?.text
  assert.equal(v('2026-12-03T09:04:00+08:00'), 'Ê ≤ 0：今日開盤衰退出場')
  assert.equal(v('2026-12-03T09:05:00+08:00'), 'Ê ≤ 0：今日盤中衰退出場')
  assert.equal(v('2026-12-03T13:30:30+08:00'), 'Ê ≤ 0：今日盤中衰退出場')
  // No not-before supplied: never claim intraday.
  assert.equal(positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-02'), decay_state: decay({ next_check_exit_not_before_ms: null }) }),
    at('2026-12-03T10:00:00+08:00')).status?.text, 'Ê ≤ 0：今日開盤衰退出場')
  // A stored decay exit past its not-before is already triggered, not "盤中".
  assert.equal(positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-02'),
    decay_state: decay({ pending_exit: { reason: 'swing_ehat_decay', not_before_ms: Date.parse('2026-12-03T09:05:00+08:00') } }) }),
  at('2026-12-03T10:00:00+08:00')).status?.text, 'Ê ≤ 0：衰退出場已觸發，等待賣出')
})

test('(a) evaluator stuck all of 12/3: the 12/2 plan is past its check, so no exit is promised', () => {
  const s = positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-02'),
    decay_state: decay({ next_check_date: '2026-12-04', next_check_signal_date: '2026-12-03' }) }), at('2026-12-03T20:00:00+08:00')).status
  assert.deepEqual(s, { tone: 'na', text: '12/2 計畫已過檢查時點，衰退出場改看 12/3 計畫' })
})

test('(b) Saturday: the next check is Monday on the Friday plan, never "今日開盤"', () => {
  const sat = '2026-12-05T10:00:00+08:00'
  const monday = decay({ next_check_date: '2026-12-07', next_check_signal_date: '2026-12-04' })
  assert.deepEqual(positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-03'), decay_state: monday }), at(sat)).status,
    { tone: 'na', text: '12/3 計畫已過檢查時點，衰退出場改看 12/4 計畫' })
  assert.deepEqual(positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-04'), decay_state: monday }), at(sat)).status,
    { tone: 'fail', text: 'Ê ≤ 0：12/7 開盤衰退出場' })
  // Friday evening: Monday is two calendar days away, still named by date.
  assert.equal(positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-04'), decay_state: monday }), at('2026-12-04T20:00:00+08:00'))
    .status?.text, 'Ê ≤ 0：12/7 開盤衰退出場')
})

test('(c) a check already recorded for that plan date is reported as such, with its logged reason', () => {
  const v = (lastCheck: unknown) => positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-02'),
    decay_state: decay({ checked_signal_date: '2026-12-02', last_check: lastCheck as any }) }), at('2026-12-03T10:00:00+08:00')).status
  assert.deepEqual(v({ signal_date: '2026-12-02', date: '2026-12-03', action: 'skip', reason: 'ehat_plan_ambiguous' }),
    { tone: 'na', text: '12/2 計畫的衰退檢查已記為略過（同一天有多份 L4 計畫）' })
  assert.equal(v(null)?.text, '12/2 計畫的衰退檢查已記為略過（紀錄讀不到原因）')
  assert.equal(v({ signal_date: '2026-12-02', date: '2026-12-03', action: 'hold', reason: 'swing_ehat_positive' })?.text,
    '12/2 計畫已在 12/3 檢查過，當時判定續抱')
})

test('entry gate is the swing state entryDate from decay_state, not the position row entry_date', () => {
  const p = { ...base({ ehat_latest: ok(-0.003, '2026-12-02'), decay_state: decay({ entry_date: '2026-12-03' }) }), entry_date: '2026-11-01' }
  assert.deepEqual(positionEhatView(p as EhatPosition, at('2026-12-03T08:00:00+08:00')).status,
    { tone: 'na', text: '12/2 計畫早於進場日 12/3，不列入衰退檢查' })
})

test('the time stop wins when the holding reaches its session limit before the check day opens', () => {
  const v = (held: number, next: string, now: string) => positionEhatView(base({ ehat_latest: ok(-0.003, next === '2026-12-03' ? '2026-12-02' : '2026-12-03'),
    swing_exit: { sessions_held: held, max_hold_sessions: 10 },
    decay_state: decay({ next_check_date: next, next_check_signal_date: next === '2026-12-03' ? '2026-12-02' : '2026-12-03' }) }), at(now)).status
  // Check today: age at yesterday's close is held-1.
  assert.equal(v(10, '2026-12-03', '2026-12-03T08:00:00+08:00')?.text, 'Ê ≤ 0：今日開盤衰退出場')
  assert.deepEqual(v(11, '2026-12-03', '2026-12-03T08:00:00+08:00'),
    { tone: 'warn', text: '已持有 11 個交易日（上限 10），持有期滿出場會先觸發，不算衰退出場' })
  // Check tomorrow: today's close already counts.
  assert.equal(v(10, '2026-12-04', '2026-12-03T20:00:00+08:00')?.tone, 'warn')
  assert.equal(positionEhatView(base({ ehat_latest: ok(-0.003, '2026-12-02'), decay_state: decay({ next_check_date: null, next_check_signal_date: null }) }),
    at('2026-12-03T08:00:00+08:00')).status?.tone, 'warn')
})

test('0 < Ê < round trip says the expectation does not cover costs; no cost source, no cost line', () => {
  const v = (over: Partial<EhatPosition>) => positionEhatView(base(over), at('2026-12-03T10:00:00+08:00')).status
  assert.deepEqual(v({ ehat_latest: ok(0.003, '2026-12-02') }), { tone: 'warn', text: '預期不足以扣成本（來回成本 0.585%）' })
  assert.equal(v({ ehat_latest: ok(0.003, '2026-12-02'), cost_hurdle: null }), null)
  assert.equal(v({ ehat_latest: ok(0.00585, '2026-12-02') }), null)
  assert.equal(costText(0.0025), '0.25%')
})

test('missing Ê shows the reason in Chinese, never a bare dash', () => {
  const v = positionEhatView(base({
    ehat_latest: { status: 'missing', reason: 'prediction_missing', signal_date: '2026-12-02', plan_id: B },
    ehat_entry: { status: 'missing', reason: 'ehat_entry_plan_reference_missing', signal_date: null, plan_id: null },
  }), at('2026-12-03T10:00:00+08:00'))
  assert.equal(v.latestText, '—')
  assert.equal(v.latestMissing, '當日沒有模型預測')
  assert.equal(v.latestPlan, '12/2 計畫')
  assert.equal(v.entryText, null)
  assert.equal(v.entryMissing, '進場 Ê：進場買單沒有記錄 L4 計畫')
  assert.equal(v.entryPlan, null)
  assert.equal(v.changeText, null)
  assert.equal(v.status, null)
  for (const code of ['ehat_plan_missing', 'ehat_plan_ambiguous', 'ehat_plan_signal_date_mismatch', 'ehat_plan_not_r33',
    'ehat_target_missing', 'ehat_value_missing', 'ehat_plan_query_failed', 'ehat_entry_order_missing', 'ehat_entry_date_missing',
    'ehat_entry_plan_ambiguous', 'ehat_symbol_invalid', 'r33_rank_pool_missing', 'no_model_available'])
    assert.ok(!/[a-z_]{6,}/.test(ehatReasonText(code)), `${code} has a zh label`)
  assert.equal(ehatReasonText('stale:2026-11-28'), '模型預測過期（2026-11-28）')
  assert.equal(ehatReasonText('new_code'), '原因代碼 new_code')
  assert.equal(positionEhatView({}, 0).latestMissing, '持倉資料沒有 Ê 欄位')
  assert.equal(positionEhatView({ decay_state: { active: null, inactive_reason: 'trading_config_unavailable', checked_signal_date: null, pending_exit: null } }, 0)
    .status?.text, 'Ê 衰退出場規則讀取失敗（trading_config_unavailable）')
})

test('holdings table renders the Ê column and its status line from this view model', () => {
  const page = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
  assert.ok(page.includes('positionEhatView(p, positionDisplayNow)'))
  assert.ok(page.includes('Ê（五日預期超額）'))
  assert.ok(page.includes('priceToneClass(ehat.latestValue)'))
  // Reason sentences wrap; only numbers are kept on one line.
  assert.ok(/\{ehat\.entryMissing && <div className="[^"]*\[overflow-wrap:anywhere\]/.test(page))
  assert.ok(!/whitespace-nowrap[^>]*>\{ehat\.entryMissing/.test(page))
})
