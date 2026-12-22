import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { AccountRiskPanelBody, buildAccountRiskTooltips } from './AccountRiskPanel'
import type { AccountRiskStateResponse } from '@/lib/api'

function makeBaseState(overrides: Partial<AccountRiskStateResponse> = {}): AccountRiskStateResponse {
  return {
    status: 'success',
    as_of: '2026-12-22T02:42:00.000Z',
    trade_date: '2026-12-22',
    cutoff_mode: 'intraday_before_open',
    overall: {
      status: 'ok',
      new_buy_halt: false,
      halt_layers: [],
      account_exposure_scale: 1,
      p9_target_exposure_pct: null,
      de_risk_existing_positions: false,
      triggered_layers: [],
      halt_reasons: [],
    },
    p1: {
      status: 'ok',
      trigger_kind: 'none',
      new_buy_halt: false,
      read_error: null,
      drawdown: 0.0185,
      scale_start: 0.04,
      halt_threshold: 0.18,
      mdd_mult_floor: 0.25,
      exposure_scale: 1,
      peak_nav_30d: 1063100,
      current_nav: 1043380,
      nav_date: '2026-12-21',
      threshold_source: 'trading:risk_config.portfolio.drawdownHalt',
      reason_code: 'p1_ok',
      reason_detail: null,
    },
    p5: {
      status: 'ok',
      trigger_kind: 'none',
      triggered: false,
      new_buy_halt: false,
      read_error: null,
      channel: 'stopouts',
      losses: 1,
      total: 4,
      min_closed_trades: 4,
      max_closed_trades: 6,
      lookback_sessions: 25,
      release_after_sessions: 12,
      age_sessions: 7,
      remaining_release_sessions: 0,
      policy_scale: 0.6,
      exposure_scale: 1,
      reason_code: 'p5_ok',
      reason_detail: null,
    },
    p8: {
      status: 'ok',
      trigger_kind: 'none',
      new_buy_halt: false,
      read_error: null,
      basis: 'p9_last_nav',
      pnl: 4820,
      pnl_pct: 0.0046,
      limit_abs: -42000,
      limit_pct: -0.045,
      hit_abs: false,
      hit_pct: false,
      previous_session: '2026-12-21',
      previous_nav: 1043380,
      current_nav: 1048200,
      reason_code: 'p8_ok',
      reason_detail: null,
    },
    p9: {
      status: 'ok',
      trigger_kind: 'none',
      new_buy_halt: false,
      read_error: null,
      latched: false,
      de_risk_existing_positions: false,
      target_exposure_pct: null,
      drawdown: 0.0042,
      halt_threshold: 0.07,
      peak_nav: 1052620,
      last_nav: 1048200,
      updated_at: '2026-12-22T02:40:00.000Z',
      reason_code: 'p9_ok',
      reason_detail: null,
    },
    cooldowns_state: { status: 'ok', error: null, items: [] },
    stop_day_freeze: { status: 'ok', error: null, active: false, trigger_symbol: null, category: null, set_at: null },
    ...overrides,
  }
}

test('AccountRiskPanel: renders dynamic thresholds (zero hardcoded 3%/5%/15%/-30k), P1/P5 header, no details/select', () => {
  const html = renderToStaticMarkup(<AccountRiskPanelBody data={makeBaseState()} />)

  // SPEC §3.3: multiplier title + inline P6 & market risk
  assert.ok(html.includes('P1／P5 倍數'), 'must show P1／P5 倍數 title')
  assert.ok(html.includes('另有 P6、市場風險'), 'must show inline 另有 P6、市場風險')
  assert.ok(!html.includes('帳戶總曝險'), 'must not use 帳戶總曝險')

  // SPEC §4: dynamic thresholds from API, never hardcoded defaults
  assert.ok(html.includes('起縮 4%'), 'P1 scale_start must come from API (4%)')
  assert.ok(html.includes('停買 18%'), 'P1 halt_threshold must come from API (18%)')
  assert.ok(html.includes('-4.5%'), 'P8 limit_pct must come from API (-4.5%)')
  assert.ok(html.includes('-$42k'), 'P8 limit_abs must come from API (-42k)')
  assert.ok(html.includes('鎖存 7%'), 'P9 halt_threshold must come from API (7%)')
  assert.ok(!html.includes('起縮 3%'), 'must not hardcode 3%')
  assert.ok(!html.includes('停買 15%'), 'must not hardcode 15%')
  assert.ok(!html.includes('-30k'), 'must not hardcode -30k')
  assert.ok(!html.includes('鎖存 5%'), 'must not hardcode 5%')

  // SPEC §6: zero dropdowns or collapsibles
  assert.ok(!/<details\b/i.test(html), 'must not use <details>')
  assert.ok(!/<select\b/i.test(html), 'must not use <select>')

  // Every cell is keyboard/touch accessible
  for (const id of ['overall', 'scale', 'p1', 'p5', 'p8', 'p9']) {
    assert.ok(html.includes(`data-risk-tip-id="${id}"`), `missing interactive tip target ${id}`)
  }
})

test('AccountRiskPanel: fail_closed layers display 讀取失敗（停新買）, scale unchanged, cooldown error never shows empty', () => {
  const base = makeBaseState()
  const broken = makeBaseState({
    overall: {
      ...base.overall,
      status: 'fail',
      new_buy_halt: true,
      halt_layers: ['P1', 'P5', 'P8', 'P9'],
      account_exposure_scale: 1,
    },
    p1: { ...base.p1, status: 'fail', trigger_kind: 'fail_closed', new_buy_halt: true, read_error: 'p1_db_down', exposure_scale: null, drawdown: null },
    p5: { ...base.p5, status: 'fail', trigger_kind: 'fail_closed', new_buy_halt: true, read_error: 'p5_db_down', exposure_scale: null },
    p8: { ...base.p8, status: 'fail', trigger_kind: 'fail_closed', new_buy_halt: true, read_error: 'p8_db_down', basis: 'error', pnl: null, pnl_pct: null },
    p9: { ...base.p9, status: 'fail', trigger_kind: 'fail_closed', new_buy_halt: true, read_error: 'p9_db_down', drawdown: null },
    cooldowns_state: { status: 'error', error: 'kv_cooldown_read_failed:outage', items: [] },
    stop_day_freeze: { status: 'ok', error: null, active: true, trigger_symbol: '3017', category: 'HardStop', set_at: '2026-12-22T02:52:00.000Z' },
  })
  const html = renderToStaticMarkup(<AccountRiskPanelBody data={broken} />)

  assert.ok(html.includes('讀取失敗（停新買）'), 'must show 讀取失敗（停新買）')
  assert.ok(html.includes('×1.00'), 'exposure scale must remain unchanged on fail_closed')
  assert.ok(html.includes('冷卻清單讀取失敗'), 'must show cooldown read error')
  assert.ok(!html.includes('目前無冷卻標的'), 'must NEVER show empty cooldown label on KV read error')
  assert.ok(html.includes('停損當日凍結 · 3017'), 'must show stop_day_freeze chip when active')

  const tips = buildAccountRiskTooltips(broken)
  assert.ok(tips.freezeTip.includes('pendingBuyOrchestrator.ts'), 'freeze tooltip must mention premarket pending-buy clear')
})
