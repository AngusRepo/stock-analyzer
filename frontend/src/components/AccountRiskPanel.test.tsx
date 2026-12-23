import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import { AccountRiskPanel, AccountRiskPanelBody, buildAccountRiskTooltips } from './AccountRiskPanel'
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

function extractCellHtml(html: string, cellId: string, nextCellId?: string): string {
  const start = html.indexOf(`data-testid="${cellId}"`)
  assert.ok(start >= 0, `missing cell ${cellId}`)
  const end = nextCellId ? html.indexOf(`data-testid="${nextCellId}"`, start) : html.length
  return html.slice(start, end > start ? end : html.length)
}

test('F2: P8 fail_closed and na states render — (NEVER 0.00% or $0); numeric 0 renders 0.00% and $0', () => {
  const base = makeBaseState()

  // (1) P8 fail_closed with limits present
  const failWithLimits = makeBaseState({
    overall: { ...base.overall, status: 'fail', new_buy_halt: true, halt_layers: ['P8'] },
    p8: {
      ...base.p8,
      status: 'fail',
      trigger_kind: 'fail_closed',
      new_buy_halt: true,
      read_error: 'p8_db_down',
      basis: 'error',
      pnl: null,
      pnl_pct: null,
      limit_abs: -30000,
      limit_pct: -0.03,
      previous_session: null,
      previous_nav: null,
      current_nav: null,
    },
  })
  const failWithLimitsP8 = extractCellHtml(renderToStaticMarkup(<AccountRiskPanelBody data={failWithLimits} />), 'risk-cell-p8', 'risk-cell-p9')
  assert.ok(!failWithLimitsP8.includes('0.00%'), 'fail_closed P8 must NEVER show 0.00%')
  assert.ok(!failWithLimitsP8.includes('$0'), 'fail_closed P8 must NEVER show $0')
  assert.ok(failWithLimitsP8.includes('— / -3%'), 'fail_closed P8 pct track must show — / limit')
  assert.ok(failWithLimitsP8.includes('— / -$30k'), 'fail_closed P8 dollar track must show — / limit')

  // (2) P8 fail_closed with risk_config_unavailable (limits null)
  const failNoLimits = makeBaseState({
    overall: { ...base.overall, status: 'fail', new_buy_halt: true, halt_layers: ['P1', 'P8', 'P9'] },
    p8: {
      ...base.p8,
      status: 'fail',
      trigger_kind: 'fail_closed',
      new_buy_halt: true,
      read_error: 'risk_config_unavailable',
      basis: 'error',
      pnl: null,
      pnl_pct: null,
      limit_abs: null,
      limit_pct: null,
      previous_session: null,
      previous_nav: null,
      current_nav: null,
    },
  })
  const failNoLimitsP8 = extractCellHtml(renderToStaticMarkup(<AccountRiskPanelBody data={failNoLimits} />), 'risk-cell-p8', 'risk-cell-p9')
  assert.ok(!failNoLimitsP8.includes('0.00%'), 'risk_config_unavailable P8 must NEVER show 0.00%')
  assert.ok(!failNoLimitsP8.includes('$0'), 'risk_config_unavailable P8 must NEVER show $0')
  assert.ok(failNoLimitsP8.includes('— / —'), 'risk_config_unavailable P8 must show — / —')

  // (3) P8 na (awaiting session)
  const naState = makeBaseState({
    p8: {
      ...base.p8,
      status: 'na',
      trigger_kind: 'na',
      new_buy_halt: false,
      read_error: null,
      basis: 'awaiting_session',
      pnl: null,
      pnl_pct: null,
      limit_abs: -42000,
      limit_pct: -0.045,
      previous_session: null,
      previous_nav: null,
      current_nav: null,
      reason_code: 'p8_awaiting_session',
    },
  })
  const naP8 = extractCellHtml(renderToStaticMarkup(<AccountRiskPanelBody data={naState} />), 'risk-cell-p8', 'risk-cell-p9')
  assert.ok(!naP8.includes('0.00%'), 'na P8 must NEVER show 0.00%')
  assert.ok(!naP8.includes('$0'), 'na P8 must NEVER show $0')
  assert.ok(naP8.includes('待估值'), 'na P8 must show 待估值')
  assert.ok(naP8.includes('— / -4.5%'), 'na P8 pct track must show — / limit')
  assert.ok(naP8.includes('— / -$42k'), 'na P8 dollar track must show — / limit')

  // (4) Actual numeric 0 renders 0.00% and $0
  const zeroPnlState = makeBaseState({
    p8: {
      ...base.p8,
      status: 'ok',
      trigger_kind: 'none',
      pnl: 0,
      pnl_pct: 0,
      limit_abs: -42000,
      limit_pct: -0.045,
    },
  })
  const zeroP8 = extractCellHtml(renderToStaticMarkup(<AccountRiskPanelBody data={zeroPnlState} />), 'risk-cell-p8', 'risk-cell-p9')
  assert.ok(zeroP8.includes('0.00% / -4.5%'), 'numeric 0 P8 pct track must show 0.00%')
  assert.ok(zeroP8.includes('$0 / -$42k'), 'numeric 0 P8 dollar track must show $0')
})

test('F3: API query failure renders 帳戶風控讀取失敗，狀態不明 (NEVER 停新買)', async () => {
  const qc = new QueryClient({
    defaultOptions: {
      queries: { retry: false, retryOnMount: false, refetchOnMount: false },
    },
  })
  await qc.fetchQuery({
    queryKey: ['paper', 'account-risk-state'],
    queryFn: async () => {
      throw new Error('network_unreachable')
    },
  }).catch(() => {})

  const html = renderToStaticMarkup(
    <QueryClientProvider client={qc}>
      <AccountRiskPanel />
    </QueryClientProvider>,
  )
  assert.ok(html.includes('帳戶風控讀取失敗，狀態不明'), 'API failure must show 帳戶風控讀取失敗，狀態不明')
  assert.ok(!html.includes('停新買'), 'API failure must NEVER claim 停新買 when API did not respond')
})

test('F1 latched-UI + S2/S3/S4: P9 latch preserved on fail_closed, P8 shows P9 updated_at, mobile header timestamp visible, wider P8 track col', () => {
  const base = makeBaseState()
  const normalHtml = renderToStaticMarkup(<AccountRiskPanelBody data={base} />)

  // S2: P8 cell and tooltip display P9 updated_at (02:40Z -> 10:40 TW) when basis === p9_last_nav
  const p8Html = extractCellHtml(normalHtml, 'risk-cell-p8', 'risk-cell-p9')
  assert.ok(p8Html.includes('10:40 TW'), 'S2: P8 cell must display P9 updated_at timestamp')
  const normalTips = buildAccountRiskTooltips(base)
  assert.ok(normalTips.p8Tip.includes('10:40 TW'), 'S2: P8 tooltip must display P9 updated_at timestamp')

  // S3: top-right timestamp is visible on mobile (no hidden sm:inline)
  assert.ok(normalHtml.includes('12-22 10:42 TW'), 'S3: header timestamp must be rendered')
  assert.ok(!normalHtml.includes('hidden sm:inline'), 'S3: header timestamp must NOT be hidden on mobile')

  // S4: P8 track uses wider right column (not 5.75rem)
  assert.ok(!p8Html.includes('5.75rem'), 'S4: P8 tracks must not use narrow 5.75rem column')
  assert.ok(p8Html.includes('minmax(7rem,auto)'), 'S4: P8 tracks must use wider minmax(7rem,auto) column')

  // F1 UI: P9 latched during risk_config_unavailable still renders 鎖存 LATCHED & 目標曝險 0%
  const latchedDuringOutage = makeBaseState({
    overall: {
      ...base.overall,
      status: 'fail',
      new_buy_halt: true,
      halt_layers: ['P1', 'P8', 'P9'],
      p9_target_exposure_pct: 0,
      de_risk_existing_positions: true,
    },
    p9: {
      ...base.p9,
      status: 'fail',
      trigger_kind: 'fail_closed',
      new_buy_halt: true,
      read_error: 'risk_config_unavailable',
      latched: true,
      de_risk_existing_positions: true,
      target_exposure_pct: 0,
      halt_threshold: null,
    },
  })
  const latchedHtml = renderToStaticMarkup(<AccountRiskPanelBody data={latchedDuringOutage} />)
  assert.ok(latchedHtml.includes('P9 目標曝險 0%'), 'F1 UI: header must keep P9 目標曝險 0% when latched during KV outage')
  const latchedP9 = extractCellHtml(latchedHtml, 'risk-cell-p9', 'risk-cooldown-bar')
  assert.ok(latchedP9.includes('鎖存 LATCHED'), 'F1 UI: P9 cell must keep 鎖存 LATCHED badge')
  assert.ok(latchedP9.includes('目標曝險 0% · 要求減碼'), 'F1 UI: P9 cell must keep 目標曝險 0% · 要求減碼 footer')
})
