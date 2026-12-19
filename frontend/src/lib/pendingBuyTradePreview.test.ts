import assert from 'node:assert/strict'
import { test } from 'node:test'
import { buildPendingBuyTradeView, type PendingBuyExecutionPreview } from './pendingBuyTradePreview'

const preview: PendingBuyExecutionPreview = {
  allocator: { action: 'buy', reason: 'l4_target_reconciliation', budget_cap: 60437, target_value: 60437, available_cash: 966998, l5_status: 'pass', l5_reasons: [], checked_at: '2026-09-29 01:52:26' },
}

test('an allocator budget sizes shares from the reference price without claiming an executable price', () => {
  const view = buildPendingBuyTradeView({ ml_entry_price: 405, execution_preview: preview })
  assert.ok(!('entryPrice' in view) && !('chaseCeiling' in view) && !('entrySource' in view))
  assert.equal(view.referencePrice, 405)
  assert.equal(view.estimatedShares, 149)
  assert.equal(view.quantityBasis, 'reference')
  assert.equal(view.gateReason, null)
})

test('S12 retired (12/2): a stale S12 payload neither reprices shares nor explains the wait', () => {
  const stale = { ...preview, s12: { state: 'reaction_ready', reason: 's12_reaction_ready', ready: true, entry_price: 410, chase_ceiling: 414.5, checked_at: '2026-09-29 01:52:26' } } as PendingBuyExecutionPreview
  const ready = buildPendingBuyTradeView({ ml_entry_price: 405, execution_preview: stale })
  assert.equal(ready.estimatedShares, 149)
  assert.equal(ready.quantityBasis, 'reference')
  const waiting = buildPendingBuyTradeView({ ml_entry_price: 405, execution_preview: { ...stale, s12: { ...(stale as any).s12, ready: false } } as PendingBuyExecutionPreview })
  assert.equal(waiting.gateReason, null)
  const veto = buildPendingBuyTradeView({ ml_entry_price: 405, execution_preview: { ...preview,
    allocator: { ...preview.allocator!, action: 'skip', reason: 'l4_hard_risk_veto', budget_cap: 0, s12_hard_veto: true } as any } })
  assert.equal(veto.gateReason, 'L4 進場保護門檻未通過')
})

test('L5 veto is distinguished from insufficient capital', () => {
  const view = buildPendingBuyTradeView({
    ml_entry_price: 405,
    execution_preview: {
      ...preview,
      allocator: { ...preview.allocator!, action: 'skip', reason: 'l4_hard_risk_veto', budget_cap: 0, l5_status: 'blocked', l5_reasons: ['stale_l5_quote', 'wide_l5_spread'] },
    },
  })
  assert.equal(view.estimatedShares, null)
  assert.equal(view.budgetCap, 0)
  assert.equal(view.targetValue, 60437)
  assert.equal(view.gateReason, 'L5 即時報價未通過：L5 報價過期、買賣價差過寬')
  assert.equal(view.availableCash, 966998)
})

test('#710 F3: split execution-book failure reasons render distinct Chinese labels', () => {
  const cases: Array<[string, string]> = [
    ['execution_book_stale_or_incomplete', '五檔報價過期或資料不完整'],
    ['execution_book_unavailable', '無法取得即時五檔委託簿'],
    ['non_shioaji_source', '非券商即時五檔來源'],
    ['normalize_failed', '五檔報價格式異常'],
  ]
  for (const [code, label] of cases) {
    const view = buildPendingBuyTradeView({
      ml_entry_price: 405,
      execution_preview: {
        ...preview,
        allocator: { ...preview.allocator!, action: 'skip', reason: 'l4_hard_risk_veto', budget_cap: 0, l5_status: 'blocked', l5_reasons: [code] },
      },
    })
    assert.equal(view.gateReason, `L5 即時報價未通過：${label}`, code)
    assert.doesNotMatch(view.gateReason!, /其他五檔檢查未通過/, code)
  }
})

test('A owner explains its own wait', () => {
  const view = buildPendingBuyTradeView({ ml_entry_price: 48, execution_preview: {
    ...preview,
    entry_owner: 'or15_vwap_v1',
    or15: { action: 'defer', reason: 'or15_waiting_breakout', or_high: 52, or_low: 51, vwap: 51.33,
      latest_bar_ms: 1790818200000, bar_source: 'shioaji_research_current_session', bar_error: null, checked_at: '2026-10-01 01:31:15' },
  } })
  assert.equal(view.referencePrice, 48)
  assert.equal(view.gateReason, '等待收盤價突破開盤 15 分鐘高點，且站上 VWAP')
  assert.equal(view.checkedAt, '2026-10-01 01:31:15')
})

test('swing owner distinguishes relative-strength wait',()=>{
 const view=buildPendingBuyTradeView({ml_entry_price:100,execution_preview:{...preview,
  entry_owner:'or15-5m-orl8-20-v1',
  or15:{action:'defer',reason:'swing_waiting_relative_strength',or_high:102,or_low:99,vwap:101,
    relative_return:-.01,ma60:99,latest_bar_ms:1,bar_source:'fixture',bar_error:null,checked_at:'2026-10-02T01:20:00Z'}}})
 assert.match(view.gateReason!,/0050/);assert.doesNotMatch(view.gateReason!,/S12/)
})

test('pre 09:20 swing wait says the first five-minute signal is forming', () => {
  const view = buildPendingBuyTradeView({ ml_entry_price: 100, execution_preview: {
    ...preview,
    entry_owner: 'or15-5m-orl8-20-v1',
    or15: { action: 'defer', reason: 'swing_entry_window_not_open', or_high: null, or_low: null,
      vwap: null, latest_bar_ms: null, bar_source: 'unavailable', bar_error: null,
      checked_at: '2026-10-05T01:18:00Z' },
  } })
  assert.match(view.gateReason!, /等待 09:15～09:20/)
})


test('sealed allocation shows indicative shares before execution checks without inventing budget',()=>{
 const planned={target_value:60437.38,target_weight:.0625,locked:false}
 const view=buildPendingBuyTradeView({ml_entry_price:33,planned_allocation:planned})
 assert.equal(view.targetValue,60437.38)
 assert.equal(view.budgetCap,null)
 assert.equal(view.estimatedShares,1831)
 assert.equal(view.quantityBasis,'plan_reference')
 assert.equal(buildPendingBuyTradeView({ml_entry_price:33,planned_allocation:planned,today_fills:{shares:1000}}).estimatedShares,null)
 assert.equal(buildPendingBuyTradeView({ml_entry_price:33,planned_allocation:{...planned,locked:true}}).estimatedShares,null)
})
