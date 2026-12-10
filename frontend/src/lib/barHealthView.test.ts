import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { BarHealthResponse } from './api'
import { barHealthBySymbol, buildDataHealthView, twTime } from './barHealthView'

// 12/03 prod：2376 09:55 由串流換到備援。
const response: BarHealthResponse = {
  status: 'success',
  trade_date: '2026-12-03',
  symbols: [{
    symbol: '2376', feed_checks: 48, first_bar_source: 'streaming_start_label', first_bar_source_at: '2026-12-03T01:20:15.000Z',
    latest_bar_source: 'research_end_label_normalized', latest_bar_source_at: '2026-12-03T05:15:17.000Z', latest_bar_class: 'research',
    switches: [{ at: '2026-12-03T01:55:12.000Z', from: 'streaming_start_label', to: 'research_end_label_normalized', from_class: 'streaming', to_class: 'research' }],
    max_quote_age_s: 3.8, latest_quote_age_s: 2.1, or_bars_complete: true, or_bars_incomplete_checks: 0, last_bar_error: null, last_bar_error_at: null, subscribed_at: null,
  }],
}

test('inline marker text, every switch listed with its time, subscribed_at not invented', () => {
  const v = barHealthBySymbol(response)['2376']
  assert.equal(v.cls, 'research')
  assert.equal(v.inline, '分 K 備援 · 報價 2.1 秒 · 換源 1 次')
  assert.equal(v.ageWarn, false)
  assert.deepEqual(v.lines, [
    '第一筆 09:20 串流（streaming_start_label）',
    '09:55 換源 串流 → 備援（streaming_start_label → research_end_label_normalized）',
    '最新 13:15 備援（research_end_label_normalized）· 共 48 次檢查',
    '報價年齡 最新 2.1 秒、最大 3.8 秒',
    '開盤區間分 K：完整',
    '分 K 錯誤：無',
    '訂閱時間：未記錄',
  ])
})

test('warm colour follows the latest quote age and bar errors only', () => {
  const base = response.symbols[0]
  const stale = buildDataHealthView({ ...base, latest_quote_age_s: 42, last_bar_error: 'research_timeout', last_bar_error_at: '2026-12-03T02:00:00Z', or_bars_complete: false, or_bars_incomplete_checks: 3 })
  assert.equal(stale.ageWarn, true)
  assert.equal(stale.errorWarn, true)
  assert.ok(stale.lines.includes('開盤區間分 K：不完整（不完整 3 次）'))
  assert.ok(stale.lines.includes('最近錯誤 10:00 research_timeout'))
  // 早上一次舊報價（最大 42 秒）但最新報價正常：不標暖色，最大值仍寫在明細。
  const recovered = buildDataHealthView({ ...base, max_quote_age_s: 42, latest_quote_age_s: 1.2 })
  assert.equal(recovered.ageWarn, false)
  assert.ok(recovered.lines.includes('報價年齡 最新 1.2 秒、最大 42 秒'))
})

test('no payload or no symbols gives an empty map; time formatter', () => {
  assert.deepEqual(barHealthBySymbol(undefined), {})
  assert.deepEqual(barHealthBySymbol({ ...response, symbols: [] }), {})
  assert.equal(twTime('2026-12-03T01:25:26.000Z', true), '09:25:26')
  assert.equal(twTime(null), '—')
})

test('subscribed_at with +08:00 timestamp formats to Taipei HH:MM:SS', () => {
  const withSub = buildDataHealthView({ ...response.symbols[0], subscribed_at: '2026-12-07T08:55:00.730+08:00' })
  assert.ok(withSub.lines.includes('訂閱時間：08:55:00'), withSub.lines.join('\n'))
})
