import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { visiblePendingBuys, debateObservationLabel, positionL4View } from './paperDecisionUi'
import { formatPositionRiskPlan } from './pendingBuyExecutionUi'

const rows = [
  { symbol: '3441', debate_status: 'completed', debate_verdict: 'DOWNGRADE' },
  { symbol: '5475', debate_status: 'completed', debate_verdict: 'DOWNGRADE' },
  { symbol: '3004', debate_status: 'pending', debate_verdict: 'PENDING' },
  { symbol: '8039', debate_status: 'pending', debate_verdict: 'PENDING' },
]
assert.equal(visiblePendingBuys({ pendingBuys: rows }).length, 4)
assert.equal(visiblePendingBuys({ pendingBuys: [{ debate_status: 'completed', debate_verdict: 'REJECT' }] }).length, 1)
assert.deepEqual(visiblePendingBuys(null), [])
assert.deepEqual(visiblePendingBuys({ pendingBuys: { holdings: ['6994'] } }), [])
assert.equal(debateObservationLabel(rows[0]), '辯論觀察：保守')
assert.equal(debateObservationLabel(rows[2]), '辯論觀察待完成')
assert.equal(debateObservationLabel({ debate_status: 'completed', debate_verdict: 'REJECT' }), '辯論觀察：反對')
assert.equal(positionL4View(null).label, '暫無判斷')
const held = positionL4View({ status: 'ready', action: 'hold', trade_date: '2026-10-06',
  held_at_decision: true, decision_weight: .03307791968314604, target_weight: .03307791968314604 })
assert.equal(held.label, '續抱')
assert.equal(held.weights, '決策時 3.3078% → 目標 3.3078%')
assert.equal(positionL4View({ status: 'ready', action: 'exit' }).label, '出清目標')
assert.equal(positionL4View({ status: 'ready', action: 'locked' }).label, '保留持倉（未重新評估）')
// Swing positions show the Worker's projection of the enforced exit, never a stop derived in the UI.
const swingLifecycle = { swing: { policy: 'or15-5m-orl8-20-v1', entryPrice: 33, entryOrLow: 31 } }
const risk = formatPositionRiskPlan({ canonical_trade_lifecycle: swingLifecycle, swing_exit: {
  mode: 'r33_decay', stop_price: 29.7, stop_pct: -0.1, max_hold_sessions: 10, sessions_held: 3,
  orl_price: null, decay_checked_signal_date: '2026-11-27', pending_exit: null } })
assert.equal(risk.primaryS12, false)
assert.equal(risk.stop, '29.7')
assert.match(risk.stopSource!, /−10\.0%/)
assert.match(risk.tpSource!, /Ê ≤ 0/)
assert.match(risk.tpSource!, /滿 10 交易日/)
assert.ok(!risk.tpSource!.includes('ORL'))
const missing = formatPositionRiskPlan({ canonical_trade_lifecycle: swingLifecycle })
assert.equal(missing.stop, null)
assert.match(missing.stopSource!, /讀取失敗/)
const pendingSource = readFileSync(new URL('./pendingBuyExecutionUi.ts', import.meta.url), 'utf8')
assert.ok(!pendingSource.includes('*.92') && !pendingSource.includes('−8% 災難線'), 'no UI-derived swing stop')
const source = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')
assert(source.includes('visiblePendingBuys(pbData)'))
assert(!source.includes('allPendingBuys.filter'))
assert(!source.includes('辯論降級通過'))
assert(!source.includes('FallbackRecommendations'))
assert(!source.includes('>S12防守<'))
assert(!source.includes('>S12出場<'))
assert(source.includes('positionL4View(p.l4_assessment)'))
console.log('paperDecisionUi: production four-row replay, advisory verdicts, L4 intent and OR15 presentation passed')
