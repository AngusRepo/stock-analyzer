import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { pendingBatchGap } from './pipelineBatchGap'

const base = { planSignalDate: '2026-12-03', batchSourceRecoDate: '2026-12-03', batchResolvedFrom: 'd1', batchCandidateCount: 3, batchSize: 3, tradingDay: true }
// Same round: L4 rows outside the batch keep the plain 未列入待買 reading.
assert.equal(pendingBatchGap(base), null)
// A built batch with zero candidates (L4 picked nothing) is still the same round.
assert.equal(pendingBatchGap({ ...base, batchCandidateCount: 0, batchSize: 0 }), null)
// Today's batch not built yet (12/04 07:28 plan written, 07:36 batch created).
assert.equal(pendingBatchGap({ ...base, batchResolvedFrom: 'empty', batchCandidateCount: null, batchSize: 0 }), '待買批次尚未建立')
// Closed day: no batch is expected.
assert.equal(pendingBatchGap({ ...base, batchResolvedFrom: 'empty', batchSize: 0, tradingDay: false }), '今日休市，無待買批次')
// Run row written, items not yet (replacePendingBuyState inserts the run before its items).
assert.equal(pendingBatchGap({ ...base, batchSize: 0 }), '待買批次寫入中')
// Plan and batch from different signal dates (12/02 plan shown against the 12/03-sourced batch).
assert.equal(pendingBatchGap({ ...base, planSignalDate: '2026-12-02' }), '計畫與批次不同日')
// Unknown plan date: no gap claimed.
assert.equal(pendingBatchGap({ ...base, planSignalDate: null }), null)

// The page checks the gap before falling back to 未列入待買, and the detail uses the same reason.
const page = readFileSync(new URL('../pages/PipelinePage.tsx', import.meta.url), 'utf8')
const rowStatusBody = page.slice(page.indexOf('function rowStatus('), page.indexOf("label: '未列入待買'"))
assert.ok(rowStatusBody.includes('if (batchGap) return { label: batchGap'), 'rowStatus checks the gap first')
assert.ok(page.includes('pendingBatchGap({'), 'page computes the gap')
assert.ok(page.includes("batchGap ?? '未進待買批次'"), 'detail trail uses the gap reason')
assert.ok(page.includes('{batchGap ? `${batchGap}，尚無辯論。`'), 'debate note uses the gap reason')
