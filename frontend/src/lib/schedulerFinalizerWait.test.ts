import assert from 'node:assert/strict'
import { attentionSkipReason, finalizerInterruptedReason, finalizerWaitText } from './schedulerDisplay'

// The screener's finalizer wait: progress text while waiting, a warn reason only when cut off.
const wait = (interrupted: boolean) => ({ text: interrupted ? '收尾中斷於 6/6（產業流＋觸發 Screener），等待接手' : '等待收尾 3/6（成熟證據 2/4）', interrupted })
assert.equal(finalizerWaitText({ lastStatus: 'waiting', finalizerWait: wait(false) }), '等待收尾 3/6（成熟證據 2/4）')
assert.equal(finalizerInterruptedReason({ lastStatus: 'waiting', finalizerWait: wait(false) }), null, 'a normal wait stays calm')
assert.match(String(finalizerInterruptedReason({ lastStatus: 'waiting', finalizerWait: wait(true) })), /^收尾中斷於/)
// Once the screener has its own receipt, the finalizer reading no longer applies.
assert.equal(finalizerInterruptedReason({ lastStatus: 'running', finalizerWait: wait(true) }), null)
assert.equal(finalizerWaitText({ lastStatus: 'success', finalizerWait: wait(false) }), null)
assert.equal(finalizerWaitText({ lastStatus: 'waiting' }), null)
// The skip-attention reading is unchanged.
assert.equal(attentionSkipReason({ lastStatus: 'waiting', attentionReason: 'x' }), null)
console.log('schedulerFinalizerWait: OK')
