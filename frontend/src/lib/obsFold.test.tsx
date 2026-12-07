import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import assert from 'node:assert/strict'
import ObsFold, { foldBadgeText, foldTone, toneSegments } from '../components/observability/ObsFold'

// HC-O1 (12/07)：/obs 折疊帶的徽章由真實狀態計數，預設收合，有失敗或阻擋時預設展開。
const mixed = toneSegments(['ok', 'ok', 'ok', 'warn', 'ok'])
assert.equal(foldBadgeText(mixed), '4 通過 · 1 注意')
assert.equal(foldTone(mixed), 'warn')
assert.equal(foldTone(toneSegments(['ok', 'error'])), 'error')
assert.equal(foldBadgeText(toneSegments([])), '無資料', 'no rows is not shown as a pass')
assert.equal(foldBadgeText([{ label: '完成', count: 1234, tone: 'ok' }], ['載入中']), '1,234 完成 · 載入中')
assert.equal(foldBadgeText(toneSegments(['info'])), '1 資訊', 'severity=info is 資訊, not missing data')
assert.equal(foldBadgeText([...toneSegments(['ok', 'info']), { label: '無資料', count: 2, tone: 'neutral' }]), '1 通過 · 1 資訊 · 2 無資料')

const closed = renderToStaticMarkup(
  <ObsFold title="Source Gates" subtitle="11 項" segments={mixed} failureKeys={[]}><p>gate body</p></ObsFold>,
)
assert.ok(closed.startsWith('<details') && !/<details[^>]*\sopen/.test(closed), 'folds start collapsed')
assert.ok(closed.includes('gate body'), 'folded content stays rendered (moved, not deleted)')
assert.ok(closed.includes('4 通過 · 1 注意') && closed.includes('text-warn'), 'summary badge shows the counted states in amber for attention')

const failing = renderToStaticMarkup(
  <ObsFold title="Chain" subtitle="57" segments={toneSegments(['ok', 'error'])} failureKeys={['stage:evening']}><p>chain body</p></ObsFold>,
)
assert.ok(/<details[^>]*\sopen=""/.test(failing), 'a fold holding a failure or block starts expanded')
assert.ok(failing.includes('text-fail'), 'failure badge uses the fail colour')
const renderProp = renderToStaticMarkup(
  <ObsFold title="Chain" subtitle="57" segments={mixed} failureKeys={[]}>{(open) => <p>{open ? 'visible' : 'hidden'}</p>}</ObsFold>,
)
assert.ok(renderProp.includes('hidden'), 'render-prop children receive the open state so the chain can measure only when shown')
console.log('obsFold: badge counts and default-open rule passed')
