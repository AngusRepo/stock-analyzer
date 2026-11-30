import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const maturity = readFileSync('src/components/PipelineMaturityContribution.tsx', 'utf8')
const modelPool = readFileSync('src/pages/ModelPoolPage.tsx', 'utf8')

test('pipeline maturity shows a read failure as a system state, apart from the gate blockers', () => {
  assert.ok(maturity.includes("'資料庫忙碌，稍後重試'"))
  assert.ok(maturity.includes('<SourceErrorNotice errors={stage.source_errors} onRetry={onRetry} />'))
  assert.ok(maturity.includes('<SourceErrorNotice errors={strategyRouteBundle.source_errors} onRetry={onRetry} />'))
  // The notice sits before the blocker list, never inside it.
  assert.ok(maturity.indexOf('<SourceErrorNotice errors={stage.source_errors}') < maturity.indexOf('{blockerGroups.some((group) => group.blockers.length) ? ('))
  // A failed read cannot prove there is no blocker.
  assert.ok(maturity.includes(') : stage.source_errors?.length ? null : (\n                <StatusText tone="ok" className="mt-2 text-xs">目前沒有阻擋條件</StatusText>'))
})

test('model pool never prints a raw error message on the page', () => {
  // Any {…error….message} not bound to a prop (no `=` before the brace) is a text node. `code={error.message}` is allowed.
  assert.ok(!/(?<!=)\{\(?[^{}=]*[Ee]rror[^{}=]*\.message\}/.test(modelPool), 'no {error.message} text node')
  assert.ok(modelPool.includes("title=\"模型證據讀取失敗\""))
  assert.ok(modelPool.includes("'更新失敗，保留上次成功快照'"))
})
