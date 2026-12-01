// Manual POST /sell has no book time, so the lot's first-match minute gates it: an odd-lot leg
// before 09:10 (until 2026-12-07) is refused; whole lots and later minutes pass to the usual checks.
import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'

const DAY = '2026-09-14'
const sellFixture = () => l4NativeFixture()

test('manual /sell refuses an odd-lot leg before its first match and leaves board-lot sells to the usual checks', async () => {
  const { paper } = await import('../routes/paper')
  const f = sellFixture()
  f.env.STOCKVISION_AUTH_TOKEN = 'fixture-only'
  const sell = (shares: number) => withPaperExecutionScope(f.ports, async () => {
    const res = await paper.request('/sell', { method: 'POST', headers: { Authorization: 'Bearer fixture-only', 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol: '9999', shares, price: 20 }) }, f.env)
    return { status: res.status, body: await res.json() as any }
  })
  f.ports.nowMs = Date.parse(DAY + 'T09:05:00+08:00')
  const odd = (await sell(31)).result
  assert.equal(odd.status, 409)
  assert.equal(odd.body.reason, 'tw_equity_odd_lot_waiting_first_match')
  assert.equal((await sell(1031)).result.body.reason, 'tw_equity_odd_lot_waiting_first_match')
  // A whole-lot sell passes the gate and stops at the position check (no 9999 holding).
  assert.equal((await sell(1000)).result.status, 400)
  f.ports.nowMs = Date.parse(DAY + 'T09:15:00+08:00')
  assert.equal((await sell(31)).result.status, 400)
  assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) n FROM paper_orders WHERE side='sell'").get()?.n, 0)
  f.close()
})
