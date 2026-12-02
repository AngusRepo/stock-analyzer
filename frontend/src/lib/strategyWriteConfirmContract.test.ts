import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const page = readFileSync('src/components/strategy/StrategyLab.tsx', 'utf8')
const pipeline = readFileSync('src/pages/PipelinePage.tsx', 'utf8')

// 2026-12-01 Wei 核准：策略區塊的三個 prod 寫入按鈕（物化決策紀錄／更新報酬帳本／重算待買政策）連同確認框一起刪。
// 原本守的性質是「點一下不能直接寫 prod」；現在更嚴：頁面根本沒有 prod 寫入入口，補跑由 M1-c 打 worker 路由。
test('strategy block has no production write buttons', () => {
  for (const source of [page, pipeline]) {
    assert.ok(!source.includes('runAction('), 'no write runner')
    assert.ok(!source.includes('setPendingWrite') && !source.includes('StrategyWriteConfirm'), 'no write confirm flow')
    assert.ok(!/dry_run:\s*false/.test(source), 'no production (dry_run: false) call')
    assert.ok(!source.includes('X-Confirm-Strategy-Learning'), 'no strategy-learning write header')
  }
  for (const label of ['物化決策紀錄', '更新報酬帳本', '重算待買政策']) assert.ok(!page.includes(label), label)
  // 頁首只剩 policy 標籤＋重新讀取。
  const actions = page.slice(page.indexOf('export function StrategyLabActions'), page.indexOf('type KpiProps'))
  assert.equal((actions.match(/<Button\b/g) ?? []).length, 1, 'only the reload button remains')
  assert.ok(actions.includes('重新讀取') && actions.includes('{policyTag}'))
})
