import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const page = readFileSync('src/pages/StrategyLearningPage.tsx', 'utf8')

test('strategy lab write buttons open a confirm before writing production data', () => {
  // A button only selects the action; runAction runs from the confirm.
  assert.ok(page.includes('onClick={() => setPendingWrite(item)}'))
  assert.ok(!/<Button[^>]*onClick=\{\(\) => void runAction\(/.test(page), 'no button writes on its first click')
  assert.ok(page.includes('void runAction(item.key, item.run, item.success)'))
  assert.ok(page.includes('確認執行：{action?.label}') && page.includes('這會寫入正式資料。'))
  for (const label of ['物化決策紀錄', '更新報酬帳本', '重算待買政策']) assert.ok(page.includes(`label: '${label}'`), label)
  assert.equal((page.match(/dry_run: false, confirm: true/g) ?? []).length, 3, 'the three writes are the only confirmed calls')
})
