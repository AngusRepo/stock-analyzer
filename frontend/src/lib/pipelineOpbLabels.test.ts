import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

// 2026-12-11：OPB v3 的 no_calibrated_edge 沒有中文標籤，頁面顯示「狀態不明」。
// 這裡直接讀 ml-controller 的選臂程式，controller 能回的每個 status 都要有標籤。
const page = fs.readFileSync(path.resolve(process.cwd(), 'src/pages/PipelinePage.tsx'), 'utf8')
const selector = fs.readFileSync(path.resolve(process.cwd(), '../ml-controller/services/l4_opb_selection.py'), 'utf8')

const block = (name: string) => {
  const m = page.match(new RegExp(`const ${name}: Record<string, string> = \\{([\\s\\S]*?)\\n\\}`))
  assert(m, `${name} not found`)
  return new Set([...m[1].matchAll(/^\s*([a-z0-9_]+):/gm)].map((x) => x[1]))
}

test('every OPB status the controller can return has a label', () => {
  const statuses = new Set([...selector.matchAll(/chosen\([^,]+,\s*'([a-z_]+)'/g)].map((m) => m[1]))
  assert(statuses.has('no_calibrated_edge'), 'selector scan found no v3 status; regex drifted')
  const labels = block('OPB_STATUS_LABELS')
  const missing = [...statuses].filter((s) => !labels.has(s))
  assert.deepEqual(missing, [])
})

test('live v3 arms and the #579 replacement arms have labels', () => {
  const arms = block('OPB_ARM_LABELS')
  for (const id of ['base', 'alpha_tilt', 'ridge', 'risk_tilt', 'l2_0p04', 'ra_3p5']) assert(arms.has(id), id)
})
