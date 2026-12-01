import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

const root = path.resolve(process.cwd(), 'src')
const card = fs.readFileSync(path.join(root, 'components/RecommendationCardClean.tsx'), 'utf8')
const pipeline = fs.readFileSync(path.join(root, 'pages/PipelinePage.tsx'), 'utf8')

test('recommendation card shows missing L0/L0.5 evidence as unknown, not blocked', () => {
  assert(card.includes("const UNKNOWN_EVIDENCE_LABEL = '未知（無資料）'"))
  assert(card.includes("value={liquidityPassed == null ? UNKNOWN_EVIDENCE_LABEL : liquidityPassed ? 'PASS' : 'BLOCKED'}"))
  assert(card.includes('const passed = universe.universe_passed == null ? null : boolFromValue(universe.universe_passed)'))
  assert(card.includes("value={passed == null ? UNKNOWN_EVIDENCE_LABEL : passed ? 'PASS'"))
})

test('pipeline per-stock pass trail shows missing evidence as unknown, not blocked', () => {
  // 2026-12-01 v3: the never-rendered LayerTracePanel was replaced by the detail panel's 各層經過 trail.
  assert(pipeline.includes("{ label: 'L0–L3', tone: row.inL4Pool ? 'ok' : 'na', note: row.inL4Pool ? '在 L4 完整候選池內（已通過 L0–L3）' : '未知（無資料）' }"))
  assert(pipeline.includes("tone: weight == null ? 'na' : weight > 0 ? 'ok' : 'fail'"))
  assert(pipeline.includes("note: !riskLoaded ? '未知（風控紀錄讀不到）'"))
  // Funnel layers without complete counters are listed as not drawn, never drawn as 0.
  assert(pipeline.includes('未畫入（本批次沒有完整統計，不是 0）'))
})
