import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'

test('sv-model evidence-clocks gauge maps owner_read_unavailable to 讀不到 (never 0 or 正常)', () => {
  const board = JSON.parse(readFileSync(new URL('../dashboards/sv-model.json', import.meta.url), 'utf8'))
  const panel = board.panels.find((p) => p.title === '證據累積（距 20 日門檻）')
  assert.ok(panel, '證據累積（距 20 日門檻） panel must exist on sv-model.json')
  const selector = panel.targets[0]?.root_selector ?? ''
  assert.match(selector, /status\s*=\s*'owner_read_unavailable'\s*\?\s*-1\s*:\s*distinct_dates/)
  assert.equal(panel.fieldConfig?.defaults?.noValue, '讀不到')
  const mapping = panel.fieldConfig?.defaults?.mappings?.find((m) => m.type === 'value')?.options?.['-1']
  assert.equal(mapping?.text, '讀不到')
  assert.notEqual(mapping?.text, '正常')
  assert.notEqual(mapping?.text, '0')
})
