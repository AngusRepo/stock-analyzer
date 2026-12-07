import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { R33_SLOT_ALPHA_MODELS } from './alphaModelRoster'

// 12/07 cutover consumer check: the card's allow-list was core4-era, so an R33 roster (ALSTM + N13 challengers)
// rendered as ExtraTrees only (1/1). Every name a published R33 roster may hold must be recognised by the card.
test('recommendation card recognises every R33 roster model name', () => {
  const card = fs.readFileSync(new URL('../../../frontend/src/components/RecommendationCardClean.tsx', import.meta.url), 'utf8')
  const block = card.match(/const DIRECT_ALPHA_VOTE_MODEL_NAMES = \[([\s\S]*?)\] as const/)
  assert.ok(block, 'DIRECT_ALPHA_VOTE_MODEL_NAMES not found in RecommendationCardClean.tsx')
  const names = new Set([...block[1].matchAll(/'([^']+)'/g)].map(m => m[1]))
  const missing = R33_SLOT_ALPHA_MODELS.filter(name => !names.has(name))
  assert.deepEqual(missing, [])
})
