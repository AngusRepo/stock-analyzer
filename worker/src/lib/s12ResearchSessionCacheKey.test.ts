import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

// The sealed native Paper scope raises native_paper_kv_owner_unregistered for a KV key outside
// paired_native_runtime.KV_READ_POLICY, which fails the whole run closed (#359 continuation, 11/30).
test('the OR15 research-session cache key is a registered private native-paper KV key', () => {
  const src = readFileSync(new URL('./s12RuntimeBars.ts', import.meta.url), 'utf8')
  const keys = [...src.matchAll(/const cacheKey = `([^$`]+)\$\{tradeDate\}/g)].map((m) => m[1])
  assert.deepEqual(keys, ['paper:or15-research-session:'])
  assert.equal(src.includes('or15:research-session:'), false)
  // One row per session and symbol in the sealed state: the minute lives in the value, not the key.
  assert.ok(src.includes('const cacheKey = `paper:or15-research-session:${tradeDate}:${symbol}`\n'))
  assert.ok(src.includes("JSON.stringify({ minute, label: 'start', bars })") && src.includes('entry?.minute === minute'))
  // Entries written before start labels (no tag) must never be served.
  assert.ok(src.includes("entry.label === 'start'"))
  const policy = readFileSync(new URL('../../../ml-controller/services/paired_native_runtime.py', import.meta.url), 'utf8')
  const block = policy.slice(policy.indexOf('KV_READ_POLICY = {'), policy.indexOf('}', policy.indexOf('KV_READ_POLICY = {')))
  const prefixes = (owner: string) => [...(block.match(new RegExp(`'${owner}': \\[([^\\]]*)\\]`))?.[1] ?? '').matchAll(/'([^']+)'/g)].map((m) => m[1])
  const matches = (owner: string) => prefixes(owner).filter((prefix) => keys[0].startsWith(prefix))
  assert.deepEqual(matches('private'), ['paper:'])
  assert.deepEqual(matches('source'), [])
})
