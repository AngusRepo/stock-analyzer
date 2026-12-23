import assert from 'node:assert/strict'
import test from 'node:test'
import { loadAtrTickWarmupBars } from './s12RuntimeBars'
import { computeAtrPriorBlocks } from './atrPriorWarmup'

const env = { S12_RESEARCH_KBARS_URL: 'https://research.example', PROXY_SERVICE_TOKEN: 'test-token' } as Parameters<typeof loadAtrTickWarmupBars>[0]
const rows1 = Array.from({ length: 6 }, (_, index) => ({
  ts: `2026-10-06T13:${20 + index}:00+08:00`,
  open: index < 4 ? 122 : 121.5, high: index < 4 ? 122 : 121.5,
  low: index < 4 ? 122 : 121.5, close: index < 4 ? 122 : 121.5,
  volume: [1, 0, 0, 0, 1, 7][index],
}))
const verified1 = { status: 'ok', source: 'shioaji_ticks_atr_warmup_v1', completed_only: true, data: rows1 }

const rows4 = Array.from({ length: 21 }, (_, index) => {
  const px = index < 1 ? 120 : index < 6 ? 121 : index < 11 ? 121.5 : index < 16 ? 122 : index < 19 ? 122 : 121.5
  return {
    ts: `2026-10-06T13:${String(5 + index).padStart(2, '0')}:00+08:00`,
    open: px, high: px, low: px, close: px,
    volume: index === 0 || index === 19 || index === 20 ? 1 : 0,
  }
})
const verified4 = { status: 'ok', source: 'shioaji_ticks_atr_warmup_v1', completed_only: true, blocks: 4, count: 21, data: rows4 }

test('verified 3004 zero-trade tail (blocks=1 legacy) repairs TR without auction or price-basis change', async () => {
  const original = globalThis.fetch
  try {
    globalThis.fetch = async (url, init) => {
      assert.equal(String(url), 'https://research.example/atr-warmup/3004?date=2026-10-06')
      assert.equal((init?.headers as Record<string, string>).Authorization, 'Bearer test-token')
      return Response.json(verified1)
    }
    // The endpoint's SDK end labels 13:20..13:25 come back as start labels 13:19..13:24, converted once.
    const bars = await loadAtrTickWarmupBars(env, '3004', '2026-10-06', 1)
    assert.deepEqual(bars.map(bar => bar.startMs), rows1.map((_, index) => Date.parse(`2026-10-06T13:${19 + index}:00+08:00`)))
    assert.equal(computeAtrPriorBlocks(bars, '2026-10-06', 121.5, 121.5, 1)?.[0].tr, 0.5)
    assert.equal(computeAtrPriorBlocks(bars, '2026-10-06', 121.5, 60.75, 1)?.[0].tr, 0.25)
  } finally { globalThis.fetch = original }
})

test('default blocks=4 requests 21 continuous rows (13:04..13:24) and computes 4 prior block TRs', async () => {
  const original = globalThis.fetch
  try {
    globalThis.fetch = async (url, init) => {
      assert.equal(String(url), 'https://research.example/atr-warmup/3004?date=2026-10-06&blocks=4')
      assert.equal((init?.headers as Record<string, string>).Authorization, 'Bearer test-token')
      return Response.json(verified4)
    }
    const bars = await loadAtrTickWarmupBars(env, '3004', '2026-10-06')
    assert.equal(bars.length, 21)
    assert.deepEqual(
      bars.map(bar => bar.startMs),
      rows4.map((_, index) => Date.parse(`2026-10-06T13:${String(4 + index).padStart(2, '0')}:00+08:00`)),
    )
    const blocks = computeAtrPriorBlocks(bars, '2026-10-06', 121.5, 121.5)
    assert.deepEqual(blocks, [{ tr: 1 }, { tr: 0.5 }, { tr: 0.5 }, { tr: 0.5 }])
  } finally { globalThis.fetch = original }
})

test('T5: legacy research returning 6 rows to blocks=4 fails closed with atr_tick_warmup_unverified', async () => {
  const original = globalThis.fetch
  try {
    for (const payload of [
      verified1, // legacy 6 rows without blocks field
      { ...verified4, blocks: 1 }, // mismatched blocks field
      { ...verified4, blocks: undefined }, // missing blocks field when blocks=4 requested
      { ...verified4, count: 6 },
      { ...verified4, source: 'unverified' },
      { ...verified4, completed_only: false },
      { ...verified4, data: rows4.slice(1) },
      { ...verified4, data: rows4.map(row => ({ ...row, volume: -1 })) },
      { ...verified4, data: rows4.map(row => ({ ...row, high: 1 })) },
      { ...verified4, data: rows4.map(row => ({ ...row, ts: row.ts.replace('10-06', '10-05') })) },
    ]) {
      globalThis.fetch = async () => Response.json(payload)
      await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 4), /atr_tick_warmup_/)
    }
    globalThis.fetch = async () => new Response('busy', { status: 429 })
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 4), /http_429/)
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 5), /atr_tick_warmup_blocks_invalid/)
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 0), /atr_tick_warmup_blocks_invalid/)
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 4, 0), /atr_tick_warmup_blocks_invalid/)
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 2, 3), /atr_tick_warmup_blocks_invalid/)
  } finally { globalThis.fetch = original }
})

test('SPEC v1.2: legacy 6-row research response is accepted when minBlocks=1 (k>=4) and rejected when minBlocks>=2', async () => {
  const original = globalThis.fetch
  try {
    globalThis.fetch = async (url) => {
      assert.equal(String(url), 'https://research.example/atr-warmup/3004?date=2026-10-06&blocks=4')
      return Response.json(verified1)
    }
    const legacyBars = await loadAtrTickWarmupBars(env, '3004', '2026-10-06', 4, 1)
    assert.equal(legacyBars.length, 6)
    assert.equal(computeAtrPriorBlocks(legacyBars, '2026-10-06', 121.5, 121.5, 1)?.[0].tr, 0.5)
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 4, 2), /atr_tick_warmup_unverified/)
    // Corrupt 6-row response with blocks=4 still fails closed even for minBlocks=1.
    globalThis.fetch = async () => Response.json({ ...verified1, blocks: 4 })
    await assert.rejects(loadAtrTickWarmupBars(env, '3004', '2026-10-06', 4, 1), /atr_tick_warmup_unverified/)
  } finally { globalThis.fetch = original }
})
