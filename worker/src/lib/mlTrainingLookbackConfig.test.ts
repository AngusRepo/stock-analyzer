// board#214: KV entry trading:config.mlTraining.priceLookbackSessions (optional Paper-grant-safe field + degradation).
import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  DEFAULT_TRADING_CONFIG,
  ML_TRAINING_CONFIG_DEFAULTS,
  ML_TRAINING_PRICE_LOOKBACK_BOUNDS,
  buildChampionTradingConfig,
  getTradingConfig,
  invalidateConfigCache,
  resolveMlTrainingConfig,
  validateTradingConfig,
} from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'

function makeMemoryKv(initial: Record<string, unknown>): KVNamespace {
  const store = new Map<string, string>()
  for (const [k, v] of Object.entries(initial)) {
    store.set(k, typeof v === 'string' ? v : JSON.stringify(v))
  }
  return {
    get: async (key: string, type?: string) => {
      const raw = store.get(key)
      if (raw === undefined) return null
      return type === 'json' ? JSON.parse(raw) : raw
    },
    put: async (key: string, value: string) => { store.set(key, value) },
    delete: async (key: string) => { store.delete(key) },
    list: async () => ({ keys: [], list_complete: true, cacheStatus: null }),
    getWithMetadata: async () => ({ value: null, metadata: null, cacheStatus: null }),
  } as unknown as KVNamespace
}

function validBaseRawConfig(extra: Record<string, unknown> = {}): Record<string, unknown> {
  const base = withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)) as Record<string, any>
  base.position = { ...base.position, maxPositions: 5 }
  delete base.mlTraining
  return { ...base, ...extra }
}

test('DEFAULT_TRADING_CONFIG omits mlTraining while ML_TRAINING_CONFIG_DEFAULTS exposes 1280 and [252, 1600] bounds', () => {
  assert.equal('mlTraining' in DEFAULT_TRADING_CONFIG, false, 'mlTraining must be omitted from DEFAULT_TRADING_CONFIG to preserve Paper grant identity')
  assert.equal(ML_TRAINING_CONFIG_DEFAULTS.priceLookbackSessions, 1280)
  assert.deepEqual([...ML_TRAINING_PRICE_LOOKBACK_BOUNDS], [252, 1600])
})

test('getTradingConfig omits mlTraining when KV lacks it and includes it only when KV has a valid value', async () => {
  const warns: unknown[][] = []
  const origWarn = console.warn
  console.warn = (...args: unknown[]) => { warns.push(args) }
  try {
    // Absent mlTraining -> omitted from merged output (Paper grant compatibility), no throw, no warning
    invalidateConfigCache()
    const kvAbsent = makeMemoryKv({ 'trading:config': validBaseRawConfig() })
    const cfgAbsent = await getTradingConfig(kvAbsent, { bypassCache: true })
    assert.equal('mlTraining' in cfgAbsent, false, 'merged config must omit mlTraining when KV lacks it')
    assert.equal(resolveMlTrainingConfig(cfgAbsent.mlTraining).values.priceLookbackSessions, 1280)
    assert.equal(resolveMlTrainingConfig(cfgAbsent.mlTraining).source, 'default')
    assert.equal(warns.length, 0)

    // Empty mlTraining object -> omitted from merged output, no warning
    invalidateConfigCache()
    const kvEmpty = makeMemoryKv({ 'trading:config': validBaseRawConfig({ mlTraining: {} }) })
    const cfgEmpty = await getTradingConfig(kvEmpty, { bypassCache: true })
    assert.equal('mlTraining' in cfgEmpty, false, 'merged config must omit mlTraining when priceLookbackSessions is absent')
    assert.equal(warns.length, 0)

    // Valid values including exact bounds [252, 1600] -> included in merged output
    for (const sessions of [252, 1000, 1280, 1600]) {
      invalidateConfigCache()
      const kv = makeMemoryKv({
        'trading:config': validBaseRawConfig({ mlTraining: { priceLookbackSessions: sessions } }),
      })
      const cfg = await getTradingConfig(kv, { bypassCache: true })
      assert.equal('mlTraining' in cfg, true)
      assert.deepEqual(cfg.mlTraining, { priceLookbackSessions: sessions })
    }
    assert.equal(warns.length, 0)
  } finally {
    console.warn = origWarn
  }
})

test('getTradingConfig omits invalid mlTraining from merged output with warning and never throws', async () => {
  const invalidPayloads: unknown[] = [
    { priceLookbackSessions: 99999 },
    { priceLookbackSessions: 1601 },
    { priceLookbackSessions: 251 },
    { priceLookbackSessions: 0 },
    { priceLookbackSessions: -100 },
    { priceLookbackSessions: 1000.5 },
    { priceLookbackSessions: '1000' },
    { priceLookbackSessions: 'invalid' },
    { priceLookbackSessions: null },
    { priceLookbackSessions: true },
    'not-an-object',
    [1000],
    null,
  ]

  const origWarn = console.warn
  try {
    for (const badMlTraining of invalidPayloads) {
      const warns: string[] = []
      console.warn = (...args: unknown[]) => { warns.push(args.map(String).join(' ')) }
      invalidateConfigCache()

      const kv = makeMemoryKv({
        'trading:config': validBaseRawConfig({ mlTraining: badMlTraining }),
      })
      const cfg = await getTradingConfig(kv, { bypassCache: true })
      assert.equal(
        'mlTraining' in cfg,
        false,
        `expected merged config to omit mlTraining for invalid mlTraining=${JSON.stringify(badMlTraining)}`,
      )
      assert.equal(
        resolveMlTrainingConfig(badMlTraining).values.priceLookbackSessions,
        1280,
        `expected resolveMlTrainingConfig fallback to 1280 for mlTraining=${JSON.stringify(badMlTraining)}`,
      )
      assert.ok(
        warns.some((line) => line.includes('mlTraining')),
        `expected warning for mlTraining=${JSON.stringify(badMlTraining)}`,
      )
      assert.deepEqual(validateTradingConfig(cfg), [])
    }
  } finally {
    console.warn = origWarn
  }
})

test('resolveMlTrainingConfig preserves valid field alongside unknown keys with warning', () => {
  const res = resolveMlTrainingConfig({ priceLookbackSessions: 1000, futureFlag: true })
  assert.equal(res.source, 'trading:config')
  assert.equal(res.values.priceLookbackSessions, 1000)
  assert.equal(res.warnings.length, 1)
  assert.equal(res.warnings[0].field, 'mlTraining.futureFlag')

  // Unknown key + invalid lookback -> omitted from merged config, helper degrades to 1280
  const origWarn = console.warn
  console.warn = () => {}
  try {
    const bad = buildChampionTradingConfig({ mlTraining: { priceLookbackSessions: '99999' } } as any)
    assert.equal('mlTraining' in bad, false)
    assert.equal(resolveMlTrainingConfig(bad.mlTraining).values.priceLookbackSessions, 1280)
  } finally {
    console.warn = origWarn
  }
})

test('config/kv/manifest.json pins mlTraining.priceLookbackSessions as optional with ML_TRAINING_CONFIG_DEFAULTS owner', () => {
  const manifest = JSON.parse(
    readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'),
  )
  const entry = manifest.keys['trading:config'].fields['mlTraining.priceLookbackSessions']
  assert.ok(entry, 'mlTraining.priceLookbackSessions missing from manifest.json')
  assert.equal(entry.owner, 'trading:config')
  assert.equal(entry.type, 'integer')
  assert.equal(entry.range, '[252, 1600]')
  assert.equal(entry.default, 1280)
  assert.equal(entry.optional, true)
  assert.equal(entry.default_owner, 'worker/src/lib/tradingConfig.ts:ML_TRAINING_CONFIG_DEFAULTS')
  assert.equal(entry.optuna, false)
  assert.equal('value' in entry, false, 'manifest schema must not store live KV values')
})

test('TS ML_TRAINING_CONFIG_DEFAULTS and bounds match Python training_policy.py constants', () => {
  const pySrc = readFileSync(
    new URL('../../../ml-controller/services/training_policy.py', import.meta.url),
    'utf8',
  )
  const pyDefault = Number(pySrc.match(/^DEFAULT_PRICE_LOOKBACK_SESSIONS\s*=\s*(\d+)/m)?.[1])
  const pyMin = Number(pySrc.match(/^PRICE_LOOKBACK_SESSIONS_MIN\s*=\s*(\d+)/m)?.[1])
  const pyMax = Number(pySrc.match(/^PRICE_LOOKBACK_SESSIONS_MAX\s*=\s*(\d+)/m)?.[1])
  assert.equal(ML_TRAINING_CONFIG_DEFAULTS.priceLookbackSessions, pyDefault)
  assert.deepEqual([...ML_TRAINING_PRICE_LOOKBACK_BOUNDS], [pyMin, pyMax])
})
