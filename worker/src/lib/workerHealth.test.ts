import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { KV_OWNED_POSITION_FIELDS, KV_OWNED_PORTFOLIO_FIELDS, buildRiskConfigRepairPlan } from './riskConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { buildWorkerHealthPayload } from './runtimeVersion'
import { buildWorkerHealthResponse } from './workerHealth'

const complete = () => JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
const kvOf = (value: unknown) => ({ get: async () => value }) as unknown as KVNamespace
const META = { id: 'v1', tag: 'a'.repeat(40), timestamp: '2026-12-17T00:00:00Z' }

test('board#736 /api/health riskConfigNeedsRepair: false only for a complete KV value, true on any gap or read failure', async () => {
  assert.equal((await buildWorkerHealthResponse({ KV: kvOf(complete()) })).riskConfigNeedsRepair, false)
  for (const [section, fields] of [['portfolio', KV_OWNED_PORTFOLIO_FIELDS], ['position', KV_OWNED_POSITION_FIELDS]] as const) {
    for (const key of fields) {
      const raw = complete(); delete raw[section][key]
      assert.equal((await buildWorkerHealthResponse({ KV: kvOf(raw) })).riskConfigNeedsRepair, true, `${section}.${key}`)
    }
  }
  const throwing = { get: async () => { throw new Error('kv_down') } } as unknown as KVNamespace
  assert.equal((await buildWorkerHealthResponse({ KV: throwing })).riskConfigNeedsRepair, true)
  assert.equal((await buildWorkerHealthResponse({ KV: kvOf(null) })).riskConfigNeedsRepair, true)
  assert.equal((await buildWorkerHealthResponse({})).riskConfigNeedsRepair, true)
  // Anything thrown on the way (here the binding itself) is caught: health still answers 200, with true.
  const brokenEnv = { get KV(): KVNamespace { throw new Error('binding_unavailable') } }
  assert.equal((await buildWorkerHealthResponse(brokenEnv)).riskConfigNeedsRepair, true)
})

test('board#736 /api/health flag is the needsRepair of the /api/admin/risk-config plan, never a second verdict', async () => {
  // Includes cases a hand-written presence check would get wrong (invalid value, non-KV-owned field missing).
  const cases: Array<[string, unknown]> = [['complete', complete()], ['null', null], ['string', 'x'], ['array', []]]
  const invalid = complete(); invalid.portfolio.regimeConfirmSessions = 99; cases.push(['invalid regimeConfirmSessions', invalid])
  const badPacket = complete(); badPacket.portfolio.factorPacketPolicy = {}; cases.push(['invalid factorPacketPolicy', badPacket])
  const badCap = complete(); badCap.position.maxSingleNamePct = 'x'; cases.push(['invalid maxSingleNamePct', badCap])
  // board#688 S3: portfolio.drawdownHalt is now a KV-owned required field; absent or invalid triggers needsRepair=true.
  const missingHalt = complete(); delete missingHalt.portfolio.drawdownHalt; cases.push(['missing drawdownHalt', missingHalt])
  const badHalt = complete(); badHalt.portfolio.drawdownHalt = 0; cases.push(['invalid drawdownHalt', badHalt])
  for (const [name, value] of cases) {
    const plan = await buildRiskConfigRepairPlan(kvOf(value))
    const health = await buildWorkerHealthResponse({ KV: kvOf(value) })
    assert.equal(health.riskConfigNeedsRepair, plan.needsRepair, name)
    if (name.startsWith('invalid') || name.startsWith('missing') || ['null', 'string', 'array'].includes(name)) assert.equal(plan.needsRepair, true, name)
  }
  const source = readFileSync(new URL('./workerHealth.ts', import.meta.url), 'utf8')
  assert.match(source, /await riskConfigNeedsRepair\(env\.KV\)/)
  assert.doesNotMatch(source, /\.get\(|KV_OWNED|repairReasons|collectMissingFields/, 'health derives nothing itself')
  const riskSource = readFileSync(new URL('./riskConfig.ts', import.meta.url), 'utf8')
  assert.match(riskSource, /return \(await buildRiskConfigRepairPlan\(kv\)\)\.needsRepair !== false/)
  const index = readFileSync(new URL('../index.ts', import.meta.url), 'utf8')
  assert.match(index, /app\.get\('\/api\/health', async \(c\) => c\.json\(await buildWorkerHealthResponse\(c\.env\)\)\)/)
})

test('board#736 /api/health adds riskConfigNeedsRepair and pg_routing booleans with no config value or reason', async () => {
  const raw = complete(); delete raw.portfolio.storedRiskV2
  const health = await buildWorkerHealthResponse({ CF_VERSION_METADATA: META, KV: kvOf(raw) })
  const { riskConfigNeedsRepair, pg_routing, time, ...rest } = health
  const { time: _baseTime, ...base } = buildWorkerHealthPayload(META)
  assert.deepEqual(rest, base)
  assert.equal(typeof riskConfigNeedsRepair, 'boolean')
  assert.deepEqual(pg_routing, { strict: false, hyperdrive_bound: false, kv_fallback: false })
  const text = JSON.stringify(health)
  assert.doesNotMatch(text, /storedRiskV2|missing_|portfolio|slotFloor|0\.75/)
})

test('Card #988 SA #2 / SPEC §8.3 #5 / Card #1030: /api/health reports pg_routing { strict, hyperdrive_bound, kv_fallback } and never leaks DSN or fallback JSON', async () => {
  const secretToken = 'synthetic_health_pw_never_leaked'
  const secretDsn = ['postgres://sv_trade', `${secretToken}@127.0.0.1:5432/sv_test`].join(':')
  const fallbackJson = JSON.stringify({
    core: 'pg_only',
    market: 'pg_only',
    learning: 'd1_only',
    ops: 'pg_only',
    execution: 'pg_only',
    paper: 'pg_only',
    research: 'pg_only',
  })
  const kv = kvOf(complete())

  const allTrue = await buildWorkerHealthResponse({
    KV: kv,
    DB_ROUTING_STRICT: 'true',
    DB_ROUTING_KV_FALLBACK: fallbackJson,
    HYPERDRIVE: { connectionString: secretDsn },
  })
  assert.deepEqual(allTrue.pg_routing, { strict: true, hyperdrive_bound: true, kv_fallback: true })
  assert.equal(typeof allTrue.pg_routing.kv_fallback, 'boolean')
  const allTrueText = JSON.stringify(allTrue)
  assert.ok(!allTrueText.includes(secretToken))
  assert.ok(!allTrueText.includes('postgres://'))
  assert.ok(!allTrueText.includes('pg_only'), 'pg_routing.kv_fallback must be boolean only, never leak fallback JSON contents')
  assert.ok(!allTrueText.includes('d1_only'), 'pg_routing.kv_fallback must be boolean only, never leak fallback JSON contents')

  const bothTrue = await buildWorkerHealthResponse({
    KV: kv,
    DB_ROUTING_STRICT: 'true',
    HYPERDRIVE: { connectionString: secretDsn },
  })
  assert.deepEqual(bothTrue.pg_routing, { strict: true, hyperdrive_bound: true, kv_fallback: false })
  assert.ok(!JSON.stringify(bothTrue).includes(secretToken))
  assert.ok(!JSON.stringify(bothTrue).includes('postgres://'))

  const strictOnly = await buildWorkerHealthResponse({
    KV: kv,
    DB_ROUTING_STRICT: 'true',
  })
  assert.deepEqual(strictOnly.pg_routing, { strict: true, hyperdrive_bound: false, kv_fallback: false })

  const hdOnly = await buildWorkerHealthResponse({
    KV: kv,
    DB_ROUTING_STRICT: 'false',
    HYPERDRIVE: { connectionString: secretDsn },
  })
  assert.deepEqual(hdOnly.pg_routing, { strict: false, hyperdrive_bound: true, kv_fallback: false })

  const blankDsn = await buildWorkerHealthResponse({
    KV: kv,
    DB_ROUTING_STRICT: 'true',
    HYPERDRIVE: { connectionString: '   ' },
  })
  assert.deepEqual(blankDsn.pg_routing, { strict: true, hyperdrive_bound: false, kv_fallback: false })

  const brokenEnv = {
    get KV(): KVNamespace { throw new Error('kv_boom') },
    get DB_ROUTING_STRICT(): string { throw new Error('strict_boom') },
    get DB_ROUTING_KV_FALLBACK(): string { throw new Error('fallback_boom') },
    get HYPERDRIVE(): { connectionString: string } { throw new Error('hd_boom') },
  }
  const broken = await buildWorkerHealthResponse(brokenEnv)
  assert.deepEqual(broken.pg_routing, { strict: false, hyperdrive_bound: false, kv_fallback: false })
})
