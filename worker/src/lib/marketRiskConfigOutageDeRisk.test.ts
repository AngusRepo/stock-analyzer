import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { buildCanonicalMarketRiskContext } from './marketRiskRuntime'
import { KV_OWNED_PORTFOLIO_FIELDS, buildRiskConfigRepairPlan, getRiskConfig, riskScoringPolicy } from './riskConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { factorPacketBandScore, validFactorPacketPolicy } from './marketRegimeFactorPacket'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { checkCanonicalMarketRestriction } from './riskChecks/canonicalMarketRestriction'
import { resolveDrawdownHalt } from './riskChecks/p1Mdd'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { fixtureQuality, fixtureProvenance, fixtureStoredRiskV2 } from './riskProtocol.testSupport'

// trading:risk_config unavailable must never be less safe than main: anything adding risk is blocked, while
// de-risking existing positions still runs on the built-in defaults at the most conservative level.
const P = RISK_CONFIG_FIXTURE.portfolio
const date = '2026-10-06'
const base: any = {
  marketRiskRows: [{ date, twii_close: 30000, risk_score: 0, risk_level: 'green' }, { date: '2026-10-05', twii_close: 29900, risk_score: 0, risk_level: 'green' }],
  factorPacket: { date, score: 0, level: 'green' }, breadth: { date, advance_ratio: .6, bull_alignment_pct: 60 },
  regimeState: { source: 'hmm', family: 'bull', run_date: date, regime_evidence: { hmm_provenance: fixtureProvenance(date, fixtureQuality(date, 0).checksum), evidence: {} } },
  quality: fixtureQuality(date, 0), storedRiskV2: fixtureStoredRiskV2(date, 0, 'green'), policy: P, expectedSession: date,
}
const orange = { ...base, regimeState: { ...base.regimeState, family: 'volatile' } }
const deps = {
  defaults: { halt: false, maxPositionPct: DEFAULT_TRADING_CONFIG.circuit.maxPositionPct,
    buyConfThreshold: DEFAULT_TRADING_CONFIG.circuit.buyConfThreshold, sellConfThreshold: DEFAULT_TRADING_CONFIG.circuit.sellConfThreshold },
  effectiveBuy: DEFAULT_TRADING_CONFIG.circuit.buyConfThreshold, effectiveSell: DEFAULT_TRADING_CONFIG.circuit.sellConfThreshold,
}

void (async () => {
  // Main-equivalent reference: the same inputs with the built-in defaults read from KV.
  const ready = buildCanonicalMarketRiskContext(orange)
  assert.equal(ready.status, 'ready'); assert.equal(ready.level, 'orange'); assert.equal(ready.deRiskExistingPositions, true)

  const kvs: Array<[string, any]> = [
    ['missing', { get: async () => null }], ['throws', { get: async () => { throw new Error('kv_down') } }],
    ['array', { get: async () => [] }], ['string', { get: async () => 'x' }],
    ['portfolio string', { get: async () => ({ portfolio: 'x' }) }], ['no portfolio', { get: async () => ({ system: { killSwitch: false } }) }],
    // board#736 / board#750: each KV-owned portfolio field missing (absent or null) from an otherwise complete KV value.
    ...KV_OWNED_PORTFOLIO_FIELDS.flatMap(key => [null, undefined].map(value => [`${key}=${value}`, { get: async () => {
      const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
      const parts = key.split('.')
      let target = raw.portfolio
      for (const seg of parts.slice(0, -1)) target = target[seg]
      if (value === null) target[parts[parts.length - 1]] = null; else delete target[parts[parts.length - 1]]
      return raw
    } }] as [string, any])),
  ]
  for (const [name, kv] of kvs) {
    const cfg = await getRiskConfig(kv)
    const ctx = buildCanonicalMarketRiskContext({ ...orange, policy: cfg.portfolio })
    // New buys / size-ups blocked with the explicit reason.
    assert.equal(ctx.status, 'blocked', name); assert.equal(ctx.haltNewBuys, true, name)
    assert.deepEqual(ctx.blockers, ['risk_config_unavailable'], name)
    const restriction = await checkCanonicalMarketRestriction(ctx, DEFAULT_TRADING_CONFIG, deps)
    assert.equal(restriction?.halt, true, name); assert.equal(restriction?.maxPositionPct, 0, name)
    // De-risk executes with the built-in cap, never looser than main.
    assert.equal(ctx.deRiskExistingPositions, true, name)
    assert.equal(ctx.targetExposureCap, P.orangeTargetExposure, name)
    assert.ok(ctx.targetExposureCap! <= ready.targetExposureCap!, name)
    assert.ok(ctx.reasons.includes('risk_config_degraded_derisk_level=orange'), name)
    const plan = buildPortfolioDeRiskPlan({ totalPortfolio: 1_000_000, targetExposure: ctx.targetExposureCap!,
      holdings: [{ symbol: '2330', shares: 1000, price: 900, weakness: 1 }], minTradeValue: 30_000 })
    assert.equal(plan.required, true, name)
    assert.ok(plan.projectedPositionsValue <= 1_000_000 * P.orangeTargetExposure + 1e-6, name)
  }

  const unavailable = { ...P, configUnavailable: true as const }
  // Calm market: blocked for new risk, nothing to de-risk (same as main at green).
  const calm = buildCanonicalMarketRiskContext({ ...base, policy: unavailable })
  assert.equal(calm.status, 'blocked'); assert.equal(calm.deRiskExistingPositions, false); assert.equal(calm.targetExposureCap, P.greenTargetExposure)
  // Black breadth: full de-risk to the built-in black cap.
  const black = buildCanonicalMarketRiskContext({ ...base, breadth: { ...base.breadth, advance_ratio: .05 }, policy: unavailable })
  assert.equal(black.deRiskExistingPositions, true); assert.equal(black.targetExposureCap, P.blackTargetExposure)
  // Most conservative of the components: main's v1 red de-risks even where the canonical level is green.
  const v1Red = { ...base, marketRiskRows: [{ ...base.marketRiskRows[0], risk_level: 'red' }, base.marketRiskRows[1]] }
  assert.equal(buildCanonicalMarketRiskContext(v1Red).deRiskExistingPositions, false)
  const v1RedOutage = buildCanonicalMarketRiskContext({ ...v1Red, policy: unavailable })
  assert.equal(v1RedOutage.deRiskExistingPositions, true); assert.equal(v1RedOutage.targetExposureCap, P.redTargetExposure)
  // Volatile HMM family without relief counts as orange while degraded.
  const volatile = buildCanonicalMarketRiskContext({ ...base, regimeState: { ...base.regimeState, family: 'volatile' }, policy: unavailable })
  assert.equal(volatile.deRiskExistingPositions, true); assert.equal(volatile.targetExposureCap, P.orangeTargetExposure)

  // A packet materialized during the outage blocks new risk once KV is back, and still de-risks.
  const flagged = buildCanonicalMarketRiskContext({ ...orange, factorPacket: { ...orange.factorPacket, lineage: { risk_config: 'unavailable_builtin_defaults' } } })
  assert.equal(flagged.status, 'blocked'); assert.deepEqual(flagged.blockers, ['factor_packet_built_without_risk_config'])
  assert.equal(flagged.haltNewBuys, true); assert.equal(flagged.deRiskExistingPositions, true); assert.equal(flagged.targetExposureCap, P.orangeTargetExposure)

  // Any other blocker (missing data) keeps main's behaviour: no level, no de-risk target.
  const noData = buildCanonicalMarketRiskContext({ ...orange, quality: null, policy: unavailable })
  assert.equal(noData.status, 'blocked'); assert.equal(noData.deRiskExistingPositions, false); assert.equal(noData.targetExposureCap, null)
  // Outage scoring policy: defaults, chips at the pointwise maximum of main's bands and the decided sign rule.
  const outagePolicy = riskScoringPolicy(unavailable)
  assert.equal(riskScoringPolicy(P), P)
  assert.equal(validFactorPacketPolicy(outagePolicy.factorPacketPolicy), true)
  assert.deepEqual({ ...outagePolicy.factorPacketPolicy, chips: null }, { ...P.factorPacketPolicy, chips: null })
  const mainChips = (v: number) => v < -250 ? 85 : v < -80 ? 65 : v > 120 ? 20 : 40
  const signChips = (v: number) => factorPacketBandScore(P.factorPacketPolicy.chips, v)
  for (let v = -400; v <= 400; v += 0.5) {
    assert.equal(factorPacketBandScore(outagePolicy.factorPacketPolicy.chips, v), Math.max(mainChips(v), signChips(v)), String(v))
  }
  console.log('risk config outage: new risk blocked, de-risk on built-in defaults PASS')
})().catch(error => { console.error(error); process.exit(1) })

// Contract (CR board#736): OUTAGE_SCORING_PORTFOLIO is the outage-only de-risk policy, not a KV-owned copy.
void (async () => {
  const outageOnly = riskScoringPolicy({ ...P, configUnavailable: true })
  // (1) Reachable only through configUnavailable === true: never exported, read only by riskScoringPolicy and
  // FAIL_CLOSED_RISK_CONFIG, and riskScoringPolicy hands back any other policy unchanged.
  const source = readFileSync(new URL('./riskConfig.ts', import.meta.url), 'utf8')
  assert.equal((source.match(/\bOUTAGE_SCORING_PORTFOLIO\b/g) ?? []).length - (source.match(/\(OUTAGE_SCORING_PORTFOLIO\)/g) ?? []).length, 3,
    'declaration + FAIL_CLOSED_RISK_CONFIG + riskScoringPolicy only (comment mentions in parentheses excluded)')
  assert.ok(!/export\s+const\s+OUTAGE_SCORING_PORTFOLIO|export\s*\{[^}]*OUTAGE_SCORING_PORTFOLIO/.test(source), 'never exported')
  assert.match(source, /return policy\.configUnavailable === true \? OUTAGE_SCORING_PORTFOLIO : policy/)
  for (const flag of [undefined, false, 'true', 1]) {
    const policy: any = { ...P, configUnavailable: flag }
    assert.equal(riskScoringPolicy(policy), policy, `configUnavailable=${String(flag)} keeps the given policy`)
  }
  assert.notDeepEqual(outageOnly.factorPacketPolicy.chips, P.factorPacketPolicy.chips, 'the outage chips differ, so a leak is visible')

  // (2) On the outage path new buys stay blocked: blocker risk_config_unavailable, haltNewBuys, P3 restriction halts.
  const missing = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); delete missing.portfolio.factorPacketPolicy
  for (const kv of [{ get: async () => null }, { get: async () => missing }]) {
    const cfg = await getRiskConfig(kv as any)
    for (const input of [base, orange]) {
      const ctx = buildCanonicalMarketRiskContext({ ...input, policy: cfg.portfolio })
      assert.ok(ctx.blockers.includes('risk_config_unavailable')); assert.equal(ctx.status, 'blocked'); assert.equal(ctx.haltNewBuys, true)
      const restriction = await checkCanonicalMarketRestriction(ctx, DEFAULT_TRADING_CONFIG, deps)
      assert.equal(restriction?.halt, true); assert.equal(restriction?.maxPositionPct, 0)
    }
  }

  // (3) Normal path (all KV-owned fields in KV): the KV policy scores, the outage values are never read.
  const normal = await getRiskConfig({ get: async () => JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)) } as any)
  assert.equal(normal.portfolio.configUnavailable, undefined)
  assert.equal(riskScoringPolicy(normal.portfolio), normal.portfolio)
  assert.deepEqual(riskScoringPolicy(normal.portfolio).factorPacketPolicy.chips, RISK_CONFIG_FIXTURE.portfolio.factorPacketPolicy.chips)
  const ready = buildCanonicalMarketRiskContext({ ...orange, policy: normal.portfolio })
  assert.equal(ready.status, 'ready'); assert.ok(!ready.blockers.includes('risk_config_unavailable'))
  assert.ok(!ready.reasons.some((reason: string) => reason.startsWith('risk_config_degraded')), JSON.stringify(ready.reasons))
  console.log('outage-only de-risk policy contract PASS')
})().catch(error => { console.error(error); process.exit(1) })

// board#736 F1 / board#688 S3 / board#750: every KV-owned portfolio field of the wrong type blocks new buys on its
// runtime check (the 10 market-risk fields on buildCanonicalMarketRiskContext; drawdownHalt on P1
// resolveDrawdownHalt + repair plan; the KV value is present, so it is not the outage path).
void (async () => {
  const blockerFor: Record<string, string> = {
    slotFloorCapByLevel: 'slot_floor_policy_invalid', blackHaltsNewBuys: 'black_halt_policy_invalid',
    factorPacketPolicy: 'factor_packet_policy_invalid', riskLevelThresholds: 'risk_level_policy_invalid',
    storedRiskV2: 'risk_level_policy_invalid', 'storedRiskV2.memberRules': 'risk_level_policy_invalid',
    regimeConfirmSessions: 'regime_confirmation_policy_invalid',
    storedBlackRequiresFastConfirmation: 'risk_level_policy_invalid',
    regimeFamilyLevels: 'regime_family_levels_policy_invalid',
    constructiveVolatile: 'constructive_volatile_policy_invalid',
  }
  assert.deepEqual([...Object.keys(blockerFor), 'drawdownHalt'].sort(), [...KV_OWNED_PORTFOLIO_FIELDS].sort())
  let cases = 0
  for (const key of Object.keys(blockerFor)) {
    // 5 is a valid type for regimeConfirmSessions, so it gets a numeric string instead.
    // An empty `{}` for storedRiskV2 omits the KV-owned nested field storedRiskV2.memberRules (configUnavailable),
    // so test wrong-shaped storedRiskV2 with memberRules present.
    const wrong: unknown[] = [
      'x',
      key === 'regimeConfirmSessions' ? '2' : 5,
      [],
      key === 'storedRiskV2' ? { memberRules: {} } : {},
    ]
    for (const value of wrong) {
      const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
      const parts = key.split('.')
      let target = raw.portfolio
      for (const seg of parts.slice(0, -1)) target = target[seg]
      target[parts[parts.length - 1]] = value
      const cfg = await getRiskConfig({ get: async () => raw } as any)
      const name = `${key}=${JSON.stringify(value)}`
      for (const input of [base, orange]) {
        const ctx = buildCanonicalMarketRiskContext({ ...input, policy: cfg.portfolio })
        assert.equal(ctx.haltNewBuys, true, name); assert.equal(ctx.status, 'blocked', name)
        assert.ok(ctx.blockers.includes(blockerFor[key]), `${name}: ${ctx.blockers}`)
        const restriction = await checkCanonicalMarketRestriction(ctx, DEFAULT_TRADING_CONFIG, deps)
        assert.equal(restriction?.halt, true, name)
      }
      cases++
    }
  }
  for (const value of ['x', 5, [], {}] as unknown[]) {
    const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); raw.portfolio.drawdownHalt = value
    const cfg = await getRiskConfig({ get: async () => raw } as any)
    assert.throws(() => resolveDrawdownHalt(DEFAULT_TRADING_CONFIG.circuit, cfg.portfolio), /p1_drawdown_halt_owner_invalid:risk_config/)
    const plan = await buildRiskConfigRepairPlan({ get: async () => raw } as any)
    assert.ok(plan.needsRepair && plan.repairReasons.includes('invalid_portfolio.drawdownHalt'))
    cases++
  }
  assert.equal(cases, KV_OWNED_PORTFOLIO_FIELDS.length * 4)
  console.log('wrong-typed KV-owned portfolio field blocks new buys PASS')
})().catch(error => { console.error(error); process.exit(1) })
