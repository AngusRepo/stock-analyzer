import {
  DEFAULT_RISK_CONFIG,
  KV_OWNED_PORTFOLIO_FIELDS,
  KV_OWNED_POSITION_FIELDS,
  RISK_CONFIG_KV_KEY,
  buildRiskConfigRepairPlan,
  getRiskConfig,
  isKillSwitchActive,
  normalizeRiskConfig,
  riskConfigFieldsFromDefault,
  riskConfigOwnershipAudit,
  riskConfigUnavailable,
  missingKvOwnedFields,
  seedRiskConfigDefaults,
} from './riskConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

class MapKV {
  store = new Map<string, string>()

  async get(key: string, mode?: string) {
    const raw = this.store.get(key)
    if (raw === undefined) return null
    return mode === 'json' ? JSON.parse(raw) : raw
  }

  async put(key: string, value: string) {
    this.store.set(key, value)
  }
}

async function run(): Promise<void> {
  {
    const cfg = await getRiskConfig(undefined)
    assert(cfg.system.killSwitch === true, 'missing KV binding must fail closed')
    assert(cfg.order.maxSingleOrderValue === 0, 'missing KV binding must block order validation consumers')
    assert(await isKillSwitchActive(undefined) === true, 'missing KV binding must activate S1')
  }

  {
    const missingConfigKv = { get: async () => null } as any
    const cfg = await getRiskConfig(missingConfigKv)
    assert(cfg.system.killSwitch === true, 'missing risk config must fail closed')
    assert(await isKillSwitchActive(missingConfigKv) === true, 'missing risk config must activate S1')
  }

  {
    const readFailureKv = { get: async () => { throw new Error('kv_down') } } as any
    const cfg = await getRiskConfig(readFailureKv)
    assert(cfg.system.killSwitch === true, 'KV read failure must fail closed')
    assert(await isKillSwitchActive(readFailureKv) === true, 'KV read failure must activate S1')
  }

  {
    const explicitOffKv = { get: async () => ({ system: { killSwitch: false } }) } as any
    const cfg = await getRiskConfig(explicitOffKv)
    assert(cfg.system.killSwitch === false, 'explicit killSwitch=false may pass S1')
    assert(cfg.order.maxSingleOrderValue === DEFAULT_RISK_CONFIG.order.maxSingleOrderValue, 'partial explicit config still merges defaults')
    assert(await isKillSwitchActive(explicitOffKv) === false, 'explicit killSwitch=false must be honored')
  }

  {
    const missingFieldKv = { get: async () => ({ system: {} }) } as any
    assert(await isKillSwitchActive(missingFieldKv) === true, 'missing killSwitch field must activate S1')
  }

  {
    const kv = new MapKV() as any
    const plan = await buildRiskConfigRepairPlan(kv)
    assert(plan.exists === false, 'missing risk config repair plan must report missing source')
    assert(plan.runtimeKillSwitchActive === true, 'missing risk config must remain runtime fail-closed')
    assert(plan.seedConfig.system.killSwitch === false, 'repair seed should use explicit default killSwitch=false')

    // board#736 write guard: the seed never invents a KV-owned field, so seeding an empty key is refused.
    const stored = plan.seedConfig as any
    assert(!('maxSingleNamePct' in stored.position), 'seed path must never invent the KV-owned single-name cap')
    assert(!('minCorrelationOverlap' in stored.position), 'seed path must never invent the KV-owned correlation overlap')
    for (const key of KV_OWNED_PORTFOLIO_FIELDS) {
      if (!key.includes('.')) assert(!(key in stored.portfolio), `seed path must never invent portfolio.${key}`)
    }
    assert(missingKvOwnedFields(stored).join() === ['position.maxSingleNamePct', 'position.minCorrelationOverlap',
      ...KV_OWNED_PORTFOLIO_FIELDS.map(key => `portfolio.${key}`)].join(), 'the seed lacks exactly the KV-owned fields')
    let refused = ''
    try { await seedRiskConfigDefaults(kv) } catch (error: any) { refused = error.message }
    assert(refused.startsWith('risk_config_write_refused_missing_kv_owned:'), `empty seed must be refused: ${refused}`)
    assert(!kv.store.has(RISK_CONFIG_KV_KEY), 'a refused seed writes nothing')
    assert(riskConfigUnavailable(await getRiskConfig(kv)), 'market risk stays unavailable until KV-owned fields are restored')
    assert(missingKvOwnedFields(RISK_CONFIG_FIXTURE).length === 0 && missingKvOwnedFields(null).length === KV_OWNED_POSITION_FIELDS.length + KV_OWNED_PORTFOLIO_FIELDS.length, 'complete / null')
    const nulled: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); nulled.portfolio.storedRiskV2 = null; nulled.position = 'x'
    assert(missingKvOwnedFields(nulled).join() === 'position.maxSingleNamePct,position.minCorrelationOverlap,portfolio.storedRiskV2,portfolio.storedRiskV2.memberRules', 'null / non-object section')
    const missingMemberRules: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); delete missingMemberRules.portfolio.storedRiskV2.memberRules
    assert(missingKvOwnedFields(missingMemberRules).join() === 'portfolio.storedRiskV2.memberRules', 'missing nested storedRiskV2.memberRules')
  }

  {
    // C28-01: the correlation overlap has no program default; missing or invalid fails closed to 0.
    assert(!('minCorrelationOverlap' in DEFAULT_RISK_CONFIG.position), 'correlation overlap must have no program default')
    const { minCorrelationOverlap: _, ...positionWithoutOverlap } = RISK_CONFIG_FIXTURE.position
    const missingKv = { get: async () => ({ ...RISK_CONFIG_FIXTURE, position: positionWithoutOverlap }) } as any
    assert((await getRiskConfig(missingKv)).position.minCorrelationOverlap === 0, 'missing overlap must fail closed to 0')
    const missingPlan = await buildRiskConfigRepairPlan(missingKv)
    assert(missingPlan.repairReasons.includes('missing_position.minCorrelationOverlap'), 'repair plan must name the missing overlap')
    assert(missingPlan.effective.position.minCorrelationOverlap === 0, 'repair plan effective view must fail the overlap closed')
    for (const bad of [2, 20.5, 61, '20', null]) {
      const badKv = { get: async () => ({ ...RISK_CONFIG_FIXTURE, position: { ...RISK_CONFIG_FIXTURE.position, minCorrelationOverlap: bad } }) } as any
      assert((await getRiskConfig(badKv)).position.minCorrelationOverlap === 0, `invalid overlap ${bad} must fail closed to 0`)
      assert((await buildRiskConfigRepairPlan(badKv)).repairReasons.includes('invalid_position.minCorrelationOverlap'), `invalid overlap ${bad} must be reported`)
    }
    const owned = await getRiskConfig({ get: async () => ({ ...RISK_CONFIG_FIXTURE, position: { ...RISK_CONFIG_FIXTURE.position, minCorrelationOverlap: 30 } }) } as any)
    assert(owned.position.minCorrelationOverlap === 30, 'KV overlap is used as-is')
    assert(owned.position.maxSingleNamePct === RISK_CONFIG_FIXTURE.position.maxSingleNamePct, 'a valid overlap leaves the cap alone')
    assert((await getRiskConfig(undefined)).position.minCorrelationOverlap === 0, 'fail-closed config carries a zero overlap')
  }

  {
    // K16a: no program default for the single-name cap; missing or invalid fails closed to 0.
    assert(!('maxSingleNamePct' in DEFAULT_RISK_CONFIG.position), 'single-name cap must have no program default')
    const { maxSingleNamePct: _, ...positionWithoutCap } = RISK_CONFIG_FIXTURE.position
    const missingCapKv = { get: async () => ({ ...RISK_CONFIG_FIXTURE, position: positionWithoutCap }) } as any
    const missingCap = await getRiskConfig(missingCapKv)
    assert(missingCap.position.maxSingleNamePct === 0, 'missing single-name cap must fail closed to 0')
    assert(missingCap.position.maxPerSector === RISK_CONFIG_FIXTURE.position.maxPerSector, 'other position fields still come from KV')
    const missingPlan = await buildRiskConfigRepairPlan(missingCapKv)
    assert(missingPlan.effective.position.maxSingleNamePct === 0, 'repair plan effective view must fail the cap closed')
    assert(missingPlan.repairReasons.includes('missing_position.maxSingleNamePct'), 'repair plan must name the missing cap')
    assert(!(await riskConfigFieldsFromDefault(missingCapKv)).includes('position.maxSingleNamePct'),
      'the cap never comes from a program default')
    for (const bad of [1.5, -0.1, 'x', null]) {
      const badKv = { get: async () => ({ ...RISK_CONFIG_FIXTURE, position: { ...RISK_CONFIG_FIXTURE.position, maxSingleNamePct: bad } }) } as any
      assert((await getRiskConfig(badKv)).position.maxSingleNamePct === 0, `invalid single-name cap ${bad} must fail closed to 0`)
      assert((await buildRiskConfigRepairPlan(badKv)).repairReasons.includes('invalid_position.maxSingleNamePct'), 'invalid cap must be reported')
    }
    const owned = await getRiskConfig({ get: async () => RISK_CONFIG_FIXTURE } as any)
    assert(owned.position.maxSingleNamePct === RISK_CONFIG_FIXTURE.position.maxSingleNamePct, 'KV cap is used as-is')
    assert((await getRiskConfig(undefined)).position.maxSingleNamePct === 0, 'fail-closed config carries a zero cap')
  }

  {
    const kv = new MapKV() as any
    const partial: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); partial.system = { killSwitch: true }; delete partial.order
    await kv.put(RISK_CONFIG_KV_KEY, JSON.stringify(partial))
    const written = await seedRiskConfigDefaults(kv)
    const stored = JSON.parse(kv.store.get(RISK_CONFIG_KV_KEY))
    assert(written.written === true, 'partial risk config should be normalized by seed path')
    assert(stored.system.killSwitch === true, 'seed path must preserve explicit manual killSwitch=true')
    assert(await isKillSwitchActive(kv) === true, 'manual killSwitch=true must remain active after repair')
  }

  {
    const kv = new MapKV() as any
    await kv.put(RISK_CONFIG_KV_KEY, JSON.stringify(RISK_CONFIG_FIXTURE))
    const written = await seedRiskConfigDefaults(kv)
    assert(written.written === false, 'complete risk config should be no-op')
  }

  {
    // board#736 / board#750 ③c contract: DEFAULT_RISK_CONFIG holds no copy of any KV-owned field, at any depth.
    assert(JSON.stringify(KV_OWNED_PORTFOLIO_FIELDS) === JSON.stringify(['slotFloorCapByLevel', 'blackHaltsNewBuys', 'factorPacketPolicy',
      'riskLevelThresholds', 'storedRiskV2', 'storedRiskV2.memberRules', 'regimeConfirmSessions', 'storedBlackRequiresFastConfirmation',
      'drawdownHalt', 'regimeFamilyLevels', 'constructiveVolatile']), 'the #256 + #688 + #750 KV-owned portfolio fields')
    assert(JSON.stringify(KV_OWNED_POSITION_FIELDS) === JSON.stringify(['maxSingleNamePct', 'minCorrelationOverlap']), 'the K16a/C28-01 KV-owned position fields')
    const owned = new Set<string>([...KV_OWNED_POSITION_FIELDS, ...KV_OWNED_PORTFOLIO_FIELDS.flatMap(k => k.split('.'))])
    const copies: string[] = []
    const scan = (value: unknown, path: string) => {
      if (!value || typeof value !== 'object') return
      for (const [key, child] of Object.entries(value)) {
        if (owned.has(key)) copies.push(`${path}.${key}`)
        scan(child, `${path}.${key}`)
      }
    }
    scan(DEFAULT_RISK_CONFIG, 'DEFAULT_RISK_CONFIG')
    assert(copies.length === 0, `DEFAULT_RISK_CONFIG must not copy KV-owned fields: ${copies.join(', ')}`)
    const getNested = (obj: any, path: string) => path.split('.').reduce((acc, part) => acc?.[part], obj)
    for (const key of KV_OWNED_PORTFOLIO_FIELDS) assert(getNested(RISK_CONFIG_FIXTURE.portfolio, key) != null, `the complete fixture carries portfolio.${key}`)
  }

  {
    // board#736 ②: a KV-owned portfolio field missing (absent or null) fails closed: market risk unavailable, named for
    // repair, never reported as filled from a default; an invalid one is named for repair. Complete KV passes.
    const complete = { get: async () => JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)) } as any
    assert(!riskConfigUnavailable(await getRiskConfig(complete)), 'complete KV keeps market risk available')
    const completePlan = await buildRiskConfigRepairPlan(complete)
    assert(completePlan.needsRepair === false && completePlan.repairReasons.length === 0, `complete KV needs no repair: ${completePlan.repairReasons}`)
    assert((await riskConfigOwnershipAudit(complete)).ok === true, 'complete KV passes the nightly ownership audit')
    const setNested = (obj: any, path: string, val: unknown, remove = false) => {
      const parts = path.split('.')
      let target = obj
      for (const seg of parts.slice(0, -1)) target = target[seg]
      if (remove) delete target[parts[parts.length - 1]]
      else target[parts[parts.length - 1]] = val
    }
    const readNested = (obj: any, path: string) => path.split('.').reduce((acc, part) => acc?.[part], obj)
    for (const key of KV_OWNED_PORTFOLIO_FIELDS) {
      for (const absent of [true, false]) {
        const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
        setNested(raw.portfolio, key, null, absent)
        const kv = { get: async () => raw } as any
        const cfg = await getRiskConfig(kv)
        assert(riskConfigUnavailable(cfg), `missing portfolio.${key} must make market risk unavailable`)
        assert(readNested(cfg.portfolio, key) == null, `missing portfolio.${key} must not be filled from a program value`)
        assert(normalizeRiskConfig(raw).portfolio.configUnavailable === true, `admin view: missing portfolio.${key} is unavailable`)
        const plan = await buildRiskConfigRepairPlan(kv)
        assert(plan.needsRepair === true, `missing portfolio.${key} needs repair`)
        assert(plan.repairReasons.includes(`missing_portfolio.${key}`), `repair plan must name portfolio.${key}: ${plan.repairReasons}`)
        assert(plan.effective.portfolio.configUnavailable === true, `repair plan effective view: portfolio.${key} unavailable`)
        assert(!(await riskConfigFieldsFromDefault(kv)).includes(`portfolio.${key}`), `portfolio.${key} never comes from a program default`)
        const audit = await riskConfigOwnershipAudit(kv)
        assert(audit.ok === false && audit.summary.includes(key), `nightly audit must fail on missing portfolio.${key}`)
      }
    }
    const invalid: Record<string, unknown> = {
      slotFloorCapByLevel: { green: 0.75, yellow: 0.65, orange: 0.55, red: 0.45 },
      blackHaltsNewBuys: 'true', factorPacketPolicy: { weights: {} }, riskLevelThresholds: { storedV1: [25, 45, 65, 85] },
      storedRiskV2: { groupCaps: [35], marginRatioPct: { elevated: 3.7, extreme: 3.8 }, memberRules: RISK_CONFIG_FIXTURE.portfolio.storedRiskV2.memberRules },
      'storedRiskV2.memberRules': { vix: { kind: 'bands', transform: 'none', interp: 'linear', bands: [{ op: '>=', cut: 40, severity: 1 }], otherwise: 0 } },
      regimeConfirmSessions: 11, storedBlackRequiresFastConfirmation: 1, drawdownHalt: 1,
      regimeFamilyLevels: { bear: 'purple', volatile: 'orange', volatileConstructive: 'green', sideways: 'yellow', bull: 'green' },
      constructiveVolatile: { minBullAlignmentPct: 120, minAdvanceRatio: 0.58, maxVol10dShockMultiple: 3 },
    }
    for (const key of KV_OWNED_PORTFOLIO_FIELDS) {
      const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
      setNested(raw.portfolio, key, invalid[key])
      const plan = await buildRiskConfigRepairPlan({ get: async () => raw } as any)
      assert(plan.needsRepair === true && plan.repairReasons.includes(`invalid_portfolio.${key}`), `invalid portfolio.${key} must be reported: ${plan.repairReasons}`)
    }
    // board#688 S3: exhaustive invalid drawdownHalt values (0, 1, negative, NaN, string).
    for (const badHalt of [0, 1, -0.05, Number.NaN, '0.15']) {
      const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
      raw.portfolio.drawdownHalt = badHalt
      const plan = await buildRiskConfigRepairPlan({ get: async () => raw } as any)
      assert(plan.needsRepair === true && plan.repairReasons.includes('invalid_portfolio.drawdownHalt'),
        `invalid drawdownHalt=${String(badHalt)} must be reported: ${plan.repairReasons}`)
    }
  }

  {
    // board#736 ③b: the nightly audit fails when the packet's config_fields_from_default is non-empty.
    const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE))
    delete raw.portfolio.marketShockOrangePct
    const kv = { get: async () => raw } as any
    assert(JSON.stringify(await riskConfigFieldsFromDefault(kv)) === JSON.stringify(['portfolio.marketShockOrangePct']), 'a defaulted field is reported')
    const audit = await riskConfigOwnershipAudit(kv)
    assert(audit.ok === false && JSON.stringify(audit.fieldsFromDefault) === JSON.stringify(['portfolio.marketShockOrangePct']),
      `nightly audit must fail on a defaulted field: ${audit.summary}`)
    assert(!riskConfigUnavailable(await getRiskConfig(kv)), 'a defaulted non-owned field does not fail market risk closed')
    assert((await riskConfigOwnershipAudit({ get: async () => null } as any)).ok === false, 'missing KV fails the audit')
  }
}

run().catch((error) => {
  console.error(error)
  process.exit(1)
})
