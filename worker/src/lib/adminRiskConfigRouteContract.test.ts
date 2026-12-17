import { adminConfigCoreRoutes } from '../routes/adminConfigCoreRoutes'
import { KV_OWNED_PORTFOLIO_FIELDS, KV_OWNED_POSITION_FIELDS, RISK_CONFIG_KV_KEY } from './riskConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import type { Bindings } from '../types'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

class FakeKV {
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

const kv = new FakeKV()
const env = {
  KV: kv,
  STOCKVISION_AUTH_TOKEN: 'service-token',
  JWT_SECRET: 'test-secret',
} as unknown as Bindings

void (async () => {
  {
    const res = await adminConfigCoreRoutes.request('/api/admin/risk-config', {}, env)
    assert(res.status === 401, 'risk-config status route should require service token')
  }

  {
    const res = await adminConfigCoreRoutes.request('/api/admin/risk-config', {
      headers: { Authorization: 'Bearer service-token' },
    }, env)
    assert(res.status === 200, 'risk-config status route should allow service token')
    const body = await res.json() as any
    assert(body.exists === false, 'missing trading:risk_config should be visible')
    assert(body.runtimeKillSwitchActive === true, 'missing risk config should report runtime S1 active')
    assert(body.production_effect === false, 'status route must be read-only')
  }

  {
    const res = await adminConfigCoreRoutes.request('/api/admin/risk-config/push-defaults', {
      method: 'POST',
      headers: { Authorization: 'Bearer service-token', 'Content-Type': 'application/json' },
      body: JSON.stringify({}),
    }, env)
    assert(res.status === 200, 'risk-config push-defaults should dry-run by default')
    const body = await res.json() as any
    assert(body.mode === 'dry_run', 'risk-config push-defaults default mode should be dry_run')
    assert(body.production_effect === false, 'dry-run must not affect production')
    assert(!kv.store.has(RISK_CONFIG_KV_KEY), 'dry-run must not write trading:risk_config')
  }

  {
    const res = await adminConfigCoreRoutes.request('/api/admin/risk-config/push-defaults', {
      method: 'POST',
      headers: { Authorization: 'Bearer service-token', 'Content-Type': 'application/json' },
      body: JSON.stringify({ dry_run: false }),
    }, env)
    assert(res.status === 400, 'risk-config write should require explicit confirm header')
    assert(!kv.store.has(RISK_CONFIG_KV_KEY), 'unconfirmed write must not write trading:risk_config')
  }

  const confirmedWrite = () => adminConfigCoreRoutes.request('/api/admin/risk-config/push-defaults', {
    method: 'POST',
    headers: { Authorization: 'Bearer service-token', 'Content-Type': 'application/json', 'X-Confirm-Risk-Config': 'true' },
    body: JSON.stringify({ dry_run: false }),
  }, env)

  // board#736 write guard: a seed that would lack a KV-owned field (no program default) is refused, KV untouched.
  {
    const res = await confirmedWrite()
    assert(res.status === 409, 'seeding an empty trading:risk_config must be refused (KV-owned fields have no default)')
    const body = await res.json() as any
    assert(/^risk_config_write_refused_missing_kv_owned:/.test(body.detail) && body.production_effect === false, String(body.detail))
    assert(!kv.store.has(RISK_CONFIG_KV_KEY), 'refused write must not write trading:risk_config')
  }
  for (const [section, fields] of [['portfolio', KV_OWNED_PORTFOLIO_FIELDS], ['position', KV_OWNED_POSITION_FIELDS]] as const) {
    for (const key of fields) {
      const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); delete raw.system
      const parts = key.split('.')
      let target = raw[section]
      for (const seg of parts.slice(0, -1)) target = target[seg]
      delete target[parts[parts.length - 1]]
      const before = JSON.stringify(raw)
      kv.store.set(RISK_CONFIG_KV_KEY, before)
      const res = await confirmedWrite()
      const body = await res.json() as any
      assert(res.status === 409 && String(body.detail).includes(`${section}.${key}`), `${section}.${key}: ${res.status} ${body.detail}`)
      assert(kv.store.get(RISK_CONFIG_KV_KEY) === before, `${section}.${key}: refused write must leave KV unchanged`)
    }
  }

  {
    // Every KV-owned field present, a defaulted section absent: the seed fills it and writes.
    const raw: any = JSON.parse(JSON.stringify(RISK_CONFIG_FIXTURE)); delete raw.system
    kv.store.set(RISK_CONFIG_KV_KEY, JSON.stringify(raw))
    const res = await confirmedWrite()
    assert(res.status === 200, 'confirmed risk-config write should succeed')
    const body = await res.json() as any
    const stored = JSON.parse(kv.store.get(RISK_CONFIG_KV_KEY)!)
    assert(body.mode === 'persisted', 'confirmed write should persist missing config')
    assert(body.written === true, 'confirmed write should report written=true')
    assert(stored.system.killSwitch === false, 'default risk config seed should set explicit killSwitch=false')
    assert(JSON.stringify(stored.portfolio.factorPacketPolicy) === JSON.stringify(RISK_CONFIG_FIXTURE.portfolio.factorPacketPolicy), 'KV-owned values kept')
  }

  console.log('adminRiskConfigRouteContract.test.ts passed')
})().catch((error) => {
  console.error(error)
  process.exit(1)
})
