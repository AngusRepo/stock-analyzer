import { buildPgRoutingStatus, type HyperdriveBinding } from './pgD1Adapter'
import { riskConfigNeedsRepair } from './riskConfig'
import { buildWorkerHealthPayload, type WorkerVersionMetadata } from './runtimeVersion'

// board#736 ③a: GET /api/health also answers whether trading:risk_config needs repair under this Worker, so the
// Cloudflare CD can gate a Worker-only release without a service token. A boolean only: no value, no reason.
// One KV get per call, uncached: the callers are deploy / verify tools and the monitoring Worker's memoized live
// read, never a scheduler, and an uncached read keeps the CD from ever seeing a stale verdict.
// Card #988 / SPEC §8.3 #5 / Card #1030: also reports deploy-time `pg_routing` readiness booleans (`strict`, `hyperdrive_bound`, `kv_fallback`).
export async function buildWorkerHealthResponse(env: {
  CF_VERSION_METADATA?: WorkerVersionMetadata
  KV?: KVNamespace
  DB_ROUTING_STRICT?: string
  DB_ROUTING_KV_FALLBACK?: string
  HYPERDRIVE?: HyperdriveBinding
}) {
  let needsRepair = true
  try {
    needsRepair = await riskConfigNeedsRepair(env.KV)
  } catch {
    needsRepair = true
  }
  return {
    ...buildWorkerHealthPayload(env.CF_VERSION_METADATA),
    riskConfigNeedsRepair: needsRepair,
    pg_routing: buildPgRoutingStatus(env, 'HYPERDRIVE'),
  }
}
