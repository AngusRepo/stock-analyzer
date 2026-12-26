import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { writeEvidenceArtifact } from './artifactLifecycle'
import { sha256Text } from './datasetSnapshots'

/**
 * D1 ten-year M2: one shared contract per predictions run (ml-controller
 * services/predictions_run_contract.py owns the codec). A compact
 * `predictions.forecast_data` row holds `"$rcN": "<sha24>"` splice pairs plus a trailing
 * `"$rc_artifact": {artifact_id, checksum}` key; hydration is exact text substitution,
 * so the result is the original row bytes. Old full rows pass through unchanged.
 */
export const PREDICTIONS_RUN_CONTRACT_DOMAIN = 'predictions_run_contract'
export const PREDICTIONS_RUN_CONTRACT_SCHEMA = 'predictions-run-contract-v1'
export const PREDICTIONS_RUN_CONTRACT_CODEC = 'predictions-forecast-splice-v1'
/** KV gate, default off: `{"schema_version":"predictions-run-contract-writer-v1","enabled":true}`. */
export const PREDICTIONS_RUN_CONTRACT_GATE_KEY = 'predictions:run-contract-writer:v1'
export const PREDICTIONS_RUN_CONTRACT_MAX_BYTES = 4 * 1024 * 1024
const REF_MARKER = ', "$rc_artifact": '
const SPLICE = /"\$rc[0-9]+": "([0-9a-f]{24})"/g
type Env = Pick<Bindings, 'DB' | 'ARTIFACTS'> & Partial<Bindings>
type Ref = { artifact_id: string; checksum: string }

const bytes = (value: string) => new TextEncoder().encode(value).length
const object = (value: unknown): value is Record<string, any> => !!value && typeof value === 'object' && !Array.isArray(value)
function fail(reason: string): never { throw new Error(`predictions_run_contract_${reason}`) }
async function valueKey(text: string) { return (await sha256Text(text)).slice(7, 31) }

async function verifiedValues(values: unknown): Promise<Record<string, string>> {
  if (!object(values)) fail('values_invalid')
  for (const [key, text] of Object.entries(values)) {
    if (!/^[0-9a-f]{24}$/.test(key) || typeof text !== 'string' || await valueKey(text) !== key) fail('value_checksum_mismatch')
  }
  return values as Record<string, string>
}

export async function predictionsRunContractWriterEnabled(env: Env) {
  const raw = await env.KV?.get(PREDICTIONS_RUN_CONTRACT_GATE_KEY)
  if (!raw) return { writer_enabled: false, reason: 'gate_missing' }
  try {
    const value = JSON.parse(raw)
    if (object(value) && value.schema_version === 'predictions-run-contract-writer-v1' && value.enabled === true) {
      return { writer_enabled: true, reason: 'gate_enabled' }
    }
  } catch { /* invalid gate is off */ }
  return { writer_enabled: false, reason: 'gate_disabled_or_invalid' }
}

export async function writePredictionsRunContract(env: Env, input: unknown) {
  if (!object(input) || Object.keys(input).sort().join(',') !== 'contract,run_date') fail('request_invalid')
  const runDate = input.run_date, contract = input.contract
  if (typeof runDate !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(runDate)) fail('run_date_invalid')
  if (!object(contract) || Object.keys(contract).sort().join(',') !== 'codec,run_date,schema_version,values'
    || contract.schema_version !== PREDICTIONS_RUN_CONTRACT_SCHEMA || contract.codec !== PREDICTIONS_RUN_CONTRACT_CODEC
    || contract.run_date !== runDate) fail('contract_invalid')
  const values = await verifiedValues(contract.values)
  if (!Object.keys(values).length || bytes(JSON.stringify(contract)) > PREDICTIONS_RUN_CONTRACT_MAX_BYTES) fail('contract_size_invalid')
  const gate = await predictionsRunContractWriterEnabled(env)
  if (!gate.writer_enabled) return { ...gate, artifact_id: null, checksum: null }
  const manifest = await writeEvidenceArtifact(env as any, {
    domain: PREDICTIONS_RUN_CONTRACT_DOMAIN, businessDate: runDate, producerRunId: `predictions:${runDate}`,
    retentionClass: 'ten_year_cold_archive', schemaVersion: PREDICTIONS_RUN_CONTRACT_SCHEMA,
    payload: contract, rowCount: Object.keys(values).length,
    metadata: { source_table: 'predictions', blob_column: 'forecast_data', minimum_cold_days: 3650 },
  })
  return { ...gate, artifact_id: manifest.artifact_id, checksum: manifest.checksum }
}

export const READ_PREDICTIONS_RUN_CONTRACT_SQL = `SELECT artifact_id,r2_key,checksum,byte_size FROM run_artifacts
  WHERE artifact_id=? AND domain=? AND schema_version=? AND status='ready'
    AND checksum_verified_at IS NOT NULL AND payload_deleted_at IS NULL LIMIT 1`

/** Exact stored body after manifest, size and checksum verification. */
export async function readPredictionsRunContract(env: Env, artifactId: unknown) {
  if (typeof artifactId !== 'string' || !artifactId.startsWith(`artifact:${PREDICTIONS_RUN_CONTRACT_DOMAIN}:`) || artifactId.length > 250) fail('artifact_identity_invalid')
  const manifest = await databaseForDataDomain(env, 'ops').prepare(READ_PREDICTIONS_RUN_CONTRACT_SQL)
    .bind(artifactId, PREDICTIONS_RUN_CONTRACT_DOMAIN, PREDICTIONS_RUN_CONTRACT_SCHEMA).first<any>()
  if (!manifest) fail('manifest_missing')
  if (!Number.isSafeInteger(manifest.byte_size) || manifest.byte_size < 1 || manifest.byte_size > PREDICTIONS_RUN_CONTRACT_MAX_BYTES + 4096) fail('byte_limit')
  const stored = await env.ARTIFACTS?.get(manifest.r2_key)
  if (!stored) fail('object_missing')
  const body = await stored.text()
  if (bytes(body) !== manifest.byte_size || await sha256Text(body) !== manifest.checksum) fail('checksum_mismatch')
  return { artifact_id: artifactId, checksum: String(manifest.checksum), body }
}

function rowRef(text: string): Ref | null {
  const cut = text.lastIndexOf(REF_MARKER)
  if (cut < 0) return null
  let ref: any
  try { ref = JSON.parse(text.slice(cut + REF_MARKER.length, -1)) } catch { fail('ref_invalid') }
  if (!object(ref) || Object.keys(ref).sort().join(',') !== 'artifact_id,checksum'
    || typeof ref.artifact_id !== 'string' || !ref.artifact_id.startsWith(`artifact:${PREDICTIONS_RUN_CONTRACT_DOMAIN}:`)
    || typeof ref.checksum !== 'string' || !/^sha256:[0-9a-f]{64}$/.test(ref.checksum)) fail('ref_invalid')
  return ref as Ref
}

const cache = new Map<string, Record<string, string>>()

async function contractValues(env: Env, ref: Ref) {
  const key = `${ref.artifact_id}|${ref.checksum}`
  const hit = cache.get(key)
  if (hit) return hit
  const { body, checksum } = await readPredictionsRunContract(env, ref.artifact_id)
  if (checksum !== ref.checksum) fail('checksum_mismatch')
  let archive: any
  try { archive = JSON.parse(body) } catch { fail('archive_json_invalid') }
  if (!object(archive) || archive.domain !== PREDICTIONS_RUN_CONTRACT_DOMAIN || archive.schema_version !== PREDICTIONS_RUN_CONTRACT_SCHEMA
    || !object(archive.payload) || archive.payload.codec !== PREDICTIONS_RUN_CONTRACT_CODEC) fail('identity_mismatch')
  const values = await verifiedValues(archive.payload.values)
  if (cache.size >= 64) cache.delete(cache.keys().next().value!)
  cache.set(key, values)
  return values
}

/** Original row text for a compact row; any other value is returned unchanged. */
export async function hydratePredictionForecastData<T>(env: Env, text: T): Promise<T | string> {
  if (typeof text !== 'string') return text
  const ref = rowRef(text)
  if (!ref) return text
  const values = await contractValues(env, ref)
  const body = text.slice(0, text.lastIndexOf(REF_MARKER)) + '}'
  return body.replace(SPLICE, (_match, digest: string) => values[digest] ?? fail('value_missing'))
}

/** Hydrate one column of each row in place. A row whose contract cannot be read gets null (never
 * stub data) and `onError` is called; a route that reports a predictions read status passes it and
 * marks the read unavailable, otherwise the field is silently null. */
export async function hydratePredictionRows<R extends Record<string, any>>(env: Env, rows: R[], column: keyof R & string,
  options?: { onError?: (message: string) => void }) {
  for (const row of rows) {
    try {
      (row as any)[column] = await hydratePredictionForecastData(env, row[column])
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      console.error('[predictionsRunContract] hydrate failed', message)
      options?.onError?.(message)
      ;(row as any)[column] = null
    }
  }
  return rows
}

/** The on-demand /api/ml/predict row (routes/other.ts): only what GET /api/ml/predict reads back. */
export function manualPredictionForecastData(result: { forecasts?: unknown; models?: unknown; signal?: unknown }) {
  return JSON.stringify({ forecasts: result.forecasts, models: result.models, signal: result.signal })
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants (D1 runtime untouched).
export const PREDICTIONS_RUN_CONTRACT_PG_SQL = {
  readPredictionsRunContract: {
    statementKey: 'ops:read:84c323b966cabe69',
    pgSql: `SELECT artifact_id, r2_key, checksum, byte_size
  FROM ops.run_artifacts
 WHERE artifact_id = $1
   AND domain = $2
   AND schema_version = $3
   AND status = 'ready'
   AND checksum_verified_at IS NOT NULL
   AND payload_deleted_at IS NULL
 LIMIT 1`,
  },
} as const
