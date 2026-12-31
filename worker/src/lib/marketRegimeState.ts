import { paperExecutionDate } from './paperExecutionScope'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
export const MARKET_REGIME_STATE_KEY = 'market_regime_state'
export const MARKET_REGIME_STATE_ARCHIVE_PREFIX = 'market_regime_state:date:'
export const LEGACY_REGIME_KEY = 'ml:regime'
export const LEGACY_REGIME_META_KEY = 'ml:regime:meta'
// Current-state keys must outlive the longest TWSE closure (Lunar New Year gaps
// run about ten days). A 2-day TTL expired every weekend and broke Monday
// premarket HMM lineage; date freshness is checked by readers, not by expiry.
export const MARKET_REGIME_STATE_CURRENT_TTL_SECONDS = 14 * 86400

export type MarketRegimeFamily = 'bull' | 'bear' | 'volatile' | 'sideways'
export type MarketRegimeLegacyLabel = 'bull_market' | 'bear_market' | 'volatile' | 'sideways'
export type MarketRegimeStateSource = 'hmm' | 'legacy_meta' | 'legacy_label' | 'fallback'

export interface MarketRegimeState {
  schema_version: 'market-regime-state-v1'
  label: MarketRegimeLegacyLabel
  raw_label: MarketRegimeLegacyLabel
  family: MarketRegimeFamily
  run_date: string | null
  computed_at: string
  source: MarketRegimeStateSource
  regime_index: number
  hmm_state: number
  label_zh: string
  regime_surface: Record<string, number>
  consensus_threshold: number
  weight_multipliers: Record<string, number>
  regime_evidence: Record<string, unknown>
  transition_guard: Record<string, unknown>
  monitors: Record<string, unknown>
  downstream_contract: {
    primary_kv_key: typeof MARKET_REGIME_STATE_KEY
    legacy_mirror_keys: [typeof LEGACY_REGIME_KEY, typeof LEGACY_REGIME_META_KEY]
    read_policy: 'market_regime_state_first_legacy_fallback'
    consumers: string[]
  }
  pushed_at?: string
}

export function normalizeRegimeLabel(raw: unknown): { label: MarketRegimeLegacyLabel; family: MarketRegimeFamily } | null {
  const text = String(raw ?? '').trim().toLowerCase()
  if (!text) return null
  if (text.startsWith('bull')) return { label: 'bull_market', family: 'bull' }
  if (text.startsWith('bear')) return { label: 'bear_market', family: 'bear' }
  if (text.startsWith('volatile')) return { label: 'volatile', family: 'volatile' }
  if (text.startsWith('sideway')) return { label: 'sideways', family: 'sideways' }
  return null
}

function asNumber(value: unknown, fallback: number): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : fallback
}

function normalizeSurface(raw: unknown): Record<string, number> {
  if (!raw || typeof raw !== 'object') return {}
  const out: Record<string, number> = {}
  for (const [key, value] of Object.entries(raw as Record<string, unknown>)) {
    const parsed = Number(value)
    if (Number.isFinite(parsed) && parsed >= 0) out[key] = parsed
  }
  return out
}

function normalizeNumberMap(raw: unknown): Record<string, number> {
  if (!raw || typeof raw !== 'object') return {}
  const out: Record<string, number> = {}
  for (const [key, value] of Object.entries(raw as Record<string, unknown>)) {
    const parsed = Number(value)
    if (Number.isFinite(parsed)) out[key] = parsed
  }
  return out
}

function normalizeObject(raw: unknown): Record<string, unknown> {
  return raw && typeof raw === 'object' && !Array.isArray(raw)
    ? { ...(raw as Record<string, unknown>) }
    : {}
}

function contract(): MarketRegimeState['downstream_contract'] {
  return {
    primary_kv_key: MARKET_REGIME_STATE_KEY,
    legacy_mirror_keys: [LEGACY_REGIME_KEY, LEGACY_REGIME_META_KEY],
    read_policy: 'market_regime_state_first_legacy_fallback',
    consumers: [
      'ml_payload_builder',
      'recommendation_service',
      'alpha_framework',
      'adaptive_params',
      'sltp_overlay',
      'paper_entry',
      'paper_exit',
      'risk_triggers',
    ],
  }
}

export function buildMarketRegimeState(input: {
  label?: unknown
  runDate?: string | null
  computedAt?: string | null
  params?: Record<string, unknown> | null
  source?: MarketRegimeStateSource
}): MarketRegimeState {
  const params = input.params ?? {}
  const normalized = normalizeRegimeLabel(input.label ?? params.label ?? 'sideways') ?? {
    label: 'sideways' as const,
    family: 'sideways' as const,
  }
  const computedAt = String(input.computedAt || params.computed_at || paperExecutionDate().toISOString())
  const runDate = input.runDate ?? String(params.run_date ?? '')
  const rawLabel = normalizeRegimeLabel(params.raw_label)?.label ?? normalized.label
  const regimeEvidence = normalizeObject(params.regime_evidence)
  return {
    schema_version: 'market-regime-state-v1',
    label: normalized.label,
    raw_label: rawLabel,
    family: normalized.family,
    run_date: runDate || null,
    computed_at: computedAt,
    source: input.source ?? 'hmm',
    regime_index: asNumber(params.regime_index, normalized.label === 'bull_market' ? 0 : normalized.label === 'volatile' ? 1 : normalized.label === 'bear_market' ? 3 : 2),
    hmm_state: asNumber(params.hmm_state, -1),
    label_zh: String(params.label_zh ?? ''),
    regime_surface: normalizeSurface(params.regime_surface ?? params.regime_probabilities ?? params.probabilities),
    consensus_threshold: asNumber(params.consensus_threshold, 0.60),
    weight_multipliers: normalizeNumberMap(params.weight_multipliers),
    regime_evidence: regimeEvidence,
    transition_guard: normalizeObject(params.transition_guard ?? regimeEvidence.transition_guard),
    monitors: normalizeObject(params.monitors ?? regimeEvidence.monitors),
    downstream_contract: contract(),
  }
}

function parseMarketRegimeState(raw: unknown): MarketRegimeState | null {
  if (!raw || typeof raw !== 'object') return null
  const obj = raw as Record<string, unknown>
  if (obj.schema_version !== 'market-regime-state-v1') return null
  const normalized = normalizeRegimeLabel(obj.label)
  if (!normalized) return null
  return {
    schema_version: 'market-regime-state-v1',
    label: normalized.label,
    raw_label: normalizeRegimeLabel(obj.raw_label)?.label ?? normalized.label,
    family: normalized.family,
    run_date: typeof obj.run_date === 'string' && obj.run_date ? obj.run_date : null,
    computed_at: String(obj.computed_at || new Date(0).toISOString()),
    source: (obj.source as MarketRegimeStateSource) || 'fallback',
    regime_index: asNumber(obj.regime_index, 2),
    hmm_state: asNumber(obj.hmm_state, -1),
    label_zh: String(obj.label_zh ?? ''),
    regime_surface: normalizeSurface(obj.regime_surface),
    consensus_threshold: asNumber(obj.consensus_threshold, 0.60),
    weight_multipliers: normalizeNumberMap(obj.weight_multipliers),
    regime_evidence: normalizeObject(obj.regime_evidence),
    transition_guard: normalizeObject(obj.transition_guard),
    monitors: normalizeObject(obj.monitors),
    downstream_contract: contract(),
    pushed_at: typeof obj.pushed_at === 'string' ? obj.pushed_at : undefined,
  }
}

async function readJson(kv: KVNamespace, key: string): Promise<unknown | null> {
  return await kv.get(key, 'json').catch(() => null)
}

async function sha256Hex(value: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value))
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('')
}

// Historical decisions see only publications already received by their as-of clock.
async function readRegimeObservation(db:D1Database,runDate:string,latestBefore:boolean,asOf:string):Promise<MarketRegimeState|null> {
  const comparison=latestBefore?'<= ?':'= ?'
  const row=await db.prepare(`SELECT run_date,state_json,state_checksum FROM (
    SELECT run_date,state_json,state_checksum,computed_at,recorded_at FROM market_regime_state_revisions_v1
      WHERE run_date ${comparison} AND julianday(computed_at)<=julianday(?) AND julianday(recorded_at)<=julianday(?)
    UNION ALL
    SELECT run_date,state_json,state_checksum,computed_at,persisted_at AS recorded_at FROM market_regime_state_history_v1
      WHERE run_date ${comparison} AND julianday(computed_at)<=julianday(?) AND julianday(persisted_at)<=julianday(?)
  ) ORDER BY run_date DESC,julianday(computed_at) DESC,julianday(recorded_at) DESC,state_checksum DESC LIMIT 1`)
    .bind(runDate,asOf,asOf,runDate,asOf,asOf).first<{run_date:string;state_json:string;state_checksum:string}>()
  if(!row)return null
  if(await sha256Hex(row.state_json)!==row.state_checksum)throw new Error('market_regime_history_checksum_mismatch:'+runDate)
  const parsed=parseMarketRegimeState(JSON.parse(row.state_json))
  if(!parsed||!parsed.run_date||(!latestBefore&&parsed.run_date!==runDate)||(latestBefore&&parsed.run_date>runDate)
    ||!Number.isFinite(Date.parse(parsed.computed_at))||Date.parse(parsed.computed_at)>Date.parse(asOf))throw new Error('market_regime_history_payload_invalid:'+runDate)
  return parsed
}

export async function readMarketRegimeStateHistory(db:D1Database,runDate:string,asOf=paperExecutionDate().toISOString()):Promise<MarketRegimeState|null> {
  return readRegimeObservation(db,runDate,false,asOf)
}

/**
 * HMM families of the `sessions` trading sessions before `runDate`, oldest first, as known at `asOf` (latest
 * publication per date, same order as readRegimeObservation). A date without a verified HMM publication is null.
 */
/** HMM provenance shape shared by today's gate and the confirmation history (contract, feature date, model identity). */
export function hmmProvenanceShapeValid(state:any,date:string,inputContract:string):boolean {
  const provenance=state?.regime_evidence?.hmm_provenance,model=provenance?.model
  return state?.source==='hmm'&&provenance?.input_contract===inputContract&&provenance?.feature_date===date
    &&model?.input_contract===inputContract&&/^[a-f0-9]{64}$/.test(model?.sha256??'')&&/^\d+$/.test(model?.generation??'')
    &&/^[a-f0-9]{64}$/.test(provenance?.input_checksum??'')&&/^[a-f0-9]{64}$/.test(provenance?.risk_quality_checksum??'')
}

export async function readHmmRegimeFamiliesBefore(db:D1Database,runDate:string,sessions:number,inputContract:string,asOf=paperExecutionDate().toISOString()):Promise<Array<{date:string;family:MarketRegimeFamily|null}>> {
  const {results:dates}=await db.prepare('SELECT session_date FROM market_trading_sessions WHERE session_date<? ORDER BY session_date DESC LIMIT ?')
    .bind(runDate,sessions).all<{session_date:string}>()
  const window=(dates??[]).map(row=>row.session_date).sort()
  if(!window.length)return []
  const placeholders=window.map(()=>'?').join(',')
  const {results}=await db.prepare(`SELECT run_date,state_json,state_checksum FROM (
    SELECT run_date,state_json,state_checksum,computed_at,recorded_at FROM market_regime_state_revisions_v1
      WHERE run_date IN (${placeholders}) AND julianday(computed_at)<=julianday(?) AND julianday(recorded_at)<=julianday(?)
    UNION ALL
    SELECT run_date,state_json,state_checksum,computed_at,persisted_at AS recorded_at FROM market_regime_state_history_v1
      WHERE run_date IN (${placeholders}) AND julianday(computed_at)<=julianday(?) AND julianday(persisted_at)<=julianday(?)
  ) ORDER BY run_date DESC,julianday(computed_at) DESC,julianday(recorded_at) DESC,state_checksum DESC`)
    .bind(...window,asOf,asOf,...window,asOf,asOf).all<{run_date:string;state_json:string;state_checksum:string}>()
  const latest=new Map<string,{state_json:string;state_checksum:string}>()
  for(const row of results??[])if(!latest.has(row.run_date))latest.set(row.run_date,row)
  const families:Array<{date:string;family:MarketRegimeFamily|null}>=[]
  for(const date of window){
    const row=latest.get(date)
    let family:MarketRegimeFamily|null=null
    if(row&&await sha256Hex(row.state_json)===row.state_checksum){
      try{
        const parsed=parseMarketRegimeState(JSON.parse(row.state_json))
        // A session counts only with the same HMM provenance today's gate requires; otherwise it is a gap.
        if(parsed?.run_date===date&&hmmProvenanceShapeValid(parsed,date,inputContract)&&Date.parse(parsed.computed_at)<=Date.parse(asOf))family=parsed.family
      }catch{ /* an unreadable publication only withholds confirmation */ }
    }
    families.push({date,family})
  }
  return families
}

export async function readLatestMarketRegimeStateOnOrBefore(db:D1Database,asOfDate:string,asOf=paperExecutionDate().toISOString()):Promise<MarketRegimeState|null> {
  return readRegimeObservation(db,asOfDate,true,asOf)
}

async function persistMarketRegimeStateHistory(db:D1Database,payload:MarketRegimeState):Promise<void> {
  if(!payload.run_date)throw new Error('market_regime_history_run_date_missing')
  const recordedAt=payload.pushed_at??paperExecutionDate().toISOString()
  if(!Number.isFinite(Date.parse(payload.computed_at))||Date.parse(payload.computed_at)>Date.parse(recordedAt))
    throw new Error('market_regime_publication_clock_invalid')
  const stateJson=JSON.stringify(payload),checksum=await sha256Hex(stateJson)
  // Keep the legacy first observation unchanged, and atomically append the new publication.
  await withDomainTransaction(
    db,
    'market',
    [advisoryLock('market', `market:market_regime_state:${payload.run_date}`)],
    async () => {
      await db.batch([
    db.prepare(`INSERT OR IGNORE INTO market_regime_state_history_v1 (
      run_date,schema_version,effective_label,raw_label,family,source,hmm_state,regime_index,state_json,state_checksum,computed_at,persisted_at
    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`).bind(payload.run_date,payload.schema_version,payload.label,payload.raw_label,
      payload.family,payload.source,payload.hmm_state,payload.regime_index,stateJson,checksum,payload.computed_at,recordedAt),
    db.prepare(`INSERT OR IGNORE INTO market_regime_state_revisions_v1(run_date,state_checksum,state_json,computed_at,recorded_at)
      VALUES(?,?,?,?,?)`).bind(payload.run_date,checksum,stateJson,payload.computed_at,recordedAt),
      ])
      const row=await db.prepare('SELECT state_json,state_checksum FROM market_regime_state_revisions_v1 WHERE run_date=? AND state_checksum=?')
        .bind(payload.run_date,checksum).first<{state_json:string;state_checksum:string}>()
      if(row?.state_json!==stateJson||row?.state_checksum!==checksum)throw new Error('market_regime_revision_readback_failed:'+payload.run_date)
    },
  )
}

export async function readMarketRegimeState(kv: KVNamespace): Promise<MarketRegimeState | null> {
  const current = parseMarketRegimeState(await readJson(kv, MARKET_REGIME_STATE_KEY))
  if (current) return current

  const meta = await readJson(kv, LEGACY_REGIME_META_KEY)
  if (meta && typeof meta === 'object') {
    const legacy = meta as Record<string, unknown>
    const label = normalizeRegimeLabel(legacy.label)
    if (label) {
      return buildMarketRegimeState({
        label: label.label,
        runDate: typeof legacy.run_date === 'string' ? legacy.run_date : null,
        computedAt: typeof legacy.computed_at === 'string' ? legacy.computed_at : typeof legacy.pushed_at === 'string' ? legacy.pushed_at : null,
        params: legacy,
        source: 'legacy_meta',
      })
    }
  }

  const legacyLabel = await kv.get(LEGACY_REGIME_KEY, 'text').catch(() => null)
  const normalized = normalizeRegimeLabel(legacyLabel)
  if (!normalized) return null
  return buildMarketRegimeState({
    label: normalized.label,
    params: {},
    source: 'legacy_label',
  })
}

export function marketRegimeStateArchiveKey(runDate: string): string {
  return `${MARKET_REGIME_STATE_ARCHIVE_PREFIX}${runDate}`
}

export async function readMarketRegimeStateForDate(
  kv: KVNamespace,
  runDate: string,
  historyDb?: D1Database,
): Promise<MarketRegimeState | null> {
  if (historyDb) {
    const historical = await readMarketRegimeStateHistory(historyDb, runDate)
    if (historical) return historical
  }
  const archived = parseMarketRegimeState(await readJson(kv, marketRegimeStateArchiveKey(runDate)))
  if (archived?.run_date === runDate && Date.parse(archived.computed_at)<=paperExecutionDate().getTime()
      && (!archived.pushed_at||Date.parse(archived.pushed_at)<=paperExecutionDate().getTime())) {
    if (historyDb) await persistMarketRegimeStateHistory(historyDb, archived)
    return archived
  }
  const current = await readMarketRegimeState(kv)
  if (current?.run_date === runDate && Date.parse(current.computed_at)<=paperExecutionDate().getTime()
      && (!current.pushed_at||Date.parse(current.pushed_at)<=paperExecutionDate().getTime())) {
    if (historyDb) await persistMarketRegimeStateHistory(historyDb, current)
    return current
  }
  return null
}

export async function readHistoricalHmmRegimeFamily(
  kv: KVNamespace,
  runDate: string,
  historyDb?: D1Database,
): Promise<MarketRegimeFamily | null> {
  const state = await readMarketRegimeStateForDate(kv, runDate, historyDb)
  return state?.source === 'hmm' ? state.family : null
}

export async function readCurrentLegacyRegimeLabel(kv: KVNamespace): Promise<MarketRegimeLegacyLabel | null> {
  return (await readMarketRegimeState(kv))?.label ?? null
}

export async function readCurrentRegimeFamily(kv: KVNamespace): Promise<MarketRegimeFamily | null> {
  return (await readMarketRegimeState(kv))?.family ?? null
}

export async function restoreMarketRegimeStateFromHistory(
  kv: KVNamespace,
  historyDb: D1Database,
  runDate: string,
  options: { expirationTtl?: number; archiveExpirationTtl?: number; accept?: (state: MarketRegimeState) => boolean } = {},
): Promise<MarketRegimeState | null> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
    throw new Error(`market_regime_history_restore_date_invalid:${runDate}`)
  }
  const payload = await readMarketRegimeStateHistory(historyDb, runDate)
  if (!payload) return null
  if (options.accept && !options.accept(payload)) return null
  const ttl = options.expirationTtl ?? MARKET_REGIME_STATE_CURRENT_TTL_SECONDS
  const archiveTtl = options.archiveExpirationTtl ?? 400 * 86400
  const serialized = JSON.stringify(payload)
  await kv.put(marketRegimeStateArchiveKey(runDate), serialized, { expirationTtl: archiveTtl })
  await kv.put(MARKET_REGIME_STATE_KEY, serialized, { expirationTtl: ttl })
  await kv.put(LEGACY_REGIME_KEY, payload.label, { expirationTtl: ttl })
  await kv.put(LEGACY_REGIME_META_KEY, JSON.stringify({
    label: payload.label,
    raw_label: payload.raw_label,
    family: payload.family,
    regime_index: payload.regime_index,
    hmm_state: payload.hmm_state,
    label_zh: payload.label_zh,
    regime_surface: payload.regime_surface,
    consensus_threshold: payload.consensus_threshold,
    weight_multipliers: payload.weight_multipliers,
    regime_evidence: payload.regime_evidence,
    transition_guard: payload.transition_guard,
    monitors: payload.monitors,
    run_date: payload.run_date,
    computed_at: payload.computed_at,
    market_regime_state_key: MARKET_REGIME_STATE_KEY,
    pushed_at: payload.pushed_at,
    restored_from_immutable_history: true,
  }), { expirationTtl: ttl })
  const [archiveRaw, currentRaw, legacyLabel, legacyMetaRaw] = await Promise.all([
    kv.get(marketRegimeStateArchiveKey(runDate), 'text'),
    kv.get(MARKET_REGIME_STATE_KEY, 'text'),
    kv.get(LEGACY_REGIME_KEY, 'text'),
    kv.get(LEGACY_REGIME_META_KEY, 'text'),
  ])
  let legacyMeta: Record<string, unknown> = {}
  try {
    legacyMeta = JSON.parse(String(legacyMetaRaw ?? '{}')) as Record<string, unknown>
  } catch {
    throw new Error(`market_regime_history_restore_meta_invalid:${runDate}`)
  }
  if (
    archiveRaw !== serialized
    || currentRaw !== serialized
    || legacyLabel !== payload.label
    || legacyMeta.run_date !== runDate
    || legacyMeta.restored_from_immutable_history !== true
  ) {
    throw new Error(`market_regime_history_restore_readback_mismatch:${runDate}`)
  }
  return payload
}

export async function persistMarketRegimeState(
  kv: KVNamespace,
  state: MarketRegimeState,
  options: {
    expirationTtl?: number
    archiveExpirationTtl?: number
    historyDb?: D1Database
  } = {},
): Promise<void> {
  const ttl = options.expirationTtl ?? MARKET_REGIME_STATE_CURRENT_TTL_SECONDS
  const archiveTtl = options.archiveExpirationTtl ?? 400 * 86400
  const pushedAt = paperExecutionDate().toISOString()
  const payload: MarketRegimeState = { ...state, downstream_contract: contract(), pushed_at: pushedAt }
  if (options.historyDb && payload.run_date) {
    await persistMarketRegimeStateHistory(options.historyDb, payload)
  }
  if (payload.run_date) {
    await kv.put(marketRegimeStateArchiveKey(payload.run_date), JSON.stringify(payload), { expirationTtl: archiveTtl })
  }
  await kv.put(MARKET_REGIME_STATE_KEY, JSON.stringify(payload), { expirationTtl: ttl })
  await kv.put(LEGACY_REGIME_KEY, payload.label, { expirationTtl: ttl })
  await kv.put(LEGACY_REGIME_META_KEY, JSON.stringify({
    label: payload.label,
    raw_label: payload.raw_label,
    family: payload.family,
    regime_index: payload.regime_index,
    hmm_state: payload.hmm_state,
    label_zh: payload.label_zh,
    regime_surface: payload.regime_surface,
    consensus_threshold: payload.consensus_threshold,
    weight_multipliers: payload.weight_multipliers,
    regime_evidence: payload.regime_evidence,
    transition_guard: payload.transition_guard,
    monitors: payload.monitors,
    run_date: payload.run_date,
    computed_at: payload.computed_at,
    market_regime_state_key: MARKET_REGIME_STATE_KEY,
    pushed_at: pushedAt,
  }), { expirationTtl: ttl })
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL & concurrency locks (additive; D1 unchanged) ──
// Shared writers on `market.market_regime_state_history_v1` & `market.market_regime_state_revisions_v1`:
//   - `worker/src/lib/marketRegimeState.ts` (955-ng): `persistMarketRegimeStateHistory` (exclusive owner)
// Lock sequence for `persistMarketRegimeStateHistory` (READ COMMITTED):
//   1. MARKET_REGIME_STATE_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. MARKET_REGIME_STATE_ADVISORY_LOCK_PG_SQL (`market:market_regime_state:<run_date>`)
//   3. INSERT_MARKET_REGIME_STATE_HISTORY_PG_SQL + INSERT_MARKET_REGIME_STATE_REVISION_PG_SQL
//   4. READBACK_MARKET_REGIME_STATE_REVISION_PG_SQL

export const MARKET_REGIME_STATE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const MARKET_REGIME_STATE_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('market:market_regime_state:' || $1::text, 0))"

export function buildReadRegimeObservationPgSql(latestBefore: boolean): string {
  const comparison = latestBefore ? '<= $1' : '= $1'
  const comparison2 = latestBefore ? '<= $4' : '= $4'
  return `
    SELECT run_date, state_json, state_checksum
      FROM (
        SELECT run_date, state_json, state_checksum, computed_at, recorded_at
          FROM market.market_regime_state_revisions_v1
         WHERE run_date ${comparison}
           AND sv_compat.julianday(computed_at) <= sv_compat.julianday($2)
           AND sv_compat.julianday(recorded_at) <= sv_compat.julianday($3)
        UNION ALL
        SELECT run_date, state_json, state_checksum, computed_at, persisted_at AS recorded_at
          FROM market.market_regime_state_history_v1
         WHERE run_date ${comparison2}
           AND sv_compat.julianday(computed_at) <= sv_compat.julianday($5)
           AND sv_compat.julianday(persisted_at) <= sv_compat.julianday($6)
      ) AS combined
     ORDER BY run_date DESC,
              sv_compat.julianday(computed_at) DESC NULLS LAST,
              sv_compat.julianday(recorded_at) DESC NULLS LAST,
              state_checksum DESC
     LIMIT 1
  `.trim()
}

export const READ_HMM_TRADING_SESSIONS_BEFORE_PG_SQL = `
SELECT session_date
  FROM market.market_trading_sessions
 WHERE session_date < $1
 ORDER BY session_date DESC
 LIMIT $2
`.trim()

export function buildReadHmmRegimeFamiliesWindowPgSql(windowSize: number): string {
  const n = Math.floor(windowSize)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('windowSize must be positive')
  const ph1 = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(',')
  const asOf1a = n + 1
  const asOf1b = n + 2
  const ph2 = Array.from({ length: n }, (_, i) => `$${n + 3 + i}`).join(',')
  const asOf2a = 2 * n + 3
  const asOf2b = 2 * n + 4
  return `
    SELECT run_date, state_json, state_checksum
      FROM (
        SELECT run_date, state_json, state_checksum, computed_at, recorded_at
          FROM market.market_regime_state_revisions_v1
         WHERE run_date IN (${ph1})
           AND sv_compat.julianday(computed_at) <= sv_compat.julianday($${asOf1a})
           AND sv_compat.julianday(recorded_at) <= sv_compat.julianday($${asOf1b})
        UNION ALL
        SELECT run_date, state_json, state_checksum, computed_at, persisted_at AS recorded_at
          FROM market.market_regime_state_history_v1
         WHERE run_date IN (${ph2})
           AND sv_compat.julianday(computed_at) <= sv_compat.julianday($${asOf2a})
           AND sv_compat.julianday(persisted_at) <= sv_compat.julianday($${asOf2b})
      ) AS combined
     ORDER BY run_date DESC,
              sv_compat.julianday(computed_at) DESC NULLS LAST,
              sv_compat.julianday(recorded_at) DESC NULLS LAST,
              state_checksum DESC
  `.trim()
}

export const INSERT_MARKET_REGIME_STATE_HISTORY_PG_SQL = `
INSERT INTO market.market_regime_state_history_v1 (
  run_date, schema_version, effective_label, raw_label, family, source,
  hmm_state, regime_index, state_json, state_checksum, computed_at, persisted_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (run_date) DO NOTHING
`.trim()

export const INSERT_MARKET_REGIME_STATE_REVISION_PG_SQL = `
INSERT INTO market.market_regime_state_revisions_v1 (
  run_date, state_checksum, state_json, computed_at, recorded_at
)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (run_date, state_checksum) DO NOTHING
`.trim()

export const READBACK_MARKET_REGIME_STATE_REVISION_PG_SQL = `
SELECT state_json, state_checksum
  FROM market.market_regime_state_revisions_v1
 WHERE run_date = $1
   AND state_checksum = $2
`.trim()
