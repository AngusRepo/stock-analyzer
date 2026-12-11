/**
 * p7Streak.ts — Layer 7: realized R33 excess of the model's picks (FG-11c, Wei 11/23 D1–D8, 12/1 Q1–Q3).
 *
 * Per prediction date D (latest ensemble row per stock, R33 family, verified 5-session label):
 *   pool(D)   = role='pool' rows with Ê and the stored round_trip_cost
 *   picks(D)  = pool rows with Ê > round_trip_cost (the row's own cost: no new constant)
 *   excess(D) = mean(actual_return_pct | picks) − mean(actual_return_pct | pool)
 * Relative to the pool mean, so the market beta (and verify's fixed cost) cancels: the 11/20 cohort
 * gained +9.1% on the pool and was 82% "wrong" by direction, while its picks beat the pool by +8.0%.
 * Fires when at least minNegativeCohorts of `cohorts` non-overlapping cohorts have excess below
 * excessThreshold; the scale then shrinks the single-name cap of new buys only (riskChain
 * NEW_BUY_SCALE_LAYERS), never E. Until enough cohorts mature it passes neutral with notes.
 * Bound to the R33 family, not the exact artifact: the 11/24 pointer change (6814d→254eb) keeps the streak.
 */
import { resolveP7CohortPolicy, type P7CohortPolicy, type TradingConfig } from '../tradingConfig'
import type { LegacyLayerDeps, LegacyLayerResult } from '../riskTypes'
import { failClosedRiskCheck } from './failClosed'
import { paperExecutionDate } from '../paperExecutionScope'
import { premarketPublicationCutoff } from '../premarketPublicationWindow'

const LABEL_SCHEMA = 'next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4'
// r33_ensemble.py RECIPE / target / SIGNAL_POLICY constants; monthly promotion does not change them.
const R33_FAMILY = `
    AND instr(forecast_data,'r33-roster-isotonic-v1')>0
    AND json_valid(forecast_data)
    AND json_extract(forecast_data,'$.ensemble_v2.semantic_version')='r33-roster-isotonic-v1'
    AND json_extract(forecast_data,'$.ensemble_v2.target_semantic_version')='five_session_relative_pool_decimal'
    AND json_extract(forecast_data,'$.ensemble_v2.signal_policy.schema_version')='r33-ehat-round-trip-cost-signal-v1'
    AND json_extract(forecast_data,'$.ensemble_v2.forecast_horizon_bars')=5`
export const P7_POINTER_PREFIX = 'r33-roster:'
export const P7_CACHE_KEY = 'risk:p7:cohorts:v1'
const P7_CACHE_TTL_SECONDS = 7 * 86400
const MAX_SKIP_NOTES = 10
// verify writes in batches with second-resolution timestamps: a verification younger than this may still be landing,
// so its evaluation is computed but not cached (cache mechanics only, not a trading parameter).
const P7_CACHE_SETTLE_MS = 15 * 60_000
// Operational transient D1/network retry schedule (2s -> 5s -> 10s, bounded within premarket cutoff; not a trading constant).
export const P7_TRANSIENT_BACKOFF_MS = [2_000, 5_000, 10_000] as const

export interface P7CheckOptions {
  sleep?: (ms: number) => Promise<void>
}

export interface P7PrecomputeResult {
  status: 'cached' | 'already_cached' | 'skipped_not_r33' | 'skipped_no_verified'
  cacheKey?: string
  newest?: string | null
  fired?: boolean
  notes?: string[]
  retries?: string[]
}

export function isP7TransientError(error: unknown): boolean {
  const name = (error as { name?: unknown } | null)?.name
  if (name === 'TimeoutError' || name === 'AbortError') return true
  const message = error instanceof Error ? error.message : String(error)
  return /D1 DB is overloaded|Too many resources|Requests queued for too long|SQLITE_BUSY|database is locked|storage operation exceeded timeout|Network connection lost|fetch failed|connection (?:reset|refused|closed|lost)|socket hang up|ECONNRESET|timed?\s*out|exceeded timeout|D1 request failed:\s*HTTP\s*(?:429|5\d\d)/i.test(message)
}

export function p7PolicySegment(key: string): string {
  const parts = key.split('|')
  return parts.length >= 3 ? parts.slice(2).join('|') : ''
}

export function p7CacheKey(newest: string | null, artifact: string, policy: P7CohortPolicy): string {
  return [newest ?? 'none', artifact, ...(Object.keys(policy) as Array<keyof P7CohortPolicy>).sort().map(k => `${k}=${policy[k]}`)].join('|')
}

/** Verified R33 pool cohorts, newest first. Pinned to the model index with a verified_at lower bound:
 * the range covers lookbackCalendarDays of verified ensemble rows, never other models. */
export const P7_R33_COHORT_SQL = `
WITH e AS (
  SELECT prediction_date AS date, verification_label_end_date AS end_date, actual_return_pct AS r,
    json_extract(forecast_data,'$.ensemble_v2.r33.role') AS role,
    CAST(json_extract(forecast_data,'$.ensemble_v2.forecast_return_5bar') AS REAL) AS eh,
    CAST(json_extract(forecast_data,'$.ensemble_v2.signal_policy.round_trip_cost') AS REAL) AS cost,
    json_extract(forecast_data,'$.ensemble_v2.artifact_id') AS artifact_id,
    ROW_NUMBER() OVER(PARTITION BY prediction_date,stock_id ORDER BY generated_at DESC,id DESC) AS n
  FROM predictions INDEXED BY idx_pred_model_verified_date
  WHERE model_name='ensemble' AND verified_at>=? AND datetime(verified_at)<=datetime(?) AND datetime(generated_at)<=datetime(?)
    AND actual_return_pct IS NOT NULL
    AND verification_label_known_date<=? AND verification_label_end_date<=?
    AND prediction_date<verification_label_end_date
    AND verification_label_schema_version='${LABEL_SCHEMA}'${R33_FAMILY}
)
SELECT date, MAX(end_date) AS end_date, COUNT(*) AS pool_n, SUM(eh>cost) AS picks,
  AVG(CASE WHEN eh>cost THEN r END)-AVG(r) AS excess, group_concat(DISTINCT artifact_id) AS artifacts
FROM e WHERE n=1 AND role='pool' AND eh IS NOT NULL AND cost>0
GROUP BY date ORDER BY date DESC LIMIT 100`

/** All scored R33 pool rows of one prediction date, verified or not (coverage denominator; unscored rows are not coverage gaps). */
export const P7_POOL_COVERAGE_SQL = `
WITH e AS (
  SELECT json_extract(forecast_data,'$.ensemble_v2.r33.role') AS role,
    json_extract(forecast_data,'$.ensemble_v2.forecast_return_5bar') AS eh,
    ROW_NUMBER() OVER(PARTITION BY stock_id ORDER BY generated_at DESC,id DESC) AS n
  FROM predictions INDEXED BY idx_pred_date_model_stock
  WHERE prediction_date=? AND model_name='ensemble' AND datetime(generated_at)<=datetime(?)${R33_FAMILY}
) SELECT COUNT(*) AS total FROM e WHERE n=1 AND role='pool' AND eh IS NOT NULL`

/** Covering-index seek of the newest ensemble verification (1 row): the cache key and the staleness clock. */
export const P7_VERIFIED_PROBE_SQL =
  "SELECT MAX(verified_at) AS verified_at FROM predictions INDEXED BY idx_pred_model_verified_date WHERE model_name='ensemble'"
/** Replay (execution clock before the newest verification): the newest verification up to that clock. */
export const P7_VERIFIED_AS_OF_SQL =
  "SELECT MAX(verified_at) AS verified_at FROM predictions INDEXED BY idx_pred_model_verified_date WHERE model_name='ensemble' AND verified_at>=? AND datetime(verified_at)<=datetime(?)"

export interface P7Cohort { date: string; end_date: string; pool_n: number; picks: number; excess: number | null; artifacts: string | null }

/** Equal date weights and disjoint label windows, newest first: an older cohort's label ends before the newer date. */
export async function selectP7Cohorts(rows: P7Cohort[], policy: P7CohortPolicy, poolTotal: (date: string) => Promise<number>) {
  const chosen: P7Cohort[] = []
  const skipped: string[] = []
  for (const row of [...rows].sort((a, b) => b.date.localeCompare(a.date))) {
    if (chosen.length && row.end_date >= chosen[chosen.length - 1].date) continue
    const skip = (reason: string) => skipped.push(`p7_cohort_skipped date=${row.date} reason=${reason} picks=${row.picks} pool=${row.pool_n}`)
    if (!(Number(row.picks) >= policy.minPicksPerCohort) || row.excess == null || !Number.isFinite(Number(row.excess))) { skip('min_picks'); continue }
    if (!(Number(row.pool_n) >= policy.minPoolRowsPerCohort)) { skip('min_pool'); continue }
    const total = await poolTotal(row.date)
    if (!(total > 0) || Number(row.pool_n) / total < policy.minVerifiedCoverage) { skip(`coverage total=${total}`); continue }
    chosen.push(row)
    if (chosen.length === policy.cohorts) break
  }
  return { chosen, skipped }
}

/** Trading sessions after `fromDate` up to `toDate` (TW dates; weekends and KV holiday:* excluded), capped at limit+1. */
async function sessionsAfter(fromDate: string, toDate: string, kv: KVNamespace | undefined, limit: number): Promise<number> {
  let count = 0
  for (let ms = Date.parse(fromDate + 'T00:00:00Z') + 86400000; ms <= Date.parse(toDate + 'T00:00:00Z') && count <= limit; ms += 86400000) {
    const date = new Date(ms).toISOString().slice(0, 10)
    if ([0, 6].includes(new Date(ms).getUTCDay())) continue
    if (kv && await kv.get(`holiday:${date}`)) continue
    count += 1
  }
  return count
}

const utcMs = (value: string) => Date.parse(/[zZ]|[+-]\d\d:?\d\d$/.test(value) ? value.replace(' ', 'T') : value.replace(' ', 'T') + 'Z')
const twDate = (ms: number) => new Date(ms + 8 * 3600000).toISOString().slice(0, 10)
const shortArtifact = (id: string) => id.slice(id.lastIndexOf(':') + 1)
const fmt = (x: number | null) => x == null ? 'na' : Number(x).toFixed(6)

const shortRetryReason = (error: unknown) =>
  (error instanceof Error ? error.message : String(error)).replace(/\s+/g, ' ').trim().slice(0, 120)

function shortFallbackError(error: unknown): string {
  const name = (error as { name?: unknown } | null)?.name
  const reason = shortRetryReason(error)
  if ((name === 'TimeoutError' || name === 'AbortError') && !reason.startsWith(name)) {
    return reason ? `${name}: ${reason}`.slice(0, 120) : name
  }
  return reason || (typeof name === 'string' && name ? name : 'unknown_transient_error')
}

interface P7CachedEntry {
  key: string
  evaluation: P7Evaluation
}

function isValidP7Evaluation(value: unknown): value is P7Evaluation {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const ev = value as Record<string, unknown>
  if (typeof ev.fired !== 'boolean') return false
  if (!Array.isArray(ev.notes) || !ev.notes.every((n) => typeof n === 'string')) return false
  if (ev.negative !== undefined && (typeof ev.negative !== 'number' || !Number.isFinite(ev.negative) || ev.negative < 0)) return false
  if (ev.excesses !== undefined && (!Array.isArray(ev.excesses) || !ev.excesses.every((x) => typeof x === 'number' && Number.isFinite(x)))) return false
  return true
}

async function readP7FallbackCache(kv: KVNamespace): Promise<P7CachedEntry | null> {
  try {
    const raw = await kv.get(P7_CACHE_KEY, 'json') as unknown
    if (raw == null) return null
    if (typeof raw !== 'object' || Array.isArray(raw)) {
      console.warn('[CircuitBreaker] Layer7 fallback cache malformed; ignoring')
      return null
    }
    const entry = raw as Record<string, unknown>
    if (typeof entry.key !== 'string' || !entry.key.trim() || !isValidP7Evaluation(entry.evaluation)) {
      console.warn('[CircuitBreaker] Layer7 fallback cache malformed; ignoring')
      return null
    }
    return { key: entry.key, evaluation: entry.evaluation }
  } catch (error) {
    console.warn('[CircuitBreaker] Layer7 fallback cache read failed:', error)
    return null
  }
}

function buildP7EvaluationResult(
  evaluation: P7Evaluation,
  policy: P7CohortPolicy,
  scale: number,
  defaults: LegacyLayerDeps['defaults'],
  evidenceNotes: string[],
): LegacyLayerResult {
  if (!evaluation.fired) return { ...defaults, evidenceNotes }
  const adjusted = defaults.maxPositionPct * scale
  console.warn(`[CircuitBreaker] Layer7 SCALE: R33 excess negative ${evaluation.negative}/${policy.cohorts} → new-buy name cap × ${scale}`)
  return {
    ...defaults,
    maxPositionPct: adjusted,
    evidenceNotes,
    reason: `R33 ${policy.cohorts} 個不重疊批次中 ${evaluation.negative} 批 Ê>成本選股的實現超額低於池平均 ${policy.excessThreshold}`
      + `（excess=${(evaluation.excesses ?? []).map(fmt).join(',')}；新買單檔上限 × ${scale}）`,
  }
}

const defaultSleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms))

async function withP7TransientRetry<T>(
  operation: () => Promise<T>,
  options: { deadlineMs?: number; startNowMs?: number; sleep?: (ms: number) => Promise<void>; retryNotes: string[] },
): Promise<T> {
  const sleep = options.sleep ?? defaultSleep
  const startedMs = paperExecutionDate().getTime()
  let elapsedDelayMs = 0
  const maxRetries = P7_TRANSIENT_BACKOFF_MS.length
  for (let retry = 0; ; retry++) {
    try {
      return await operation()
    } catch (error) {
      if (!isP7TransientError(error) || retry >= maxRetries) throw error
      const delayMs = P7_TRANSIENT_BACKOFF_MS[retry]
      if (options.deadlineMs != null && options.startNowMs != null && options.startNowMs < options.deadlineMs) {
        const elapsed = Math.max(elapsedDelayMs, paperExecutionDate().getTime() - startedMs)
        if (options.startNowMs + elapsed + delayMs >= options.deadlineMs) {
          console.warn(`[CircuitBreaker] Layer7 retry skipped: delay_ms=${delayMs} would exceed premarket deadline`)
          throw error
        }
      }
      const n = retry + 1
      const reason = shortRetryReason(error)
      console.warn(`[CircuitBreaker] Layer7 transient error; p7_retry n=${n}/${maxRetries} delay_ms=${delayMs} reason=${reason}`)
      options.retryNotes.push(`p7_retry n=${n} reason=${reason}`)
      elapsedDelayMs += delayMs
      await sleep(delayMs)
    }
  }
}

async function checkP7Staleness(
  lastVerified: string | null,
  today: string,
  kv: KVNamespace | undefined,
  policy: P7CohortPolicy,
): Promise<P7Evaluation | null> {
  if (!lastVerified) return { fired: false, notes: ['p7_evidence_stale last_verified=none'] }
  const age = await sessionsAfter(twDate(utcMs(lastVerified)), today, kv, policy.maxEvidenceAgeSessions)
  if (age > policy.maxEvidenceAgeSessions) {
    return { fired: false, notes: [`p7_evidence_stale last_verified=${lastVerified} sessions>${policy.maxEvidenceAgeSessions}`] }
  }
  return null
}

async function computeP7Cohorts(
  db: D1Database,
  policy: P7CohortPolicy,
  asOfIso: string,
  asOfDate: string,
  sinceBaseMs = Date.parse(asOfIso),
): Promise<P7Evaluation> {
  const since = new Date(sinceBaseMs - policy.lookbackCalendarDays * 86400000).toISOString().slice(0, 10)
  const { results } = await db.prepare(P7_R33_COHORT_SQL).bind(since, asOfIso, asOfIso, asOfDate, asOfDate).all<P7Cohort>()
  const { chosen, skipped } = await selectP7Cohorts(results ?? [], policy, async (date) => {
    const row = await db.prepare(P7_POOL_COVERAGE_SQL).bind(date, asOfIso).first<{ total: number }>()
    return Number(row?.total ?? 0)
  })
  const notes = skipped.length > MAX_SKIP_NOTES
    ? [...skipped.slice(0, MAX_SKIP_NOTES), `p7_cohort_skipped_more n=${skipped.length - MAX_SKIP_NOTES}`] : [...skipped]
  const artifacts = [...new Set(chosen.flatMap(c => String(c.artifacts ?? '').split(',').filter(Boolean)))].map(shortArtifact).join(',') || 'none'
  const excesses = chosen.map(c => Number(c.excess))
  const latest = chosen[0]
  if (chosen.length < policy.cohorts) {
    notes.unshift(`p7_cohorts_insufficient n=${chosen.length}/${policy.cohorts} latest=${latest?.date ?? 'none'} excess=${fmt(latest?.excess ?? null)} artifacts=${artifacts}`)
    return { fired: false, notes, excesses }
  }
  const negative = excesses.filter(x => x < policy.excessThreshold).length
  const fired = negative >= policy.minNegativeCohorts
  notes.unshift(`p7_cohorts negative=${negative}/${policy.cohorts} min=${policy.minNegativeCohorts} dates=${chosen.map(c => c.date).join(',')} `
    + `excess=${excesses.map(fmt).join(',')} artifacts=${artifacts}`)
  return { fired, notes, negative, excesses }
}

/** The P7 verdict for one evidence state: neutral notes, or fired with the negative count. */
export interface P7Evaluation { fired: boolean; notes: string[]; negative?: number; excesses?: number[] }

export async function evaluateP7(db: D1Database, kv: KVNamespace | undefined, policy: P7CohortPolicy,
  nowIso: string, today: string, lastVerified: string | null): Promise<P7Evaluation> {
  const stale = await checkP7Staleness(lastVerified, today, kv, policy)
  if (stale) return stale
  return computeP7Cohorts(db, policy, nowIso, today)
}

/** Evening post-verify precomputation: evaluates the verified R33 cohorts once and caches in KV without `today`
 * so the next premarket only runs the 1-row covering-index probe + KV read + in-memory staleness check. */
export async function precomputeP7Cache(
  db: D1Database,
  cfg: TradingConfig,
  kv: KVNamespace,
  options?: P7CheckOptions,
): Promise<P7PrecomputeResult> {
  const { policy, errors } = resolveP7CohortPolicy(cfg.circuit)
  if (errors.length) throw new Error('p7_policy_invalid:' + errors.join(';'))
  const retryNotes: string[] = []
  return withP7TransientRetry(async () => {
    const pointer = await db.prepare('SELECT artifact_id FROM active8_ensemble_pointer_v1 WHERE singleton_id=1').first<{ artifact_id: string }>()
    const artifact = String(pointer?.artifact_id ?? '')
    if (!artifact.startsWith(P7_POINTER_PREFIX)) return { status: 'skipped_not_r33' }
    const newest = (await db.prepare(P7_VERIFIED_PROBE_SQL).first<{ verified_at: string | null }>())?.verified_at ?? null
    if (!newest) return { status: 'skipped_no_verified', newest: null }
    const key = p7CacheKey(newest, artifact, policy)
    try {
      const cached = await kv.get(P7_CACHE_KEY, 'json') as { key?: string; evaluation?: P7Evaluation } | null
      if (cached?.key === key && cached.evaluation) {
        return { status: 'already_cached', cacheKey: key, newest, fired: cached.evaluation.fired, notes: cached.evaluation.notes }
      }
    } catch (error) { console.warn('[CircuitBreaker] Layer7 precompute cache read failed; recomputing:', error) }
    const newestMs = utcMs(newest)
    const asOfMs = Math.max(paperExecutionDate().getTime(), newestMs)
    const evaluation = await computeP7Cohorts(db, policy, new Date(asOfMs).toISOString(), twDate(asOfMs), newestMs)
    await kv.put(P7_CACHE_KEY, JSON.stringify({ key, evaluation }), { expirationTtl: P7_CACHE_TTL_SECONDS })
    return {
      status: 'cached',
      cacheKey: key,
      newest,
      fired: evaluation.fired,
      notes: evaluation.notes,
      ...(retryNotes.length ? { retries: [...retryNotes] } : {}),
    }
  }, { sleep: options?.sleep, retryNotes })
}

export async function checkP7Streak(
  db: D1Database,
  cfg: TradingConfig,
  deps: LegacyLayerDeps,
  kv?: KVNamespace,
  options?: P7CheckOptions,
): Promise<LegacyLayerResult> {
  const { defaults } = deps
  const retryNotes: string[] = []
  let policy: P7CohortPolicy | null = null
  let scale = Number.NaN
  try {
    const resolved = resolveP7CohortPolicy(cfg.circuit)
    if (resolved.errors.length) throw new Error('p7_policy_invalid:' + resolved.errors.join(';'))
    const rawScale = cfg.circuit.layer7ScaleRatio
    if (!Number.isFinite(rawScale) || rawScale < 0 || rawScale > 1) throw new Error('p7_scale_invalid')
    policy = resolved.policy
    scale = rawScale

    const nowMs = paperExecutionDate().getTime(), nowIso = new Date(nowMs).toISOString(), today = twDate(nowMs)
    const cutoffMs = premarketPublicationCutoff(today)

    const outcome = await withP7TransientRetry(async () => {
      const pointer = await db.prepare('SELECT artifact_id FROM active8_ensemble_pointer_v1 WHERE singleton_id=1').first<{ artifact_id: string }>()
      const artifact = String(pointer?.artifact_id ?? '')
      if (!artifact.startsWith(P7_POINTER_PREFIX)) {
        return { notR33Artifact: artifact } as const
      }
      const newest = (await db.prepare(P7_VERIFIED_PROBE_SQL).first<{ verified_at: string | null }>())?.verified_at ?? null
      // The cache holds only when every verified row is already visible at the execution clock.
      const live = newest == null || utcMs(newest) <= nowMs
      if (live) {
        // Staleness depends on `today` (cheap KV holiday read only), never on cohort SQL.
        const stale = await checkP7Staleness(newest, today, kv, policy!)
        if (stale) return { evaluation: stale } as const
        let evaluation: P7Evaluation | null = null
        const key = p7CacheKey(newest, artifact, policy!)
        if (kv) {
          try {
            const cached = await kv.get(P7_CACHE_KEY, 'json') as { key?: string; evaluation?: P7Evaluation } | null
            if (cached?.key === key && cached.evaluation) evaluation = cached.evaluation
          } catch (error) { console.warn('[CircuitBreaker] Layer7 cache read failed; recomputing:', error) }
        }
        if (!evaluation) {
          const newestMs = utcMs(newest!)
          evaluation = await computeP7Cohorts(db, policy!, nowIso, today, newestMs)
          if (kv && nowMs - newestMs >= P7_CACHE_SETTLE_MS) {
            try { await kv.put(P7_CACHE_KEY, JSON.stringify({ key, evaluation }), { expirationTtl: P7_CACHE_TTL_SECONDS }) }
            catch (error) { console.warn('[CircuitBreaker] Layer7 cache write failed:', error) }
          }
        }
        return { evaluation } as const
      }
      const lastVerified = (await db.prepare(P7_VERIFIED_AS_OF_SQL)
        .bind(new Date(nowMs - policy!.lookbackCalendarDays * 86400000).toISOString().slice(0, 10), nowIso).first<{ verified_at: string | null }>())?.verified_at ?? null
      return { evaluation: await evaluateP7(db, kv, policy!, nowIso, today, lastVerified) } as const
    }, { deadlineMs: cutoffMs, startNowMs: nowMs, sleep: options?.sleep, retryNotes })

    if ('notR33Artifact' in outcome) {
      return { ...defaults, evidenceNotes: [`p7_population_not_r33 artifact=${outcome.notR33Artifact || 'none'}`, ...retryNotes] }
    }
    const evidenceNotes = [...outcome.evaluation.notes, ...retryNotes]
    return buildP7EvaluationResult(outcome.evaluation, policy, scale, defaults, evidenceNotes)
  } catch (e) {
    if (policy && Number.isFinite(scale) && isP7TransientError(e) && kv) {
      const fallback = await readP7FallbackCache(kv)
      if (fallback) {
        const cachedPolicy = p7PolicySegment(fallback.key)
        const currentPolicy = p7PolicySegment(p7CacheKey(null, '', policy))
        if (cachedPolicy && cachedPolicy === currentPolicy) {
          const errorCode = shortFallbackError(e)
          console.warn(`[CircuitBreaker] Layer7 transient error; using fallback cache key=${fallback.key} error=${errorCode}`)
          const evidenceNotes = [
            ...fallback.evaluation.notes,
            ...retryNotes,
            `p7_fallback_cache key=${fallback.key} error=${errorCode}`,
          ]
          return buildP7EvaluationResult(fallback.evaluation, policy, scale, defaults, evidenceNotes)
        }
        console.warn(`[CircuitBreaker] Layer7 fallback cache policy mismatch; ignoring key=${fallback.key}`)
      }
    }
    console.error('[CircuitBreaker] Layer7 check failed; fail closed:', e)
    const failed = failClosedRiskCheck('P7', e, deps)
    return retryNotes.length ? { ...failed, evidenceNotes: retryNotes } : failed
  }
}
