import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'

// board#519 option A (Wei 2026-12-08): an empty L1 pool is an explicit no-new-entry session. The controller
// completes such a pipeline without L2/L3/L4 (ml-controller/services/l1_no_new_entries.py, same rule), so the
// day has no L4 plan and no recommendation rows. Only the screener funnel's own record makes a day one;
// an empty seed without it stays a pipeline error.
export interface L1NoNewEntriesDay {
  business_date: string
  screener_run_id: string
  l1_empty_reason: string
  regime_family: string | null
}

/** The label matrix itself was missing: absent evidence, not a market outcome. */
const EVIDENCE_MISSING_REASONS = new Set(['strategy_label_matrix_missing'])

export function l1NoNewEntriesFromFunnelRun(
  businessDate: string,
  run: { run_id?: unknown; status?: unknown; metadata?: unknown } | null | undefined,
): L1NoNewEntriesDay | null {
  if (!run || run.status !== 'success') return null
  let metadata: unknown
  try {
    metadata = typeof run.metadata === 'string' ? JSON.parse(run.metadata) : run.metadata
  } catch {
    return null
  }
  const pool = (metadata as { strategyCandidatePool?: Record<string, unknown> } | null)?.strategyCandidatePool
  if (!pool || typeof pool !== 'object' || pool.entry_decision !== 'no_new_entries') return null
  const reason = pool.l1_empty_reason
  if (typeof reason !== 'string' || !reason.trim() || EVIDENCE_MISSING_REASONS.has(reason)
    || pool.l1_seed_count !== 0) return null
  return {
    business_date: businessDate,
    screener_run_id: String(run.run_id ?? ''),
    l1_empty_reason: reason,
    regime_family: typeof pool.regime_family === 'string' ? pool.regime_family : null,
  }
}

/** The latest successful funnel run of the day (the one the controller seeds from), read from the Ops domain. */
export async function readL1NoNewEntriesFunnel(opsDb: D1Database, businessDate: string): Promise<L1NoNewEntriesDay | null> {
  const run = await opsDb.prepare(`
    SELECT run_id, status, metadata FROM screener_funnel_runs
     WHERE date=? AND status='success'
     ORDER BY created_at DESC LIMIT 1
  `).bind(businessDate).first<{ run_id: string; status: string; metadata: string | null }>()
  return l1NoNewEntriesFromFunnelRun(businessDate, run)
}

/** The funnel record plus zero recommendation rows: a no-entry day must not carry anything Paper could act on. */
export async function readL1NoNewEntriesDay(env: Bindings, businessDate: string): Promise<L1NoNewEntriesDay | null> {
  const day = await readL1NoNewEntriesFunnel(databaseForDataDomain(env, 'ops'), businessDate)
  if (!day) return null
  const rows = await databaseForDataDomain(env, 'core').prepare(
    'SELECT COUNT(*) AS n FROM daily_recommendations WHERE date=?',
  ).bind(businessDate).first<{ n: number }>()
  return Number(rows?.n ?? -1) === 0 ? day : null
}

/** The controller's own decision, from its terminal pipeline callback (entry_decision=no_new_entries). */
export const L1_ENTRY_DECISION_STAGE = 'l1_entry_decision'

/** Keep the callback's decision on the run it closed: a later rerun of the day replaces it, never inherits it. */
export async function recordL1EntryDecision(
  opsDb: D1Database,
  input: { businessDate: string; runId: string; l1EmptyReason: unknown },
): Promise<void> {
  const reason = typeof input.l1EmptyReason === 'string' ? input.l1EmptyReason.slice(0, 200) : null
  await opsDb.prepare(`
    INSERT INTO pipeline_stage_runs (business_date,stage,canonical_run_id,status,cursor_key,completed_at,updated_at)
    VALUES (?,?,?,'success',?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
    ON CONFLICT(business_date,stage) DO UPDATE SET canonical_run_id=excluded.canonical_run_id,status='success',
      cursor_key=excluded.cursor_key,completed_at=CURRENT_TIMESTAMP,updated_at=CURRENT_TIMESTAMP
  `).bind(input.businessDate, L1_ENTRY_DECISION_STAGE, input.runId,
    JSON.stringify({ entry_decision: 'no_new_entries', l1_empty_reason: reason })).run()
}

export interface PremarketNoEntryDay extends L1NoNewEntriesDay { pipeline_run_id: string }

/** Premarket of the next session: the signal day is a no-entry day only when the controller's callback decision
 * belongs to that day's successful pipeline run AND the funnel record and zero recommendation rows agree. */
export async function readPremarketNoEntryDay(env: Bindings, signalDate: string): Promise<PremarketNoEntryDay | null> {
  const decision = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT e.canonical_run_id AS run_id, d.cursor_key
      FROM pipeline_stage_runs e
      JOIN pipeline_stage_runs d ON d.business_date=e.business_date AND d.stage=?
       AND d.canonical_run_id=e.canonical_run_id AND d.status='success'
     WHERE e.business_date=? AND e.stage='pipeline_execution' AND e.status='success'
  `).bind(L1_ENTRY_DECISION_STAGE, signalDate).first<{ run_id: string; cursor_key: string | null }>()
  if (!decision) return null
  let entryDecision: unknown
  try { entryDecision = JSON.parse(decision.cursor_key ?? '{}')?.entry_decision } catch { return null }
  if (entryDecision !== 'no_new_entries') return null
  const day = await readL1NoNewEntriesDay(env, signalDate)
  return day ? { ...day, pipeline_run_id: decision.run_id } : null
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
// `readL1NoNewEntriesFunnel` tie-breaker matches SQLite `idx_screener_funnel_runs_date (date DESC, created_at DESC)`
// + implicit `rowid ASC` (`legacy_rowid ASC`).
export const L1_NO_NEW_ENTRIES_DAY_PG_SQL = {
  readL1NoNewEntriesFunnel: {
    statementKey: 'ops:read:d7d3b2a1ed0d11f6',
    pgSql: `SELECT run_id, status, metadata
  FROM ops.screener_funnel_runs
 WHERE date = $1 AND status = 'success'
 ORDER BY created_at DESC NULLS LAST, legacy_rowid ASC
 LIMIT 1`,
  },
  countDailyRecommendationsForDate: {
    statementKey: 'core:read:39a2d5e609377431',
    pgSql: `SELECT COUNT(*) AS n
  FROM core.daily_recommendations
 WHERE date = $1`,
  },
  recordL1EntryDecision: {
    statementKey: 'ops:write:fd183a3c85849760',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, cursor_key, completed_at, updated_at
) VALUES (
  $1, $2, $3, 'success', $4,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (business_date, stage) DO UPDATE SET
  canonical_run_id = EXCLUDED.canonical_run_id,
  status = 'success',
  cursor_key = EXCLUDED.cursor_key,
  completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  readPremarketNoEntryDayDecision: {
    statementKey: 'ops:read:366f38da65fb82de',
    pgSql: `SELECT e.canonical_run_id AS run_id, d.cursor_key
  FROM ops.pipeline_stage_runs e
  JOIN ops.pipeline_stage_runs d
    ON d.business_date = e.business_date
   AND d.stage = $1
   AND d.canonical_run_id = e.canonical_run_id
   AND d.status = 'success'
 WHERE e.business_date = $2
   AND e.stage = 'pipeline_execution'
   AND e.status = 'success'`,
  },
} as const
