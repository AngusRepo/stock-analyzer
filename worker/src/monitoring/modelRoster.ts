/** /v1/models/roster: the published alpha roster (R33 core4 since 11/24, p4 F1), each model's offline gate result
 * and thresholds, the latest monthly training run, and the next monthly run from the Scheduler manifest
 * (p4_sources.md §2A). The roster check is the main Worker's publishedAlphaModelOrderProjected; the roster is never
 * read from model_champion_pointers or ACTIVE_ALPHA_MODELS, which still list retired models (p4 F2).
 * Models excluded from training (R33_EXCLUDED_MODELS) have no registry rows: only what was trained is shown.
 * latest_roster_selection: the newest monthly roster selection (r33_roster_selection_v1, learning 0076), every
 * candidate's per-gate evidence including the ones the gate kept out (they never get a registry row). */
import schedulerManifest from '../../../infra/gcp-scheduler-jobs.json'
import { publishedAlphaModelOrderProjected } from '../lib/alphaModelRoster'
import { addDays, monitoringDomainDb, TW_OFFSET_MS, twDate, type MonitoringEnv } from './env'

export const MONTHLY_JOB_ID = 'active8-oof-monthly'
/** Two monthly cycles: the latest run is still found after one skipped (or paused) month. */
export const REGISTRY_WINDOW_DAYS = 62
/** model_artifact_registry.state CHECK list: every state must be named, or updated_at falls off the index seek. */
export const REGISTRY_STATES = ['registered', 'registration_failed', 'offline_failed', 'offline_passed_weak', 'offline_passed',
  'offline_strong_pass', 'candidate_selected', 'shadowing', 'live_gate_passed', 'approval_required', 'approved', 'production',
  'rejected', 'archived'] as const

const POINTER_SQL = `SELECT p.artifact_id, p.cohort_id, p.promoted_at, p.promotion_reason, a.state, a.knowledge_cutoff_date,
       a.training_run_id, a.validation_decision, a.created_at, a.payload_json -> '$.validation' AS validation_json
  FROM active8_ensemble_pointer_v1 p JOIN active8_ensemble_artifacts_v1 a ON a.artifact_id = p.artifact_id
 WHERE p.singleton_id = 1`
const RUNS_SQL = `SELECT training_run_id, source_run_date, updated_at FROM model_artifact_registry
 WHERE candidate_type = 'oof_full_fit_release' AND state IN (${REGISTRY_STATES.map(() => '?').join(', ')}) AND updated_at >= ?`
// One row per model per run (idx_model_artifact_registry_run); json_extract keeps the 73-514 KB evidence in D1.
// candidate_type is filtered in JS: in the WHERE clause the planner may take the candidate_type index instead.
const GATE_COLUMNS = `artifact_id, model_name, version, state, source_run_date, training_run_id, offline_gate_decision,
       offline_gate_failed_gates, live_gate_status, promotion_decision, updated_at,
       json_extract(offline_evidence_json, '$.gate.metrics.oos_ic') AS oos_ic,
       json_extract(offline_evidence_json, '$.gate.metrics.min_oos_ic_mean') AS min_oos_ic_mean,
       json_extract(offline_evidence_json, '$.gate.metrics.weak_oos_ic_mean') AS weak_oos_ic_mean,
       json_extract(offline_evidence_json, '$.gate.metrics.strong_oos_ic_mean') AS strong_oos_ic_mean,
       json_extract(offline_evidence_json, '$.gate.policy.pbo.max_pbo') AS max_pbo`

type Pointer = { artifact_id: string; cohort_id: string; promoted_at: string; promotion_reason: string; state: string
  knowledge_cutoff_date: string; training_run_id: string; validation_decision: string; created_at: string; validation_json: string | null }
type GateRow = { artifact_id: string; model_name: string; version: string; state: string; source_run_date: string | null
  training_run_id: string; offline_gate_decision: string; offline_gate_failed_gates: string; live_gate_status: string
  promotion_decision: string; updated_at: string; oos_ic: number | null; min_oos_ic_mean: number | null
  weak_oos_ic_mean: number | null; strong_oos_ic_mean: number | null; max_pbo: number | null }
type RunRow = { training_run_id: string | null; source_run_date: string | null; updated_at: string }
type SelectionRow = { cohort_id: string; manifest_checksum: string; knowledge_cutoff_date: string; schema_version: string
  status: string; selected_json: string; evidence_json: string; receipt_path: string; receipt_checksum: string; created_at: string }

export const SELECTION_TABLE = 'r33_roster_selection_v1'
export const SELECTION_EVIDENCE_SCHEMA = 'r33-roster-selection-evidence-v1'
// The newest selection as of the TW date: a SEARCH on idx_r33_roster_selection_latest, one row.
const SELECTION_SQL = `SELECT cohort_id, manifest_checksum, knowledge_cutoff_date, schema_version, status, selected_json,
       evidence_json, receipt_path, receipt_checksum, created_at FROM ${SELECTION_TABLE}
 WHERE knowledge_cutoff_date <= ? ORDER BY knowledge_cutoff_date DESC, created_at DESC LIMIT 1`

function parseJson(text: string | null): unknown {
  if (text == null) return null
  try { return JSON.parse(text) } catch { return text }
}

/** Same columns with or without a registry row, so Grafana tables keep their fields. */
const gate = (row: GateRow | undefined) => ({
  version: row?.version ?? null, state: row?.state ?? null, source_run_date: row?.source_run_date ?? null,
  gate_decision: row?.offline_gate_decision ?? null, failed_gates: row ? parseJson(row.offline_gate_failed_gates) : null,
  oos_ic: row?.oos_ic ?? null, min_oos_ic_mean: row?.min_oos_ic_mean ?? null, weak_oos_ic_mean: row?.weak_oos_ic_mean ?? null,
  strong_oos_ic_mean: row?.strong_oos_ic_mean ?? null, max_pbo: row?.max_pbo ?? null,
  live_gate_status: row?.live_gate_status ?? null, promotion_decision: row?.promotion_decision ?? null,
})

type Obj = Record<string, any>
const obj = (value: unknown): Obj => value && typeof value === 'object' && !Array.isArray(value) ? value as Obj : {}
const val = <T = unknown>(value: T | undefined): T | null => value === undefined ? null : value

/** One flat row per candidate (Grafana table): every field present, an uncomputed value null next to its reason code. */
export function selectionCandidateRow(candidate: unknown) {
  const row = obj(candidate)
  const leakage = obj(row.leakage)
  const signal = obj(row.signal)
  const tail = obj(row.tail_guard)
  const block = obj(row.block_precheck)
  const folds = Array.isArray(leakage.folds) ? leakage.folds.map(obj) : []
  return {
    model_name: val(row.model_name), family: val(row.family), is_challenger: val(row.is_challenger), market_block: val(row.market_block),
    // passed_all_gates: the candidate's own gates (block_precheck, no_oof, leakage, signal, tail_guard);
    // in_roster: in the S that was sealed (false when fail_closed).
    passed_all_gates: val(row.passed_all_gates), in_roster: val(row.in_roster), first_failed_gate: val(row.first_failed_gate),
    // Receipt v2/v3: stepwise removal & dedup diagnostics (null on earlier receipts).
    stepwise_removed: val(row.stepwise_removed),
    dedup_kept: val(row.dedup_kept),
    dedup_max_rho: val(row.dedup_max_rho),
    failed_gates: Array.isArray(row.failed_gates) ? row.failed_gates : [],
    failed_gates_text: Array.isArray(row.failed_gates) ? row.failed_gates.join(',') : '',
    // block_precheck: the challenger's market block cannot be full-fit; every later gate is null with a reason.
    block_precheck_passed: val(block.passed), block_precheck_reason: val(block.reason),
    leakage_passed: val(leakage.passed), leakage_reason: val(leakage.reason),
    leakage_failed_folds: folds.filter((fold) => fold.passed === false).map((fold) => `${fold.fold_id}:${fold.reason}`).join(','),
    leakage_folds: folds.map((fold) => ({ fold_id: val(fold.fold_id), passed: val(fold.passed), reason: val(fold.reason),
      test_start: val(fold.test_start), train_label_known_max: val(fold.train_label_known_max), source_reason: val(fold.source_reason) })),
    signal_passed: val(signal.passed), signal_reason: val(signal.reason), ic_mean: val(signal.mean_ic),
    rw_p_adj: val(signal.rw_p_adj), rw_p_adj_threshold: val(signal.rw_p_adj_threshold),
    hac90_lower: val(signal.hac90_lower), hac90_lower_threshold: val(signal.hac90_lower_threshold), hac90_upper: val(signal.hac90_upper),
    signal_days: val(signal.signal_days), own_signal_days: val(signal.own_signal_days), in_rw_family: val(signal.in_rw_family),
    rw_family_size: val(signal.rw_family_size),
    tail_guard_passed: val(tail.passed), tail_guard_reason: val(tail.reason), tail_guard_value: val(tail.hac90_upper),
    tail_guard_limit: val(tail.threshold), tail_guard_days: val(tail.days), tail_guard_min_days: val(tail.min_days),
    tail_guard_folds: Array.isArray(tail.folds) ? tail.folds : [],
  }
}

/** The selection row as served: parsed evidence, flat candidate rows in slot order, composite checks as rows. */
export function rosterSelection(row: SelectionRow | null, error: string | null) {
  if (error) return { available: false, reason: 'selection_read_failed', error, selection: null }
  if (!row) return { available: false, reason: 'no_selection_row', error: null, selection: null }
  const parsed = parseJson(row.evidence_json)
  const evidence = obj(parsed)
  const composite = obj(evidence.composite)
  const checks = obj(composite.checks)
  return {
    available: true, reason: null, error: null,
    selection: {
      cohort_id: row.cohort_id, manifest_checksum: row.manifest_checksum, knowledge_cutoff_date: row.knowledge_cutoff_date,
      schema_version: row.schema_version, schema_supported: row.schema_version === SELECTION_EVIDENCE_SCHEMA,
      status: row.status, selected: parseJson(row.selected_json), reasons: Array.isArray(evidence.reasons) ? evidence.reasons : [],
      passed_per_model: Array.isArray(evidence.passed_per_model) ? evidence.passed_per_model : [],
      // Receipt v2/v3: bidirectional stepwise and pairwise dedup over gate passers.
      stepwise: val(evidence.stepwise),
      dedup: val(evidence.dedup),
      // Challenger block precheck (before selection): {alias: reason} refused, and the precheck receipt summary.
      block_precheck: val(evidence.block_precheck), block_precheck_receipt: val(evidence.block_precheck_receipt),
      receipt_path: row.receipt_path, receipt_checksum: row.receipt_checksum, created_at: row.created_at,
      rule: val(evidence.rule), folds: Array.isArray(evidence.folds) ? evidence.folds : [],
      signal_days: val(evidence.signal_days), rw_family: Array.isArray(evidence.rw_family) ? evidence.rw_family : [],
      candidates: (Array.isArray(evidence.candidates) ? evidence.candidates : []).map(selectionCandidateRow),
      composite: {
        models: Array.isArray(composite.models) ? composite.models : [], passed: val(composite.passed), reason: val(composite.reason),
        round_trip_cost: val(composite.round_trip_cost), pool_days: val(composite.pool_days),
        checks: Object.entries(checks).map(([check, item]) => {
          const c = obj(item)
          return { check, label: val(c.label), statistic: val(c.statistic), value: val(c.value), mean: val(c.mean), se: val(c.se),
            n: val(c.n), threshold: val(c.threshold), passed: val(c.passed), reason: val(c.reason) }
        }),
      },
      serving_at_selection: val(evidence.serving_at_selection), serving_kept: val(evidence.serving_kept),
      // Nested walk-forward is report-only: it never decides S.
      nested_report: val(evidence.nested_report),
      evidence_parse_error: typeof parsed === 'string' ? 'evidence_json_not_json' : null,
    },
  }
}

const DOWS = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat']

/** Next run of a "first <weekday> of month HH:MM" job after nowMs, in the job's Asia/Taipei time, as a millisecond `Z`
 * stamp (toISOString): the one shape Grafana's JSONata $toMillis reads as that instant (an offset stamp without seconds
 * throws D3110; any other shape reads as the date's UTC midnight). Same phrase as schedulerPolicy.parseFirstWeekdayOfMonth,
 * which is not exported. */
export function nextFirstWeekdayRun(schedule: string, timeZone: string | undefined, nowMs: number): string | null {
  const match = /^first\s+([a-z]{3})[a-z]*\s+of\s+month\s+(\d{1,2}):(\d{2})$/i.exec(schedule.trim())
  const dow = match ? DOWS.indexOf(match[1].toLowerCase()) : -1
  if (!match || dow < 0) return null
  const offsetMs = timeZone === 'Asia/Taipei' ? TW_OFFSET_MS : 0
  const local = new Date(nowMs + offsetMs)
  for (let month = 0; month < 3; month++) {
    const first = new Date(Date.UTC(local.getUTCFullYear(), local.getUTCMonth() + month, 1, Number(match[2]), Number(match[3])))
    first.setUTCDate(1 + (dow - first.getUTCDay() + 7) % 7)
    if (first.getTime() - offsetMs > nowMs) return new Date(first.getTime() - offsetMs).toISOString()
  }
  return null
}

export async function modelRosterReport(env: MonitoringEnv, nowMs: number) {
  const db = monitoringDomainDb(env, 'learning')
  const since = addDays(new Date(nowMs).toISOString().slice(0, 10), -REGISTRY_WINDOW_DAYS)
  const [order, pointer, runs, selection] = await Promise.all([
    publishedAlphaModelOrderProjected(db).then((models) => ({ models, error: null as string | null }),
      (error: unknown) => ({ models: [] as string[], error: error instanceof Error ? error.message : String(error) })),
    db.prepare(POINTER_SQL).first<Pointer>(),
    db.prepare(RUNS_SQL).bind(...REGISTRY_STATES, since).all<RunRow>(),
    // Its own failure (e.g. the table before learning 0076 is applied) never takes down the roster report.
    db.prepare(SELECTION_SQL).bind(twDate(nowMs)).first<SelectionRow>().then((row) => ({ row, error: null as string | null }),
      (error: unknown) => ({ row: null, error: error instanceof Error ? error.message : String(error) })),
  ])
  // No pointer row: publishedAlphaModelOrderProjected falls back to the legacy eight; say so instead of showing them as live.
  const rosterStatus = order.error ? 'invalid' : pointer ? 'published' : 'no_pointer_legacy_default'
  const latestRun = (runs.results ?? []).filter((row) => row.training_run_id)
    .sort((a, b) => String(b.source_run_date ?? '').localeCompare(String(a.source_run_date ?? '')) || b.updated_at.localeCompare(a.updated_at))[0] ?? null
  const runIds = [...new Set([pointer?.training_run_id, latestRun?.training_run_id].filter((id): id is string => Boolean(id)))]
  const [champions, gates] = await Promise.all([
    order.models.length
      ? db.prepare(`SELECT model_name, champion_version, champion_artifact_id, promoted_at, promotion_reason
          FROM model_champion_pointers WHERE model_name IN (${order.models.map(() => '?').join(', ')})`).bind(...order.models)
        .all<{ model_name: string; champion_version: string; champion_artifact_id: string | null; promoted_at: string; promotion_reason: string | null }>()
      : null,
    runIds.length
      ? db.prepare(`SELECT candidate_type, ${GATE_COLUMNS} FROM model_artifact_registry
          WHERE training_run_id IN (${runIds.map(() => '?').join(', ')})`).bind(...runIds).all<GateRow & { candidate_type: string }>()
      : null,
  ])
  const gateRows = (gates?.results ?? []).filter((row) => row.candidate_type === 'oof_full_fit_release')
  const championByModel = new Map((champions?.results ?? []).map((row) => [row.model_name, row]))
  const rows = order.models.map((model, slot) => {
    const champion = championByModel.get(model)
    const live = gateRows.find((row) => row.artifact_id === champion?.champion_artifact_id)
      ?? gateRows.find((row) => row.model_name === model && row.training_run_id === pointer?.training_run_id)
    return {
      model_name: model, slot, champion_version: champion?.champion_version ?? null, champion_artifact_id: champion?.champion_artifact_id ?? null,
      champion_promoted_at: champion?.promoted_at ?? null, champion_promotion_reason: champion?.promotion_reason ?? null,
      gate_training_run_id: live?.training_run_id ?? null, ...gate(live),
    }
  })
  const job = (schedulerManifest as { jobs: Array<{ id: string; schedule: string; timeZone?: string; desiredState?: string }> }).jobs
    .find((item) => item.id === MONTHLY_JOB_ID)
  return {
    roster_status: rosterStatus, roster_error: order.error, model_count: order.models.length,
    ensemble: pointer ? {
      artifact_id: pointer.artifact_id, cohort_id: pointer.cohort_id, state: pointer.state, promoted_at: pointer.promoted_at,
      promotion_reason: pointer.promotion_reason, knowledge_cutoff_date: pointer.knowledge_cutoff_date,
      training_run_id: pointer.training_run_id, validation_decision: pointer.validation_decision, validation: parseJson(pointer.validation_json),
    } : null,
    rows,
    latest_monthly_run: latestRun ? {
      training_run_id: latestRun.training_run_id, source_run_date: latestRun.source_run_date,
      is_live: latestRun.training_run_id === pointer?.training_run_id,
      models: gateRows.filter((row) => row.training_run_id === latestRun.training_run_id)
        .sort((a, b) => a.model_name.localeCompare(b.model_name)).map((row) => ({ model_name: row.model_name, artifact_id: row.artifact_id, ...gate(row) })),
    } : null,
    latest_roster_selection: rosterSelection(selection.row, selection.error),
    // The repo manifest's schedule and desiredState; the live Cloud Scheduler state (ENABLED/PAUSED) is not visible here.
    next_monthly_run: job ? {
      job_id: job.id, schedule: job.schedule, time_zone: job.timeZone ?? null, repo_desired_state: job.desiredState ?? 'ENABLED',
      next_run_at: job.desiredState === 'PAUSED' ? null : nextFirstWeekdayRun(job.schedule, job.timeZone, nowMs),
    } : null,
  }
}

// ── Card #954 (P1 learning Batch 6): PG-native SQL constants & builders (additive; D1 unchanged) ──

export const MODEL_ROSTER_POINTER_PG_SQL = `
SELECT p.artifact_id, p.cohort_id, p.promoted_at, p.promotion_reason, a.state,
       a.knowledge_cutoff_date, a.training_run_id, a.validation_decision, a.created_at,
       CASE
         WHEN sv_compat.json_valid(a.payload_json)
         THEN (a.payload_json::jsonb -> 'validation')::TEXT
       END AS validation_json
  FROM learning.active8_ensemble_pointer_v1 p
  JOIN learning.active8_ensemble_artifacts_v1 a ON a.artifact_id = p.artifact_id
 WHERE p.singleton_id = 1
`.trim()

export const MODEL_ROSTER_RUNS_PG_SQL = `
SELECT training_run_id, source_run_date, updated_at
  FROM learning.model_artifact_registry
 WHERE candidate_type = 'oof_full_fit_release'
   AND state IN (${REGISTRY_STATES.map((_, i) => `$${i + 1}`).join(', ')})
   AND updated_at >= $${REGISTRY_STATES.length + 1}
`.trim()

export const MODEL_ROSTER_SELECTION_PG_SQL = `
SELECT cohort_id, manifest_checksum, knowledge_cutoff_date, schema_version, status,
       selected_json, evidence_json, receipt_path, receipt_checksum, created_at
  FROM learning.${SELECTION_TABLE}
 WHERE knowledge_cutoff_date <= $1
 ORDER BY knowledge_cutoff_date DESC, created_at DESC, legacy_rowid ASC
 LIMIT 1
`.trim()

export function buildModelRosterChampionsPgSql(modelCount: number): string {
  if (!Number.isInteger(modelCount) || modelCount < 1) {
    throw new Error(`model_roster_invalid_model_count:${modelCount}`)
  }
  const placeholders = Array.from({ length: modelCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT model_name, champion_version, champion_artifact_id, promoted_at, promotion_reason
  FROM learning.model_champion_pointers
 WHERE model_name IN (${placeholders})
`.trim()
}

export function buildModelRosterGatesPgSql(runCount: number): string {
  if (!Number.isInteger(runCount) || runCount < 1) {
    throw new Error(`model_roster_invalid_run_count:${runCount}`)
  }
  const placeholders = Array.from({ length: runCount }, (_, i) => `$${i + 1}`).join(', ')
  return `
SELECT r.candidate_type, r.artifact_id, r.model_name, r.version, r.state,
       r.source_run_date, r.training_run_id, r.offline_gate_decision,
       r.offline_gate_failed_gates, r.live_gate_status, r.promotion_decision, r.updated_at,
       CASE WHEN jsonb_typeof(e.doc #> '{gate,metrics,oos_ic}') = 'number'
            THEN (e.doc #>> '{gate,metrics,oos_ic}')::DOUBLE PRECISION END AS oos_ic,
       CASE WHEN jsonb_typeof(e.doc #> '{gate,metrics,min_oos_ic_mean}') = 'number'
            THEN (e.doc #>> '{gate,metrics,min_oos_ic_mean}')::DOUBLE PRECISION END AS min_oos_ic_mean,
       CASE WHEN jsonb_typeof(e.doc #> '{gate,metrics,weak_oos_ic_mean}') = 'number'
            THEN (e.doc #>> '{gate,metrics,weak_oos_ic_mean}')::DOUBLE PRECISION END AS weak_oos_ic_mean,
       CASE WHEN jsonb_typeof(e.doc #> '{gate,metrics,strong_oos_ic_mean}') = 'number'
            THEN (e.doc #>> '{gate,metrics,strong_oos_ic_mean}')::DOUBLE PRECISION END AS strong_oos_ic_mean,
       CASE WHEN jsonb_typeof(e.doc #> '{gate,policy,pbo,max_pbo}') = 'number'
            THEN (e.doc #>> '{gate,policy,pbo,max_pbo}')::DOUBLE PRECISION END AS max_pbo
  FROM learning.model_artifact_registry r
  LEFT JOIN LATERAL (
    SELECT CASE
             WHEN sv_compat.json_valid(r.offline_evidence_json) THEN r.offline_evidence_json::jsonb
           END AS doc
    OFFSET 0
  ) AS e ON TRUE
 WHERE r.training_run_id IN (${placeholders})
`.trim()
}
