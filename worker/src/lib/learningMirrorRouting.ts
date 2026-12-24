/**
 * Cloud SQL Stage 1 (S1-2, board#786 / #581):
 * KV routing switch (`db:routing:v1:learning`) and per-context learning writer
 * table inventories (aligned with S1-0 `learning_writer_inventory.json`).
 *
 * SPEC §3.7 (D2, D5):
 * - KV key: `db:routing:v1:learning`
 * - Value: `{"mode":"d1_only"|"dual_write_read_d1","updated_at":"<iso>","release_ref":"<sha>"}`
 * - Missing value, read error, invalid JSON, or unknown/future mode -> fail-safe `d1_only`
 *   with a single warning per isolate (never throws, zero secrets logged).
 * - Read once at invocation/job start; never re-read mid-invocation (per-run pinning).
 * - When `mode !== 'dual_write_read_d1'`, callers must NOT build the recorder proxy (0 overhead).
 *
 * SPEC §8: S1-2 uses module-local env interfaces and does NOT modify `worker/src/types.ts`
 * (owned by S1-4).
 */

import type { Bindings } from '../types'

export const LEARNING_ROUTING_KV_KEY = 'db:routing:v1:learning'

export type LearningMirrorRoutingMode = 'd1_only' | 'dual_write_read_d1'

export interface LearningMirrorRoutingState {
  mode: LearningMirrorRoutingMode
  enabled: boolean
  updatedAt: string | null
  releaseRef: string | null
  fallbackReason: string | null
}

/**
 * Module-local env view for S1-2 recorder & routing so S1-2 never edits
 * `worker/src/types.ts` (single owner: S1-4).
 */
export type LearningMirrorEnv = Partial<Bindings> & {
  PG_MIRROR_HMAC_KEY?: string
  PG_MIRROR_HMAC_KEY_NEXT?: string
  ML_CONTROLLER_URL?: string
}

export interface LearningMirrorRoutingOptions {
  logger?: Pick<Console, 'warn'>
}

const VALID_STAGE1_MODES = new Set<string>(['d1_only', 'dual_write_read_d1'])

/** Deduplicate fail-safe fallback warnings once per isolate per reason. */
const warnedFallbackReasons = new Set<string>()

export function resetLearningMirrorRoutingWarningsForTest(): void {
  warnedFallbackReasons.clear()
}

function warnFallbackOnce(reason: string, logger: Pick<Console, 'warn'>): void {
  if (warnedFallbackReasons.has(reason)) return
  warnedFallbackReasons.add(reason)
  logger.warn(`[pg_mirror] routing_fallback mode=d1_only reason=${reason}`)
}

export function parseLearningMirrorRoutingRaw(raw: string | null | undefined): LearningMirrorRoutingState {
  if (raw == null || raw.trim() === '') {
    return {
      mode: 'd1_only',
      enabled: false,
      updatedAt: null,
      releaseRef: null,
      fallbackReason: 'missing',
    }
  }

  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    return {
      mode: 'd1_only',
      enabled: false,
      updatedAt: null,
      releaseRef: null,
      fallbackReason: 'invalid_json',
    }
  }

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    return {
      mode: 'd1_only',
      enabled: false,
      updatedAt: null,
      releaseRef: null,
      fallbackReason: 'invalid_shape',
    }
  }

  const record = parsed as Record<string, unknown>
  const mode = typeof record.mode === 'string' ? record.mode.trim() : ''
  if (!VALID_STAGE1_MODES.has(mode)) {
    return {
      mode: 'd1_only',
      enabled: false,
      updatedAt: null,
      releaseRef: null,
      fallbackReason: 'invalid_mode',
    }
  }

  const resolvedMode = mode as LearningMirrorRoutingMode
  return {
    mode: resolvedMode,
    enabled: resolvedMode === 'dual_write_read_d1',
    updatedAt: typeof record.updated_at === 'string' ? record.updated_at : null,
    releaseRef: typeof record.release_ref === 'string' ? record.release_ref : null,
    fallbackReason: null,
  }
}

/**
 * Resolve `db:routing:v1:learning` once at invocation/job start.
 * Never throws: any error or non-Stage-1 value fails safe to `d1_only`.
 */
export async function resolveLearningMirrorRouting(
  env: Pick<LearningMirrorEnv, 'KV'> | null | undefined,
  options: LearningMirrorRoutingOptions = {},
): Promise<LearningMirrorRoutingState> {
  const logger = options.logger ?? console
  const kv = env?.KV
  if (!kv || typeof kv.get !== 'function') {
    warnFallbackOnce('kv_binding_missing', logger)
    return {
      mode: 'd1_only',
      enabled: false,
      updatedAt: null,
      releaseRef: null,
      fallbackReason: 'kv_binding_missing',
    }
  }

  let raw: string | null = null
  try {
    raw = await kv.get(LEARNING_ROUTING_KV_KEY, 'text')
  } catch {
    warnFallbackOnce('kv_read_failed', logger)
    return {
      mode: 'd1_only',
      enabled: false,
      updatedAt: null,
      releaseRef: null,
      fallbackReason: 'kv_read_failed',
    }
  }

  const state = parseLearningMirrorRoutingRaw(raw)
  if (state.fallbackReason) {
    warnFallbackOnce(state.fallbackReason, logger)
  }
  return state
}

/**
 * Per-context learning write table lists (aligned with S1-0
 * `scripts/cloudsql/learning_writer_inventory.json`), used for `inflight`
 * and `unmirrored_context` outbox markers.
 */
export const WORKER_LEARNING_WRITE_TABLES: readonly string[] = Object.freeze([
  'active8_oof_freshness_sla',
  'adaptive_meta_policy_decisions',
  'allocator_ev_daily_lifecycle',
  'canonical_selection_label_rejections_v4',
  'canonical_selection_label_runs_v4',
  'canonical_selection_labels_v4',
  'canonical_selection_outcomes_v1',
  'config_lifecycle_events',
  'config_lifecycle_state',
  'data_domain_cutover_probe_canary',
  'dataset_snapshots',
  'entry_model_replay_reports',
  'expected_return_artifact_payloads',
  'expected_return_owner_state_v2',
  'ga_optimizer_shadow_candidates_v1',
  'learning_retention_releases_v1',
  'meta_reward_ledger',
  'meta_shadow_cold_stats_v1',
  'meta_shadow_decisions',
  'model_artifact_registry',
  'model_champion_history',
  'model_champion_pointers',
  'parameter_candidate_events',
  'parameter_candidate_evidence',
  'parameter_candidate_registry',
  'persona_opinions',
  'pit_factor_shadow_daily_v1',
  'prediction_cold_stats_v1',
  'predictions',
  'price_horizon_label_rejections_v1',
  'price_horizon_label_rejections_v2',
  'price_horizon_labels_v1',
  'price_horizon_labels_v2',
  's12_replay_cold_batches_v1',
  's12_replay_cold_identities_v1',
  's12_replay_cold_rewards_v1',
  's12_replay_trade_outcomes',
  's12_structure_snapshots',
  's12_tw_calibration_artifacts',
  's12_tw_calibration_runs',
  'selection_evidence_staging_runs_v1',
  'selection_reference_identity_repair_runs_v1',
  'selection_reference_repair_runs_v1',
  'selection_reference_snapshots_staging_v1',
  'selection_reference_snapshots_v1',
  'signal_strength_bucket_daily_v1',
  'state_space_shadow_results',
  'state_space_v2_evaluations',
  'state_space_v2_observations',
  'state_space_v2_runs',
  'strategy_adaptive_policy_history_v2',
  'strategy_atomic_nav_adoptions_v1',
  'strategy_candidate_contexts',
  'strategy_decision_log',
  'strategy_evidence_metric_snapshot_rows_v2',
  'strategy_evidence_metric_snapshot_runs_v2',
  'strategy_evidence_metrics_v1',
  'strategy_evidence_owner_calibration_artifacts_v1',
  'strategy_evidence_owner_calibration_head_v1',
  'strategy_evidence_owner_calibration_runs_v1',
  'strategy_evidence_rebuild_runs_v5',
  'strategy_label_matrix_runs_v4',
  'strategy_label_matrix_staging_v4',
  'strategy_label_matrix_v4',
  'strategy_learning_daily_stats',
  'strategy_learning_head',
  'strategy_marginal_edge_dates_v4',
  'strategy_marginal_edge_head_v4',
  'strategy_marginal_edge_runs_v4',
  'strategy_marginal_edge_v4',
  'strategy_policy_state',
  'strategy_production_policy_history_v1',
  'strategy_redundancy_artifacts_v1',
  'strategy_replacement_cutover_guards_v5',
  'strategy_replacement_decisions_v5',
  'strategy_reward_ledger',
  'strategy_route_backfill_eligibility_v1',
  'strategy_route_calibration_head_v1',
  'strategy_route_calibration_runs_v1',
  'strategy_spec_registry',
])

export const NODE_SCREENER_LEARNING_WRITE_TABLES: readonly string[] = Object.freeze([
  'canonical_selection_label_rejections_v4',
  'canonical_selection_label_runs_v4',
  'canonical_selection_labels_v4',
  'dataset_snapshots',
  'learning_retention_releases_v1',
  'price_horizon_label_rejections_v1',
  'price_horizon_label_rejections_v2',
  'price_horizon_labels_v1',
  'price_horizon_labels_v2',
  'selection_evidence_staging_runs_v1',
  'selection_reference_snapshots_staging_v1',
  'selection_reference_snapshots_v1',
  'strategy_adaptive_policy_history_v2',
  'strategy_candidate_contexts',
  'strategy_decision_log',
  'strategy_evidence_metric_snapshot_rows_v2',
  'strategy_evidence_metric_snapshot_runs_v2',
  'strategy_evidence_metrics_v1',
  'strategy_evidence_owner_calibration_artifacts_v1',
  'strategy_evidence_owner_calibration_head_v1',
  'strategy_evidence_owner_calibration_runs_v1',
  'strategy_evidence_rebuild_runs_v5',
  'strategy_label_matrix_runs_v4',
  'strategy_label_matrix_staging_v4',
  'strategy_label_matrix_v4',
  'strategy_learning_daily_stats',
  'strategy_learning_head',
  'strategy_marginal_edge_dates_v4',
  'strategy_marginal_edge_head_v4',
  'strategy_marginal_edge_runs_v4',
  'strategy_marginal_edge_v4',
  'strategy_policy_state',
  'strategy_production_policy_history_v1',
  'strategy_redundancy_artifacts_v1',
  'strategy_replacement_cutover_guards_v5',
  'strategy_replacement_decisions_v5',
  'strategy_reward_ledger',
  'strategy_route_backfill_eligibility_v1',
  'strategy_route_calibration_head_v1',
  'strategy_route_calibration_runs_v1',
  'strategy_spec_registry',
])

export const NODE_S12_LEARNING_WRITE_TABLES: readonly string[] = Object.freeze([
  'canonical_selection_label_rejections_v4',
  'canonical_selection_label_runs_v4',
  'canonical_selection_labels_v4',
  'dataset_snapshots',
  'price_horizon_label_rejections_v1',
  'price_horizon_label_rejections_v2',
  'price_horizon_labels_v1',
  'price_horizon_labels_v2',
  's12_structure_snapshots',
  's12_tw_calibration_artifacts',
  's12_tw_calibration_runs',
  'selection_evidence_staging_runs_v1',
  'selection_reference_snapshots_staging_v1',
  'selection_reference_snapshots_v1',
  'strategy_label_matrix_runs_v4',
  'strategy_label_matrix_staging_v4',
  'strategy_label_matrix_v4',
])

export const NODE_ATOMIC_LEARNING_WRITE_TABLES: readonly string[] = Object.freeze([])
