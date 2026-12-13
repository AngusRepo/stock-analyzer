import type { Bindings } from '../types'
import { databaseForDataDomain, type DataDomain } from './dataDomainRegistry'
import { optionalLegacyDatabase } from './legacyDatabase'

const D1_MAX_BYTES = 10_000_000_000
const DRAIN_UTILIZATION_PCT = 75
const CRITICAL_UTILIZATION_PCT = 90

// Below 90% (75-90% drain band) storage admission monitors only and does not
// block producers; these tasks stop at the approved 90% critical gate
// (docs/releases/2026-10-04-weekend-research-recovery.md, commit afe348f0).
const HIGH_WRITE_PRODUCER_TASKS = new Set([
  'weekly-optuna',
  'weekly-backtest',
  'monte-carlo',
  'pbo',
  'allocator-ev-feature-snapshot-backfill',
  'selection-reference-repair',
  'selection-reference-identity-repair',
  's12-smcvwap-calibration',
  'legacy-evidence-migration',
  'legacy-strategy-evidence-migration',
  'monthly-optuna',
  'monthly-strategy-mining',
  'optuna-queue',
  'finlab-v4-backfill',
  's12-research-recovery',
  's12-replay-backfill',
  'adaptive-meta-policy-replay',
  'linucb-multiplier-replay',
  'neural-ucb-shadow',
  'neural-ts-shadow',
  'neucb-shadow',
])

const CRITICAL_BLOCKED_TASKS = new Set([
  ...HIGH_WRITE_PRODUCER_TASKS,
  'strategy-learning',
  'strategy-learning-finalize',
  'external-evidence',
  'active8-oof-lifecycle',
  'active8-oof-daily',
  'active8-oof-weekly',
  'active8-oof-monthly',
  'retrain',
  'l4-alpha-ev-refresh',
  'allocator-ev-fusion-refresh',
  'opb-arm-prior-refresh',
  'monthly-l4-alpha-ev-refresh',
  'monthly-allocator-ev-fusion-refresh',
  'monthly-opb-arm-prior-refresh',
])

export const STORAGE_ADMISSION_MANAGED_TASKS: readonly string[] = Object.freeze([...CRITICAL_BLOCKED_TASKS])

const LEARNING_OWNER_CAPACITY_TASKS = new Set([
  'allocator-ev-feature-snapshot-backfill',
  'selection-reference-repair',
  'selection-reference-identity-repair',
  's12-smcvwap-calibration',
  'legacy-strategy-evidence-migration',
  's12-research-recovery',
  's12-replay-backfill',
  'adaptive-meta-policy-replay',
  'linucb-multiplier-replay',
  'neural-ucb-shadow',
  'neural-ts-shadow',
  'neucb-shadow',
  'strategy-learning',
  'strategy-learning-finalize',
  'active8-oof-lifecycle',
  'active8-oof-daily',
  'active8-oof-weekly',
  'active8-oof-monthly',
  'retrain',
  'l4-alpha-ev-refresh',
  'allocator-ev-fusion-refresh',
  'opb-arm-prior-refresh',
  'monthly-l4-alpha-ev-refresh',
  'monthly-allocator-ev-fusion-refresh',
  'monthly-opb-arm-prior-refresh',
])

// finlab-v4-backfill only gates manual admin archive dispatches
// (adminTriggerGcpTasks.ts:38). Daily evening FinLab refreshes run under
// evening-chain and finlab-backfill-watchdog, which are exempt trading-input
// paths not gated by storage admission (see storageAdmissionControl.test.ts).
const MARKET_OWNER_CAPACITY_TASKS = new Set([
  'external-evidence',
  'finlab-v4-backfill',
])

const RESEARCH_OWNER_CAPACITY_TASKS = new Set([
  'weekly-optuna',
  'weekly-backtest',
  'monte-carlo',
  'pbo',
  'monthly-optuna',
  'monthly-strategy-mining',
  'optuna-queue',
])

export function storageAdmissionOwner(task: string): 'legacy' | DataDomain {
  if (LEARNING_OWNER_CAPACITY_TASKS.has(task)) return 'learning'
  if (MARKET_OWNER_CAPACITY_TASKS.has(task)) return 'market'
  if (RESEARCH_OWNER_CAPACITY_TASKS.has(task)) return 'research'
  return 'legacy'
}

export interface StorageAdmissionDecision {
  allowed: boolean
  managed: boolean
  task: string
  utilizationPct: number | null
  status: 'healthy' | 'warning' | 'drain' | 'critical' | 'unknown'
  reason: string
}

export function isStorageAdmissionManagedTask(task: string): boolean {
  return CRITICAL_BLOCKED_TASKS.has(task)
}

export function classifyStorageAdmission(
  task: string,
  utilizationPct: number | null,
): StorageAdmissionDecision {
  const managed = isStorageAdmissionManagedTask(task)
  if (utilizationPct == null || !Number.isFinite(utilizationPct)) {
    return {
      allowed: !managed,
      managed,
      task,
      utilizationPct: null,
      status: 'unknown',
      reason: managed ? 'legacy_d1_capacity_unknown' : 'legacy_d1_capacity_unknown_exempt',
    }
  }
  if (utilizationPct >= CRITICAL_UTILIZATION_PCT) {
    return {
      allowed: !managed,
      managed,
      task,
      utilizationPct,
      status: 'critical',
      reason: managed ? 'critical_blocks_high_write_producer' : 'critical_exempt_trading_or_capacity_reducing_path',
    }
  }
  if (utilizationPct >= DRAIN_UTILIZATION_PCT) {
    return {
      allowed: true,
      managed,
      task,
      utilizationPct,
      status: 'drain',
      reason: managed
        ? 'drain_monitors_writes_below_90_percent'
        : 'drain_exempt_trading_or_capacity_reducing_path',
    }
  }
  return {
    allowed: true,
    managed,
    task,
    utilizationPct,
    status: utilizationPct >= 65 ? 'warning' : 'healthy',
    reason: managed ? 'capacity_available' : 'capacity_available_exempt',
  }
}

export async function inspectStorageAdmission(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  task: string,
): Promise<StorageAdmissionDecision> {
  if (!isStorageAdmissionManagedTask(task)) {
    return {
      allowed: true,
      managed: false,
      task,
      utilizationPct: null,
      status: 'unknown',
      reason: 'exempt_capacity_not_probed',
    }
  }
  try {
    const owner = storageAdmissionOwner(task)
    // Only managed tasks reach this probe; among managed tasks, only
    // legacy-evidence-migration is legacy-owned. An unbound legacy DB reads as
    // unknown capacity (managed tasks fail closed).
    const db = owner === 'legacy' ? optionalLegacyDatabase(env) : databaseForDataDomain(env, owner)
    if (!db) return classifyStorageAdmission(task, null)
    const probe = await db.prepare('SELECT 1 AS storage_admission_probe').all()
    const usedBytes = Number(probe.meta?.size_after)
    const utilizationPct = Number.isFinite(usedBytes) && usedBytes >= 0
      ? Number(((usedBytes / D1_MAX_BYTES) * 100).toFixed(4))
      : null
    return classifyStorageAdmission(task, utilizationPct)
  } catch {
    return classifyStorageAdmission(task, null)
  }
}
