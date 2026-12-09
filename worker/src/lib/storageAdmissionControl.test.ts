import assert from 'node:assert/strict'
import test from 'node:test'
import {
  STORAGE_ADMISSION_MANAGED_TASKS,
  classifyStorageAdmission,
  inspectStorageAdmission,
  isStorageAdmissionManagedTask,
  storageAdmissionOwner,
} from './storageAdmissionControl'

function countingCapacityDb(sizeAfter: number | null, error?: Error): { db: D1Database; prepareCalls: () => number } {
  let calls = 0
  const db = {
    prepare: () => {
      calls += 1
      return {
        all: async () => {
          if (error) throw error
          return { results: [{ storage_admission_probe: 1 }], meta: { size_after: sizeAfter } }
        },
      }
    },
  } as unknown as D1Database
  return { db, prepareCalls: () => calls }
}

function capacityDb(sizeAfter: number | null, error?: Error): D1Database {
  return {
    prepare: () => ({
      all: async () => {
        if (error) throw error
        return { results: [{ storage_admission_probe: 1 }], meta: { size_after: sizeAfter } }
      },
    }),
  } as unknown as D1Database
}

test('exempt unmanaged tasks skip D1 probing and remain allowed without false healthy', async () => {
  const exemptTasks = ['evening-chain', 'intraday-check', 'indicator-queue-watchdog', 'finlab-backfill-watchdog']
  for (const task of exemptTasks) {
    const criticalStub = countingCapacityDb(9_000_000_000)
    const critical = await inspectStorageAdmission({ DB: criticalStub.db }, task)
    assert.equal(criticalStub.prepareCalls(), 0, `${task} must not probe D1 at critical capacity`)
    assert.equal(critical.allowed, true)
    assert.equal(critical.managed, false)
    assert.equal(critical.utilizationPct, null)
    assert.equal(critical.status, 'unknown')
    assert.equal(critical.reason, 'exempt_capacity_not_probed')

    let throwCalls = 0
    const throwingDb = {
      prepare: () => {
        throwCalls += 1
        throw new Error('exempt task must not call prepare')
      },
    } as unknown as D1Database
    const unknown = await inspectStorageAdmission({ DB: throwingDb }, task)
    assert.equal(throwCalls, 0, `${task} must not call throwing prepare`)
    assert.equal(unknown.allowed, true)
    assert.equal(unknown.managed, false)
    assert.equal(unknown.utilizationPct, null)
    assert.equal(unknown.status, 'unknown')
    assert.equal(unknown.reason, 'exempt_capacity_not_probed')
  }
})

test('every managed task except legacy-evidence-migration maps to a non-legacy owner DB', () => {
  assert.ok(STORAGE_ADMISSION_MANAGED_TASKS.length > 0)
  assert.ok(STORAGE_ADMISSION_MANAGED_TASKS.includes('legacy-evidence-migration'))
  for (const task of STORAGE_ADMISSION_MANAGED_TASKS) {
    assert.equal(isStorageAdmissionManagedTask(task), true, `${task} must be managed`)
    if (task === 'legacy-evidence-migration') {
      assert.equal(storageAdmissionOwner(task), 'legacy')
    } else {
      assert.notEqual(storageAdmissionOwner(task), 'legacy', `${task} must declare a non-legacy owner DB`)
    }
  }
})

test('legacy-evidence-migration still probes legacy DB and blocks at 91.3 percent', async () => {
  const legacyStub = countingCapacityDb(9_125_700_000)
  const decision = await inspectStorageAdmission({ DB: legacyStub.db }, 'legacy-evidence-migration')
  assert.equal(legacyStub.prepareCalls(), 1)
  assert.equal(decision.allowed, false)
  assert.equal(decision.managed, true)
  assert.equal(decision.status, 'critical')
})

test('managed tasks fail closed when capacity cannot be measured', async () => {
  const decision = await inspectStorageAdmission(
    { DB: capacityDb(null, new Error('probe unavailable')) },
    'weekly-backtest',
  )
  assert.equal(decision.allowed, false)
  assert.equal(decision.managed, true)
  assert.equal(decision.status, 'unknown')
  assert.equal(decision.reason, 'legacy_d1_capacity_unknown')
})

test('domain-owned jobs probe their D1 after cutover and legacy before cutover', async () => {
  const legacy = capacityDb(9_000_000_000)
  const learning = capacityDb(3_000_000_000)
  const research = capacityDb(2_000_000_000)
  const market = capacityDb(1_000_000_000)
  const active = await inspectStorageAdmission({
    DB: legacy,
    LEARNING_DB: learning,
    RESEARCH_DB: research,
    MARKET_DB: market,
    MULTI_D1_ACTIVE_DOMAINS: 'learning,research,market',
    MULTI_D1_STRICT: 'true',
  }, 'weekly-backtest')
  assert.equal(storageAdmissionOwner('weekly-backtest'), 'research')
  assert.equal(storageAdmissionOwner('legacy-strategy-evidence-migration'), 'learning')
  assert.equal(active.allowed, true)
  assert.equal(active.utilizationPct, 20)

  const externalEvidence = await inspectStorageAdmission({
    DB: legacy,
    MARKET_DB: market,
    MULTI_D1_ACTIVE_DOMAINS: 'market',
    MULTI_D1_STRICT: 'true',
  }, 'external-evidence')
  assert.equal(storageAdmissionOwner('external-evidence'), 'market')
  assert.equal(externalEvidence.allowed, true)
  assert.equal(externalEvidence.utilizationPct, 10)

  const migration = await inspectStorageAdmission({
    DB: legacy,
    LEARNING_DB: learning,
    MULTI_D1_ACTIVE_DOMAINS: 'learning',
    MULTI_D1_STRICT: 'true',
  }, 'legacy-strategy-evidence-migration')
  assert.equal(migration.allowed, true)
  assert.equal(migration.utilizationPct, 30)

  const legacyOwner = await inspectStorageAdmission({ DB: legacy, LEARNING_DB: learning }, 'weekly-backtest')
  assert.equal(legacyOwner.allowed, false)
  assert.equal(legacyOwner.utilizationPct, 90)
  assert.equal(storageAdmissionOwner('legacy-evidence-migration'), 'legacy')
})

test('major admin writers have explicit drain or critical admission coverage', () => {
  for (const task of [
    'weekly-backtest',
    'monte-carlo',
    'pbo',
    'allocator-ev-feature-snapshot-backfill',
    'selection-reference-repair',
    'selection-reference-identity-repair',
    's12-smcvwap-calibration',
    'legacy-evidence-migration',
    'legacy-strategy-evidence-migration',
  ]) {
    assert.equal(isStorageAdmissionManagedTask(task), true, `${task} must be managed`)
    assert.equal(classifyStorageAdmission(task, 75).allowed, true, `${task} drain is monitoring only`)
  }

  for (const task of [
    'strategy-learning',
    'strategy-learning-finalize',
    'external-evidence',
    'active8-oof-lifecycle',
    'active8-oof-daily',
  ]) {
    assert.equal(isStorageAdmissionManagedTask(task), true, `${task} must be managed`)
    assert.equal(classifyStorageAdmission(task, 75).allowed, true, `${task} remains guarded at drain`)
    assert.equal(classifyStorageAdmission(task, 90).allowed, false, `${task} must stop at critical`)
  }
})

test('trading and capacity-reducing cutover tasks remain allowed but visibly critical', () => {
  for (const task of ['evening-chain', 'intraday-check', 'legacy-hot-data-retirement', 'data-domain-shadow-backfill-next']) {
    const decision = classifyStorageAdmission(task, 90)
    assert.equal(decision.allowed, true, `${task} must remain available`)
    assert.equal(decision.managed, false)
    assert.equal(decision.status, 'critical')
    assert.equal(decision.reason, 'critical_exempt_trading_or_capacity_reducing_path')
  }
})

 test('research and retrain writes stop at the approved 90 percent boundary', () => {
  for (const task of ['weekly-optuna', 'monthly-optuna', 'active8-oof-monthly', 's12-smcvwap-calibration']) {
    for (const pct of [75, 85, 89.999]) assert.equal(classifyStorageAdmission(task, pct).allowed, true)
    assert.equal(classifyStorageAdmission(task, 90).allowed, false)
  }
})
