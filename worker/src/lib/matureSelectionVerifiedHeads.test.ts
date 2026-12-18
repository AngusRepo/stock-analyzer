import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  PERMANENT_BLOCKED_MIN_AGE_DAYS,
  PERMANENT_BLOCKED_RECHECK_DAYS,
  inspectMatureSelectionEvidenceGaps,
  mergeTargetedInspection,
} from './matureSelectionEvidenceRecovery'

const KEY = 'mature-selection-evidence:verified-heads:v1'
const HEADS = Array.from({ length: 10 }, (_, index) => ({
  signal_date: `2026-07-${String(index + 10).padStart(2, '0')}`,
  run_id: `screener-${index}`,
}))

class FakeD1 {
  scanned: string[][] = []
  gaps = new Set<string>()
  blockedMatrix = new Set<string>()
  heads = HEADS
  matureDate = '2026-07-19'
  failOnCall = 0
  prepare(sql: string) {
    const normalized = sql.replace(/\s+/g, ' ')
    let args: unknown[] = []
    const statement = {
      bind: (...values: unknown[]) => { args = values; return statement },
      first: async () => {
        if (normalized.includes('FROM market_trading_sessions')) return { session_date: '2026-07-29' }
        if (normalized.includes('FROM canonical_run_heads')) return { signal_date: this.matureDate }
        throw new Error(`unexpected first: ${normalized}`)
      },
      all: async () => {
        if (normalized.includes('FROM canonical_run_heads')) return { results: this.heads }
        if (normalized.includes('WITH target_heads(signal_date, producer_run_id)')) {
          const pairs: Array<[string, string]> = []
          const heads = (args.length - 11) / 2 // eleven contract binds follow the head pairs
          for (let index = 0; index < heads; index += 1) pairs.push([String(args[index * 2]), String(args[index * 2 + 1])])
          this.scanned.push(pairs.map(([date]) => date))
          if (this.failOnCall && this.scanned.length === this.failOnCall) throw new Error('boom')
          return {
            results: pairs.map(([date, run]) => {
              const labels = this.gaps.has(date) ? 99 : 100
              const matrixRows = this.blockedMatrix.has(date) ? 0 : 2500
              return {
                signal_date: date, producer_run_id: run, reference_rows: 100, identity_rows: 100,
                matrix_rows: matrixRows, expected_matrix_rows: 2500, persisted_matrix_rows: matrixRows,
                horizon_rows: 100, horizon_unavailable_rows: 0, label_rows: labels, label_unavailable_rows: 0,
              }
            }),
          }
        }
        throw new Error(`unexpected all: ${normalized}`)
      },
    }
    return statement
  }
}

class FakeKV {
  store = new Map<string, string>()
  puts = 0
  failGet = false
  failPut = false
  async get(key: string, type?: string) {
    if (this.failGet) throw new Error('kv get down')
    const value = this.store.get(key)
    return value == null ? null : type === 'json' ? JSON.parse(value) : value
  }
  async put(key: string, value: string) {
    this.puts += 1
    if (this.failPut) throw new Error('kv put 429')
    this.store.set(key, value)
  }
  heads(): Record<string, string> { return JSON.parse(this.store.get(KEY) ?? '{"heads":{}}').heads }
  blockedHeads(): Record<string, { marked_at: string; rechecked_at: string; gap: { signalDate: string; blockers: string[] } }> {
    return JSON.parse(this.store.get(KEY) ?? '{}').blocked_heads ?? {}
  }
}

const envFor = (db: FakeD1, kv?: FakeKV): any => ({ DB: db, KV: kv, MULTI_D1_ACTIVE_DOMAINS: '' })
const scannedDates = (db: FakeD1) => db.scanned.flat()

test('first inspection scans every head and remembers only complete ones', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.gaps.add('2026-07-19')
  const result = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.equal(result.inspectedDates, 10)
  assert.equal(result.scannedDates, 10)
  assert.deepEqual(result.gaps.map((gap) => gap.signalDate), ['2026-07-19'])
  assert.equal(Object.keys(kv.heads()).length, 9)
  assert.ok(!('2026-07-19|screener-9' in kv.heads()))
  assert.equal(kv.puts, 2)
})

test('later inspections scan unverified heads plus one rolling page of the oldest verifications', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.gaps.add('2026-07-19')
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  db.scanned = []
  const result = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.equal(result.inspectedDates, 10)
  assert.equal(result.scannedDates, 9)
  // 2026-07-18 was verified last (second page), so it is the one head skipped.
  assert.deepEqual(scannedDates(db).sort(), HEADS.map((head) => head.signal_date).filter((date) => date !== '2026-07-18'))
  assert.deepEqual(result.gaps.map((gap) => gap.signalDate), ['2026-07-19'])
})

test('a verified head that regresses is reported and forgotten', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  db.gaps.add('2026-07-10')
  const result = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.deepEqual(result.gaps.map((gap) => gap.signalDate), ['2026-07-10'])
  assert.ok(!('2026-07-10|screener-0' in kv.heads()))
})

test('a page that fails keeps the verifications of earlier pages', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.failOnCall = 2
  await assert.rejects(inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 }), /boom/)
  assert.deepEqual(Object.keys(kv.heads()).sort(), HEADS.slice(0, 8).map((head) => `${head.signal_date}|${head.run_id}`))
})

test('another contract version, dropped heads and a missing KV fall back safely', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  kv.store.set(KEY, JSON.stringify({ contract: 'old', heads: Object.fromEntries(HEADS.map((head) => [`${head.signal_date}|${head.run_id}`, '2026-01-01T00:00:00.000Z'])) }))
  assert.equal((await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })).scannedDates, 10)
  db.heads = HEADS.slice(2)
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.ok(!('2026-07-10|screener-0' in kv.heads()))
  const plain = new FakeD1()
  assert.equal((await inspectMatureSelectionEvidenceGaps(envFor(plain), '2026-07-30', { pagePauseMs: 0 })).scannedDates, 10)
  assert.equal((await inspectMatureSelectionEvidenceGaps(envFor(plain), '2026-07-30', { pagePauseMs: 0 })).scannedDates, 10)
})

test('unverified heads are scanned before the recheck page', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.gaps.add('2026-07-19')
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  db.scanned = []
  const result = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.equal(db.scanned[0][0], '2026-07-19')
  assert.deepEqual(result.gaps.map((gap) => gap.signalDate), ['2026-07-19'])
})

test('KV failures fall back to a full scan and never fail the inspection', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  kv.failGet = true
  db.gaps.add('2026-07-11')
  const unread = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.equal(unread.scannedDates, 10)
  assert.equal(kv.puts, 0)
  kv.failGet = false; kv.failPut = true
  const unsaved = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.equal(unsaved.scannedDates, 10)
  assert.deepEqual(unsaved.gaps.map((gap) => gap.signalDate), ['2026-07-11'])
  assert.equal(kv.puts, 1) // stops writing after the first failure
})

test('a historical replay keeps markers newer than its window', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  db.matureDate = '2026-07-14'; db.heads = HEADS.slice(0, 5)
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  assert.equal(Object.keys(kv.heads()).length, 10)
})

test('a scoped inspection pages only the given heads and keeps the other markers', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.gaps.add('2026-07-12'); db.gaps.add('2026-07-19')
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', { pagePauseMs: 0 })
  db.scanned = []
  db.gaps.delete('2026-07-12') // recovered; 2026-07-19 is still a gap but not targeted
  const result = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-07-30', {
    pagePauseMs: 0,
    heads: [{ signalDate: '2026-07-12', producerRunId: 'screener-2' }],
  })
  assert.deepEqual(db.scanned, [['2026-07-12']])
  assert.equal(result.inspectedDates, 10)
  assert.equal(result.scannedDates, 1)
  assert.deepEqual(result.gaps, [])
  assert.equal(Object.keys(kv.heads()).length, 9) // eight from the first pass plus the recovered head
  assert.ok('2026-07-12|screener-2' in kv.heads())
  assert.ok(!('2026-07-19|screener-9' in kv.heads()))
})

test('merging a targeted after-check replaces only the targeted gaps', () => {
  const gap = (signalDate: string, blockers: string[]) => ({
    signalDate, producerRunId: `run-${signalDate}`, referenceRows: 10, identityRows: 10, matrixRows: 100, expectedMatrixRows: 100,
    persistedMatrixRows: 100, horizonRows: 10, horizonUnavailableRows: 0, labelRows: 9, labelUnavailableRows: 0, blockers,
  })
  const before = { matureSignalDate: '2026-07-19', inspectedDates: 10, scannedDates: 10, gaps: [gap('2026-07-10', ['a']), gap('2026-07-12', ['b']), gap('2026-07-19', ['c'])] }
  const targeted = new Set(['2026-07-12|run-2026-07-12', '2026-07-19|run-2026-07-19'])
  const after = mergeTargetedInspection(before, targeted, { matureSignalDate: '2026-07-19', inspectedDates: 10, scannedDates: 2, gaps: [gap('2026-07-19', ['still'])] })
  assert.deepEqual(after.gaps.map((row) => [row.signalDate, row.blockers]), [['2026-07-10', ['a']], ['2026-07-19', ['still']]])
  assert.equal(after.scannedDates, 2)
  assert.equal(after.inspectedDates, 10)
  assert.equal(mergeTargetedInspection(before, targeted, null), before)
})

test('permanent blocked head policy: skips >30d unrecoverable heads while preserving gaps, never skips young or recoverable heads', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.matureDate = '2026-08-20'
  db.heads = [
    { signal_date: '2026-06-01', run_id: 'old-blocked' },       // age 80d (> 30d), unrecoverable -> permanent blocked
    { signal_date: '2026-06-02', run_id: 'old-recoverable' },   // age 79d (> 30d), recoverable -> NEVER marked permanent
    { signal_date: '2026-08-10', run_id: 'young-blocked' },     // age 10d (<= 30d), unrecoverable -> NEVER marked permanent
    { signal_date: '2026-08-19', run_id: 'healthy-1' },
  ]
  db.blockedMatrix.add('2026-06-01')
  db.gaps.add('2026-06-02')
  db.blockedMatrix.add('2026-08-10')
  const t0 = Date.parse('2026-08-25T14:00:00.000Z')

  // First pass scans all 4 heads; marks only 2026-06-01 as permanent blocked.
  const pass1 = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: t0 })
  assert.equal(pass1.scannedDates, 4)
  assert.deepEqual(pass1.gaps.map((g) => g.signalDate), ['2026-06-01', '2026-06-02', '2026-08-10'])
  assert.deepEqual(Object.keys(kv.blockedHeads()), ['2026-06-01|old-blocked'])
  assert.equal(PERMANENT_BLOCKED_MIN_AGE_DAYS, 30)

  // Second pass (next night): 2026-06-01 is skipped from D1 scan, while young-blocked & old-recoverable are STILL scanned,
  // AND 2026-06-01 stays present in result.gaps so blocked= summaries and closure audits stay accurate!
  db.scanned = []
  const t1 = t0 + 86_400_000
  const pass2 = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: t1 })
  assert.ok(!scannedDates(db).includes('2026-06-01'), 'permanent blocked head must be skipped on next night')
  assert.ok(scannedDates(db).includes('2026-06-02'), 'old recoverable gap must never be skipped')
  assert.ok(scannedDates(db).includes('2026-08-10'), 'young blocked head (<= 30d) must never be skipped')
  assert.equal(pass2.scannedDates, 3)
  assert.deepEqual(pass2.gaps.map((g) => g.signalDate), ['2026-06-01', '2026-06-02', '2026-08-10'])
  assert.deepEqual(pass2.gaps[0].blockers, ['canonical_strategy_matrix_incomplete'])
})

test('permanent blocked head unblock conditions: 14d TTL re-probe, run_id rotation, contract bump, and explicit scoped inspection', async () => {
  const db = new FakeD1(); const kv = new FakeKV()
  db.matureDate = '2026-08-20'
  db.heads = [
    { signal_date: '2026-06-01', run_id: 'old-blocked' },
    { signal_date: '2026-08-19', run_id: 'healthy-1' },
  ]
  db.blockedMatrix.add('2026-06-01')
  const t0 = Date.parse('2026-08-25T14:00:00.000Z')
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: t0 })
  assert.ok('2026-06-01|old-blocked' in kv.blockedHeads())

  // Unblock 1: After PERMANENT_BLOCKED_RECHECK_DAYS (14d), head is re-probed; if repaired in place, marker clears and promotes to verified.
  db.scanned = []
  db.blockedMatrix.delete('2026-06-01')
  const tDue = t0 + PERMANENT_BLOCKED_RECHECK_DAYS * 86_400_000
  const reprobed = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: tDue })
  assert.ok(scannedDates(db).includes('2026-06-01'), 'due permanent blocked head must be re-probed after TTL')
  assert.deepEqual(reprobed.gaps, [])
  assert.ok(!('2026-06-01|old-blocked' in kv.blockedHeads()))
  assert.ok('2026-06-01|old-blocked' in kv.heads())

  // Re-mark as permanently blocked for unblock tests 2–4.
  db.blockedMatrix.add('2026-06-01')
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: tDue })
  assert.ok('2026-06-01|old-blocked' in kv.blockedHeads())

  // Unblock 2: Canonical run_id rotation immediately scans the new run_id and prunes the old marker.
  db.scanned = []
  db.blockedMatrix.delete('2026-06-01')
  db.heads = [
    { signal_date: '2026-06-01', run_id: 'old-blocked-rerun-v2' },
    { signal_date: '2026-08-19', run_id: 'healthy-1' },
  ]
  const rotated = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: tDue + 1000 })
  assert.ok(scannedDates(db).includes('2026-06-01'), 'rotated run_id must bypass old blocked marker')
  assert.deepEqual(rotated.gaps, [])
  assert.ok(!('2026-06-01|old-blocked' in kv.blockedHeads()))
  assert.ok('2026-06-01|old-blocked-rerun-v2' in kv.heads())

  // Unblock 3: Explicit scoped inspection (options.heads) always scans and unblocks a repaired head immediately.
  db.blockedMatrix.add('2026-06-01')
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: tDue + 2000 })
  assert.ok('2026-06-01|old-blocked-rerun-v2' in kv.blockedHeads())
  db.scanned = []
  db.blockedMatrix.delete('2026-06-01')
  const scoped = await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', {
    pagePauseMs: 0,
    nowMs: tDue + 3000,
    heads: [{ signalDate: '2026-06-01', producerRunId: 'old-blocked-rerun-v2' }],
  })
  assert.deepEqual(db.scanned, [['2026-06-01']])
  assert.deepEqual(scoped.gaps, [])
  assert.ok(!('2026-06-01|old-blocked-rerun-v2' in kv.blockedHeads()))
  assert.ok('2026-06-01|old-blocked-rerun-v2' in kv.heads())

  // Defensive guard: a tampered KV blocked_heads entry containing a recoverable gap is rejected and re-scanned.
  const raw = JSON.parse(kv.store.get(KEY)!)
  delete raw.heads['2026-06-01|old-blocked-rerun-v2']
  raw.blocked_heads = {
    '2026-06-01|old-blocked-rerun-v2': {
      marked_at: new Date(tDue).toISOString(),
      rechecked_at: new Date(tDue).toISOString(),
      gap: {
        signalDate: '2026-06-01', producerRunId: 'old-blocked-rerun-v2',
        referenceRows: 100, identityRows: 100, matrixRows: 2500, expectedMatrixRows: 2500, persistedMatrixRows: 2500,
        horizonRows: 100, horizonUnavailableRows: 0, labelRows: 99, labelUnavailableRows: 0,
        blockers: ['canonical_labels_incomplete'],
      },
    },
  }
  kv.store.set(KEY, JSON.stringify(raw))
  db.scanned = []
  await inspectMatureSelectionEvidenceGaps(envFor(db, kv), '2026-08-25', { pagePauseMs: 0, nowMs: tDue + 4000 })
  assert.ok(scannedDates(db).includes('2026-06-01'), 'recoverable gap in blocked_heads must never be trusted')
})
