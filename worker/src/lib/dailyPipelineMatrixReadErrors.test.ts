import assert from 'node:assert/strict'
import test from 'node:test'
import { buildDailyPipelineSummaries } from '../routes/other'

// 流程頁策略段：matrix 相關 learning 讀取失敗時要回 read_failed＋錯誤摘要，不能假裝成 legacy_fallback；
// raw matrix rows 讀不到時不得當 canonical（否則每個策略都顯示 0 命中）。
const RUN = 'screener-v2-test'
type Fail = 'none' | 'matrix_run' | 'reference_count' | 'raw_matrix_rows'

function answer(sql: string): any {
  if (sql.includes('FROM screener_funnel_runs') && sql.includes("status = 'success'")) {
    return { run_id: RUN, date: '2026-11-27', status: 'success', universe_count: 3, candidate_count: 3, final_count: 2, emerging_count: 0, metadata: '{}', created_at: '2026-11-27 23:00:00' }
  }
  if (sql.includes('FROM screener_funnel_runs')) return { run_id: RUN, status: 'success', created_at: '2026-11-27 23:00:00' }
  if (sql.includes('FROM strategy_label_matrix_runs_v4') && sql.includes('reference_candidate_count')) {
    return { status: 'ready', reference_candidate_count: 3, expected_cell_count: 6, persisted_cell_count: 6 }
  }
  if (sql.includes('FROM selection_reference_snapshots_v1')) return { candidate_count: 3 }
  if (sql.includes('FROM strategy_label_matrix_v4')) return [{ symbol: '1101', strategy_id: 's1' }, { symbol: '2330', strategy_id: 's1' }]
  if (sql.includes('FROM strategy_spec_registry')) return [{ strategy_id: 's1', name: 'S1' }]
  return []
}

function isRead(sql: string, read: Fail): boolean {
  if (read === 'matrix_run') return sql.includes('FROM strategy_label_matrix_runs_v4') && sql.includes('reference_candidate_count') && !sql.includes('FROM strategy_label_matrix_v4')
  if (read === 'reference_count') return sql.includes('FROM selection_reference_snapshots_v1')
  if (read === 'raw_matrix_rows') return sql.includes('FROM strategy_label_matrix_v4')
  return false
}

function fakeDb(fail: Fail) {
  const run = async (sql: string, kind: 'first' | 'all') => {
    if (isRead(sql, fail)) throw new Error('D1_ERROR: simulated')
    const value = answer(sql)
    return kind === 'first' ? (Array.isArray(value) ? value[0] ?? null : value) : { results: Array.isArray(value) ? value : [value] }
  }
  return {
    prepare: (sql: string) => {
      const stmt: any = { bind: () => stmt, first: () => run(sql, 'first'), all: () => run(sql, 'all') }
      return stmt
    },
  } as any
}

async function summaryWith(fail: Fail) {
  const warn = console.warn
  console.warn = () => {}
  try {
    const out = await buildDailyPipelineSummaries(fakeDb('none'), fakeDb('none'), fakeDb(fail), '2026-11-27', null, null)
    return out.strategy_summary
  } finally {
    console.warn = warn
  }
}

test('matrix reads succeed: canonical_v4 with no read errors', async () => {
  const summary = await summaryWith('none')
  assert.equal(summary.raw_matrix_status, 'canonical_v4')
  assert.deepEqual(summary.raw_matrix_read_errors, [])
  assert.equal(summary.candidate_count, 3)
})

for (const read of ['matrix_run', 'reference_count', 'raw_matrix_rows'] as const) {
  test(`${read} read failure is reported as read_failed, not legacy_fallback`, async () => {
    const summary = await summaryWith(read)
    assert.equal(summary.raw_matrix_status, 'read_failed')
    assert.equal(summary.raw_matrix_read_errors.length, 1)
    assert.match(summary.raw_matrix_read_errors[0], new RegExp(`^${read}: D1_ERROR: simulated`))
  })
}
