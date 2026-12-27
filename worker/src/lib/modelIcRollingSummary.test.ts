import { rollingIcAlert, rollingIcMaturity, runModelIcRollingRefresh, summarizeRollingIc } from './controllerDailyWorkflows'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import { classifySchedulerSummary, SCHEDULER_RUN_SUMMARY_MAX_CHARS } from './schedulerRunLogger'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

// 2026-11-26: every champion IC was none since 8/27 and the summary only said `| none`.
// The run completed, so the status stays success (model-ic-rolling is a required daily stage;
// blocked/error would read as overdue / upstream-blocked); the summary carries the signal.
const allNone = summarizeRollingIc({
  n_rows_total: 66_000,
  per_model_ic: {
    LightGBM: { status: 'insufficient_samples', root_cause: 'artifact_identity_mismatch', n_samples: 0 },
    XGBoost: { status: 'insufficient_samples', root_cause: 'artifact_identity_mismatch', n_samples: 0 },
    'LightGBM::challenger': { status: 'insufficient_samples', root_cause: 'prediction_missing', n_samples: 0 },
    DLinear: { status: 'insufficient_samples', n_samples: 0 },
  },
}, '2026-11-25')
const allNoneStatus = classifySchedulerSummary(allNone)
assert(allNoneStatus === 'success', `no computed model keeps the completed run success, got ${allNoneStatus}: ${allNone}`)
assert(allNoneStatus !== 'blocked' && allNoneStatus !== 'error', 'never blocked/error for a completed run')
assert(allNone.includes('computed=0/4 attention=no_model_ic_computed'), `summary flags zero computed models: ${allNone}`)
assert(allNone.includes('root_causes=artifact_identity_mismatch=2,insufficient_samples=1,prediction_missing=1'),
  `summary aggregates root causes (status stands in when root_cause is absent): ${allNone}`)
assert(allNone.includes('LightGBM=artifact_identity_mismatch') && allNone.includes('LightGBM__challenger=prediction_missing'),
  'summary names each uncomputed model with its root cause')
assert(allNone.includes('run_date=2026-11-25 n_rows=66000'), 'summary keeps run_date and row count')
assert(!/status=|blocked/.test(allNone), 'summary carries no status marker')

const partial = summarizeRollingIc({
  n_rows_total: 10,
  per_model_ic: {
    LightGBM: { status: 'computed', root_cause: 'ok', ic: 0.0412, n_samples: 9551 },
    'LightGBM::challenger': { status: 'insufficient_samples', root_cause: 'prediction_missing', n_samples: 0 },
  },
})
assert(classifySchedulerSummary(partial) === 'success', `a computed champion keeps success: ${partial}`)
assert(partial.includes('LightGBM:0.041(9551)') && partial.includes('computed=1/2'), 'computed models stay listed')
assert(!partial.includes('attention='), 'no attention marker once a model is computed')
assert(partial.includes('root_causes=prediction_missing=1') && partial.includes('run_date=latest'), 'partial root causes listed')

// Dual track: with no serving-version IC, previously served versions' diagnostics IC is shown.
const promoted = summarizeRollingIc({
  n_rows_total: 65907,
  per_model_ic: {
    LightGBM: { status: 'insufficient_samples', root_cause: 'artifact_version_mismatch', n_samples: 0, ic_by_version: {
      v20261011204631: { status: 'computed', ic: 0.090463, n_dates: 16, serving_version: false },
      v20261109102955: { status: 'insufficient_samples', ic: null, n_dates: 0, serving_version: true } } },
    iTransformer: { status: 'insufficient_samples', root_cause: 'artifact_version_mismatch', ic_by_version: {
      v20261011204631: { status: 'computed', ic: -0.284516, n_dates: 16, serving_version: false } } },
    DLinear: { status: 'insufficient_samples', root_cause: 'prediction_missing', ic_by_version: {} },
  },
}, '2026-11-25')
assert(classifySchedulerSummary(promoted) === 'success', `prior-version IC keeps success: ${promoted}`)
assert(promoted.includes('| prior_version_ic LightGBM@v20261011204631=0.0905(16d) iTransformer@v20261011204631=-0.2845(16d) |'),
  `prior versions listed, serving version excluded: ${promoted}`)
assert(!promoted.includes('v20261109102955'), 'the uncomputed serving version is not listed as prior IC')
const servingComputed = summarizeRollingIc({ per_model_ic: { LightGBM: { status: 'computed', ic: 0.05, n_samples: 900,
  ic_by_version: { vOld: { status: 'computed', ic: 0.1, n_dates: 12, serving_version: false } } } } })
assert(!servingComputed.includes('prior_version_ic'), 'prior IC appears only when no serving-version IC exists')
assert(summarizeRollingIc({ per_model_ic: { LightGBM: { status: 'computed', n_samples: 1 } } }).includes('LightGBM:na(1)'),
  'a computed entry without a finite ic prints na')

// Controller strings are sanitized: hostile version / model / cause names cannot flip the classifier.
const hostile = ['status=blocked', 'status=error', 'not_sent:x', 'not delivered: x', 'kv=fail', 'kv push failed',
  'promotion_failed', 'failed_validation', 'did not update kv', 'callback expected', 'started (background)', 'x\nstatus=blocked']
const adversarial = summarizeRollingIc({
  n_rows_total: 'status=blocked',
  per_model_ic: Object.fromEntries(hostile.map((name, i) => [name, {
    status: 'insufficient_samples', root_cause: hostile[(i + 1) % hostile.length], n_samples: 'x',
    ic_by_version: Object.fromEntries(hostile.map((version) => [version, { status: 'computed', ic: 0.1, n_dates: 10, serving_version: false }])),
  }])),
}, '2026-11-25')
assert(classifySchedulerSummary(adversarial) === 'success', `hostile names keep success: ${adversarial.slice(0, 400)}`)
assert(!/status=(?!.)|status=b|status=e|kv=fail|not_sent:|not delivered:|promotion_failed|failed_validation|kv push failed|callback expected|\n/.test(adversarial),
  'no classifier marker survives sanitizing')
assert(adversarial.includes('status_blocked@unsafe_token=0.1000(10d)') && adversarial.includes(' unsafe_token=')
  && adversarial.includes('n_rows=na'), `replaced tokens stay visible: ${adversarial.slice(0, 300)}`)
assert(adversarial.includes('status_blocked@not_sent_x=0.1000(10d)'), `characters outside [A-Za-z0-9._@-] become _: ${adversarial.slice(0, 300)}`)

const many = summarizeRollingIc({ per_model_ic: Object.fromEntries(Array.from({ length: 17 }, (_, i) => [`M${i}`, {
  status: 'insufficient_samples', root_cause: 'artifact_version_mismatch', ic_by_version: Object.fromEntries(Array.from({ length: 6 },
    (_, j) => [`v2026110${j}000000`, { status: 'computed', ic: 0.01, n_dates: 10, serving_version: false }])) }])) })
assert(many.includes(' +78_more') && many.length < 4000 && classifySchedulerSummary(many) === 'success',
  `prior list is capped below the run-log summary limit (${many.length})`)

// Tokens that are each safe can form a marker once joined by `=`/`:`; the assembled summary falls
// back to our own counts only.
const combined: Record<string, any> = {
  uncomputed_status_blocked: { status: { status: 'insufficient_samples', root_cause: 'blocked' } },
  uncomputed_status_error: { status: { status: 'insufficient_samples', root_cause: 'error' } },
  uncomputed_kv_fail: { kv: { status: 'insufficient_samples', root_cause: 'fail' } },
  computed_not_sent: { not_sent: { status: 'computed', ic: 0.1, n_samples: 5 } },
}
for (const [label, perModel] of Object.entries(combined)) {
  const summary = summarizeRollingIc({ n_rows_total: 1, per_model_ic: perModel }, '2026-11-25')
  const computedCount = label.startsWith('computed') ? 1 : 0
  assert(classifySchedulerSummary(summary) === 'success', `${label} keeps success: ${summary}`)
  assert(summary === `rolling_ic owner=D1Registry run_date=2026-11-25 n_rows=1 computed=${computedCount}/1`
    + (computedCount ? ' ic_state=ok' : ' attention=no_model_ic_computed ic_state=degraded') + ' summary_tokens_redacted',
  `${label} carries counts only: ${summary}`)
}
const priorStatus = summarizeRollingIc({ per_model_ic: { status: { status: 'insufficient_samples', root_cause: 'x',
  ic_by_version: { blocked: { status: 'computed', ic: 0.1, n_dates: 3, serving_version: false } } } } })
assert(classifySchedulerSummary(priorStatus) === 'success' && priorStatus.includes('status@blocked=0.1000(3d)'),
  `an \`@\` join forms no marker and stays listed: ${priorStatus}`)
assert(summarizeRollingIc({ per_model_ic: {} }, 'status=blocked').includes('run_date=latest'), 'run_date accepts only YYYY-MM-DD')

const longAndMany = summarizeRollingIc({ n_rows_total: 1, per_model_ic: Object.fromEntries(Array.from({ length: 17 }, (_, i) => [
  'M'.repeat(200) + i, { status: 'insufficient_samples', root_cause: 'r'.repeat(300) + i,
    ic_by_version: Object.fromEntries(Array.from({ length: 6 }, (_, j) => ['v'.repeat(150) + j,
      { status: 'computed', ic: -1e-9, n_dates: 1e20, serving_version: false }])) }])) }, '2026-11-25')
assert(longAndMany.length <= SCHEDULER_RUN_SUMMARY_MAX_CHARS && classifySchedulerSummary(longAndMany) === 'success',
  `extreme names stay within the run-log summary limit (${longAndMany.length}): ${longAndMany.slice(0, 200)}`)
const manyCauses = summarizeRollingIc({ per_model_ic: Object.fromEntries(Array.from({ length: 40 }, (_, i) => [`M${i}`,
  { status: 'insufficient_samples', root_cause: `cause_${String(i).padStart(2, '0')}` }])) })
assert(manyCauses.includes('cause_11=1,+28_more') && manyCauses.includes('M23=cause_23 +16_more')
  && classifySchedulerSummary(manyCauses) === 'success', `root_causes and uncomputed lists are capped: ${manyCauses}`)

const empty = summarizeRollingIc({ n_rows_total: 0, per_model_ic: {} })
assert(classifySchedulerSummary(empty) === 'success' && empty.includes('computed=0/0 attention=no_model_ic_computed'),
  'an empty IC response is flagged in the summary')
console.log('modelIcRollingSummary tests passed')

// 12/1 prod shape (OPS-IC-ROLLING-NONE): the core4 roster serves v20261109 with 3 labelled dates; every other
// tracked name is not_serving (dropped from the roster or no selected challenger), so the run is 0/4, not 0/17.
// The maturing wait is bounded (rollingIcMaturity): first serving prediction date 11/20 -> 12/01 is 7 sessions,
// limit min_dates 10 + measured label lag 5.
const coverage = { version: 'v20261109102955', labelled_dates: 3, first_prediction_date: '2026-11-20',
  label_lag_sample: { prediction_date: '2026-11-24', known_date: '2026-12-01' } }
const maturingModel = (dates: number) => ({ status: 'insufficient_dates', root_cause: 'date_coverage_low', n_samples: 1911,
  n_dates: dates, evaluation_contract: { min_dates: 10 }, serving_version_coverage: coverage })
const notServing = (cause: string, extra: Record<string, unknown> = {}) => ({ status: 'not_serving', root_cause: cause,
  gate_root_cause: 'artifact_version_mismatch', n_samples: 0, ...extra })
const dec1 = { n_rows_total: 69253, min_dates: 10, per_model_ic: {
  LightGBM: maturingModel(3), ExtraTrees: maturingModel(3), TabM: maturingModel(3), GNN: maturingModel(3),
  XGBoost: notServing('not_in_serving_roster', { ic_by_version: {
    v20261011204631: { status: 'computed', ic: 0.0703, n_dates: 15, serving_version: false } } }),
  DLinear: notServing('not_in_serving_roster'), 'LightGBM::challenger': notServing('challenger_not_selected'),
} }
const inBound = Object.fromEntries(['LightGBM', 'ExtraTrees', 'TabM', 'GNN'].map((name) => [name, { elapsed: 7, limit: 15 }]))
const dec1Summary = summarizeRollingIc(dec1, '2026-12-01', inBound)
assert(classifySchedulerSummary(dec1Summary) === 'success', `maturing keeps success: ${dec1Summary}`)
assert(dec1Summary.includes('computed=0/4 attention=no_model_ic_computed ic_state=maturing not_serving=3 root_causes=date_coverage_low=4 |'),
  `only serving models count; maturing state and not_serving count are named: ${dec1Summary}`)
assert(dec1Summary.includes('| uncomputed LightGBM=date_coverage_low(3/10d,7/15s) ExtraTrees=date_coverage_low(3/10d,7/15s)'),
  `date and session progress are shown for maturing models: ${dec1Summary}`)
assert(!dec1Summary.includes('XGBoost=') && !dec1Summary.includes('DLinear=') && !dec1Summary.includes('challenger_not_selected'),
  `not_serving names never count as uncomputed: ${dec1Summary}`)
assert(dec1Summary.includes('prior_version_ic XGBoost@v20261011204631=0.0703(15d)'), 'diagnostics prior IC stays listed')

const dec1Alert = rollingIcAlert(dec1, '2026-12-01', inBound)
assert(dec1Alert !== null, 'zero serving IC alerts even while maturing (no more silent success)')
assert(dec1Alert!.signature === 'maturing|ExtraTrees=date_coverage_low,GNN=date_coverage_low,LightGBM=date_coverage_low,TabM=date_coverage_low',
  `signature names state and causes only: ${dec1Alert!.signature}`)
assert(dec1Alert!.message.includes('computed=0/4 ic_state=maturing') && dec1Alert!.message.includes('- LightGBM: date_coverage_low(3/10d,7/15s)'),
  `alert names each serving model: ${dec1Alert!.message}`)
const laterBound = Object.fromEntries(Object.keys(inBound).map((name) => [name, { elapsed: 13, limit: 15 }]))
assert(rollingIcAlert({ ...dec1, per_model_ic: { ...dec1.per_model_ic, LightGBM: maturingModel(9) } }, '2026-12-09', laterBound)!.signature
  === dec1Alert!.signature, 'the daily date and session counts do not open a new alert event')

const zh = schedulerSummaryZh('model-ic-rolling', dec1Summary)
assert(zh !== undefined && zh.includes('serving 模型 0/4 個已計算 IC') && zh.includes('等新版本標籤成熟')
  && zh.includes('LightGBM 標籤天數不足 標籤 3/10 天 已過 7/15 個交易日') && zh.includes('3 個名稱不在 serving roster'),
  `zh summary renders the current shape: ${zh}`)
assert(schedulerSummaryZh('model-ic-rolling', 'rolling_ic owner=D1Registry run_date=2026-11-03 n_rows=80483 | none')?.includes('沒有模型達計算門檻'),
  'the pre-11/26 shape still renders')

// Past its bound (elapsed > min_dates + lag) a maturing wait is degraded and a new alert event.
const overdueBound = { ...inBound, TabM: { elapsed: 16, limit: 15 } }
const overdueSummary = summarizeRollingIc(dec1, '2026-12-11', overdueBound)
assert(overdueSummary.includes('ic_state=degraded') && overdueSummary.includes('TabM=date_coverage_low_overdue(3/10d,16/15s)'),
  `an overdue wait is degraded: ${overdueSummary}`)
assert(rollingIcAlert(dec1, '2026-12-11', overdueBound)!.signature.startsWith('degraded|')
  && rollingIcAlert(dec1, '2026-12-11', overdueBound)!.signature.includes('TabM=date_coverage_low_overdue'), 'overdue opens a new event')
assert(schedulerSummaryZh('model-ic-rolling', overdueSummary)?.includes('TabM 標籤天數不足 標籤 3/10 天 已過 16/15 個交易日，已逾期'),
  'zh names the overdue wait')
// Without the facts to bound it (old controller, no label lag sample), a wait is never silently maturing.
const unbounded = summarizeRollingIc(dec1, '2026-12-01', {})
assert(unbounded.includes('ic_state=degraded') && unbounded.includes('LightGBM=date_coverage_low_unbounded(3/10d)'), unbounded)

// Right after a promotion: the serving version has rows but no known label yet (controller cause), maturing.
const awaiting = { per_model_ic: { LightGBM: { status: 'insufficient_samples', root_cause: 'awaiting_labels_for_serving_version',
  gate_root_cause: 'artifact_version_mismatch', n_samples: 0, n_dates: 0, evaluation_contract: { min_dates: 10 },
  serving_version_coverage: { ...coverage, labelled_dates: 0 } } } }
const awaitingSummary = summarizeRollingIc(awaiting, '2026-11-24', { LightGBM: { elapsed: 2, limit: 15 } })
assert(awaitingSummary.includes('computed=0/1 attention=no_model_ic_computed ic_state=maturing')
  && awaitingSummary.includes('LightGBM=awaiting_labels_for_serving_version(0/10d,2/15s)'), awaitingSummary)
assert(rollingIcAlert(awaiting, '2026-11-24', { LightGBM: { elapsed: 2, limit: 15 } })?.signature
  === 'maturing|LightGBM=awaiting_labels_for_serving_version', 'one maturing alert after a promotion')
assert(schedulerSummaryZh('model-ic-rolling', awaitingSummary)?.includes('LightGBM 新版本標籤未到'), 'zh names the label gap')

// coverage_low (< min_samples with ~600 names a day) is a fault, never maturing.
const coverageLow = { per_model_ic: { LightGBM: { status: 'insufficient_samples', root_cause: 'coverage_low', n_samples: 12,
  serving_version_coverage: coverage, evaluation_contract: { min_dates: 10 } } } }
assert(summarizeRollingIc(coverageLow, '2026-12-01', { LightGBM: { elapsed: 1, limit: 15 } }).includes('ic_state=degraded'),
  'coverage_low is degraded')

// A serving model with a fault cause is degraded and alerts even when another model computed.
const degraded = { per_model_ic: { LightGBM: { status: 'computed', ic: 0.05, n_samples: 900 },
  TabM: { status: 'insufficient_samples', root_cause: 'prediction_missing', n_samples: 0 } } }
const degradedSummary = summarizeRollingIc(degraded, '2026-12-01')
assert(degradedSummary.includes('computed=1/2 ic_state=degraded') && !degradedSummary.includes('attention='), degradedSummary)
assert(rollingIcAlert(degraded, '2026-12-01')?.signature === 'degraded|TabM=prediction_missing', 'a broken serving model alerts')
assert(schedulerSummaryZh('model-ic-rolling', degradedSummary)?.includes('⚠️ 異常（TabM 沒有預測）'), 'zh flags degraded')
// Partly computed while the rest mature inside their bound: no alert. Everything computed: no alert, ic_state=ok.
assert(rollingIcAlert({ per_model_ic: { LightGBM: { status: 'computed', ic: 0.05 }, TabM: maturingModel(4) } }, '2026-12-01',
  { TabM: { elapsed: 8, limit: 15 } }) === null, 'a computed serving model plus maturing ones does not page')
assert(rollingIcAlert({ per_model_ic: { LightGBM: { status: 'computed', ic: 0.05 }, TabM: maturingModel(4) } }, '2026-12-01',
  { TabM: { elapsed: 16, limit: 15 } })?.signature === 'degraded|TabM=date_coverage_low_overdue', 'computed plus overdue pages')
assert(rollingIcAlert({ per_model_ic: { LightGBM: { status: 'computed', ic: 0.05 }, XGBoost: notServing('not_in_serving_roster') } }) === null
  && summarizeRollingIc({ per_model_ic: { LightGBM: { status: 'computed', ic: 0.05, n_samples: 3 } } }).includes('computed=1/1 ic_state=ok'),
  'all serving computed is ok')
// No serving model at all (every name not_serving, or an empty response) is degraded.
assert(rollingIcAlert({ per_model_ic: { XGBoost: notServing('not_in_serving_roster') } })?.signature === 'degraded|', 'no serving model is degraded')
assert(empty.includes('ic_state=degraded'), 'an empty response is degraded')

// rollingIcMaturity counts trading sessions with the holiday calendar (isTwHoliday), never a fixed day count.
const holidays = new Set(['2026-11-26'])
// No put: the TWSE schedule loader stays offline and only holiday:<date> keys count.
const kv = { get: async (key: string) => holidays.has(key.replace('holiday:', '')) ? 'test-holiday' : null } as unknown as KVNamespace
void (async () => {
  const bounds = await rollingIcMaturity(kv, dec1, '2026-12-01')
  // 11/20 (Fri) -> 12/01: 11/23,24,25,27,30,12/1 (11/26 holiday) = 6; lag 11/24 -> 12/01: 11/25,27,30,12/1 = 4.
  assert(JSON.stringify(bounds.LightGBM) === JSON.stringify({ elapsed: 6, limit: 14 }), `sessions use the calendar: ${JSON.stringify(bounds)}`)
  assert(Object.keys(bounds).sort().join(',') === 'ExtraTrees,GNN,LightGBM,TabM', 'only serving maturing models are bounded')
  const noSample = await rollingIcMaturity(kv, { per_model_ic: { LightGBM: { ...maturingModel(3),
    serving_version_coverage: { ...coverage, label_lag_sample: null } } } }, '2026-12-01')
  assert(Object.keys(noSample).length === 0, 'a wait without a label lag sample stays unbounded')
  assert(Object.keys(await rollingIcMaturity(undefined, dec1, '2026-12-01')).length === 0, 'no KV, no bound')

  // P1-4 (HC-05): Exact 2026-12-07..12-10 S9 9-model replay — ExtraTrees has own lag sample (11/27->12/04 = 5 sessions),
  // 8 brand-new names borrow cohort_label_lag_sample with early upper bound peer_lag + 2 (= 7 sessions).
  const noHolidayKv = { get: async () => null } as unknown as KVNamespace
  const peerLagSample = { prediction_date: '2026-11-27', known_date: '2026-12-04', peer_model: 'ExtraTrees' }
  const s9NewNames = ['ALSTM', 'LightGBM_MKT0', 'ExtraTrees_MKT0', 'PatchTST', 'iTransformer', 'TimeXer', 'TabM_MKT9', 'GraphSAGE']
  const s9Payload: { per_model_ic: Record<string, any> } = {
    per_model_ic: {
      ExtraTrees: {
        status: 'insufficient_samples',
        root_cause: 'awaiting_labels_for_serving_version',
        n_samples: 0,
        n_dates: 0,
        evaluation_contract: { min_dates: 10 },
        serving_version_coverage: {
          first_prediction_date: '2026-12-07',
          labelled_dates: 0,
          label_lag_sample: { prediction_date: '2026-11-27', known_date: '2026-12-04' },
          cohort_label_lag_sample: null,
          label_lag_sample_source: 'self',
        },
      },
      ...Object.fromEntries(s9NewNames.map((name) => [name, {
        status: 'insufficient_samples',
        root_cause: 'awaiting_labels_for_serving_version',
        n_samples: 0,
        n_dates: 0,
        evaluation_contract: { min_dates: 10 },
        serving_version_coverage: {
          first_prediction_date: '2026-12-07',
          labelled_dates: 0,
          label_lag_sample: null,
          cohort_label_lag_sample: peerLagSample,
          label_lag_sample_source: 'cohort_peer',
        },
      }])),
    },
  }
  const s9BoundsDec10 = await rollingIcMaturity(noHolidayKv, s9Payload, '2026-12-10')
  assert(JSON.stringify(s9BoundsDec10.ExtraTrees) === JSON.stringify({ elapsed: 3, limit: 15 }),
    `ExtraTrees uses own lag (min_dates=10 + lag=5): ${JSON.stringify(s9BoundsDec10.ExtraTrees)}`)
  for (const name of s9NewNames) {
    assert(JSON.stringify(s9BoundsDec10[name]) === JSON.stringify({ elapsed: 3, limit: 7, source: 'cohort_peer' }),
      `${name} borrows peer lag with early bound peer_lag+2: ${JSON.stringify(s9BoundsDec10[name])}`)
  }
  const s9SummaryDec10 = summarizeRollingIc(s9Payload, '2026-12-10', s9BoundsDec10)
  assert(s9SummaryDec10.includes('computed=0/9 attention=no_model_ic_computed ic_state=maturing')
    && !s9SummaryDec10.includes('_unbounded')
    && !s9SummaryDec10.includes('_overdue')
    && s9SummaryDec10.includes('ALSTM=awaiting_labels_for_serving_version(0/10d,3/7s)')
    && s9SummaryDec10.includes('ExtraTrees=awaiting_labels_for_serving_version(0/10d,3/15s)'),
    `12/10 S9 replay must be maturing with 0 unbounded: ${s9SummaryDec10}`)
  assert(rollingIcAlert(s9Payload, '2026-12-10', s9BoundsDec10)?.signature.startsWith('maturing|'),
    '12/10 S9 alert stays maturing')
  // schedulerSummaryZh RESIDUE guard rejects underscored tokens like *_MKT0 (frontend falls back to humanJobSummary);
  // verify Zh rendering on peer-bounded non-underscored S9 names (ExtraTrees + ALSTM + PatchTST).
  const s9ZhPayload = {
    per_model_ic: {
      ExtraTrees: s9Payload.per_model_ic.ExtraTrees,
      ALSTM: s9Payload.per_model_ic.ALSTM,
      PatchTST: s9Payload.per_model_ic.PatchTST,
    },
  }
  const s9ZhBoundsDec10 = await rollingIcMaturity(noHolidayKv, s9ZhPayload, '2026-12-10')
  const s9ZhDec10 = schedulerSummaryZh('model-ic-rolling', summarizeRollingIc(s9ZhPayload, '2026-12-10', s9ZhBoundsDec10))
  assert(s9ZhDec10 !== undefined && s9ZhDec10.includes('等新版本標籤成熟')
    && s9ZhDec10.includes('ALSTM 新版本標籤未到 標籤 0/10 天 已過 3/7 個交易日'),
    `zh summary renders S9 peer-bounded maturing cleanly: ${s9ZhDec10}`)

  // P1-4 early upper bound: on 2026-12-17 (8 trading sessions since 12/07), 0-label peer-borrowed models exceed limit=7
  // and flip to overdue/degraded instead of waiting until session 16. ExtraTrees (own sample, limit=15) stays maturing.
  const s9BoundsDec17 = await rollingIcMaturity(noHolidayKv, s9Payload, '2026-12-17')
  assert(s9BoundsDec17.ALSTM?.elapsed === 8 && s9BoundsDec17.ALSTM?.limit === 7,
    `session 8 exceeds peer early bound 7: ${JSON.stringify(s9BoundsDec17.ALSTM)}`)
  const s9SummaryDec17 = summarizeRollingIc(s9Payload, '2026-12-17', s9BoundsDec17)
  assert(s9SummaryDec17.includes('ic_state=degraded')
    && s9SummaryDec17.includes('ALSTM=awaiting_labels_for_serving_version_overdue(0/10d,8/7s)')
    && s9SummaryDec17.includes('ExtraTrees=awaiting_labels_for_serving_version(0/10d,8/15s)'),
    `broken verifier surfaces on session 8 via early bound: ${s9SummaryDec17}`)
  assert(rollingIcAlert(s9Payload, '2026-12-17', s9BoundsDec17)?.signature.startsWith('degraded|'),
    'early overdue opens degraded alert')

  // P1-4 backward compatibility: old controller payload (no cohort_label_lag_sample key) stays unbounded -> degraded.
  const oldControllerPayload = {
    per_model_ic: {
      ALSTM: {
        status: 'insufficient_samples',
        root_cause: 'awaiting_labels_for_serving_version',
        n_samples: 0,
        n_dates: 0,
        evaluation_contract: { min_dates: 10 },
        serving_version_coverage: { first_prediction_date: '2026-12-07', labelled_dates: 0, label_lag_sample: null },
      },
    },
  }
  const oldBounds = await rollingIcMaturity(noHolidayKv, oldControllerPayload, '2026-12-10')
  assert(Object.keys(oldBounds).length === 0, 'missing cohort_label_lag_sample stays unbounded')
  assert(summarizeRollingIc(oldControllerPayload, '2026-12-10', oldBounds).includes('ALSTM=awaiting_labels_for_serving_version_unbounded(0/10d)'),
    'old controller payload without cohort peer lag still surfaces _unbounded')

  // P1-4 precedence: own label_lag_sample always wins over cohort_label_lag_sample.
  const bothSamples = await rollingIcMaturity(noHolidayKv, {
    per_model_ic: {
      ExtraTrees: {
        status: 'insufficient_samples',
        root_cause: 'awaiting_labels_for_serving_version',
        n_samples: 0,
        n_dates: 0,
        evaluation_contract: { min_dates: 10 },
        serving_version_coverage: {
          first_prediction_date: '2026-12-07',
          labelled_dates: 0,
          label_lag_sample: { prediction_date: '2026-11-30', known_date: '2026-12-04' }, // lag=4 -> limit=14
          cohort_label_lag_sample: { prediction_date: '2026-11-27', known_date: '2026-12-04', peer_model: 'LightGBM' },
        },
      },
    },
  }, '2026-12-10')
  assert(JSON.stringify(bothSamples.ExtraTrees) === JSON.stringify({ elapsed: 3, limit: 14 }),
    `own label_lag_sample must take precedence over peer: ${JSON.stringify(bothSamples.ExtraTrees)}`)

  // Card #219 T2: daily_ic_persist summary token (`daily_ic=<n>` / `daily_ic=not_saved`), still classified as success
  // and cleanly rendered by schedulerSummaryZh.
  const persistedOk = summarizeRollingIc({
    ...dec1,
    daily_ic_persist: { status: 'ok', rows: 19, error: null },
  }, '2026-12-23', inBound)
  assert(classifySchedulerSummary(persistedOk) === 'success', `daily_ic=<n> keeps success: ${persistedOk}`)
  assert(persistedOk.includes('daily_ic=19'), `summary includes daily_ic=<n>: ${persistedOk}`)
  const persistedOkZh = schedulerSummaryZh('model-ic-rolling', persistedOk)
  assert(persistedOkZh !== undefined && persistedOkZh.includes('每日 IC 寫入 19 列'),
    `zh summary renders daily_ic=<n>: ${persistedOkZh}`)

  const persistedZero = summarizeRollingIc({
    ...dec1,
    daily_ic_persist: { status: 'ok', rows: 0, error: null },
  }, '2026-12-23', inBound)
  assert(classifySchedulerSummary(persistedZero) === 'success' && persistedZero.includes('daily_ic=0'),
    `daily_ic=0 keeps success: ${persistedZero}`)

  const persistedFailed = summarizeRollingIc({
    ...dec1,
    daily_ic_persist: { status: 'failed', rows: 0, error: 'RuntimeError: D1 DB is overloaded' },
  }, '2026-12-23', inBound)
  assert(classifySchedulerSummary(persistedFailed) === 'success',
    `daily_ic=not_saved MUST still classify as success: ${persistedFailed}`)
  assert(persistedFailed.includes('daily_ic=not_saved'),
    `summary flags failed persist as daily_ic=not_saved: ${persistedFailed}`)
  const persistedFailedZh = schedulerSummaryZh('model-ic-rolling', persistedFailed)
  assert(persistedFailedZh !== undefined && persistedFailedZh.includes('每日 IC 未寫入'),
    `zh summary renders daily_ic=not_saved: ${persistedFailedZh}`)

  // The nightly step is the only caller that asks the controller to store daily IC; without the flag nothing is written.
  const originalFetch = globalThis.fetch
  let sent: any = null
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    sent = JSON.parse(String(init?.body))
    return new Response(JSON.stringify({ n_rows_total: 3, daily_ic_persist: { status: 'ok', rows: 3, error: null },
      per_model_ic: { LightGBM: { status: 'computed', ic: 0.05, n_samples: 3 } } }), { status: 200 })
  }) as typeof fetch
  try {
    const refreshed = await runModelIcRollingRefresh({ ML_CONTROLLER_URL: 'https://controller.test', KV: noHolidayKv } as any, '2026-12-23')
    assert(sent?.persist_daily_ic === true && sent?.append_history === false, `nightly request stores daily IC: ${JSON.stringify(sent)}`)
    assert(String(refreshed).includes('daily_ic=3'), `nightly summary carries the stored count: ${refreshed}`)
  } finally {
    globalThis.fetch = originalFetch
  }

  console.log('modelIcRollingSummary serving-scope tests passed')
})().catch((error) => {
  console.error(error)
  process.exit(1)
})
