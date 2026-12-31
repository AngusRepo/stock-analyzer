#!/usr/bin/env node
/** Builds the StockVision dashboards.
 *   node build.mjs --mode live     → ../dashboards/*.json            (queries the monitoring Worker)
 *   node build.mjs --mode fixture  → ../dashboards/fixture/*.json    (the same panels over fixtures/*.json and mock.mjs)
 *   node build.mjs --check         → fails unless both modes differ only in where a query reads from
 *   node build.mjs --mode preview --out <dir>  → <dir>/<uid>-v4.json (the four desktop pages for the preview folder)
 *   node build.mjs --mode preview5 --out <dir> → <dir>/<uid>-v5.json (the v5 redesign, dashboard_rethink_v5.md)
 *   node build.mjs --mode preview5live --out <dir> → <dir>/<uid>-v5live.json (v5 ② ④ over the live monitoring Worker)
 *   node build.mjs --mode preview6live --out <dir> → <dir>/<uid>-v6live.json (v6 ① ② ④; routes not deployed yet over mock.mjs)
 * Fixtures and dag.json come from dump-fixtures.mts and export-dag.mts. A panel reading a Worker route this checkout
 * does not serve (or a source not wired yet) is planned: the fixture build draws it over mock.mjs, the live build leaves it out. */
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { ERROR_FALLBACK, WATCHERS, chainCanvas, channelStripCanvas, channelStripPivot, wideChainElements, CHAIN_PIVOT, DOTS_PIVOT, laneCanvas, laneSlots, readinessCanvas, readinessPivot, SHORT_LABELS, slowPivot } from './canvas.mjs'
import { ALERT_KIND, BIGQUERY_DS, C, CF_DS, COOL, STATUS, TONE, GCP_DS, KPI_KEY, N, NO_SOURCE, READINESS_VOCAB, S, STATUS_LABELS_JSONATA, T, dashboard, donut, gauges, gp, grid, hbars, heatmap, kpi, lcd,
  cloudflareGet, cloudflareQuery, lit, marked, querySource, spark, stackedBars, states, statusMappings, table, th } from './lib.mjs'
import { mockResponses } from './mock.mjs'
import { rawErrorHits } from './rawErrors.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const json = (file) => JSON.parse(readFileSync(join(here, file), 'utf8'))
const dag = json('dag.json')
const DAY_MS = 86_400_000
/** Every date in a response moved by whole days; timestamps keep their time of day. */
const shiftDates = (value, days) => (days ? JSON.parse(JSON.stringify(value).replace(/\d{4}-[01]\d-[0-3]\d/g,
  (d) => new Date(Date.parse(`${d}T00:00:00Z`) + days * DAY_MS).toISOString().slice(0, 10))) : value)
/** Fixtures are build output (dump-fixtures.mts), so only the fixture, preview and --check builds need them. `at`: move
 * the fixture evening forward by whole days to the last one before `at`, for pages on relative time. */
function loadFixtures(at) {
  const index = json('fixtures/index.json')
  const days = at ? Math.max(0, Math.floor((at - Date.parse(index.now)) / DAY_MS)) : 0
  const now = new Date(Date.parse(index.now) + days * DAY_MS).toISOString()
  const mock = mockResponses(now)
  return { now: Date.parse(now), demo: new Set(Object.keys(mock)),
    responses: { ...Object.fromEntries(Object.entries(index.files).map(([path, file]) => [path, shiftDates(json(`fixtures/${file}`), days)])), ...mock } }
}
/** Routes the monitoring Worker in this checkout serves. */
const LIVE_ROUTES = new Set([...readFileSync(join(here, '../../../worker/src/monitoring/index.ts'), 'utf8').matchAll(/^\s*'(\/v1\/[^']+)':/gm)].map((m) => m[1]))

const STATE = '/v1/chain/state'
const ALERTS = '/v1/chain/alerts'
/** An alert row's chain: rows carry chain_id once the Worker judges all four chains; until then only the response does. */
const ROW_CHAIN = 'chain_id ? chain_id : $$.chain_id'
const TIMELINE = '/v1/chain/timeline?days=14'
const HISTORY = '/v1/chain/history?days=14'
const READINESS = '/v1/data-readiness'
const CAPACITY = '/v1/capacity'
const CLOCKS = '/v1/evidence-clocks'
const NAV = '/v1/paper/nav?days=90'
const ROSTER = '/v1/models/roster'
const OPB = '/v1/opb?days=60'
const FAILURE_CLASSES = '/v1/chain/failure-classes?days=14'
const KV_DRIFT = '/v1/kv-drift'

/** The other chains, with the panel's long names shortened to fit a node. */
const OTHER = Object.fromEntries(Object.entries(dag.other_chains).map(([id, chain]) => [id, { ...chain,
  stages: Object.fromEntries(Object.entries(chain.stages).map(([stageId, stage]) => [stageId, { ...stage, label: SHORT_LABELS[stageId] ?? stage.label }])) }]))
/** The three small chains draw nodes of one size: grid columns per slot (weekly's 10 slots fill 16 columns; daily is 24 / 13). */
const COLS_PER_SLOT = 1.6
function lanePanel(title, id, x, y, w, h, q) {
  const slots = w / COLS_PER_SLOT
  if (slots < laneSlots(OTHER[id])) throw new Error(`${id} needs ${laneSlots(OTHER[id])} slots, ${w} columns give ${slots}`)
  return laneCanvas(title, q(`${STATE}?chain=${id}`, { root: CHAIN_PIVOT }), OTHER[id], x, y, w, h, slots)
}
const CHAIN_NAMES = lit({ daily_readiness: '每日', intraday_guard: '盤中', weekly_research: '每週', monthly_artifact: '每月' })
/** Stage names (every chain) for responses that carry only stage_id. */
const NAMES = lit(Object.fromEntries([...dag.catalog, ...Object.values(OTHER).flatMap((chain) => Object.entries(chain.stages).map(([id, stage]) => ({ id, label: stage.label })))]
  .map((stage) => [stage.id, stage.label])))
/** Every daily stage in Canvas order: phase by phase, the lane left to right, then the side row. A parent the Canvas shows
 * as its sub-stages (FinLab, Pipeline) sits just before them; a stage the Canvas leaves out (ML Predict) follows the catalog
 * stage before it, after that stage's sub-stages. The status history uses this order. */
const CANVAS_ORDER = (() => {
  const places = new Map()
  dag.phases.forEach((phase, index) => [...phase.main, ...phase.side].forEach((id) => places.set(id, { pos: places.size, phase: index })))
  const children = (id) => [...places.entries()].filter(([child]) => dag.stages[child]?.parent === id).map(([, place]) => place)
  for (const { id } of dag.catalog) {
    const subs = children(id)
    if (!places.has(id) && subs.length) places.set(id, { pos: Math.min(...subs.map((place) => place.pos)) - 0.5, phase: subs[0].phase })
  }
  let previous = null
  for (const { id } of dag.catalog) {
    if (!places.has(id) && previous) {
      const after = [places.get(previous), ...children(previous)].reduce((last, place) => (place.pos > last.pos ? place : last))
      places.set(id, { pos: after.pos + 0.01, phase: after.phase })
    }
    previous = id
  }
  const label = (id) => dag.stages[id]?.label ?? dag.catalog.find((stage) => stage.id === id)?.label ?? id
  return [...places.entries()].sort(([, a], [, b]) => a.pos - b.pos).map(([id, { phase }]) => ({ id, phase, name: `${'①②③④'[phase]} ${label(id)}` }))
})()
const ORDER = JSON.stringify(Object.fromEntries(CANVAS_ORDER.map(({ id }, position) => [id, position])))
/** Stage name with its phase number, so the grid rows read as four groups in the Canvas's order. */
const PHASED_NAMES = JSON.stringify(Object.fromEntries(CANVAS_ORDER.map(({ id, name }) => [id, name])))
const CLOCK = 'time:MM/DD HH:mm'
/** Rows in Canvas order, oldest first within a stage: the state panels draw one row per stage in order of first appearance. */
const byChainOrder = (rows, time) => `$sort(${rows}, function($a, $b) {(
  $pa := $lookup(${ORDER}, $a.stage_id); $pb := $lookup(${ORDER}, $b.stage_id);
  $pa > $pb or ($pa = $pb and $a.${time} > $b.${time})
)})`
/** Clock time in Taiwan for detail text. */
const HM = `$hm := function($t) { $t ? $fromMillis($toMillis($t), '[M01]/[D01] [H01]:[m01]', '+0800') : '' }`

/** Readiness checks the Worker labels in English, and the stage that writes each one. */
const CHECK_NAMES = JSON.stringify({ price_freshness: '價格資料', chip_freshness: '籌碼資料', technical_indicator_freshness: '技術指標',
  market_dashboard_materialization: '首頁行情資料' })
const CHECK_WRITERS = JSON.stringify({ price_freshness: dag.stages['market-close-refresh'].label, chip_freshness: dag.stages.update.label,
  technical_indicator_freshness: dag.stages['indicator-queue'].label })
/** Minutes as one short word that fits a phone column: 42 分, 7.3 h, 1.6 天. */
const SHORT_DURATION = (field) => `(${field} != null ? (${field} < 60 ? $string($round(${field})) & ' 分' : ${field} < 1440 ? $string($round(${field} / 60, 1)) & ' h'
  : $string($round(${field} / 1440, 1)) & ' 天') : '—')`
/** A row's reason as the panels show it: the Worker's short zh-TW `error_brief` (errorBrief.ts), or for a Worker that does not
 * send it the generic reason; never the raw error (tracebacks and codes). `brief` names the field, `raw` the error it summarises. */
/** 要處理's short columns hold their header with its sort arrow (the first and last column have 12 px more: 鏈 and 次數 at
 * 52 px were cut at 1440) and their longest value; 階段 takes the rest. */
const TODO_WIDTHS = { 鏈: 64, 狀況: 66, 持續: 70, 次數: 78 }
/** 要處理: rows a 8-unit-high table shows without scrolling (header + 5 rows of 36 px, about 243 px inside), and its order, worst first. */
const TODO_ROWS = 5
const TODO_RANK = lit({ failed: 1, missed: 2, stuck: 3, blocked: 4, overdue: 5 })
const BRIEF = (brief = 'error_brief', raw = 'error') => `(${brief} ? ${brief} : ${raw} ? '${ERROR_FALLBACK}' : '沒有錯誤訊息')`
/** Readiness reasons in words: the Worker's root-cause codes (dataQualityMonitor buildMarketDashboardMaterializationCheck and
 * the sources' own root causes); any other code reads 狀態異常, a sentence keeps its words with "lag Nd" as 落後 N 天. */
const READINESS_CODES = JSON.stringify({ fresh: '正常', ok: '正常', ready: '正常', freshness_lag: '資料落後', stale_materialization: '資料過期',
  not_materialized: '尚未寫入', formal_shadow_fetch_failed: '正式抓取失敗' })
const READINESS_DETAIL = (field) => `(${field} ? ($c := $lookup(${READINESS_CODES}, ${field}); $c ? $c
  : $contains(${field}, /^[A-Za-z0-9_:-]+$/) ? '狀態異常' : $replace(${field}, /\\s*\\/?\\s*lag (\\d+)d/, '｜落後 $1 天')) : '—')`
/** A home-page row's count ("1,906 rows") in words. */
const READINESS_ROWS = (field) => `(${field} ? $replace(${field}, ' rows', ' 列') : '—')`
/** A freshness check in words, from its fields (its summary is an English sentence). */
const CHECK_DETAIL = `(latest_date ? '最新 ' & latest_date & '｜落後 ' & (lag_days != null ? $string(lag_days) : '—') & ' 天'
  & (rows_on_latest != null ? '｜' & $string(rows_on_latest) & ' 列' : '') : $lookup(${JSON.stringify(Object.fromEntries(Object.entries(READINESS_VOCAB).map(([k, [w]]) => [k, w])))}, status))`
/** One readiness card per home-page source (MATERIALIZATION_SOURCES in the Worker) and per freshness check. */
const READINESS_SLOTS = (readFileSync(join(here, '../../../worker/src/monitoring/dataReadiness.ts'), 'utf8')
  .split('export const MATERIALIZATION_SOURCES')[1].split('\n];')[0].match(/\{ key: '/g).length) + Object.keys(JSON.parse(CHECK_WRITERS)).length
/** Worst first: 缺漏, 遲到, 未到, 正常 (both vocabularies, see READINESS_VOCAB). */
const READINESS_RANK = JSON.stringify({ fail: 0, blocked: 0, warn: 1, waiting: 1, pending: 2, running: 2, ready: 3, ok: 3 })
/** The home-page items (rows) and the freshness checks as one table; `only` filters both (phone page). */
function readinessTable(q, title, x, y, w, h, { only = 'true', empty, hide = [] } = {}) {
  const columns = [N('rank', '序'), S('label', '項目'), S('status', '狀態'), S('latest', '最新日期'), S('note', '說明')]
  return table(title, [
    q(READINESS, { root: `rows[${only}].{ 'rank': $lookup(${READINESS_RANK}, status), 'label': label, 'status': status, 'latest': latestDate,
      'note': ${READINESS_ROWS('value')} & '；' & ${READINESS_DETAIL('detail')} }`, columns, refId: 'A' }),
    q(READINESS, { root: `checks[${only}].{ 'rank': $lookup(${READINESS_RANK}, status), 'label': ($n := $lookup(${CHECK_NAMES}, id); $n ? $n : label),
      'status': status, 'latest': latest_date, 'note': ${CHECK_DETAIL} }`, columns, refId: 'B' }),
  ], x, y, w, h, { status: ['狀態'], vocabulary: READINESS_VOCAB, sort: '序', hide: ['序', ...hide], wd: { 狀態: 64, 最新日期: 100 }, empty })
}

const ACTIVE_ROWS = 'rows[active = true and optional = false and sub_stage != true and eta_margin_min != null]'
function marginTable(q, title, x, y, w, h, { hide = [] } = {}) {
  return table(title, q(STATE, { root: `$sort(${ACTIVE_ROWS}, function($a, $b) { $a.eta_margin_min > $b.eta_margin_min }).{ 'stage': label, 'eta': eta,
    'due': expected_by, 'margin': eta_margin_min }`, columns: [S('stage', '階段'), T('eta', '預估完成'), T('due', '截止'), N('margin', '餘裕')] }), x, y, w, h,
  { num: { 餘裕: [[C.bad, null], [C.warn, 0], [C.ok, 15]] }, unit: { 餘裕: 'm', 預估完成: CLOCK, 截止: CLOCK }, wd: { 預估完成: 92, 截止: 92, 餘裕: 64 }, hide,
    empty: '沒有可估算的未完成必要階段', desc: '預估＝這條鏈的起點＋該階段近 14 天的典型完成時間（至少 3 天樣本），不早於現在；樣本不足的階段不列。負值＝預估會超過截止。' })
}

/** A KPI value '<ok|warn>|<text>': the text, white when ok and amber otherwise. */
const FLAG_MAPPINGS = [['ok', C.txt], ['warn', C.warn]].map(([key, color], index) => ({ type: 'regex', options: { pattern: `^${key}\\|(.*)$`, result: { text: '$1', color, index } } }))
const calc = (options) => ({ id: 'calculateField', options })

/** Page ①: should anything be done right now. One Canvas holds the chain, each stage's timing (tooltip) and the data
 * readiness of the three datasets the evening writes; under it only what needs action and the dataset tiles. */
function today(q, todoRows = TODO_ROWS) {
  fitColumn('要處理', '鏈', ['每日', '盤中', '每週', '每月'], TODO_WIDTHS.鏈, true)
  fitColumn('要處理', '狀況', ['失敗', '漏跑', '卡住', '逾時', '被擋住'], TODO_WIDTHS.狀況)
  fitColumn('要處理', '持續', ['59 分', '23.9 h', '99.9 天'], TODO_WIDTHS.持續)
  fitColumn('要處理', '次數', ['14'], TODO_WIDTHS.次數, true)
  const state = (root, columns, refId) => q(STATE, { root, columns, refId })
  const active = 'current[active = true]'
  const counts = [state(`${active}.{ 'done': required_done }`, [N('done', '完成')], 'A'),
    state(`${active}.{ 'total': required_total, 'all': required_total }`, [N('total', 'total'), N('all', 'all')], 'B')]
  const progress = { type: 'gauge', title: '必要階段', description: '指針＝這一輪已完成的必要階段數，滿格＝必要階段總數；全部完成時轉綠。',
    gridPos: gp(0, 0, 4, 4), datasource: counts[0].datasource, targets: counts,
    transformations: [{ id: 'configFromData', options: { configRefId: 'B', mappings: [{ fieldName: 'total', handlerKey: 'max' }, { fieldName: 'all', handlerKey: 'threshold1' }] } }],
    options: { reduceOptions: { calcs: ['lastNotNull'], fields: '', values: false }, orientation: 'auto', showThresholdMarkers: false, showThresholdLabels: false,
      sizing: 'auto', minVizWidth: 60, minVizHeight: 60, text: { titleSize: 12, valueSize: 20 } },
    fieldConfig: { defaults: { min: 0, decimals: 0, noValue: NO_SOURCE, color: { mode: 'thresholds' }, thresholds: th([C.run, null]) }, overrides: [] } }
  const strip = kpi('這一輪', [
    q(ALERTS, { root: `{ 'k': 1, 'bad': counts.failed + counts.stuck + counts.missed, 'overdue': counts.overdue + ($exists(counts.blocked) ? counts.blocked : 0) }`,
      columns: [KPI_KEY, N('bad', '失敗'), N('overdue', '逾時')], refId: 'A' }),
    state(`($now := $toMillis(generated_at); { 'k': 1, 'risk': $count(rows[active = true and display_status = 'at_risk']),
      'at': $max(rows[active = true and updated_at != null].$toMillis(updated_at)),
      'next': $min(rows[active = true and optional = false and sub_stage != true and $not(completed_at) and expected_by != null].(($toMillis(expected_by) - $now) / 60000)[$ >= 0]) })`,
    [KPI_KEY, N('risk', '趕不上'), N('at', '最新寫入'), N('next', '下一個截止')], 'B'),
    q(READINESS, { root: `($all := $append(rows, checks[id != 'market_dashboard_materialization']); $ok := $count($all[status in ['ready', 'ok']]);
      { 'k': 1, 'ready': ($ok = $count($all) ? 'ok|' : 'warn|') & $string($ok) & '／' & $string($count($all)) })`, columns: [KPI_KEY, S('ready', '資料就緒')], refId: 'C' }),
  ], 4, 0, 20, 4, [
    { name: '失敗', th: th([C.txt, null], [C.bad, 1]) }, { name: '逾時／趕不上／被擋住', th: th([C.txt, null], [C.warn, 1]) },
    { name: '最新寫入', unit: 'dateTimeFromNow' }, { name: '資料就緒', mappings: FLAG_MAPPINGS }, { name: '下一個截止', unit: 'm', th: th([C.warn, null], [C.txt, 15]) },
  ])
  strip.description = '失敗＝四條鏈的失敗＋卡住＋漏跑；逾時／趕不上／被擋住＝四條鏈逾時＋每日鏈預估會超過截止的站＋盤中監控過了 09:10 仍被擋住（被擋住不是逾時，在要處理清單裡分開列）；最新寫入＝每日鏈最後一次狀態回報；'
    + '資料就緒＝正常的資料集／全部；下一個截止＝還沒完成的必要階段裡，最近一個截止還有多久。'
  strip.transformations.push(calc({ mode: 'binary', binary: { left: '逾時', operator: '+', right: '趕不上' }, alias: '逾時／趕不上／被擋住' }),
    { id: 'organize', options: { excludeByName: { 逾時: true, 趕不上: true }, renameByName: {},
      indexByName: Object.fromEntries(['失敗', '逾時／趕不上／被擋住', '最新寫入', '資料就緒', '下一個截止'].map((name, i) => [name, i])) } })
  const items = `$sort($append(
    rows.{ 'rank': $lookup(${READINESS_RANK}, status), 'name': label, 'status': status, 'short': latestDate ? $replace($substring(latestDate, 5), '-', '/') : '—',
      'note': ${READINESS_ROWS('value')} & '｜' & ${READINESS_DETAIL('detail')}, 'source': '來源：' & source },
    checks[id != 'market_dashboard_materialization'].{ 'rank': $lookup(${READINESS_RANK}, status), 'name': $lookup(${CHECK_NAMES}, id), 'status': status,
      'short': lag_days ? '落後 ' & $string(lag_days) & ' 天' : latest_date ? $replace($substring(latest_date, 5), '-', '/') : '—',
      'note': ${CHECK_DETAIL}, 'source': '寫入：' & $lookup(${CHECK_WRITERS}, id) }
  ), function($a, $b) { $a.rank > $b.rank })`
  return [
    progress,
    strip,
    chainPanel(state, q),
    // Worst first (failed, missed, stuck, blocked, overdue; then the most failures in 14 days); past todoRows rows the
    // last row counts the rest, so the panel never scrolls inside.
    table('要處理', q(ALERTS, { root: `(${HM}; $rank := function($r) { ($k := $lookup(${TODO_RANK}, $r.kind); $k ? $k : 9) };
        $all := $sort(rows, function($a, $b) { $rank($a) = $rank($b) ? $a.failures_14d < $b.failures_14d : $rank($a) > $rank($b) });
        $n := $count($all); $out := ($n > ${todoRows} ? $all[[0..${todoRows - 2}]] : $all).{ 'chain': $lookup(${CHAIN_NAMES}, ${ROW_CHAIN}),
        'stage': $lookup(${NAMES}, stage_id), 'kind': ${ALERT_KIND()},
        'minutes': ${SHORT_DURATION('minutes')}, 'times': failures_14d, 'reason': ${BRIEF()},
        'when': $join(['業務日 ' & business_date, since ? '開始 ' & $hm(since), expected_by ? '截止 ' & $hm(expected_by), attempt ? '第 ' & $string(attempt) & ' 次'], '｜') };
        $n > ${todoRows} ? $append($out, [{ 'chain': '', 'stage': '另有 ' & $string($n - ${todoRows - 1}) & ' 筆', 'kind': '', 'minutes': '', 'reason': '', 'when': '' }]) : $out)`,
      columns: [S('chain', '鏈'), S('stage', '階段'), S('kind', '狀況'), S('minutes', '持續'), N('times', '次數'), S('reason', '錯誤'), S('when', '時間')] }),
      0, 20, 7, 8, { status: ['狀況'], num: { 次數: [[C.txt, null], [C.bad, 2]] }, wd: TODO_WIDTHS, mw: { 階段: 50 },
        hidden: ['錯誤', '時間'], details: { 階段: ['錯誤', '時間'] }, empty: '沒有',
        desc: '四條鏈裡失敗、逾時、卡住、漏跑的站，和過了 09:10 仍被擋住的盤中監控；全部正常時只顯示「沒有」。持續＝這個狀況已經多久；次數＝近 14 天第幾次失敗。點階段名稱看錯誤與起訖、截止、嘗試次數。' }),
    readinessCanvas('資料就緒', q(READINESS, { root: readinessPivot(items) }), READINESS_SLOTS, 7, 20, 17, 8, { cols: Math.ceil(READINESS_SLOTS / 2),
      desc: '每個資料集一格，有問題的排前面。格子下方＝狀態與最新資料日（或落後天數），顏色：正常＝綠、遲到＝琥珀、缺漏＝紅、未到＝灰；遲到與缺漏的格子另加同色外框。'
        + '滑鼠停在格子上看說明與來源。' }),
  ]
}
/** ①'s chain: state (A), the readiness dots (B) and the slow tags (C, slowPivot over the 14-day timeline), joined into
 * one row on their `one` key so a box's tooltip lines can read fields from both A and C. */
function chainPanel(state, q) {
  const panel = chainCanvas('流程鏈', [state(CHAIN_PIVOT, [], 'A'), q(READINESS, { root: DOTS_PIVOT, refId: 'B' }),
    q(TIMELINE, { root: slowPivot(Object.keys(dag.stages)), refId: 'C' })], dag, 0, 4, 24, 16, {
    desc: '由左到右＝先後，箭頭＝相依（完成後轉綠、執行中藍）；粗框＝必要階段，細框＝只看失敗的階段。框色與左上圓點＝狀態（✓ 完成、… 執行中、! 逾時、✕ 失敗；灰點 …＝排定的等待，例如等 14:20 盤後派送，不算耗時）；每段標題旁＝必要階段完成數；'
      + '底色只標還沒完成的站：離截止 10–30 分＝灰藍，不到 10 分＝琥珀，超過截止＝深琥珀；準時完成的不上色（滑鼠停在方塊上看餘裕），逾時完成的維持深琥珀。Intraday check 整段盤中都在跑，只看狀態、不算餘裕。'
      + '方塊下方一行：完成＝耗時、執行中＝已經過、未開始＝餘裕；右側淡紫 +Xm＝比平常慢（今晚耗時超過近 14 天中位數 1.5 倍且多 5 分以上，時間軸少於兩個業務日時不顯示）。右上圓點＝這一站寫入的資料集是否就緒。'
      + '滑鼠停在方塊或圓點上看起訖、截止、預估、平常耗時、嘗試次數與錯誤。' })
  panel.transformations = [{ id: 'joinByField', options: { byField: 'one', mode: 'outer' } }]
  return panel
}
const HISTORIES = Object.entries(JSON.parse(CHAIN_NAMES)).map(([id, name]) => [id === 'daily_readiness' ? HISTORY : `${HISTORY}&chain=${id}`, name])
/** A history row of a watcher (intraday-check): the row's own `watcher`, else the stage id (Workers that do not send it). */
const WATCHER_ROW = `($type(watcher) = 'boolean' ? watcher : stage_id in ${WATCHERS})`
/** History results are the raw ChainStatus: blocked (the chain aborted there) counts as a failure. A watcher's blocked is
 * the amber 被擋住 (Wei 11/26): neither a failure nor a finished run, so it leaves the success rate alone. */
const FAILED = `(result = 'error' or (result = 'blocked' and $not(${WATCHER_ROW})))`
const FINISHED = `(result in ['success', 'retry_success', 'error'] or (result = 'blocked' and $not(${WATCHER_ROW})))`
/** A history row's result as a STATUS key. */
const RESULT = `(result = 'blocked' and ${WATCHER_ROW} ? 'watcher_blocked' : result)`
/** One row per business date of a history response: time (Taiwan midnight) and `value` over that date's rows `$r`. */
const perDate = (value) => `$sort($distinct(rows.business_date)).($d := $; $r := $$.rows[business_date = $d]; { 'time': $r[0].time, 'v': ${value} })`
/** Only a final failure is red and in progress blue (statuses); two classes take categorical slots, and the two smallest
 * (未收尾, 設計性重試) fold into 其他 so a chart has at most five colours. */
const FAILURE_CLASS_SERIES = [['最終失敗', `$count($r[class = 'final_failure'])`, C.bad], ['上游擋下', `$count($r[class = 'upstream_blocked'])`, COOL.cat[2]],
  ['重試後成功', `$count($r[class = 'recovered'])`, COOL.cat[0]], ['進行中', `$count($r[class = 'in_progress'])`, C.run],
  ['其他', `$count($r[class in ['orphan_running', 'unsettled_triggered', 'designed_retry']])`, COOL.other]]
const FAILURE_CLASS_NOTE = '依（排程、日）歸成一類：最終失敗、上游擋下、重試後成功、進行中；其他＝未收尾＋設計性重試。'

/** Page ②: what keeps breaking or slowing down over the last 14 business days. */
function health(q) {
  const [daily, intraday] = HISTORIES
  const rate = ([path, name], x) => spark(`${name}鏈成功率`, q(path, { root: perDate(`($f := $r[${FINISHED}]; $count($f) ? $count($f[$not(${FAILED})]) / $count($f) : null)`),
    columns: [T('time', 'time'), N('v', '成功率')] }), x, 0, 5, 4, { calc: 'mean', unit: 'percentunit', dec: 1, th: th([C.bad, null], [C.warn, 0.9], [C.txt, 0.97]),
    desc: '每個業務日「跑完的站裡沒失敗的比例」的 14 天平均；折線＝每天的比例。' })
  // Sum of each stage's running → finished minutes per business date (the timeline's transitions; parallel stages add up).
  const minutes = `$sum($distinct($r.stage_id).($s := $; $t := $r[stage_id = $s];
    $a := $min($t[to_status = 'running'].$toMillis(transition_at)); $b := $max($t[to_status in ['success', 'error', 'skipped', 'blocked']].$toMillis(transition_at));
    $a and $b and $b > $a ? ($b - $a) / 60000 : 0))`
  return [
    rate(daily, 0),
    rate(intraday, 5),
    spark('每日鏈失敗站次', q(HISTORY, { root: perDate(`$count($r[${FAILED}])`), columns: [T('time', 'time'), N('v', '失敗站次')] }), 10, 0, 5, 4,
      { calc: 'sum', th: th([C.txt, null], [C.bad, 1]), desc: '近 14 個業務日失敗或中止的站次合計；折線＝每天幾站。' }),
    kpi('重複失敗（失敗 2 次以上的階段數）', HISTORIES.map(([path, name], i) => q(path, { root: `{ 'k': 1, 'n': $count(repeat_failures[failures >= 2]) }`,
      columns: [KPI_KEY, N('n', name)], refId: 'ABCD'[i] })), 15, 0, 9, 4, HISTORIES.map(([, name]) => ({ name, th: th([C.txt, null], [C.bad, 1]) }))),
    { type: 'timeseries', title: '每日各站耗時加總', gridPos: gp(0, 4, 16, 4),
      description: '每個業務日、每日鏈各站「開始執行 → 結束」的分鐘數加總（並行的站會疊加），看整條鏈有沒有越跑越久。',
      targets: [q(TIMELINE, { root: `$sort($distinct(rows.business_date)).($d := $; $r := $$.rows[business_date = $d];
        { 'time': $fromMillis($toMillis($d & 'T00:00:00+08:00')), 'minutes': ${minutes} })`, columns: [T('time', 'time'), N('minutes', '耗時')] })],
      options: { legend: { showLegend: false }, tooltip: { mode: 'single' } },
      fieldConfig: { defaults: { unit: 'm', decimals: 0, min: 0, noValue: NO_SOURCE, color: { mode: 'fixed', fixedColor: COOL.cat[0] },
        custom: { drawStyle: 'bars', barAlignment: 0, fillOpacity: 70, lineWidth: 0, axisPlacement: 'right' } }, overrides: [] } },
    states('status-history', '每日鏈近 14 天', q(HISTORY, {
      root: `${byChainOrder('rows', 'time')}.{ 'time': time, 'stage': ($n := $lookup(${PHASED_NAMES}, stage_id); $n ? $n : label), 'result': ${RESULT} }`,
      columns: [T('time', 'time'), S('stage', 'stage'), S('result', 'result')] }), 'stage', 0, 8, 16, 14,
    { opts: { colWidth: 0.92 }, desc: '一格＝一站一個業務日的最終結果；列順序＝今天頁的流程鏈（①–④＝phase）。' }),
    // One query per chain, rows stacked: daily and intraday cover 14 days, weekly its last 5 periods, monthly 3.
    table('重複失敗', HISTORIES.map(([path, name], i) =>
      q(path, { root: `repeat_failures[failures >= 2].{ 'chain': '${name}', 'stage': label, 'failures': failures, 'dates': '失敗日 ' & dates, 'reason': ${BRIEF('last_error_brief', 'last_error')} }`,
        columns: [S('chain', '鏈'), S('stage', '階段'), N('failures', '次數'), S('dates', '失敗日'), S('reason', '最後錯誤')], refId: 'ABCD'[i] })),
    16, 4, 8, 8, { num: { 次數: [[C.txt, null], [C.bad, 2]] }, wd: { 鏈: 48, 次數: 64 }, sort: '次數', desc_sort: true, hidden: ['失敗日', '最後錯誤'],
      details: { 階段: ['最後錯誤', '失敗日'] }, empty: '沒有',
      desc: '失敗 2 次以上的階段（每日／盤中＝14 天，每週＝5 週，每月＝3 個月）。點階段名稱看失敗日與最後一次的錯誤。' }),
    stackedBars('14 天失敗分類（排程執行）', [q(FAILURE_CLASSES, {
      root: `$sort($distinct(rows.business_date)).($d := $; $r := $$.rows[business_date = $d]; $merge([{ 'date': $replace($substring($d, 5), '-', '/') },
        ${FAILURE_CLASS_SERIES.map(([name, value]) => `{ '${name}': ${value} }`).join(', ')}]))`,
      columns: [S('date', 'date'), ...FAILURE_CLASS_SERIES.map(([name]) => N(name, name))] })], 'date', 16, 12, 8, 10,
    FAILURE_CLASS_SERIES.map(([name, , color]) => [name, color]),
    { desc: `每個業務日非成功的排程執行，${FAILURE_CLASS_NOTE}` }),
    lanePanel('每週研究', 'weekly_research', 0, 22, 16, 6, q),
    lanePanel('每月產出', 'monthly_artifact', 16, 22, 8, 6, q),
    lanePanel('盤中守門與收盤帳務', 'intraday_guard', 0, 28, 11, 8, q),
    // One row per intraday stage (8): h 8 gives each row room for its name.
    states('status-history', '盤中鏈近 14 天', q(intraday[0], {
      root: `$sort(rows, function($a, $b) { $a.position > $b.position or ($a.position = $b.position and $a.time > $b.time) }).{ 'time': time, 'stage': label, 'result': ${RESULT} }`,
      columns: [T('time', 'time'), S('stage', 'stage'), S('result', 'result')] }), 'stage', 11, 28, 13, 8, { opts: { colWidth: 0.92 },
      desc: '一格＝一站一個業務日的最終結果。' }),
  ]
}

const GCP_PROJECT = 'gen-lang-client-0602998820'
const at = (panel, x, y, w, h, extra = {}) => ({ ...panel, gridPos: gp(x, y, w, h), ...extra })
/** One Cloud Monitoring series query, grouped by one label (or not at all). */
const gcpSeries = (refId, filters, groupBy, aligner, period, alias, reducer = 'REDUCE_SUM') => ({ refId, datasource: GCP_DS, queryType: 'timeSeriesList',
  timeSeriesList: { projectName: GCP_PROJECT, filters, crossSeriesReducer: reducer, perSeriesAligner: aligner, alignmentPeriod: period, groupBys: groupBy ? [groupBy] : [] }, aliasBy: alias })
/** `o.dec`: null leaves decimals to Grafana (a fraction in percentunit with 0 decimals only gets ticks at 0% and 100%).
 * `o.placement`: legend position (default: a table on the right, a list at the bottom). */
const gcpTimeseries = (title, targets, o = {}) => ({ type: 'timeseries', title, description: o.desc ?? '', datasource: GCP_DS, targets, timeFrom: o.timeFrom,
  options: { legend: { showLegend: true, displayMode: o.legend ?? 'table', placement: o.placement ?? (o.legend === 'list' ? 'bottom' : 'right'), calcs: o.calcs ?? ['max'] },
    tooltip: { mode: 'multi' } },
  fieldConfig: { defaults: { unit: o.unit ?? 'none', decimals: o.dec === undefined ? 0 : o.dec, min: 0, ...(o.empty ? { noValue: o.empty } : {}), custom: { ...(o.points
    ? { drawStyle: 'points', pointSize: 7, fillOpacity: 0, lineWidth: 0 }
    : o.bars ? { drawStyle: 'bars', barAlignment: 0, fillOpacity: 85, lineWidth: 0, stacking: { mode: 'normal' } }
      : { drawStyle: 'line', lineInterpolation: 'stepAfter', fillOpacity: 20, stacking: { mode: o.stack === false ? 'none' : 'normal' } }),
  ...(o.spanNulls !== undefined ? { spanNulls: o.spanNulls } : {}),
  ...(o.softMax != null ? { axisSoftMax: o.softMax } : {}) } }, overrides: o.overrides ?? [] } })
const INSTANCES = ['resource.type', '=', 'cloud_run_revision', 'AND', 'metric.type', '=', 'run.googleapis.com/container/instance_count', 'AND', 'metric.label.state', '=', 'active']
const RUNNING = ['resource.type', '=', 'cloud_run_job', 'AND', 'metric.type', '=', 'run.googleapis.com/job/running_executions']
const jobRuns = (result) => ['resource.type', '=', 'cloud_run_job', 'AND', 'metric.type', '=', 'run.googleapis.com/job/completed_execution_count',
  'AND', 'metric.label.result', '=', result]
const SCHEDULER_ERRORS = ['resource.type', '=', 'cloud_scheduler_job', 'AND', 'metric.type', '=', 'logging.googleapis.com/log_entry_count',
  'AND', 'metric.label.severity', '=', 'ERROR']
/** Names past 18 characters, shortened around an ellipsis: the bar chart gives its names half the panel width and cuts
 * what is past it at the left edge (375 px phone: about 18 characters; xTickLabelMaxLength and axisWidth do not change
 * it). The first matching rule wins. ml-controller-min-0-* and min-1-* differ only at the 19th character, so that prefix
 * is shortened to ml-ctl- and keeps min-N; the rest keep their first 9 and last 8. No two of the 79 scheduler and Cloud
 * Run job names (11/28) shorten to the same text. */
const SHORT_NAMES = [['^ml-controller-(.{1,11})$', 'ml-ctl-$1'], ['^ml-controller-(.{5}).{2,}(.{5})$', 'ml-ctl-$1…$2'],
  ['^(.{9}).{2,}(.{8})$', '$1…$2']].map(([pattern, text], index) => ({ type: 'regex', options: { pattern, result: { text, index } } }))
/** One bar per series: the series' total over the panel's 14 days, the largest on top. */
const gcpTotals = (title, target, x, y, w, h, o) => Object.assign(hbars(title, target, o.name, x, y, w, h,
  { th: th([o.color, null]), empty: o.empty, desc: `${o.desc}名稱超過 18 字時中間以「…」省略（ml-controller 縮成 ml-ctl）。`, labelMax: 28,
    overrides: [{ matcher: { id: 'byName', options: o.name }, properties: [{ id: 'mappings', value: SHORT_NAMES }] }] }),
  { timeFrom: '14d', hideTimeOverride: true,
  transformations: [{ id: 'reduce', options: { mode: 'seriesToRows', reducers: ['sum'] } },
    { id: 'sortBy', options: { fields: {}, sort: [{ field: 'Total', desc: true }] } },
    { id: 'organize', options: { renameByName: { Field: o.name, Total: '次數' } } }] })

/** Cloud Run over Google Cloud Monitoring (already live; the fixture build reads it too), unplaced. */
function gcpPanels() {
  const source = json('../dashboards/gcp-cloud-run-scheduler.json').panels
  const pick = (title) => { const { id, gridPos, ...panel } = source.find((p) => p.title === title); return structuredClone(panel) }
  const outcome = (title, alias) => { const target = structuredClone(pick(title).targets[0]); target.timeSeriesList.alignmentPeriod = '+86400s'; return { ...target, aliasBy: alias } }
  return {
    daily: { type: 'timeseries', title: 'Cloud Run Job 每 24 小時成功／失敗', datasource: source[0].datasource,
      targets: [{ ...outcome('Cloud Run Job 成功次數（所選時間）', '成功'), refId: 'A' }, { ...outcome('Cloud Run Job 失敗次數（所選時間）', '失敗'), refId: 'B' }],
      options: { legend: { showLegend: false }, tooltip: { mode: 'multi' } },
      fieldConfig: { defaults: { unit: 'none', decimals: 0, min: 0, custom: { drawStyle: 'bars', barAlignment: 0, fillOpacity: 85, lineWidth: 0, stacking: { mode: 'normal' } } },
        overrides: [['A', C.ok], ['B', C.bad]].map(([refId, color]) => ({ matcher: { id: 'byFrameRefID', options: refId }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: color } }] })) } },
    requests: gcpTimeseries('Cloud Run 服務請求（每小時）', [gcpSeries('A', ['resource.type', '=', 'cloud_run_revision', 'AND', 'metric.type', '=', 'run.googleapis.com/request_count'],
      'resource.label.service_name', 'ALIGN_SUM', '+3600s', '{{resource.label.service_name}}')], { bars: true, legend: 'list', calcs: [], desc: '每個服務每小時的請求數（所有回應類別）。' }),
    latency: { ...pick('Cloud Run 服務延遲 p95'), title: 'Cloud Run 服務延遲 p95',
      options: { legend: { showLegend: true, displayMode: 'list', placement: 'bottom', calcs: [] }, tooltip: { mode: 'multi' } } },
    instances: gcpTimeseries('Cloud Run 服務執行個體（每小時最高）', [gcpSeries('A', INSTANCES, 'resource.label.service_name', 'ALIGN_MAX', '+3600s', '{{resource.label.service_name}}')],
      { legend: 'list', calcs: [] }),
    cpu: gcpTimeseries('Cloud Run 服務 CPU 使用率（每小時 p95）', [gcpSeries('A', ['resource.type', '=', 'cloud_run_revision', 'AND', 'metric.type', '=',
      'run.googleapis.com/container/cpu/utilizations'], 'resource.label.service_name', 'ALIGN_PERCENTILE_95', '+3600s', '{{resource.label.service_name}}', 'REDUCE_MAX')],
    { unit: 'percentunit', dec: null, softMax: 0.25, legend: 'list', calcs: [], stack: false, desc: '每個服務各執行個體 CPU 使用率分佈的 p95，取所有執行個體的最高。縱軸至少到 25%，超過時自動放大。' }),
    instancesNow: (x, y, w, h) => spark('Cloud Run 執行個體', gcpSeries('A', INSTANCES, null, 'ALIGN_MAX', '+300s', '執行個體'), x, y, w, h,
      { empty: '0', desc: '所有 Cloud Run 服務目前的執行個體數（每 5 分鐘最高）；折線＝所選時間內的變化。' }),
    // running_executions is a gauge sampled once a minute, so its 24-hour sum is the minutes an execution was running.
    jobMinutes: gcpTimeseries('訓練與研究 Job 每 24 小時執行時間', [gcpSeries('A', RUNNING, 'resource.label.job_name', 'ALIGN_SUM', '+86400s', '{{resource.label.job_name}}')],
      { points: true, unit: 'm', legend: 'list', placement: 'right', calcs: [],
        desc: 'Cloud Run Job 每 24 小時執行中的分鐘數（每分鐘取樣的執行中 execution 數加總；同時兩個 execution 算兩倍），一點＝一個 job 一天。Cloud Monitoring 以查詢結束時間對齊，不是日曆日。' }),
  }
}

/** GCP billing: the detailed (resource-level) export in BigQuery, amounts in the billing account's currency (TWD). */
const BILLING = '`gen-lang-client-0602998820.billing_export.gcp_billing_export_resource_v1_018BA5_A4B827_5694C8`'
/** Credits are negative amounts: net = cost + credits. */
const CREDITS = 'IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)'
/** Every query reads only the partitions the time range can need: partitions are by ingestion day (UTC), so a partition
 * never holds usage from after its own day (a late export can land older usage in a later one). The partition filter
 * therefore only bounds the start, a day before the range (Taiwan midnight is 16:00 UTC the day before), and the usage
 * filter makes the exact cut. */
const BILLING_RANGE = '_PARTITIONTIME >= TIMESTAMP_SUB($__timeFrom(), INTERVAL 1 DAY) AND $__timeFilter(usage_start_time)'
const BILLING_DAY = `TIMESTAMP(DATE(usage_start_time, 'Asia/Taipei'), 'Asia/Taipei')`
const TODAY_TW = `CURRENT_DATE('Asia/Taipei')`
const TWD = 'prefix:NT$'
const MONTH = 'now/M'
const BILLING_NOTE = 'BigQuery 帳單明細匯出（新台幣，抵免前實際花費；實付見累計圖／tooltip）；資料晚幾小時到一兩天才齊，最近一天偏低。不含 Cloudflare、Modal。'

/** Cost panels over the billing export; the fixture build reads `mock` (mock.mjs) in the same columns. Tables (format 1)
 * in both builds, so the panels and their transformations are the same. */
/** Each service keeps its colour on every page (Wei 11/28); Cloud SQL gets its own cool aqua slot (AQ-2, 12/21).
 * 其他 (the rest, summed) and a service not named take their own, neither white. */
const SERVICE_COLORS = [['Cloud Run', COOL.cat[0]], ['Cloud Storage', COOL.cat[1]], ['Artifact Registry', COOL.cat[2]], ['Cloud Build', COOL.cat[3]],
  ['Cloud Scheduler', COOL.service], ['Cloud SQL', '#64dfdf']]
const SERVICE_OTHER = COOL.calm
/** Services shown as rows in the daily service × day cost heatmap (top to bottom); anything else folds into 其他. */
const HEATMAP_SERVICES = [['cloud_run', 'Cloud Run'], ['cloud_storage', 'Cloud Storage'], ['cloud_build', 'Cloud Build'],
  ['cloud_scheduler', 'Cloud Scheduler'], ['artifact_registry', 'Artifact Registry'], ['secret_manager', 'Secret Manager'],
  ['cloud_sql', 'Cloud SQL'], ['other', null]]
const HEATMAP_NAMED_SQL = HEATMAP_SERVICES.filter(([, name]) => name).map(([, name]) => `'${name}'`).join(', ')
/** Hide net / credit from the plotted geometry while keeping them in tooltip and legend (SPEC §1.3). */
const HIDE_FROM_VIZ = (name) => ({ matcher: { id: 'byName', options: name },
  properties: [{ id: 'custom.hideFrom', value: { viz: true, legend: false, tooltip: false } }] })
const BILLING_DAILY_ORGANIZE = { id: 'organize', options: { renameByName: { gross: '實際花費', net: '實付', credit: '抵免' },
  indexByName: { time: 0, gross: 1, net: 2, credit: 3 } } }
function costPanels(q, mode) {
  // Only the fixture build draws authored rows; the previews read the same BigQuery billing export as the live page.
  const real = mode !== 'fixture'
  const billing = (rawSql, mock, columns) => (real
    ? { refId: 'A', datasource: BIGQUERY_DS, editorMode: 'code', rawQuery: true, format: 1, project: GCP_PROJECT, rawSql: rawSql.replace(/\s+/g, ' ').trim() }
    : q(mock, { root: 'rows', columns }))
  const perDay = (mock) => billing(`SELECT ${BILLING_DAY} AS time, SUM(cost) AS gross, SUM(cost) + SUM(${CREDITS}) AS net, 0 - SUM(${CREDITS}) AS credit
    FROM ${BILLING} WHERE ${BILLING_RANGE} GROUP BY time ORDER BY time`,
  mock, [T('time', 'time'), N('gross', 'gross'), N('net', 'net'), N('credit', 'credit')])
  const grossSpark = ([number, line]) => {
    number.transformations = [BILLING_DAILY_ORGANIZE]
    number.options = { ...number.options, reduceOptions: { ...number.options.reduceOptions, fields: '/^實際花費$/' } }
    line.transformations = [BILLING_DAILY_ORGANIZE]
    line.options = { ...line.options, tooltip: { mode: 'multi' } }
    line.fieldConfig.overrides = [HIDE_FROM_VIZ('實付'), HIDE_FROM_VIZ('抵免')]
    return [number, line]
  }
  const forecastPanel = spark('月底預估', billing(
    `SELECT SUM(cost) / EXTRACT(DAY FROM ${TODAY_TW}) * EXTRACT(DAY FROM LAST_DAY(${TODAY_TW})) AS forecast, SUM(cost) AS gross, SUM(cost) + SUM(${CREDITS}) AS net, 0 - SUM(${CREDITS}) AS credit
      FROM ${BILLING} WHERE ${BILLING_RANGE}`, 'mock:billing-forecast', [N('forecast', 'forecast'), N('gross', 'gross'), N('net', 'net'), N('credit', 'credit')]), 5, 0, 5, 4,
  { line: false, unit: TWD, timeFrom: MONTH, desc: `本月實際花費累計 ÷ 今天是本月第幾天 × 本月天數（最近一天帳單不齊，會略偏低）。${BILLING_NOTE}` })
  forecastPanel.transformations = [{ id: 'organize', options: { renameByName: { forecast: '月底預估', gross: '實際花費', net: '實付', credit: '抵免' },
    indexByName: { forecast: 0, gross: 1, net: 2, credit: 3 } } }]
  forecastPanel.options = { ...forecastPanel.options, reduceOptions: { ...forecastPanel.options.reduceOptions, fields: '/^月底預估$/' } }
  forecastPanel.fieldConfig.overrides = [HIDE_FROM_VIZ('實際花費'), HIDE_FROM_VIZ('實付'), HIDE_FROM_VIZ('抵免')]
  return {
    month: grossSpark(spark('本月累計', perDay('mock:billing-month-daily'), 0, 0, 5, 4,
      { calc: 'sum', unit: TWD, timeFrom: MONTH, desc: `本月 1 日至今的 GCP 實際花費（抵免前）；折線＝每天。${BILLING_NOTE}` })),
    forecast: forecastPanel,
    latest: grossSpark(spark('最近一天', perDay('mock:billing-recent-daily'), 10, 0, 5, 4,
      { unit: TWD, desc: `帳單裡最新一天的實際花費（抵免前）；折線＝所選時間每天。${BILLING_NOTE}` })),
    // Top 4 services by gross + Cloud SQL pinned as its own row (even if ranked outside top 4, never duplicated) + 其他 last.
    byServiceDonut: Object.assign(donut('本月成本（依服務）', real
      ? billing(`WITH s AS (SELECT service.description AS svc, SUM(cost) AS gross, SUM(cost) + SUM(${CREDITS}) AS net, 0 - SUM(${CREDITS}) AS credit FROM ${BILLING} WHERE ${BILLING_RANGE} GROUP BY svc HAVING gross > 0),
        r AS (SELECT svc, gross, net, credit, ROW_NUMBER() OVER (ORDER BY gross DESC, svc ASC) AS rk FROM s),
        g AS (SELECT IF(rk <= 4 OR svc = 'Cloud SQL', svc, '其他') AS label, gross, net, credit, rk FROM r)
        SELECT label AS svc, SUM(gross) AS gross, SUM(net) AS net, SUM(credit) AS credit FROM g GROUP BY label ORDER BY IF(label = '其他', 1, 0), MIN(rk)`)
      : q('mock:billing-month-by-service', { root: `($r := rows[gross > 0]; $top4 := $r[[0..3]]; $t4 := [$top4.svc];
          $csql := $r[svc = 'Cloud SQL' and $not(svc in $t4)];
          $kept := $count($csql) > 0 ? $append($top4, $csql) : $top4; $kn := [$kept.svc];
          $rest := $r[$not(svc in $kn)];
          $count($rest) > 0 ? $append($kept, [{ 'svc': '其他', 'gross': $round($sum([$rest.gross]), 2), 'net': $round($sum([$rest.net]), 2), 'credit': $round($sum([$rest.credit]), 2) }]) : $kept)`,
        columns: [S('svc', 'svc'), N('gross', 'gross'), N('net', 'net'), N('credit', 'credit')] }), 0, 10, 8, 8,
    { byRow: ['svc', 'gross'], unit: TWD, colors: [...SERVICE_COLORS, ['其他', SERVICE_OTHER]], fallback: COOL.unnamed,
      desc: `本月 1 日至今各服務的 GCP 實際花費（抵免前）：前四大服務＋Cloud SQL 固定一列，其餘併成「其他」；實付與抵免見 tooltip。${BILLING_NOTE}` }), { timeFrom: MONTH, hideTimeOverride: true, gridPos: gp(8, 9, 7, 8) }),
    // Day of month on x (a trend panel), so the projection can run past today to the month's last day.
    // Three plotted lines: actual cumulative gross (solid), month-end gross projection (dashed), cumulative net (third colour); cumulative credit in tooltip/legend.
    cumulative: { type: 'trend', title: '本月累計成本', gridPos: gp(15, 9, 9, 8), timeFrom: MONTH, hideTimeOverride: true,
      // No budget line until Wei sets a monthly budget (a placeholder 2,000 was drawn here, 示範值; out 11/28 with the live switch).
      description: `實線＝本月每天的實際花費累計（抵免前），虛線＝照目前日均推到月底，第三條線＝扣抵免後的實付累計；抵免累計見 tooltip。${BILLING_NOTE}`,
      targets: [billing(`WITH d AS (SELECT EXTRACT(DAY FROM DATE(usage_start_time, 'Asia/Taipei')) AS day, SUM(cost) AS gross, SUM(cost) + SUM(${CREDITS}) AS net, 0 - SUM(${CREDITS}) AS credit FROM ${BILLING}
        WHERE ${BILLING_RANGE} GROUP BY day), c AS (SELECT day, SUM(gross) OVER (ORDER BY day) AS gross, SUM(net) OVER (ORDER BY day) AS net, SUM(credit) OVER (ORDER BY day) AS credit FROM d),
        k AS (SELECT MAX(day) AS last, MAX(gross) AS mtd FROM c)
        SELECT g AS day, c.gross, IF(g >= k.last, k.mtd / k.last * g, NULL) AS forecast, c.net, c.credit FROM k, UNNEST(GENERATE_ARRAY(1, EXTRACT(DAY FROM LAST_DAY(${TODAY_TW})))) AS g
        LEFT JOIN c ON c.day = g ORDER BY day`, 'mock:billing-month-cumulative', [N('day', 'day'), N('gross', 'gross'), N('forecast', 'forecast'), N('net', 'net'), N('credit', 'credit')])],
      transformations: [{ id: 'organize', options: { renameByName: { gross: '實際累計', forecast: '月底預估', net: '實付累計', credit: '抵免累計' },
        indexByName: { day: 0, gross: 1, forecast: 2, net: 3, credit: 4 } } }],
      options: { xField: 'day', legend: { showLegend: true, displayMode: 'list', placement: 'bottom', calcs: [] }, tooltip: { mode: 'multi' } },
      fieldConfig: { defaults: { unit: TWD, decimals: 0, min: 0, noValue: NO_SOURCE, color: { mode: 'fixed', fixedColor: COOL.cat[0] },
        custom: { drawStyle: 'line', lineWidth: 2, fillOpacity: 12, showPoints: 'never', spanNulls: false } },
      overrides: [{ matcher: { id: 'byName', options: '月底預估' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: COOL.cat[2] } },
        { id: 'custom.lineStyle', value: { fill: 'dash', dash: [6, 4] } }, { id: 'custom.fillOpacity', value: 0 }] },
      { matcher: { id: 'byName', options: '實付累計' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: COOL.service } },
        { id: 'custom.fillOpacity', value: 0 }] },
      HIDE_FROM_VIZ('抵免累計'),
      { matcher: { id: 'byName', options: 'day' }, properties: [{ id: 'unit', value: 'none' }, { id: 'custom.axisLabel', value: '本月第幾天' }] }] } },
    // Service × day gross cost heatmap (AQ-3, same form as the D1 heatmaps on ③; sqrt scale keeps smaller services like Cloud SQL visible).
    byServiceHeatmap: Object.assign(heatmap('GCP 每日成本（服務 × 日）', billing(
      `SELECT ${BILLING_DAY} AS time, ${HEATMAP_SERVICES.map(([alias, name]) => (name
        ? `NULLIF(GREATEST(SUM(IF(service.description = '${name}', cost, 0)), 0), 0) AS ${alias}`
        : `NULLIF(GREATEST(SUM(IF(service.description NOT IN (${HEATMAP_NAMED_SQL}), cost, 0)), 0), 0) AS ${alias}`)).join(', ')}
       FROM ${BILLING} WHERE ${BILLING_RANGE} GROUP BY time ORDER BY time`,
      'mock:billing-daily-service-grid', [T('time', 'time'), ...HEATMAP_SERVICES.map(([alias]) => N(alias, alias))]),
    0, 20, 24, 8, { fill: COOL.seq.latency, steps: 5, exponent: 0.5, unit: TWD, dec: 0, min: 0, top: true,
      desc: `一格＝一個服務一天（台灣時間）的實際花費（抵免前），越亮越高（沒花費＝空白）；色階採平方根刻度，讓小額服務（如 Cloud SQL）也看得到。${BILLING_NOTE}` }),
    { transformations: [{ id: 'organize', options: { excludeByName: {},
      indexByName: Object.fromEntries(['time', ...HEATMAP_SERVICES.map(([alias]) => alias)].map((k, i) => [k, i])),
      renameByName: Object.fromEntries(HEATMAP_SERVICES.map(([alias, name]) => [alias, name ?? '其他'])) } }] }),
    byService: { type: 'timeseries', title: '每日成本（依服務堆疊）', description: BILLING_NOTE, gridPos: gp(0, 4, 14, 9),
      targets: [billing(`SELECT ${BILLING_DAY} AS time, service.description AS svc, SUM(cost) AS gross, SUM(cost) + SUM(${CREDITS}) AS net, 0 - SUM(${CREDITS}) AS credit FROM ${BILLING} WHERE ${BILLING_RANGE}
        GROUP BY time, svc ORDER BY time`, 'mock:billing-by-service', [T('time', 'time'), S('svc', 'svc'), N('gross', 'gross'), N('net', 'net'), N('credit', 'credit')])],
      transformations: [{ id: 'organize', options: { excludeByName: { net: true, credit: true } } },
        { id: 'partitionByValues', options: { fields: ['svc'], keepFields: false, naming: { asLabels: true } } }],
      options: { legend: { showLegend: true, displayMode: 'table', placement: 'right', calcs: ['sum', 'mean'] }, tooltip: { mode: 'multi', sort: 'desc' } },
      fieldConfig: { defaults: { displayName: '${__field.labels.svc}', unit: TWD, decimals: 0, noValue: NO_SOURCE, color: { mode: 'palette-classic' },
        custom: { drawStyle: 'bars', barAlignment: 0, fillOpacity: 85, lineWidth: 0, stacking: { mode: 'normal' } } }, overrides: [] } },
  }
}

/** Page ③: what the system runs on and what it costs (Google Cloud billing, D1, Cloud Run). */
function resources(q, mode) {
  const gcp = gcpPanels()
  const cost = costPanels(q, mode)
  return [
    cost.month, cost.forecast, cost.latest,
    kpi('D1 最滿的庫', [q(CAPACITY, { root: `($m := $max(rows.utilization_pct); { 'db': rows[utilization_pct = $m][0].binding_name, 'pct': $m })`,
      columns: [S('db', '庫'), N('pct', '使用率')] })], 15, 0, 4, 4,
      [{ name: '庫' }, { name: '使用率', unit: 'percent', dec: 1, th: th([C.txt, null], [C.warn, 80], [C.bad, 90]) }]),
    gcp.instancesNow(19, 0, 5, 4),
    cost.byService,
    lcd('D1 各資料庫用量', q(CAPACITY, { root: `$sort(rows, function($a, $b) { $a.utilization_pct < $b.utilization_pct }).{ 'db': binding_name, 'pct': utilization_pct }`,
      columns: [S('db', 'db'), N('pct', 'pct')] }), 'db', 'pct', 14, 4, 10, 9,
    { dec: 1, desc: '單庫上限 10 GB；80% 注意、90% 硬門檻。成長速度與到門檻天數在資料庫容量快照裡。' }),
    { type: 'timeseries', title: 'D1 讀取／寫入列數（每小時）', gridPos: gp(0, 13, 14, 8),
      description: '來源規劃：Cloudflare GraphQL d1AnalyticsAdaptiveGroups（資料源 sv-cloudflare-api，token 未設，上線前不放）。',
      targets: [q('plan:cloudflare-d1-rows', { root: 'rows', columns: [T('time', 'time'), N('reads', '讀取列'), N('writes', '寫入列')] })],
      options: { legend: { showLegend: true, displayMode: 'list', placement: 'bottom', calcs: [] }, tooltip: { mode: 'multi' } },
      fieldConfig: { defaults: { unit: 'short', decimals: 0, min: 0, custom: { drawStyle: 'line', lineInterpolation: 'smooth', fillOpacity: 15, lineWidth: 1 } },
        overrides: [{ matcher: { id: 'byName', options: '寫入列' }, properties: [{ id: 'custom.axisPlacement', value: 'right' }, { id: 'color', value: { mode: 'fixed', fixedColor: COOL.cat[2] } }] },
          { matcher: { id: 'byName', options: '讀取列' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: COOL.cat[0] } }] }] } },
    lcd('Cloudflare 免費額度', q('plan:cloudflare-quota', { root: 'rows', columns: [S('product', 'product'), N('pct', 'pct')] }), 'product', 'pct', 14, 13, 10, 8,
      { desc: '本月用量 ÷ 方案含量。來源規劃：Cloudflare GraphQL＋Billing（資料源 sv-cloudflare-api，token 未設，上線前不放）。' }),
    at(gcp.instances, 0, 21, 12, 7),
    at(gcp.cpu, 12, 21, 12, 7),
    at(gcp.requests, 0, 28, 9, 7),
    at(gcp.latency, 9, 28, 8, 7),
    at(gcp.daily, 17, 28, 7, 7),
  ]
}

/** OPB arms in one categorical set (not status colours): four arms in colour, the two conservative arms as 其他 (one grey,
 * named in the legend and tooltip); an inert day (risk limits left one effective arm) is the dark 略過 grey. */
const ARM_COLORS = { base: COOL.cat[0], diversified_alpha: COOL.cat[1], diversified_all_eligible: COOL.cat[2], liquidity_diversified: COOL.cat[3],
  conservative_diversified: COOL.other, high_score_conservative: COOL.other, arm_inert: C.skip }
const ARM_MAPPINGS = [{ type: 'value', options: Object.fromEntries(Object.entries(ARM_COLORS).map(([arm, color], index) =>
  [arm, { text: arm === 'arm_inert' ? '被風控壓成一組' : arm, color, index }])) }]
/** A Taiwan date as the start of that day, as a millisecond `Z` stamp: Infinity's JSONata reads any other stamp shape
 * (an offset such as +08:00 included) as the date's UTC midnight, 08:00 in Taiwan. */
const DAY_TIME = (field) => `$fromMillis($toMillis(${field} & 'T00:00:00.000Z') - ${8 * 3600_000})`
/** offline_gate_decision (ml-controller model_artifact_registry): STRONG_PASS and PASS serve; WEAK_PASS is evidence only. */
const SERVING_GATES = `['STRONG_PASS', 'PASS']`
const GATE_VOCAB = { STRONG_PASS: ['強通過', 'ok'], PASS: ['通過', 'ok'], WEAK_PASS: ['弱通過', 'warn'], FAIL: ['未過', 'bad'], PENDING: ['待定', 'idle'],
  // 模型名冊: a published model with no registry row in the live run.
  NO_RECORD: ['無紀錄', 'idle'] }
/** The next monthly run in Taiwan time; the repo manifest's PAUSED reads 暫停 (the Worker then serves no date). */
const NEXT_MONTHLY = `next_monthly_run.repo_desired_state = 'PAUSED' ? '暫停'
  : next_monthly_run.next_run_at ? $fromMillis($toMillis(next_monthly_run.next_run_at), '[M01]/[D01]', '+0800') : '—'`

/** Page ④: is the strategy earning, which model is weak, is the allocator learning, and how long training runs. */
function model(q) {
  const gcp = gcpPanels()
  const nav = (field, name) => q(NAV, { root: `rows.{ 'time': ${DAY_TIME('date')}, 'v': ${field} }`, columns: [T('time', 'time'), N('v', name)] })
  return [
    spark('Paper 報酬', nav('nav_return_pct', '報酬'), 0, 0, 5, 4, { unit: 'percent', dec: 2, desc: 'Paper 帳戶 NAV 相對 90 天窗口第一天的報酬；折線＝每天。' }),
    spark('相對加權指數', nav('excess_return_pct', '超額'), 5, 0, 5, 4, { unit: 'percent', dec: 2, desc: 'Paper 報酬減加權指數報酬（同一窗口、各自以第一天為基準）。' }),
    spark('回撤', nav('drawdown_pct', '回撤'), 10, 0, 5, 4, { unit: 'percent', dec: 2, th: th([C.warn, null], [C.txt, -10]), desc: '離窗口內最高 NAV 的距離；低於 −10% 標琥珀。' }),
    kpi('OPB', [q(OPB, { root: `{ 'clip': summary.clip_rate, 'reward': summary.complete_receipts, 'days': summary.plan_days }`,
      columns: [N('clip', '被壓成一組'), N('reward', '可學 reward'), N('days', '計畫天數')] })], 15, 0, 5, 4, [
      { name: '被壓成一組', unit: 'percentunit', th: th([C.txt, null], [C.warn, 0.5]) }, { name: '可學 reward' }, { name: '計畫天數' }]),
    // A model with no registry row in the live run is not a failed gate: it is counted apart (無紀錄), its own short value
    // (a suffix on 閘門通過 would not fit two values side by side in 4 columns).
    kpi('模型', [q(ROSTER, { root: `{ 'pass': $string($count(rows[gate_decision in ${SERVING_GATES}])) & '／' & $string(model_count),
      'none': $count(rows) - $count(rows[$type(gate_decision) = 'string']), 'next': ${NEXT_MONTHLY} }`,
      columns: [S('pass', '閘門通過'), N('none', '無紀錄'), S('next', '下次月訓')] })], 20, 0, 4, 4, [{ name: '閘門通過' }, { name: '無紀錄' }, { name: '下次月訓' }]),
    { type: 'timeseries', title: 'Paper NAV 與加權指數', gridPos: gp(0, 4, 14, 9),
      description: '兩條線都以 90 天窗口第一天為 0%。加權指數收盤晚於 paper 快照，最後一天可能還沒有指數。',
      targets: [q(NAV, { root: `rows.{ 'time': ${DAY_TIME('date')}, 'nav': nav_return_pct, 'twii': twii_return_pct }`,
        columns: [T('time', 'time'), N('nav', 'Paper NAV'), N('twii', '加權指數')] })],
      options: { legend: { showLegend: true, displayMode: 'list', placement: 'bottom', calcs: ['lastNotNull'] }, tooltip: { mode: 'multi' } },
      fieldConfig: { defaults: { unit: 'percent', decimals: 1, noValue: NO_SOURCE, custom: { drawStyle: 'line', lineWidth: 2, fillOpacity: 0, spanNulls: true } },
        overrides: [['Paper NAV', COOL.cat[0]], ['加權指數', C.sub]].map(([name, color]) => ({ matcher: { id: 'byName', options: name },
          properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: color } }] })) } },
    states('state-timeline', '每天選到的 OPB arm', q(OPB, { root: `rows.{ 'time': ${DAY_TIME('signal_date')}, 'row': '選到的 arm', 'arm': arm_inert ? 'arm_inert' : arm_id }`,
      columns: [T('time', 'time'), S('row', 'row'), S('arm', 'arm')] }), 'row', 14, 4, 10, 4,
    { mappings: ARM_MAPPINGS, legend: true, desc: '每個訊號日的計畫用了哪個 arm；灰＝風控把所有 arm 壓成同一組，那天學不到差別。' }),
    stackedBars('各 arm 累積樣本（最新有統計的計畫）', [q(OPB, { root: `latest_arm_statistics.{ 'arm': arm_id, 'samples': samples }`,
      columns: [S('arm', 'arm'), N('samples', '樣本數')] })], 'arm', 14, 8, 10, 5, [['樣本數', COOL.cat[0]]],
    { horizontal: true, desc: '最新一筆有 arm 統計的計畫：每個 arm 累積多少樣本（v2 從回放學）。所有 arm 被壓成同一組或固定 arm 那天的計畫統計是空的，往前取；統計按情境算，可能早於目前的情境。' }),
    table('模型名冊', q(ROSTER, { root: `rows.{ 'model': model_name, 'gate': gate_decision, 'ic': oos_ic, 'min': min_oos_ic_mean, 'state': state,
      'version': '版本 ' & champion_version, 'run': source_run_date ? '訓練資料 ' & source_run_date : '訓練資料 —' }`,
      columns: [S('model', '模型'), S('gate', '閘門'), N('ic', 'OOS IC'), N('min', 'IC 門檻'), S('state', '狀態'), S('version', '版本'), S('run', '訓練')] }),
    0, 13, 14, 7, { status: ['閘門'], vocabulary: GATE_VOCAB, wd: { 閘門: 64, 'OOS IC': 84, 'IC 門檻': 84 }, hidden: ['版本', '訓練'], details: { 模型: ['版本', '訓練'] },
      desc: '上線中的模型名冊與各模型最近一次月訓的離線閘門。點模型名稱看版本與訓練資料日。' }),
    at(gcp.jobMinutes, 14, 13, 10, 7),
    states('status-history', 'KV 設定漂移（7 天）', q(KV_DRIFT, {
      // Inside ['a', 'b'].{ … } `$` is not the key string in Infinity's JSONata (and $lookup needs a string), so each key is bound as $k first.
      root: `$sort(rows, function($a, $b) { $a.business_date > $b.business_date }).($r := $; ['trading:config', 'trading:risk_config'].($k := $string($);
        { 'time': ${DAY_TIME('$r.business_date')}, 'key': $k, 'status': $lookup($r, $k) }))`,
      columns: [T('time', 'time'), S('key', 'key'), S('status', 'status')] }), 'key', 0, 20, 12, 4,
    { opts: { colWidth: 0.9 }, desc: '每晚設定漂移檢查的結果；漂移＝KV 現值和 repo 記錄的設定摘要不同（Optuna 月搜直推後屬預期）。' }),
    Object.assign(kpi('證據累積（execution parity、RFS allocator）', [
      q(CLOCKS, { root: `$merge([details.execution_parity, { 'k': 1 }])`, columns: [KPI_KEY, N('real_intents', '真實意圖'), N('paper_intents', 'paper 意圖'), N('matched_intents', '對得上')], refId: 'A' }),
      // blocked_receipts and mature_*_session_dates are null by design until the Worker can read them without a full scan
      // (details.rfs_allocator.not_served), so the strip shows the mechanism's status and evidence days instead.
      q(CLOCKS, { root: `{ 'k': 1, 'n': details.rfs_allocator.candidate_count, 'status': rows[mechanism = 'rfs_allocator'][0].status,
        'days': rows[mechanism = 'rfs_allocator'][0].distinct_dates }`, columns: [KPI_KEY, N('n', '候選數'), S('status', 'RFS 狀態'), N('days', '證據日數')], refId: 'B' }),
    ], 12, 20, 12, 4, [{ name: '真實意圖' }, { name: 'paper 意圖' }, { name: '對得上' }, { name: '候選數' },
      { name: 'RFS 狀態', mappings: statusMappings('text') }, { name: '證據日數' }]),
    { description: 'execution parity：真實下單意圖、paper 意圖與兩邊對得上的筆數。RFS allocator：候選數、收集狀態與已有證據的日數；'
      + '被擋的收據與滿 20 日的日數要等 RFS 比較表有索引後 Worker 才提供（目前回 null）。' }),
  ]
}

/** 2 = 停, 1 = 注意, 0 = 正常: each query returns its own level and the panel shows the highest. A query that fails
 * returns no field, so the level is shifted by 10 per missing answer: 10 and up reads 讀不到資料, never 正常. */
const VERDICT = [[0, '正常', C.ok], [1, '注意', C.warn], [2, '停', C.bad]]
const VERDICT_FIELDS = ['vA', 'vB', 'vC']
function verdict(q, x, y, w, h) {
  const level = (path, expr, refId) => q(path, { root: `{ 'k': 1, 'v': ${expr} }`, columns: [KPI_KEY, N('v', `v${refId}`)], refId })
  const targets = [
    level(STATE, `$count(rows[active = true and phase = 'premarket' and optional = false and display_status in ['failed', 'error', 'blocked', 'missed', 'stuck']]) > 0 ? 2 : 0`, 'A'),
    level(ALERTS, 'counts.total > 0 ? 1 : 0', 'B'),
    level(READINESS, `$count(checks[status = 'fail']) + $count(rows[status = 'blocked']) > 0 ? 1 : 0`, 'C'),
  ]
  const panel = kpi('今天能不能出手', targets, x, y, w, h, [])
  panel.description = '停＝每日鏈盤前段有必要階段失敗、漏跑或卡住；注意＝四條鏈有要處理的項目，或資料就緒有缺漏；其他＝正常。只讀監控資料，不影響下單。'
  const binary = (left, operator, right, alias, replaceFields = false) => calc({ mode: 'binary', binary: { left, operator, right }, alias, replaceFields })
  panel.transformations.push(
    calc({ mode: 'reduceRow', reduce: { reducer: 'max', include: VERDICT_FIELDS }, alias: 'max' }),
    calc({ mode: 'reduceRow', reduce: { reducer: 'count', include: VERDICT_FIELDS }, alias: 'answered' }),
    binary('answered', '*', '-10', 'missing'),
    binary('max', '+', 'missing', 'shifted'),
    binary('shifted', '+', String(VERDICT_FIELDS.length * 10), '判斷', true))
  panel.options = { ...panel.options, textMode: 'value', text: { titleSize: 12, valueSize: 20 } }
  panel.fieldConfig.defaults = { ...panel.fieldConfig.defaults, color: { mode: 'thresholds' },
    thresholds: th(...VERDICT.map(([value, , color]) => [color, value || null])),
    mappings: [{ type: 'value', options: Object.fromEntries(VERDICT.map(([value, label, color], index) => [value, { text: label, color, index }])) },
      { type: 'range', options: { from: 10, to: 1000, result: { text: '讀不到資料', color: C.bad, index: VERDICT.length } } }] }
  return panel
}

/** Phone layout: one column, conclusions first; Grafana stacks panels in gridPos order. */
/* ---- sv-mobile: read on a 375 px phone ----
 * A table there has 331 px inside, a row is 36 px and does not grow (wrapText did not raise a row on the deployed
 * Grafana, measured 11/26), so every cell's words must fit one line and every table its rows. Grafana's TableNG keeps
 * a configured custom.width exactly, and gives an auto column the rest (computeColWidths) or its content width
 * (content-aware widths), so each phone table is fixed-width short columns plus one auto column with a 50 px floor;
 * the build fails when a possible value would not fit its column, or the columns the phone width. */
const PHONE_W = 331
const ROW_PX = 36
/** Rendered width at the table's 14 px font: CJK and full-width forms 14, capitals and digits 8.5, narrow punctuation 4,
 * other Latin 7.5 — plus 8% margin and the cell's 17 px of padding and border. */
const textPx = (text) => [...String(text)].reduce((sum, ch) => sum + (/[①-⓿⺀-鿿＀-￯]/.test(ch) ? 14
  : /[A-Z0-9mwMW]/.test(ch) ? 8.5 : /[ .,·|:;il1!'\-\/()]/.test(ch) ? 4 : 7.5), 0)
const cellPx = (text) => Math.ceil(textPx(text) * 1.08) + 17
/** A header needs its words plus padding and the sort arrow's space (38 px; 50 at the first and last column, measured:
 * 鏈 at 52 px and 次數 at 52 px were cut by a few px, 狀況 at 64 px was not). */
const headerPx = (header, edge) => Math.ceil(textPx(header)) + (edge ? 50 : 38)
function fitColumn(where, header, texts, width, edge = false) {
  const worst = [...texts].sort((a, b) => cellPx(b) - cellPx(a))[0] ?? ''
  if (cellPx(worst) > width) throw new Error(`${where}: 「${worst}」 needs ${cellPx(worst)} px, column ${header} has ${width}`)
  if (headerPx(header, edge) > width) throw new Error(`${where}: header ${header} needs ${headerPx(header, edge)} px, the column has ${width}`)
}
/** Grid units for a table with a header and `rows` rows: a panel h units high has 38h − 61 px inside (h6 measured 167). */
const tableUnits = (rows) => Math.ceil(((rows + 1) * ROW_PX + 61) / 38)
const PHONE_TONES = () => toneMappings([['bad', TONE.bad.text], ['warn', TONE.warn.text], ['run', TONE.run.text], ['idle', TONE.idle.text], ['ok', TONE.ok.text], ['skip', TONE.skip.text]])
/** A phone table: `auto` takes what the fixed columns leave; `tone` columns read "<tone>|<words>"; `hidden` columns
 * open from `details` (a tap on that cell). */
function phoneTable(title, target, y, rows, { auto, fixed, tone = [], hidden = [], details = {}, empty, desc }) {
  const names = target.columns.map((c) => c.text)
  const visible = names.filter((name) => !hidden.includes(name))
  const used = Object.values(fixed).reduce((sum, width) => sum + width, 0)
  if (used + 50 > PHONE_W) throw new Error(`${title}: fixed columns take ${used} of ${PHONE_W} px`)
  const panel = table(title, target, 0, y, 24, tableUnits(rows), { wd: fixed, mw: { [auto]: 50 }, hidden, details, empty, desc })
  for (const name of tone) panel.fieldConfig.overrides.push({ matcher: { id: 'byName', options: name }, properties: [
    { id: 'custom.cellOptions', value: { type: 'color-text' } }, { id: 'mappings', value: PHONE_TONES() }] })
  return Object.assign(panel, { phone: { auto, width: PHONE_W - used, first: visible[0], last: visible.at(-1) } })
}
/** Checks every visible column of a phone table against the words it can show (tone prefixes stripped). */
function fitPhone(panel, values) {
  for (const [name, texts] of Object.entries(values)) {
    const width = name === panel.phone.auto ? panel.phone.width : panel.fieldConfig.overrides.find((o) => o.matcher.options === name
      && o.properties.some((x) => x.id === 'custom.width')).properties.find((x) => x.id === 'custom.width').value
    fitColumn(panel.title, name, texts.map((t) => String(t).replace(/^[a-z]+\|/, '')), width, name === panel.phone.first || name === panel.phone.last)
  }
  delete panel.phone
  return panel
}

const ERROR_BRIEFS = Object.fromEntries([...readFileSync(join(here, '../../../worker/src/monitoring/errorBrief.ts'), 'utf8')
  .match(/ERROR_BRIEF = \{([^}]*)\}/)[1].matchAll(/(\w+): '([^']*)'/g)].map((m) => [m[1], m[2]]))
if (ERROR_BRIEFS.other !== ERROR_FALLBACK) throw new Error('ERROR_FALLBACK drifted from the Worker ERROR_BRIEF.other')
/** A phone's error words, short enough for its 原因 column: each Worker brief in fewer characters, the catch-all as where
 * to look. A brief the Worker adds without a short form here fails the build. */
const PHONE_BRIEF_WORDS = { overloaded: '資料庫過載', timeout: '執行逾時', upstream: '上游未就緒', quota: '額度用盡', unavailable: '服務不可用',
  other: '細節見 log' }
for (const key of Object.keys(ERROR_BRIEFS)) if (!PHONE_BRIEF_WORDS[key]) throw new Error(`phone brief: no short words for ${key}`)
const PHONE_BRIEF = JSON.stringify(Object.fromEntries(Object.entries(ERROR_BRIEFS).map(([key, brief]) => [brief, PHONE_BRIEF_WORDS[key]])))
const phoneBrief = (brief = 'error_brief', raw = 'error') => `(${brief} ? ($w := $lookup(${PHONE_BRIEF}, ${brief}); $w ? $w : '細節見 log') : ${raw} ? '細節見 log' : '無訊息')`
/** Stage names on a phone: the Canvas's short names, and the parents' short names. */
const PHONE_LABELS = Object.fromEntries([...Object.entries(dag.stages).map(([id, stage]) => ({ id, label: stage.label })), ...dag.catalog, ...Object.values(OTHER).flatMap((chain) => Object.entries(chain.stages).map(([id, stage]) => ({ id, label: stage.label })))]
  .map((stage) => [stage.id, SHORT_LABELS[stage.id] ?? ({ pipeline: 'L3 Pipeline', 'ml-predict': 'ML Predict' })[stage.id] ?? stage.label]))
const PHONE_CHAIN = { daily_readiness: '日', intraday_guard: '盤', weekly_research: '週', monthly_artifact: '月' }
const phoneStage = `$lookup(${JSON.stringify(PHONE_CHAIN)}, ${ROW_CHAIN}) & ' ' & ($n := $lookup(${JSON.stringify(PHONE_LABELS)}, stage_id); $n ? $n : label ? label : '其他站')`
const PHONE_STAGES = Object.values(PHONE_CHAIN).flatMap((chain) => Object.values(PHONE_LABELS).map((label) => `${chain} ${label}`))
/** The longest SHORT_DURATION text, for the width checks. */
const DURATIONS = ['59 分', '23.9 h', '99.9 天']

/** sv-mobile's 流程鏈: the daily chain as a list (Wei 11/26, option a: on a phone the canvas scales its 39 boxes too small
 * to read). Worst first — 失敗, 中止／漏跑, 逾時, 卡住, 被擋住, 趕不上, 應跑未跑, 執行中, 等待中 — then the chain's order;
 * past MOBILE_ROWS stages the last row counts the rest, and the finished / skipped and the not-started stages are one
 * row each (at most MOBILE_ROWS + 2 rows). A failure reads its error_brief; a running stage how long it has run. */
const MOBILE_ROWS = 6
const MOBILE_RANK = JSON.stringify({ failed: 1, error: 1, blocked: 2, missed: 2, overdue: 3, stuck: 4, watcher_blocked: 5, at_risk: 6, attention: 7,
  running: 8, waiting: 9 })
const MOBILE_FAILED = ['failed', 'error', 'blocked', 'missed', 'stuck']
const MOBILE_TIMED = ['running', 'stuck', 'overdue', 'at_risk']
const MOBILE_DONE = `['completed', 'success', 'noop', 'retry_success', 'skipped']`
/** Status words on a phone: 趕不上截止 is 趕不上 there, so 「趕不上・已 99.9 天」 fits the column. */
const MOBILE_WORD = (key) => key === 'at_risk' ? '趕不上' : STATUS[key][0]
const MOBILE_WORDS = JSON.stringify(Object.fromEntries(Object.keys(STATUS).map((key) => [key, MOBILE_WORD(key)])))
const STATUS_TONES = JSON.stringify(Object.fromEntries(Object.entries(STATUS).map(([key, [, tone]]) => [key, tone])))
const MOBILE_CHAIN = `(
  ${HM};
  $label := ${MOBILE_WORDS}; $tone := ${STATUS_TONES}; $rank := ${MOBILE_RANK}; $names := ${JSON.stringify(PHONE_LABELS)};
  $now := $toMillis($$.generated_at);
  $watch := function($r) { $type($r.watcher) = 'boolean' ? $r.watcher : $r.stage_id in ${WATCHERS} };
  $ds := function($r) { $r.display_status = 'blocked' and $watch($r) ? 'watcher_blocked' : $r.display_status };
  $reqMargin := function($r) { $r.optional = false and $r.sub_stage != true and $not($r.completed_at) and $type($r.eta_margin_min) = 'number' };
  $rk := function($r) {( $k := $lookup($rank, $ds($r)); $k ? $k : $reqMargin($r) ? 10 : 99 )};
  $pos := function($r) {( $p := $r.position; $type($p) = 'number' ? $p : 999 )};
  $rows := $$.rows[active = true and stage_id];
  $done := $rows[$ds($) in ${MOBILE_DONE}];
  $items := $sort($rows[$rk($) < 99], function($a, $b) {
    $rk($a) = $rk($b)
      ? ($rk($a) = 10 ? $a.eta_margin_min > $b.eta_margin_min : $pos($a) > $pos($b))
      : $rk($a) > $rk($b)
  });
  $todo := $count($rows) - $count($done) - $count($items);
  $n := $count($items);
  $word := function($r) {(
    $s := $ds($r); $l := $lookup($label, $s); $t := $lookup($tone, $s); $l := $l ? $l : '狀態異常';
    $b := $r.error_brief ? ($w := $lookup(${PHONE_BRIEF}, $r.error_brief); $w ? $w : '細節見 log') : $r.error ? '細節見 log' : '';
    $m := $r.started_at ? ($now - $toMillis($r.started_at)) / 60000 : null;
    $mg := $r.eta_margin_min;
    $hasMg := $type($mg) = 'number';
    $mgAbs := $hasMg ? ($mg < 0 ? 0 - $mg : $mg) : null;
    $mgTag := $hasMg ? ($mg < 0 ? '超 ' & ${SHORT_DURATION('$mgAbs')} : '餘 ' & ${SHORT_DURATION('$mgAbs')}) : '';
    $reqTone := $hasMg ? ($mg < 0 ? 'bad' : $mg < 15 ? 'warn' : 'idle') : ($t ? $t : 'idle');
    $toneOut := $rk($r) = 10 ? $reqTone : ($t ? $t : 'idle');
    $toneOut & '|' & (
      $s in ${JSON.stringify(MOBILE_FAILED)} and $b ? ($b = '細節見 log' ? $l & '（細節見 log）' : $l & '：' & $b)
      : $s in ${JSON.stringify(MOBILE_TIMED)} and $mgTag != '' ? $l & '・' & $mgTag
      : $s in ${JSON.stringify(MOBILE_TIMED)} and $r.started_at and $not($r.completed_at) ? $l & '・已 ' & ${SHORT_DURATION('$m')}
      : $rk($r) = 10 and $mgTag != '' ? '未開始・' & $mgTag
      : $l)
  )};
  $shown := ($n > ${MOBILE_ROWS} ? $items[[0..${MOBILE_ROWS - 2}]] : $items).{
    'stage': ($m := $lookup($names, stage_id); $m ? $m : label ? label : '其他站'),
    'status': $word($),
    'eta': eta ? '預估 ' & $hm(eta) & ($type(eta_margin_min) = 'number' ? '｜餘裕 ' & $string($round(eta_margin_min)) & ' 分' : '') : (started_at ? '開始 ' & $hm(started_at) : '尚無預估'),
    'due': expected_by ? '截止 ' & $hm(expected_by) : '無固定截止'
  };
  $out := $append($append($append($shown,
    $n > ${MOBILE_ROWS} ? [{ 'stage': '另有 ' & $string($n - ${MOBILE_ROWS - 1}) & ' 站', 'status': 'idle|看完整版', 'eta': '', 'due': '' }] : []),
    $count($done) > 0 ? [{ 'stage': '其他 ' & $string($count($done)) & ' 站', 'status': 'ok|已完成／略過', 'eta': '', 'due': '' }] : []),
    $todo > 0 ? [{ 'stage': '其他 ' & $string($todo) & ' 站', 'status': 'idle|未開始', 'eta': '', 'due': '' }] : []);
  $count($out) > 0 ? $out : []
)`
const MOBILE_STATUSES = (() => {
  const words = Object.keys(JSON.parse(MOBILE_RANK)).map((key) => [key, MOBILE_WORD(key)])
  return [...words.flatMap(([key, word]) => [word,
    ...(MOBILE_FAILED.includes(key) ? [...Object.values(PHONE_BRIEF_WORDS).filter((b) => b !== '細節見 log').map((b) => `${word}：${b}`), `${word}（細節見 log）`] : []),
    ...(MOBILE_TIMED.includes(key) ? DURATIONS.flatMap((d) => [`${word}・已 ${d}`, `${word}・餘 ${d}`, `${word}・超 ${d}`]) : [])]),
  ...DURATIONS.flatMap((d) => [`未開始・餘 ${d}`, `未開始・超 ${d}`]),
  '狀態異常', '看完整版', '已完成／略過', '未開始']
})()

/** 要處理 / 資料就緒 on a phone: worst first, past `rows` the last row counts the rest. */
const PHONE_TODO_ROWS = 5
const PHONE_LIST_ROWS = 4
const ALERT_TONES = JSON.stringify({ failed: 'bad', missed: 'bad', stuck: 'bad', blocked: 'warn', overdue: 'warn' })
const capped = (items, rows, more) => `($all := ${items}; $n := $count($all); $out := ($n > ${rows} ? $all[[0..${rows - 2}]] : $all);
  $out := $n > ${rows} ? $append($out, [${more(`$string($n - ${rows - 1})`)}]) : $out; $count($out) > 0 ? $out : [])`
const MOBILE_SEAL_TONES = () => toneMappings([['ok', C.ok], ['wait', C.idle], ['na', C.idle], ['bad', C.bad]])
const BILLING_YESTERDAY_ORGANIZE = { id: 'organize', options: { renameByName: { gross: '實際花費', net: '實付', credit: '抵免' },
  indexByName: { gross: 0, net: 1, credit: 2 } } }

function mobile(q, mode) {
  const real = mode !== 'fixture'
  const seal = kpi('今日封存', [q(SEAL, { root: `{ 'today': ($s := summary.today_status; $s = 'sealed' ? 'ok|已封存' : $s = 'waiting' ? 'wait|等待中'
      : $s = 'missing' ? 'bad|未封存' : 'na|休市'), 'at': summary.today_sealed_at ? $fromMillis($toMillis(summary.today_sealed_at), '[H01]:[m01]', '+0800') : '—',
      'miss': summary.missing_days }`, columns: [S('today', '狀態'), S('at', '時間'), N('miss', '14 日缺')] })], 0, 3, 24, 3,
  [{ name: '狀態', mappings: MOBILE_SEAL_TONES() }, { name: '時間' }, { name: '14 日缺', th: th([C.txt, null], [C.warn, 1], [C.bad, 3]) }])
  seal.options = { ...seal.options, orientation: 'horizontal', text: { titleSize: 12, valueSize: 18 } }
  seal.description = '今天的正式計畫有沒有在盤前 08:45 截止前封存：已封存＝綠、截止前還沒有＝灰（等待中）、過了截止還沒有＝紅；休市日顯示「休市」。14 日缺＝近 14 天交易日裡未封存的天數。'

  const yesterdayTarget = real
    ? { refId: 'A', datasource: BIGQUERY_DS, editorMode: 'code', rawQuery: true, format: 1, project: GCP_PROJECT,
      rawSql: `SELECT SUM(cost) AS gross, SUM(cost) + SUM(${CREDITS}) AS net, 0 - SUM(${CREDITS}) AS credit FROM ${BILLING} WHERE _PARTITIONTIME >= TIMESTAMP(DATE_SUB(${TODAY_TW}, INTERVAL 2 DAY)) AND DATE(usage_start_time, 'Asia/Taipei') = DATE_SUB(${TODAY_TW}, INTERVAL 1 DAY)` }
    : q('mock:billing-yesterday', { root: 'rows', columns: [N('gross', 'gross'), N('net', 'net'), N('credit', 'credit')] })
  const yesterdayCost = { type: 'stat', title: '昨日 GCP 實費', gridPos: gp(0, 6, 24, 3), datasource: yesterdayTarget.datasource, targets: [yesterdayTarget],
    description: '昨天（台灣日期）的 GCP 實際花費（抵免前）、扣抵免後實付與抵免金額。來源：BigQuery 帳單明細匯出（新台幣）；帳單資料晚幾小時到一兩天才齊，不含 Cloudflare、Modal。',
    transformations: [BILLING_YESTERDAY_ORGANIZE],
    options: { reduceOptions: { calcs: ['lastNotNull'], fields: '/.*/', values: false }, orientation: 'horizontal', textMode: 'value_and_name', wideLayout: false,
      colorMode: 'value', graphMode: 'none', justifyMode: 'auto', showPercentChange: false, text: { titleSize: 12, valueSize: 18 } },
    fieldConfig: { defaults: { unit: TWD, decimals: 0, thresholds: th([C.txt, null]), noValue: NO_SOURCE }, overrides: [
      { matcher: { id: 'byRegexp', options: '.*' }, properties: [{ id: 'noValue', value: '—' }] },
      { matcher: { id: 'byName', options: '實付' }, properties: [{ id: 'thresholds', value: th([C.sub, null]) }] },
      { matcher: { id: 'byName', options: '抵免' }, properties: [{ id: 'thresholds', value: th([C.sub, null]) }] },
    ] } }

  let y = 9
  const chain = fitPhone(phoneTable('流程鏈（每日）', q(STATE, { root: MOBILE_CHAIN, columns: [S('stage', '站'), S('status', '狀態'), S('eta', '預估'), S('due', '截止')] }), y, MOBILE_ROWS + 2,
    { auto: '狀態', fixed: { 站: 154 }, tone: ['狀態'], hidden: ['預估', '截止'], details: { 站: ['預估', '截止'] }, empty: '今天的流程鏈還沒有資料',
      desc: '每日鏈狀態與未完成必要階段的截止餘裕（合併自原流程鏈與未完成必要階段兩表），最嚴重的在上：失敗、中止／漏跑、逾時、卡住、被擋住、趕不上、應跑未跑、執行中、等待中，接著列尚未完成且有預估餘裕的必要階段（餘裕最緊的在上，餘＝距截止剩多久、超＝預估超過截止）；'
        + `超過 ${MOBILE_ROWS} 站時最後一列寫還有幾站，已完成／略過與其他未開始的站各收成一列。點站名看預估完成時間與截止。` }),
  { 站: [...Object.values(PHONE_LABELS), '另有 99 站', '其他 99 站', '其他站'], 狀態: MOBILE_STATUSES })
  y += chain.gridPos.h
  const todo = fitPhone(phoneTable('要處理', q(ALERTS, { root: capped(`$sort(rows, function($a, $b) {(
        $ra := $lookup(${TODO_RANK}, $a.kind); $rb := $lookup(${TODO_RANK}, $b.kind); $ra := $ra ? $ra : 9; $rb := $rb ? $rb : 9;
        $ra = $rb ? $a.failures_14d < $b.failures_14d : $ra > $rb )}).{ 'item': ${phoneStage},
        'state': ($k := ${ALERT_KIND()}; $t := $lookup(${ALERT_TONES}, kind);
          ($t ? $t : 'warn') & '|' & (kind = 'failed' and $type(failures_14d) = 'number' and failures_14d > 0
            ? '失敗 ' & $string(failures_14d) & '次・' & ${SHORT_DURATION('minutes')}
            : $lookup(${STATUS_LABELS_JSONATA}, $k) & '・' & ${SHORT_DURATION('minutes')})),
        'reason': '原因：' & ${phoneBrief()} & ($type(failures_14d) = 'number' and failures_14d > 0 ? '（14 天第 ' & $string(failures_14d) & ' 次）' : ''),
        'when': '業務日 ' & business_date & (expected_by ? '｜截止 ' & $fromMillis($toMillis(expected_by), '[M01]/[D01] [H01]:[m01]', '+0800') : '') }`,
      PHONE_TODO_ROWS, (n) => `{ 'item': '另有 ' & ${n} & ' 筆', 'state': 'idle|看完整版', 'reason': '', 'when': '' }`),
    columns: [S('item', '事項'), S('state', '狀況'), S('reason', '原因'), S('when', '時間')] }), y, PHONE_TODO_ROWS,
    { auto: '事項', fixed: { 狀況: 152 }, tone: ['狀況'], hidden: ['原因', '時間'], details: { 事項: ['原因', '時間'] }, empty: '沒有需要處理的事項',
      desc: `四條鏈裡失敗、逾時、卡住、漏跑的站，和過了 09:10 仍被擋住的盤中監控（合併原要處理與失敗中的階段），最嚴重與近 14 天失敗最多的在上；超過 ${PHONE_TODO_ROWS} 筆時最後一列寫還有幾筆。`
        + '日／盤／週／月＝每日、盤中、每週、每月鏈；失敗項目直接標出近 14 天次數與持續時間。點事項看原因與截止。' }),
  { 事項: [...PHONE_STAGES, '另有 99 筆'], 狀況: [...['失敗', '漏跑', '卡住', '逾時', '被擋住'].flatMap((w) => DURATIONS.map((d) => `${w}・${d}`)),
    ...DURATIONS.map((d) => `失敗 14次・${d}`), '看完整版'] })
  y += todo.gridPos.h
  const problem = `status != 'ok' and status != 'ready'`
  const readyWord = (latest) => `($v := $lookup(${JSON.stringify(Object.fromEntries(Object.entries(READINESS_VOCAB).map(([k, [w, t]]) => [k, `${t}|${w}`])))}, status);
    ($v ? $v : 'warn|異常') & (${latest} ? '・' & $replace($substring(${latest}, 5), '-', '/') : ''))`
  const readiness = fitPhone(phoneTable('資料就緒：只列有問題的', q(READINESS, { root: capped(`$sort($append(
        rows[${problem}].{ 'rank': $lookup(${READINESS_RANK}, status), 'name': label, 'state': ${readyWord('latestDate')},
          'note': ${READINESS_ROWS('value')} & '｜' & ${READINESS_DETAIL('detail')} },
        checks[${problem} and id != 'market_dashboard_materialization'].{ 'rank': $lookup(${READINESS_RANK}, status), 'name': ($n := $lookup(${CHECK_NAMES}, id); $n ? $n : label),
          'state': ${readyWord('latest_date')}, 'note': ${CHECK_DETAIL} }),
      function($a, $b) { ($type($a.rank) = 'number' ? $a.rank : 9) > ($type($b.rank) = 'number' ? $b.rank : 9) })`,
      PHONE_LIST_ROWS, (n) => `{ 'name': '另有 ' & ${n} & ' 項', 'state': 'idle|看完整版', 'note': '' }`),
    columns: [S('name', '項目'), S('state', '狀態'), S('note', '說明')] }), y, PHONE_LIST_ROWS,
    { auto: '項目', fixed: { 狀態: 104 }, tone: ['狀態'], hidden: ['說明'], details: { 項目: ['說明'] }, empty: '全部到齊',
      desc: `沒到齊的資料集，缺漏在前；狀態後＝最新一筆資料的日期；超過 ${PHONE_LIST_ROWS} 項時最後一列寫還有幾項。點項目看說明。` }),
  { 項目: [...readFileSync(join(here, '../../../worker/src/monitoring/dataReadiness.ts'), 'utf8').matchAll(/label: '([^']*)'/g)].map((m) => m[1])
      .concat(Object.values(JSON.parse(CHECK_NAMES)), '另有 99 項'),
    狀態: Object.values(READINESS_VOCAB).map(([w]) => `${w}・12/31`).concat('異常・12/31', '看完整版') })
  y += readiness.gridPos.h
  const phoneCicdUnits = { 'Cloud Run jobs（10）': 'CR jobs（10）', 'Modal 策略挖掘': 'Modal 挖掘' }
  const phoneCicdStates = { ...CICD_UNIT_STATES, split: ['bad', '與 ctrl 不同版'] }
  const deploy = fitPhone(phoneTable('線上版本', q(CICD, { root: `units.{ 'unit': ($u := $lookup(${JSON.stringify(phoneCicdUnits)}, unit); $u ? $u : unit), 'state': $lookup(${cicdWords(phoneCicdStates, true)}, state)
        & ($type(behind_commits) = 'number' and behind_commits > 0 ? '・差 ' & $string(behind_commits) : '') }`,
    columns: [S('unit', '單位'), S('state', '狀態')] }), y, 8,
    { auto: '單位', fixed: { 狀態: 196 }, tone: ['狀態'], empty: '讀不到部署狀態', desc: `${CICD_DESC_UNITS}差＝落後幾個 commit。` }),
  { 單位: ['Worker', '監控 Worker', 'Pages', 'Controller', 'CR jobs（10）', 'Modal ML', 'Modal 挖掘', 'Gateway'], 狀態: Object.values(phoneCicdStates).map(([, w]) => `${w}・差 999`) })
  return [verdict(q, 0, 0, 24, 3), seal, yesterdayCost, chain, todo, readiness, deploy]
}

/* ---- v5 preview pages (dashboard_rethink_v5.md §2–3): each question gets the chart its data shape asks for. ---- */

/** Grid row names: the Canvas's short names, and the two parents the Canvas draws as their sub-stages. */
const SLACK_LABELS = { ...SHORT_LABELS, pipeline: 'L3 Pipeline', 'ml-predict': 'ML Predict', 'finlab-v4-backfill': 'FinLab canonical' }
const SLACK_NAMES = JSON.stringify(SLACK_LABELS)
/** The L3 Pipeline deadline from the Worker's stage catalog, in minutes after the business date's Taiwan midnight:
 * ntd('HH:MM') is that time on the next trading day, drawn as the next morning (a weekday's next trading day). */
const PIPELINE_DEADLINE = (() => {
  const match = /stageId: 'pipeline',.*expectedBy: ntd\('(\d\d):(\d\d)'\)/.exec(readFileSync(join(here, '../../../worker/src/lib/opsChainStageCatalog.ts'), 'utf8'))
  if (!match) throw new Error('pipeline deadline not found in opsChainStageCatalog.ts')
  return 24 * 60 + Number(match[1]) * 60 + Number(match[2])
})()
/** Clock times are drawn on one reference day (and the morning after it) so the axis reads HH:mm. */
const CLOCK_BASE = Date.parse('2000-01-01T00:00:00+08:00')
/** When the L3 Pipeline finished, as a clock time on the day after CLOCK_BASE: its Taiwan time of day, a time from 18:00
 * read as the evening before (it starts after the evening chain, so an afternoon finish is a late rerun, drawn past the deadline). Not completed_at − business date: a Friday's run finishes on Monday morning, three days
 * on, which stretched the axis over 80 hours and scrambled its ticks (② 12/2: 09:40, 19:46, 05:53, 16:00). */
const TAIL_CLOCK = `($tod := ($toMillis(completed_at) + 28800000) % 86400000; ${CLOCK_BASE} + ($tod < 64800000 ? 86400000 : 0) + $tod)`
const MIN_MS = 60_000
/** A history row that finished: completed_at is set only for a final status, and only a success is measured. */
const SLACK_ROWS = `rows[optional = false and status = 'success' and completed_at and expected_by]`
/** A spark (number + line) moved to another column. */
const moveSpark = (panels, x, w) => [panels].flat().map((panel) => Object.assign(panel, { gridPos: { ...panel.gridPos, x, w } }))
/** State timeline over Cloud Monitoring series, one row per series: grey when nothing runs, blue when something does. */
const gcpStates = (title, target, x, y, w, h, o = {}) => ({ type: 'state-timeline', title, description: o.desc ?? '', gridPos: gp(x, y, w, h), datasource: GCP_DS,
  targets: [target], timeFrom: o.timeFrom, hideTimeOverride: true,
  options: { showValue: 'never', rowHeight: 0.7, mergeValues: true, alignValue: 'left', legend: { showLegend: false, displayMode: 'list', placement: 'bottom' },
    tooltip: { mode: 'single' } },
  fieldConfig: { defaults: { noValue: o.empty ?? NO_SOURCE, color: { mode: 'thresholds' }, thresholds: th([C.dim, null], [C.run, 0.5]),
    mappings: [{ type: 'value', options: { 0: { text: o.off ?? '沒有', index: 0 } } }, { type: 'range', options: { from: 0.5, to: 1e9, result: { text: o.on, index: 1 } } }],
    custom: { fillOpacity: 100, lineWidth: 0 } }, overrides: [] } })

function today5(q) {
  const panels = today(q)
  doneOfTotal(q, panels[0])
  return panels
}
/** 必要階段 as done / total. */
function doneOfTotal(q, gauge) {
  const state = (root, columns, refId) => q(STATE, { root, columns, refId })
  const active = 'current[active = true]'
  const counts = [state(`${active}.{ 'done': required_done }`, [N('done', '完成')], 'A'),
    state(`${active}.{ 'total': required_total, 'all': required_total, 'unit': 'suffix: / ' & $string(required_total) }`,
      [N('total', 'total'), N('all', 'all'), S('unit', 'unit')], 'B')]
  // The total is both the arc's end and its unit, so the number reads "9 / 26".
  return Object.assign(gauge, { targets: counts, datasource: counts[0].datasource, description: '這一輪已完成的必要階段／必要階段總數；全部完成時轉綠。',
    transformations: [{ id: 'configFromData', options: { configRefId: 'B', mappings: [{ fieldName: 'total', handlerKey: 'max' },
      { fieldName: 'all', handlerKey: 'threshold1' }, { fieldName: 'unit', handlerKey: 'unit' }] } }] })
}

function health5(q) {
  const v4 = health(q)
  const [daily, intraday] = HISTORIES
  const deadline = PIPELINE_DEADLINE
  const clock = (minutes) => CLOCK_BASE + minutes * MIN_MS
  const repeat = v4.find((panel) => panel.title === '重複失敗')
  // 「每週」needs 50px with padding; at 48 the grid overflows by 2px and draws a horizontal scrollbar.
  repeat.fieldConfig.overrides.find((o) => o.matcher.options === '鏈').properties.find((p) => p.id === 'custom.width').value = 52
  const lane = (id) => v4.find((panel) => panel.title === OTHER_TITLES[id])
  const troubled = ([path, name], refId, order) => q(path, { refId, columns: [T('time', 'time'), S('stage', 'stage'), S('result', 'result')],
    // Infinity serves an empty match as a frame without fields, which the state timeline reports as "Data does not have a
    // time field" instead of its noValue; a quiet window is one 正常 row over the whole window.
    root: `($bad := $distinct(rows[result in ['error', 'blocked', 'retry_success']].stage_id); $bad ? ${order('rows[stage_id in $bad]')}.{ 'time': time,
      'stage': '${name}｜' & label, 'result': ${RESULT} } : { 'time': ${DAY_TIME('from')}, 'stage': '${name}｜14 天內沒有站出狀況', 'result': 'ok' })` })
  // A count of past failures is not an alert by itself (they are listed below); amber only from about one a business day.
  Object.assign(v4[2][0].fieldConfig.defaults, { thresholds: th([C.txt, null], [C.warn, 10]) })
  v4[2][0].description = '近 14 個業務日失敗或中止的站次合計（10 次以上標琥珀）；折線＝每天幾站。'
  // Long rows (time, stage, margin) split into one row per stage, in order of first appearance (Canvas order), as the state panels do.
  const byStage = (panel) => Object.assign(panel, { transformations: [...panel.transformations,
    { id: 'partitionByValues', options: { fields: ['stage'], keepFields: false, naming: { asLabels: true } } }],
  fieldConfig: { ...panel.fieldConfig, defaults: { ...panel.fieldConfig.defaults, displayName: '${__field.labels.stage}' } } })
  return [
    ...v4.slice(0, 4),
    // A status-history grid (one row per stage, one cell per business day) so each band is a flat colour, not a gradient.
    byStage(grid('距截止的餘裕（必要階段 × 業務日）', q(HISTORY, { root: `${byChainOrder(SLACK_ROWS, 'time')}.{ 'time': time,
      'stage': ($n := $lookup(${SLACK_NAMES}, stage_id); $n ? $n : label), 'margin': $round(($toMillis(expected_by) - $toMillis(completed_at)) / ${MIN_MS}) }`,
    columns: [T('time', 'time'), S('stage', 'stage'), N('margin', '餘裕')] }),
      0, 4, 16, 12, { unit: 'm', th: th([C.bad, null], [C.warn, 0], [COOL.margin[0], 10], [COOL.margin[1], 30], [COOL.margin[2], 60]),
        desc: '一格＝一個必要階段一個業務日，顏色＝完成時離截止還剩幾分鐘：深藍＝60 分以上，青＝30–60 分，灰藍＝10–30 分，'
          + '琥珀＝不到 10 分（快趕不上），紅＝超過截止（與今天頁流程鏈的底色同一組門檻）。同一列由左往右變淺、變琥珀＝這一站越跑越慢。列順序＝今天頁的流程鏈。'
          + '只算成功完成的必要階段（截止－完成時間）；失敗、略過、還沒完成的格子是空的。截止是下一個交易日的站，週五的餘裕會多出週末。' })),
    donut('失敗分類（14 天）', q(FAILURE_CLASSES, { root: `{ '最終失敗': classes.final_failure, '上游擋下': classes.upstream_blocked,
      '重試後成功': classes.recovered, '進行中': classes.in_progress, '其他': classes.orphan_running + classes.unsettled_triggered + classes.designed_retry }`,
    columns: FAILURE_CLASS_SERIES.map(([name]) => N(name, name)) }), 16, 4, 8, 12, { colors: FAILURE_CLASS_SERIES.map(([name, , color]) => [name, color]),
      desc: `14 天內非成功排程執行的各類占比，${FAILURE_CLASS_NOTE}` }),
    { type: 'timeseries', title: 'L3 Pipeline 收尾時間', gridPos: gp(0, 16, 10, 8),
      description: `每個業務日夜間 L3 Pipeline 全部完成的時間（隔天早上），虛線＝截止 ${new Date(clock(deadline) + 8 * 3600_000).toISOString().slice(11, 16)}；`
        + '紅區＝超過截止、琥珀＝截止前 15 分內。點越來越往上＝夜鏈越跑越晚。只畫成功完成的業務日。',
      // The clock time is when it finished, on the morning after CLOCK_BASE (TAIL_CLOCK).
      targets: [q(HISTORY, { root: `rows[stage_id = 'pipeline' and status = 'success' and completed_at].{ 'time': time,
        'tail': ${TAIL_CLOCK} }`, columns: [T('time', 'time'), N('tail', '完成時間')] })],
      options: { legend: { showLegend: false, displayMode: 'list', placement: 'bottom', calcs: [] }, tooltip: { mode: 'single' } },
      // Only the last 15 minutes before the deadline (amber) and past it (red) are shaded; before that nothing.
      fieldConfig: { defaults: { noValue: NO_SOURCE, color: { mode: 'fixed', fixedColor: COOL.cat[0] },
        thresholds: th(['transparent', null], [C.warn, clock(deadline - 15)], [C.bad, clock(deadline)]),
        custom: { drawStyle: 'line', lineWidth: 2, lineInterpolation: 'linear', showPoints: 'always', pointSize: 6, fillOpacity: 0, spanNulls: true,
          axisSoftMin: clock(deadline - 120), axisSoftMax: clock(deadline + 20), thresholdsStyle: { mode: 'line+area' } } },
        // On the value only: in the defaults the time axis would read HH:mm too.
        overrides: [{ matcher: { id: 'byName', options: '完成時間' }, properties: [{ id: 'unit', value: 'time:HH:mm' }] }] } },
    states('state-timeline', '出過狀況的站（14 天）', [troubled(daily, 'A', (rows) => byChainOrder(rows, 'time')),
      troubled(intraday, 'B', (rows) => `$sort(${rows}, function($a, $b) { $a.position > $b.position or ($a.position = $b.position and $a.time > $b.time) })`)],
    'stage', 10, 16, 14, 8, { empty: '14 天內沒有', opts: { mergeValues: true },
      desc: '只列 14 天內失敗、中止或重試後才完成過的站（每日＋盤中），一列＝一站每個業務日的最終結果；一條鏈全部正常時只顯示一列「14 天內沒有站出狀況」。' }),
    ...['weekly_research', 'monthly_artifact'].map((id, i) => Object.assign(lane(id), { gridPos: gp(i ? 16 : 0, 24, i ? 8 : 16, 6) })),
    Object.assign(lane('intraday_guard'), { gridPos: gp(0, 30, 11, 8) }),
    Object.assign(repeat, { gridPos: gp(11, 30, 13, 8) }),
  ]
}
const OTHER_TITLES = { weekly_research: '每週研究', monthly_artifact: '每月產出', intraday_guard: '盤中守門與收盤帳務' }

const REQUESTS = ['resource.type', '=', 'cloud_run_revision', 'AND', 'metric.type', '=', 'run.googleapis.com/request_count']
const LATENCIES = ['resource.type', '=', 'cloud_run_revision', 'AND', 'metric.type', '=', 'run.googleapis.com/request_latencies']
const HOURS = Array.from({ length: 24 }, (_, h) => String(h).padStart(2, '0'))

/** Workers Paid included usage per billing period (developers.cloudflare.com workers / d1 / kv pricing, read 2026-11-28):
 * Workers 10M requests; D1 25B rows read, 50M rows written, 5 GB stored (all databases summed); KV 10M reads, 1M writes, 1 GB. */
const CF_INCLUDED = { requests: 1e7, rowsRead: 25e9, rowsWritten: 5e7, d1Bytes: 5e9, kvReads: 1e7, kvWrites: 1e6, kvBytes: 1e9 }
/** Rows read and written in every D1 database, per hour (UTC), over the page's time range. */
const CF_D1_HOURLY = `query($a: string!, $since: Time!, $until: Time!) { viewer { accounts(filter: { accountTag: $a }) {
  d: d1AnalyticsAdaptiveGroups(limit: 10000, filter: { datetimeHour_geq: $since, datetimeHour_lt: $until }, orderBy: [datetimeHour_ASC]) { dimensions { datetimeHour } sum { rowsRead rowsWritten } } } } }`
/** This billing period's usage so far, and the latest stored size of every D1 database and KV namespace. */
const CF_PERIOD = `query($a: string!, $start: Time!, $until: Time!, $day: Date!) { viewer { accounts(filter: { accountTag: $a }) {
  w: workersInvocationsAdaptive(limit: 10000, filter: { datetime_geq: $start, datetime_lt: $until }) { sum { requests } }
  d: d1AnalyticsAdaptiveGroups(limit: 10000, filter: { datetimeHour_geq: $start, datetimeHour_lt: $until }) { sum { rowsRead rowsWritten } }
  ds: d1StorageAdaptiveGroups(limit: 10000, filter: { date_geq: $day }, orderBy: [date_DESC]) { dimensions { date databaseId } max { databaseSizeBytes } }
  k: kvOperationsAdaptiveGroups(limit: 10000, filter: { datetime_geq: $start, datetime_lt: $until }) { dimensions { actionType } sum { requests } }
  ks: kvStorageAdaptiveGroups(limit: 10000, filter: { date_geq: $day }, orderBy: [date_DESC]) { dimensions { date namespaceId } max { byteCount } } } } }`
/** A billing-period variable as the UTC midnight of its date. A value that did not resolve (empty, or the literal
 * \${…}) reads as 1970-01-01, so nothing here throws (Go JSONata evaluates both sides of `and` / `or` and of nothing
 * else is that assumed); the roots then return no rows and the panel shows its noValue. */
const cfDay = (name) => `$toMillis(($d := '\${${name}}'; $contains($d, /^[0-9]{4}-[0-9]{2}-[0-9]{2}/) ? $substring($d, 0, 10) : '1970-01-01') & 'T00:00:00Z')`
/** Each product's share of its included amount: what this period's pace comes to by the period's end for requests and
 * rows, the latest stored size for storage. The elapsed share is at least a day's, or the first hours of a period would
 * multiply a few requests into hundreds of times the included amount. A GraphQL error (HTTP 200, `data: null`) gives no
 * rows, not seven zeros. */
const CF_QUOTA_ROOT = `($a := data.viewer.accounts[0]; $s := ${cfDay('cf_period_start')}; $e := ${cfDay('cf_period_end')};
  $len := $e > $s ? $e - $s : 86400000; $f := $max([($toMillis($now()) - $s) / $len, 86400000 / $len]);
  $pace := function($used, $included) { $round(($used ? $used : 0) / $f / $included * 100, 1) };
  $d1 := $a.ds[0].dimensions.date; $kv := $a.ks[0].dimensions.date;
  $exists($a) and $s > 0 and $e > $s ? [{ 'product': 'Workers 請求', 'pct': $pace($sum($a.w.sum.requests), ${CF_INCLUDED.requests}) },
   { 'product': 'D1 讀取列', 'pct': $pace($sum($a.d.sum.rowsRead), ${CF_INCLUDED.rowsRead}) },
   { 'product': 'D1 寫入列', 'pct': $pace($sum($a.d.sum.rowsWritten), ${CF_INCLUDED.rowsWritten}) },
   { 'product': 'D1 儲存', 'pct': $round(($b := $sum($a.ds[dimensions.date = $d1].max.databaseSizeBytes); $b ? $b : 0) / ${CF_INCLUDED.d1Bytes} * 100, 1) },
   { 'product': 'KV 讀取', 'pct': $pace($sum($a.k[dimensions.actionType = 'read'].sum.requests), ${CF_INCLUDED.kvReads}) },
   { 'product': 'KV 寫入', 'pct': $pace($sum($a.k[dimensions.actionType = 'write'].sum.requests), ${CF_INCLUDED.kvWrites}) },
   { 'product': 'KV 儲存', 'pct': $round(($b := $sum($a.ks[dimensions.date = $kv].max.byteCount); $b ? $b : 0) / ${CF_INCLUDED.kvBytes} * 100, 1) }]
  : [])`
/** One row per Taiwan day, one column per Taiwan hour (`r00`…`r23`): the hours with no D1 traffic stay empty. */
const cfD1GridRoot = (prefix, field) => `($h := data.viewer.accounts[0].d.{ 'ms': $toMillis(dimensions.datetimeHour) + 28800000, 'v': sum.${field} };
  $distinct($h.$floor(ms / 86400000)).($d := $; $merge($append([{ 'time': $fromMillis($d * 86400000 - 28800000) }],
    $h[$floor(ms / 86400000) = $d].($hh := $floor((ms % 86400000) / 3600000); { '${prefix}' & ($hh < 10 ? '0' : '') & $string($hh): v })))))`

/** Cloudflare's charges per day and line item (USD, the account's billing currency; a day behind), this period and the one before. */
const CF_USAGE = '/accounts/${cf_account}/billable-usage?from=${cf_usage_from}&to=${cf_usage_to}'
/** Periods by their start date (YYYY-MM-DD): `$sd` this one's ('' when the variable did not resolve), `$p` the previous
 * one's (the latest earlier start in the range; absent in an account's first period), `$fee` the plan fee (0 when its
 * variable did not resolve). No call here can throw on an unresolved variable. */
const CF_PERIODS = `$sd := ($d := '\${cf_period_start}'; $contains($d, /^[0-9]{4}-[0-9]{2}-[0-9]{2}/) ? $substring($d, 0, 10) : '');
  $fs := '\${cf_plan_fee}'; $fee := $number($contains($fs, /^[0-9]+(\\.[0-9]+)?$/) ? $fs : '0'); $r := result;
  $p := $sort($distinct($r.$substring(BillingPeriodStart, 0, 10))[$ < $sd])[-1];`
/** One period's bill so far: its line items plus the plan fee. `[…]` around the amounts makes no rows yet (the day the
 * period starts; the export runs a day behind) sum to 0, so the card reads the fee alone. No period, no row. */
const cfPeriodTotal = (period) => `(${CF_PERIODS} $exists(${period}) and ${period} != '' ?
  { 'usd': $round($sum([$r[$substring(BillingPeriodStart, 0, 10) = ${period}].BilledCost]) + $fee, 2) } : {})`
const USD = 'prefix:US$'
const CF_COST_NOTE = '來源：Cloudflare 帳單用量 API（美元，Cloudflare 以美元計費；GCP 面板是新台幣），資料到昨天。帳單週期從續約日起算（不是每月 1 日）。'

function resources5(q, mode) {
  const cost = costPanels(q, mode)
  // Fixture builds draw the authored Cloudflare rows (mock:, as the billing rows stand in for BigQuery); every other build
  // reads Cloudflare through sv-cloudflare-api.
  const cloudflare = mode !== 'fixture'
  const d1Grid = (prefix, field) => {
    const columns = [T('time', 'time'), ...HOURS.map((h) => N(`${prefix}${h}`, h))]
    return cloudflare ? cloudflareQuery(CF_D1_HOURLY, { since: '${__from:date:iso}', until: '${__to:date:iso}' }, { root: cfD1GridRoot(prefix, field), columns })
      : q('mock:cloudflare-d1-grid', { root: 'rows', columns })
  }
  const quotaColumns = [S('product', 'product'), N('pct', '用量')]
  const quota = cloudflare ? cloudflareQuery(CF_PERIOD, { start: '${cf_period_start}', until: '${__to:date:iso}', day: '${__from:date:YYYY-MM-DD}' },
    { root: CF_QUOTA_ROOT, columns: quotaColumns }) : q('mock:cloudflare-quota', { root: 'rows', columns: quotaColumns })
  const cfCost = (mock, root, columns) => (cloudflare ? cloudflareGet(CF_USAGE, { root, columns }) : q(mock, { root: 'rows', columns }))
  const usd = [N('usd', '金額')]
  // Cost split by provider (Wei 11/28): the GCP panels say GCP in their titles, Cloudflare has its own. Six units wide
  // each: at 1440 with the menu docked a 4-unit panel is 162 px and its title gets 72 px. 最近一天 is the last point of
  // 本月累計's line (hover), so it has no card of its own here.
  const gcp = (panels, title) => { [panels].flat()[0].title = title; return panels }
  return [
    ...moveSpark(gcp(cost.month, 'GCP 本月累計'), 0, 6), ...moveSpark(gcp(cost.forecast, 'GCP 月底預估'), 6, 6),
    spark('Cloudflare 本期累計', cfCost('mock:cloudflare-cost-period', cfPeriodTotal('$sd'), usd), 12, 0, 6, 4, { line: false, unit: USD, dec: 2,
      desc: `本期到昨天的 Cloudflare 帳單金額，含方案月費。內含額度先扣，用完才開始計費，所以每期前幾天通常只有月費。${CF_COST_NOTE}` }),
    spark('Cloudflare 上期帳單', cfCost('mock:cloudflare-cost-last', cfPeriodTotal('$p'), usd), 18, 0, 6, 4, { line: false, unit: USD, dec: 2,
      desc: `上一個帳單週期的 Cloudflare 總額，含方案月費。${CF_COST_NOTE}` }),
    ...spark('Cloud Run 請求', gcpSeries('A', REQUESTS, null, 'ALIGN_SUM', '+3600s', '請求'), 19, 4, 5, 8,
      { calc: 'sum', unit: 'short', desc: '所選時間內所有 Cloud Run 服務的請求數合計；折線＝每小時。' }),
    // D1 databases by their Worker binding name in English, Wei's own words for them (11/28), less the _DB the title
    // already says (LEARNING_DB → LEARNING). Fixed gauge size (sizing manual): a 375 px phone wraps them 3 to a row, each
    // wide enough for EXECUTION; auto sizing kept 4 to a row there and cut the names (LEAR…). Text sizes auto so 91.3% fits.
    gauges('D1 各資料庫用量', q(CAPACITY, { root: `$sort(rows, function($a, $b) { $a.utilization_pct < $b.utilization_pct }).{ 'db': $not($exists(binding_name)) ? 'UNKNOWN' : $contains(binding_name, '_DB') ? $substringBefore(binding_name, '_DB') : binding_name, 'pct': utilization_pct }`,
      columns: [S('db', 'db'), N('pct', 'pct')] }), 'db', 'pct', 0, 4, 19, 8,
    { dec: 1, minViz: [105, 80], autoText: true, desc: '每個 D1 庫用了 10 GB 上限的幾成，最滿的在左；80% 起琥珀、90% 起紅（硬門檻）。' }),
    hbars('Cloudflare 內含額度', quota, 'product', 0, 12, 8, 8,
      { unit: 'percent', dec: 1, softMin: 0, softMax: 100, th: th([C.ok, null], [C.warn, 100]),
        desc: 'Workers Paid 方案每個帳單週期（依續約日，不是每月 1 日）內含的用量。請求、讀寫列＝照本期到目前的速度，到期末會用掉內含量的幾成；儲存＝最新一天的大小 ÷ 內含量。超過 100% 的部分照量計費（琥珀）。內含量：Workers 1,000 萬請求；D1 讀 250 億列、寫 5,000 萬列、存 5 GB；KV 讀 1,000 萬、寫 100 萬、存 1 GB。' }),
    // No Cloudflare 上期各項 beside it since 11/28: a paid bill's items change no decision, and Cloudflare 內含額度 already
    // shows what runs over. Each bar keeps its service's colour (Wei 11/28 + Cloud SQL aqua, no dual-colour stacking);
    // net and credit stay in the multi-field tooltip (HIDE_FROM_VIZ).
    (() => {
      const panel = hbars('GCP 本月各服務', cost.byServiceDonut.targets[0], 'svc', 8, 12, 8, 8, { unit: TWD, desc: cost.byServiceDonut.description,
        colorBy: 'svc', th: th([COOL.unnamed, null]), overrides: [
          { matcher: { id: 'byName', options: 'svc' }, properties: [{ id: 'mappings', value: [{ type: 'value',
            options: Object.fromEntries([...SERVICE_COLORS, ['其他', SERVICE_OTHER]].map(([name, color], index) => [name, { color, index }])) }] }] },
          HIDE_FROM_VIZ('實付'), HIDE_FROM_VIZ('抵免'),
        ] })
      panel.options.tooltip = { mode: 'multi' }
      return Object.assign(panel, { timeFrom: MONTH, hideTimeOverride: true,
        transformations: [{ id: 'organize', options: { renameByName: { gross: '實際花費', net: '實付', credit: '抵免' },
          indexByName: { svc: 0, gross: 1, net: 2, credit: 3 } } }] })
    })(),
    Object.assign(cost.cumulative, { title: 'GCP 本月累計成本', gridPos: gp(16, 12, 8, 8) }),
    cost.byServiceHeatmap,
    heatmap('D1 讀取列（日 × 時）', d1Grid('r', 'rowsRead'), 0, 28, 8, 8, { fill: COOL.seq.reads, steps: 5, unit: 'short', top: true,
      desc: '一格＝一天的一個小時（台灣時間），所有 D1 庫讀取的列數合計，越亮越多（沒有讀取＝與背景同色）；看晚鏈 21:45–23:30 的尖峰是否變寬或變亮。來源：Cloudflare GraphQL Analytics。' }),
    heatmap('D1 寫入列（日 × 時）', d1Grid('w', 'rowsWritten'), 8, 28, 8, 8, { fill: COOL.seq.writes, steps: 5, unit: 'short', top: true,
      desc: '一格＝一天的一個小時（台灣時間），所有 D1 庫寫入的列數合計，越亮越多。來源：Cloudflare GraphQL Analytics。' }),
    // Per-service p95 only (AQ-4, 4 lines): p50 + p95 across 4 services would draw 8 overlapping lines.
    { type: 'timeseries', title: 'Cloud Run 延遲 p95', gridPos: gp(16, 28, 8, 8), datasource: GCP_DS,
      description: '各 Cloud Run 服務每 6 小時的請求延遲 p95（Cloud Monitoring distribution 依服務分組取 95 百分位，共 4 條：ml-controller、shioaji-proxy、shioaji-research、stockvision-execution-gateway）；縱軸是對數。',
      targets: [gcpSeries('A', LATENCIES, 'resource.label.service_name', 'ALIGN_DELTA', '+21600s', '{{resource.label.service_name}}', 'REDUCE_PERCENTILE_95')],
      options: { legend: { showLegend: true, displayMode: 'list', placement: 'bottom', calcs: [] }, tooltip: { mode: 'multi' } },
      fieldConfig: { defaults: { unit: 'ms', decimals: 0, noValue: NO_SOURCE, color: { mode: 'palette-classic' },
        custom: { drawStyle: 'line', lineWidth: 2, fillOpacity: 0, showPoints: 'never', spanNulls: true, scaleDistribution: { type: 'log', log: 10 } } },
      overrides: [['ml-controller', COOL.cat[0]], ['shioaji-proxy', COOL.cat[1]], ['shioaji-research', COOL.cat[2]],
        ['stockvision-execution-gateway', COOL.cat[3]]].map(([name, color]) => ({ matcher: { id: 'byName', options: name },
        properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: color } }] })) } },
    gcpStates('Cloud Run 服務執行個體', gcpSeries('A', INSTANCES, 'resource.label.service_name', 'ALIGN_MAX', '+3600s', '{{resource.label.service_name}}'), 0, 36, 12, 7,
      { on: '有執行個體', empty: '沒有', desc: '每個服務每小時有沒有執行個體醒著（沒有流量時會縮到 0 個；藍＝那一小時有執行個體在跑）。滑鼠停在色段上看持續多久。' }),
    // Cloud Run Jobs and Scheduler over Cloud Monitoring (moved from the old GCP 執行狀態 page, 11/28; the planned
    // per-run source never came).
    gcpStates('Cloud Run Job 執行時段', gcpSeries('A', RUNNING, 'resource.label.job_name', 'ALIGN_MAX', '+3600s', '{{resource.label.job_name}}'), 12, 36, 12, 7,
      { on: '執行中', timeFrom: '14d', empty: '14 天內沒有 Job 執行', desc: '每個 Cloud Run Job 一列、每小時一格：藍＝那一小時有執行中的 Job。滑鼠停在色段上看持續多久。' }),
    Object.assign(gcpTimeseries('Cloud Run Job 每日成敗', [gcpSeries('A', jobRuns('succeeded'), null, 'ALIGN_SUM', '+86400s', '成功'),
      gcpSeries('B', jobRuns('failed'), null, 'ALIGN_SUM', '+86400s', '失敗')], { bars: true, legend: 'list', calcs: [], timeFrom: '14d',
      desc: '所有 Cloud Run Job 每天結束的執行次數：青＝成功、紅＝失敗。', overrides: [['A', C.ok], ['B', C.bad]].map(([refId, color]) =>
        ({ matcher: { id: 'byFrameRefID', options: refId }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: color } }] })) }),
      { gridPos: gp(0, 43, 8, 9), hideTimeOverride: true }),
    failedJobs(8, 43, 8, 9),
    gcpTotals('Scheduler 錯誤日誌（14 天）', gcpSeries('A', SCHEDULER_ERRORS, 'resource.label.job_id', 'ALIGN_SUM', '+86400s', '{{resource.label.job_id}}'), 16, 43, 8, 9,
      { name: '排程', color: C.warn, empty: '14 天內沒有錯誤日誌', desc: '14 天內每個排程寫出的錯誤日誌筆數，最多的在上。錯誤日誌不一定是最終失敗（重試後成功也會留一筆），要看最終結果請對照 ② 執行品質。' }),
  ]
}

/** spark()'s line: the untitled timeseries right under its stat. */
const sparkOf = (panels, stat) => panels.find((panel) => !panel.title && panel.type === 'timeseries' && panel.gridPos.x === stat.gridPos.x
  && panel.gridPos.y === stat.gridPos.y + stat.gridPos.h)
/** Failed Cloud Run Jobs over 14 days, most first (② since Wei 12/2; ③ v5 had it too). */
const failedJobs = (x, y, w, h) => gcpTotals('失敗的 Job（14 天）', gcpSeries('A', jobRuns('failed'), 'resource.label.job_name', 'ALIGN_SUM', '+86400s',
  '{{resource.label.job_name}}'), x, y, w, h, { name: 'Job', color: C.bad, empty: '14 天內沒有失敗', desc: '14 天內有失敗的 Cloud Run Job 與失敗次數，最多的在上。' })
/** Cloud SQL instance monitoring row (#807 B1, SPEC §2.1 & §6; Wei AQ 6): CPU, RAM, disk, connections, up status.
 * Uses existing Cloud Monitoring datasource (bg59sppgm7v9cb); STOPPED / no-data states render cleanly as 「未運轉」 (no red error).
 * Outbox / routing / parity belong to #808 (B2) and are intentionally excluded here. */
const CSQL_UP = ['resource.type', '=', 'cloudsql_database', 'AND', 'metric.type', '=', 'cloudsql.googleapis.com/database/up']
const CSQL_CPU = ['resource.type', '=', 'cloudsql_database', 'AND', 'metric.type', '=', 'cloudsql.googleapis.com/database/cpu/utilization']
const CSQL_MEM = ['resource.type', '=', 'cloudsql_database', 'AND', 'metric.type', '=', 'cloudsql.googleapis.com/database/memory/utilization']
const CSQL_DISK = ['resource.type', '=', 'cloudsql_database', 'AND', 'metric.type', '=', 'cloudsql.googleapis.com/database/disk/utilization']
const CSQL_CONN = ['resource.type', '=', 'cloudsql_database', 'AND', 'metric.type', '=', 'cloudsql.googleapis.com/database/postgresql/num_backends']

function cloudSqlPanels(q, mode, y) {
  const real = mode !== 'fixture'
  const csqlLive = (...args) => marked(gcpSeries(...args), { standIn: true })
  const statusTarget = real
    ? csqlLive('A', CSQL_UP, null, 'ALIGN_MAX', '+300s', '狀態', 'REDUCE_MAX')
    : q('mock:cloud-sql-status', { root: 'rows', columns: [T('time', 'time'), N('up', '狀態')] })
  const status = { type: 'stat', title: 'Cloud SQL 實例', gridPos: gp(0, y, 6, 4), datasource: statusTarget.datasource, targets: [statusTarget],
    timeFrom: '15m', hideTimeOverride: true,
    description: 'Cloud SQL PostgreSQL 實例目前是否運轉（近 15 分鐘 Cloud Monitoring 狀態）；實例停機（STOPPED）或無資料時顯示「未運轉」，不報紅錯。',
    options: { reduceOptions: { calcs: ['lastNotNull'], fields: '', values: false }, orientation: 'auto', textMode: 'value', wideLayout: false,
      colorMode: 'background', graphMode: 'none', justifyMode: 'auto', showPercentChange: false, text: { titleSize: 12, valueSize: 20 } },
    fieldConfig: { defaults: { noValue: '未運轉', color: { mode: 'thresholds' }, thresholds: th([C.idle, null], [CALM_OK, 0.5]),
      mappings: [
        { type: 'value', options: { 0: { text: '未運轉', color: C.idle, index: 0 } } },
        { type: 'range', options: { from: 0.5, to: 1e9, result: { text: '運轉中', color: CALM_OK, index: 1 } } },
        { type: 'special', options: { match: 'null+nan', result: { text: '未運轉', color: C.idle, index: 2 } } },
        { type: 'special', options: { match: 'empty', result: { text: '未運轉', color: C.idle, index: 3 } } },
      ] }, overrides: [] } }
  const upTarget = real
    ? csqlLive('A', CSQL_UP, null, 'ALIGN_MAX', '+3600s', 'Cloud SQL', 'REDUCE_MAX')
    : q('mock:cloud-sql-up', { root: 'rows', columns: [T('time', 'time'), N('up', 'Cloud SQL')] })
  const uptime = Object.assign(gcpStates('Cloud SQL 運轉時段', upTarget, 0, y + 4, 6, 4, {
    on: '運轉中', off: '未運轉', empty: '未運轉',
    desc: '所選時間內 Cloud SQL 實例每小時是否運轉：藍＝運轉中、灰＝未運轉；整段停機時顯示「未運轉」。' }), { datasource: upTarget.datasource })
  const utilTargets = real
    ? [
      csqlLive('A', CSQL_CPU, null, 'ALIGN_MEAN', '+3600s', 'CPU', 'REDUCE_MAX'),
      csqlLive('B', CSQL_MEM, null, 'ALIGN_MEAN', '+3600s', 'RAM', 'REDUCE_MAX'),
      csqlLive('C', CSQL_DISK, null, 'ALIGN_MEAN', '+3600s', '磁碟', 'REDUCE_MAX'),
    ]
    : [
      q('mock:cloud-sql-utilization', { root: 'rows', columns: [T('time', 'time'), N('cpu', 'CPU')], refId: 'A' }),
      q('mock:cloud-sql-utilization', { root: 'rows', columns: [T('time', 'time'), N('memory', 'RAM')], refId: 'B' }),
      q('mock:cloud-sql-utilization', { root: 'rows', columns: [T('time', 'time'), N('disk', '磁碟')], refId: 'C' }),
    ]
  const util = Object.assign(gcpTimeseries('Cloud SQL CPU／RAM／磁碟使用率', utilTargets, {
    unit: 'percentunit', dec: null, softMax: 1, legend: 'list', calcs: ['lastNotNull', 'max'], stack: false, empty: '未運轉', spanNulls: false,
    desc: 'Cloud SQL 實例每小時 CPU、記憶體（RAM）與磁碟使用率（Cloud Monitoring）；實例停機（STOPPED）沒有指標時顯示「未運轉」。',
    overrides: [['CPU', COOL.cat[0]], ['RAM', COOL.cat[1]], ['磁碟', COOL.cat[2]]].map(([name, color]) => ({
      matcher: { id: 'byName', options: name }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: color } }] })),
  }), { gridPos: gp(6, y, 10, 8), datasource: utilTargets[0].datasource })
  const connTarget = real
    ? csqlLive('A', CSQL_CONN, null, 'ALIGN_MAX', '+3600s', '連線數', 'REDUCE_SUM')
    : q('mock:cloud-sql-connections', { root: 'rows', columns: [T('time', 'time'), N('connections', '連線數')] })
  const conn = Object.assign(gcpTimeseries('Cloud SQL 連線數', [connTarget], {
    unit: 'none', dec: 0, legend: 'list', calcs: ['lastNotNull', 'max'], stack: false, empty: '未運轉', spanNulls: false,
    desc: 'Cloud SQL 實例每小時最高 PostgreSQL 連線數（Cloud Monitoring，跨資料庫加總）；實例停機（STOPPED）沒有指標時顯示「未運轉」。',
    overrides: [{ matcher: { id: 'byName', options: '連線數' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: COOL.service } }] }],
  }), { gridPos: gp(16, y, 8, 8), datasource: connTarget.datasource })
  return [status, uptime, util, conn]
}

const PG_MIRROR = '/v1/pg-mirror/learning'
const PARITY_REASON_WORDS = lit({
  missing: '尚無摘要',
  stale: '摘要已過期',
  invalid_json: '格式錯誤',
  invalid_shape: '格式錯誤',
  invalid_schema_version: '版本不符',
  mode_mismatch: '模式不符',
  invalid_status: '狀態無效',
  invalid_run_id: '編號無效',
  invalid_run_date: '日期無效',
  missing_finished_at: '缺少完成時間',
  invalid_finished_at: '時間格式無效',
  invalid_error_class: '錯誤碼無效',
  kv_read_failed: 'KV 讀取失敗',
  kv_binding_missing: 'KV 未綁定',
})
const PARITY_DIR_WORDS = lit({
  pg_extra: 'PG 多出列',
  pg_missing: 'PG 缺少列',
  mixed: '雙向差異',
  checksum_only: '校驗碼不同',
})

/** Cloud SQL dual-write mirror monitoring row (#808 B2, SPEC §2.1 & §6; Wei AQ 5, 6):
 * routing mode, outbox pending/poison/table-dirty + oldest pending lag, daily parity, weekly checksum. */
function pgMirrorPanels(q, y) {
  const strip = bgKpi('Cloud SQL 雙寫狀態', [q(PG_MIRROR, {
    root: `($active := routing.status = 'dual_write_read_d1';
      $bad := outbox.poison + outbox.quarantined_unknown_table;
      $lag := outbox.oldest_pending_age_min;
      $pcell := function($p) {
        $p.state = 'ok' ? 'ok|一致'
          : $p.state = 'diff' ? 'bad|差異 ' & $string($p.diff_count) & ' 筆'
          : $p.state = 'error' ? 'bad|失敗'
          : $p.state = 'stopped' ? 'warn|中斷'
          : ($active ? 'warn|未知' : 'na|未知')
      };
      { 'route': routing.status = 'dual_write_read_d1' ? 'ok|雙寫啟用'
          : routing.status = 'd1_only' ? 'wait|僅寫 D1'
          : routing.status = 'not_enabled' ? 'na|未啟用'
          : 'warn|未知',
        'pending': outbox.status = 'not_enabled' ? 'na|未啟用'
          : outbox.status = 'unknown' ? 'warn|未知'
          : outbox.pending > 0 ? 'warn|' & $string(outbox.pending) & ' 筆'
          : 'ok|0 筆',
        'bad': outbox.status = 'not_enabled' ? 'na|未啟用'
          : outbox.status = 'unknown' ? 'warn|未知'
          : $bad > 0 ? 'bad|' & $string($bad) & ' 筆'
          : 'ok|0 筆',
        'lag': outbox.status = 'not_enabled' ? 'na|未啟用'
          : outbox.status = 'unknown' ? 'warn|未知'
          : (outbox.pending = 0 or $lag = null) ? 'ok|無積壓'
          : ($lag >= 60 ? 'bad|' : $lag >= 15 ? 'warn|' : 'info|') & ${SHORT_DURATION('$lag')},
        'daily': $pcell(parity.daily),
        'weekly': $pcell(parity.weekly) })`,
    columns: [S('route', '雙寫路由'), S('pending', 'Outbox 待補'), S('bad', 'Outbox 異常'), S('lag', '最舊待補延遲'), S('daily', '每日比對'), S('weekly', '每週校驗')],
  })], 0, y, 24, 3,
  ['雙寫路由', 'Outbox 待補', 'Outbox 異常', '最舊待補延遲', '每日比對', '每週校驗'].map((name) => ({ name, mappings: TONE6 })),
  'Learning 域 D1 到 Cloud SQL 雙寫即時狀態（來源：監控 Worker）。雙寫路由＝目前寫入模式（雙寫啟用／僅寫 D1／未啟用／未知）；'
    + 'Outbox 待補＝尚未補寫到 PG 的佇列筆數；Outbox 異常＝毒丸與隔離筆數（≥1 紅底）；最舊待補延遲＝最久未補寫項目的等待時間；'
    + '每日比對與每週校驗＝KV 摘要結果，缺摘要、格式不符或過期（每日 > 26 小時、每週 > 7 天 6 小時）時一律顯示未知。')

  const h = tableUnits(3)
  const outboxTbl = table('雙寫 Outbox 細項', q(PG_MIRROR, {
    root: `($st := outbox.status; $tp := outbox.table_present;
      [
        { 'kind': '負載補寫', 'pending': outbox.pending_by_kind.payload, 'bad': outbox.by_kind.payload - outbox.pending_by_kind.payload },
        { 'kind': '整表重同步', 'pending': outbox.pending_by_kind.table_dirty, 'bad': outbox.by_kind.table_dirty - outbox.pending_by_kind.table_dirty },
        { 'kind': '鍵值重同步', 'pending': outbox.pending_by_kind.key_dirty, 'bad': outbox.by_kind.key_dirty - outbox.pending_by_kind.key_dirty }
      ].{
        'kind': kind,
        'state': $tp != true ? ($st = 'unknown' ? 'warn|未知' : 'na|未啟用') : bad > 0 ? 'bad|異常' : pending > 0 ? 'warn|待補' : 'ok|正常',
        'pending': $tp = true ? $string(pending) & ' 筆' : '—',
        'bad': $tp = true ? $string(bad) & ' 筆' : '—',
        'note': $st = 'not_enabled' ? '尚未套用資料表' : $st = 'unknown' ? '讀取失敗' : bad > 0 ? '含毒丸或隔離項目' : pending > 0 ? '等待自動補寫' : '佇列清空'
      })`,
    columns: [S('kind', '類型'), S('state', '狀態'), S('pending', '待補'), S('bad', '毒丸／隔離'), S('note', '說明')],
  }), 0, y + 3, 12, h, {
    wd: { 類型: 100, 狀態: 80, 待補: 76, '毒丸／隔離': 96 },
    empty: '尚未啟用',
    desc: '依補寫類型拆分的 Outbox 佇列明細（負載補寫、整表重同步、鍵值重同步）：待補＝等待補寫的筆數；毒丸／隔離＝超過重試上限或未知資料表的筆數。資料表尚未建立時顯示未啟用。',
  })

  const parityTbl = table('雙寫比對摘要', q(PG_MIRROR, {
    root: `($active := routing.status = 'dual_write_read_d1';
      $rw := ${PARITY_REASON_WORDS}; $dw := ${PARITY_DIR_WORDS};
      [
        { 'item': '每日比對', 'p': parity.daily },
        { 'item': '每週校驗', 'p': parity.weekly }
      ].($p := p; $st := $p.state; {
        'item': item,
        'state': $st = 'ok' ? 'ok|一致' : $st = 'diff' ? 'bad|有差異' : $st = 'error' ? 'bad|失敗' : $st = 'stopped' ? 'warn|中斷' : ($active ? 'warn|未知' : 'na|未知'),
        'date': $p.run_date ? $p.run_date : '—',
        'tables': $type($p.tables_checked) = 'number' ? $string($p.tables_checked) & ' 表' : '—',
        'diff': $type($p.diff_count) = 'number' ? ($string($p.diff_count) & ' 筆／' & $string($p.tables_with_diff) & ' 表') : '—',
        'note': $st = 'ok' ? '無差異'
          : $st = 'unknown' ? ($r := $lookup($rw, $p.reason); $r ? $r : '摘要無效')
          : $st = 'diff' ? ($d := $lookup($dw, $p.weekly_diff_direction); $d ? $d : '已排入補齊')
          : $st = 'stopped' ? '分段執行中斷'
          : '執行失敗，見 log'
      }))`,
    columns: [S('item', '項目'), S('state', '狀態'), S('date', '檢查日'), S('tables', '檢查表數'), S('diff', '差異'), S('note', '說明')],
  }), 12, y + 3, 12, h, {
    wd: { 項目: 88, 狀態: 80, 檢查日: 96, 檢查表數: 84, 差異: 108 },
    empty: '未知',
    desc: '每日增量比對與每週全量校驗的 KV 摘要（來源：監控 Worker）。缺摘要、格式不符、版本不符或超過新鮮度門檻（每日 26 小時、每週 7 天 6 小時）時一律顯示未知。',
  })

  for (const panel of [outboxTbl, parityTbl]) {
    panel.fieldConfig.overrides.push({
      matcher: { id: 'byName', options: '狀態' },
      properties: [
        { id: 'custom.cellOptions', value: { type: 'color-background', mode: 'basic' } },
        { id: 'mappings', value: TONE6 },
      ],
    })
  }
  return [strip, outboxTbl, parityTbl]
}

/** ③ v6 (Wei 12/2 + #807 B1 + #808 B2 12/21): cost, D1, Cloud Run latency, Cloud SQL instance metrics, and dual-write mirror status. */
const RESOURCES_DROPPED = new Set(['Cloud Run 請求', 'Cloud Run 服務執行個體', 'Cloud Run Job 執行時段', 'Cloud Run Job 每日成敗', '失敗的 Job（14 天）', 'Scheduler 錯誤日誌（14 天）'])
function resources6(q, mode) {
  const panels = resources5(q, mode).flat()
  const gone = panels.filter((panel) => RESOURCES_DROPPED.has(panel.title))
  const kept = panels.filter((panel) => !gone.includes(panel) && !gone.some((stat) => sparkOf(panels, stat) === panel))
  const d1 = kept.find((panel) => panel.title === 'D1 各資料庫用量')
  d1.gridPos = { ...d1.gridPos, w: 24 }
  return [...kept, ...cloudSqlPanels(q, mode, 36), ...pgMirrorPanels(q, 44)]
}

/** A job-day cell: 'ok|<text>' or 'fail|<text>'; the text (runs and minutes) is what the tooltip shows. */
const JOB_DAY_MAPPINGS = [['ok', C.ok], ['fail', C.bad]].map(([key, color], index) =>
  ({ type: 'regex', options: { pattern: `^${key}\\|(.*)$`, result: { text: '$1', color, index } } }))
/** OPB arms in the bubble chart, one query (frame) each so each keeps its colour. */
const ARMS = Object.keys(ARM_COLORS).filter((arm) => arm !== 'arm_inert')
/** OOS IC as a reference number (Wei 11/29: the monthly selection exam is the only performance gate; the registry's
 * OOS IC and CPCV stay as reference, so they are not coloured against the old thresholds). */
const IC_REF = `($type(oos_ic) = 'number' ? $string($round(oos_ic, 3)) : null)`
const IC_REF_HEADER = 'IC'
/** The IC cell in a muted grey: a number to read, not a status (no gate colour). */
const IC_GREY = { matcher: { id: 'byName', options: IC_REF_HEADER }, properties: [
  { id: 'custom.cellOptions', value: { type: 'color-text' } }, { id: 'color', value: { mode: 'fixed', fixedColor: C.sub } }] }
const CLOCK_NAMES = JSON.stringify({ shadow_a: 'Shadow A', rfs_allocator: 'RFS allocator', execution_parity: 'Execution parity' })
/** v5 ④ words for internal names (Wei 11/26: no ids on the page). Gauge labels fit a 375 px phone (a third of it each). */
const CLOCK_SHORT = JSON.stringify({ shadow_a: '影子 A', rfs_allocator: 'RFS 配置', execution_parity: '執行一致' })
const ARM_NAMES = { base: '基準', diversified_alpha: '分散・alpha', diversified_all_eligible: '分散・全合格', liquidity_diversified: '流動性分散',
  conservative_diversified: '保守分散', high_score_conservative: '高分保守', arm_inert: '被風控壓成一組' }
const ARM_NAME_MAPPINGS = [{ type: 'value', options: Object.fromEntries(Object.entries(ARM_COLORS).map(([arm, color], index) => [arm, { text: ARM_NAMES[arm], color, index }])) }]
/** Cloud Run Jobs by what they do; a job not listed keeps its id. */
/** Every Cloud Run Job in prod (gcloud run jobs list, 11/26) in words; one not listed here reads 其他 Job, never its id.
 * The -min-0 / -min-1 jobs scale a service's minimum instances down to 0 or up to 1 (keep one warm). */
const JOB_NAMES = JSON.stringify({ 'pipeline-v2': '夜間 Pipeline', 'screener-v2': '選股篩選', 'verify-v2': '預測驗證', 'active8-oof-materialize': 'Active-8 證據產出',
  'dataset-snapshot-export': '研究快照匯出', 'realtime-runtime': '盤中即時執行', 'weekly-backtest-research': '每週回測研究', 'optuna-research-sweep': 'Optuna 參數搜尋',
  'l4-distribution-refresh': 'L4 分布更新', 's12-structure-batch': 'S12 結構研究', 'strategy-mining-research': '策略探勘研究',
  'ml-controller-min-0': 'Controller 縮到 0', 'ml-controller-min-1': 'Controller 保溫 1 台', 'ml-controller-monthly-min-0': '月訓 Controller 縮到 0',
  'ml-controller-monthly-min-1': '月訓 Controller 保溫 1 台', 'realtime-runtime-min-0': '盤中執行縮到 0', 'realtime-runtime-min-1': '盤中執行保溫 1 台' })
const KV_NAMES = JSON.stringify({ 'trading:config': '交易基準設定', 'trading:risk_config': '風控設定' })
/** model_artifact_registry states in words (as 模型名冊 shows them). */
const REGISTRY_WORDS = JSON.stringify({ production: '上線', approved: '已核准', archived: '已封存', shadowing: '影子中', approval_required: '待核准',
  rejected: '被拒', offline_failed: '離線未過', registration_failed: '註冊失敗' })
/** What 閘門 and IC mean since the monthly selection exam became the only performance gate (Wei 11/29). */
const GATE_MEANING = '閘門＝上線判定：選模考試上線後的月訓是「考試入選＋結構檢查」（考試結果看下方「月訓選模」），之前的月訓是舊的 OOS IC／CPCV 閘門。'
  + 'IC＝OOS IC，只供參考、不再決定上線，所以灰字不上色。'

/** 模型名冊 on a 375 px phone (331 px inside) and at 1440: the short columns get fixed widths that hold
 * their header with its sort arrow (閘門 66, IC 51, the last column 78 px: headerPx) and their longest value (強通過,
 * -0.123, 未上線), and 模型 takes the rest, 119 px on a phone, which holds the longest model name. Floors alone do not
 * work: Grafana gives every auto column the same share (computeColWidths) or its content width, so 4 floors on a phone
 * either cut 模型 at 83 px or overflow (413 px measured with the 11/26 floors). */
const SHORT_TABLE = (last) => {
  const wd = { 閘門: 70, [IC_REF_HEADER]: 64, [last]: 78 }
  fitColumn('模型表', '閘門', Object.values(GATE_VOCAB).map(([word]) => word), wd.閘門)
  fitColumn('模型表', IC_REF_HEADER, ['-0.123'], wd[IC_REF_HEADER])
  fitColumn('模型表', last, ['未上線', '已核准', '已封存', '上線中'], wd[last], true)
  fitColumn('模型表', '模型', ['iTransformer', 'ExtraTrees', 'LightGBM', 'PatchTST', 'TimeXer'], PHONE_W - Object.values(wd).reduce((a, b) => a + b, 0), true)
  return { wd, mw: { 模型: 50 } }
}

function model5(q) {
  const v4 = model(q)
  const [ret, excess, drawdown, opb, models, nav, armDays] = v4
  const kv = v4.find((panel) => panel.title === 'KV 設定漂移（7 天）')
  // A published model with no registry row in the live run (e.g. one first trained after it) reads 無紀錄, not blank.
  const roster = table('模型名冊', q(ROSTER, { root: `rows.{ 'model': model_name, 'gate': gate_decision ? gate_decision : 'NO_RECORD', 'ic': ${IC_REF},
      'state': ($w := $lookup(${REGISTRY_WORDS}, state); $w ? $w : state ? state : '—'), 'version': '版本 ' & champion_version,
      'run': source_run_date ? '訓練資料 ' & source_run_date : '訓練資料 —' }`,
    columns: [S('model', '模型'), S('gate', '閘門'), S('ic', IC_REF_HEADER), S('state', '狀態'), S('version', '版本'), S('run', '訓練')] }),
    0, 14, 14, 7, { status: ['閘門'], vocabulary: GATE_VOCAB, ...SHORT_TABLE('狀態'), hidden: ['版本', '訓練'], details: { 模型: ['版本', '訓練'] },
      desc: `上線中的模型名冊與各模型最近一次月訓的上線判定。${GATE_MEANING}狀態＝模型登錄表的狀態。閘門寫「無紀錄」＝上線那次月訓的登錄表裡找不到這個模型的紀錄，IC 與狀態也就沒有值。點模型名稱看版本與訓練資料日。` })
  roster.fieldConfig.overrides.push(IC_GREY)
  // One bar per arm with a mean reward, in the arms' order; an arm without one (a new context: 0 samples) is no bar.
  const opbBars = q(OPB, { columns: [S('name', 'name'), N('reward', '平均 reward'), S('arm', 'arm')],
    root: `($names := ${JSON.stringify(ARM_NAMES)}; $order := ${JSON.stringify(ARMS)}; $stats := latest_arm_statistics[$type(mean) = 'number']; $share := arm_share;
      $out := $order.($id := $; $st := $stats[arm_id = $id][0]; $s := $share[arm_id = $id][0].share;
        $st ? { 'name': $lookup($names, $id) & '｜' & $string($st.samples) & ' 樣本｜選用 ' & $string($round(($s ? $s : 0) * 100)) & '%', 'reward': $st.mean, 'arm': $id });
      $count($out) > 0 ? $out : [])` })
  // The KV keys in words (the row names); the root binds each key as $k (see model()).
  for (const target of kv.targets) target.root_selector = target.root_selector.replace("'key': $k,", `'key': $lookup(${KV_NAMES}, $k),`)
  if (!kv.targets[0].root_selector.includes(KV_NAMES)) throw new Error('KV 設定漂移: key names not applied')
  armDays.fieldConfig.defaults.mappings = ARM_NAME_MAPPINGS
  // 一致 is not an event, so it is a calm cool tone; 漂移 (amber) and 缺少／無效 (red) are what to look at.
  kv.fieldConfig.defaults.mappings = [{ type: 'value', options: { match: { text: '一致', color: COOL.calm, index: 0 },
    drift: { text: '漂移', color: C.warn, index: 1 }, missing: { text: '缺少', color: C.bad, index: 2 }, invalid: { text: '無效', color: C.bad, index: 3 } } }]
  return [
    ret, excess, drawdown, opb, models,
    Object.assign(nav, { gridPos: gp(0, 4, 14, 6) }),
    { type: 'timeseries', title: '回撤', gridPos: gp(0, 10, 14, 4), description: 'Paper NAV 離窗口內最高點的距離；越深＝回撤越大。',
      targets: [q(NAV, { root: `rows.{ 'time': ${DAY_TIME('date')}, 'dd': drawdown_pct }`, columns: [T('time', 'time'), N('dd', '回撤')] })],
      options: { legend: { showLegend: false, displayMode: 'list', placement: 'bottom', calcs: [] }, tooltip: { mode: 'single' } },
      // A loss, not an alert: a muted red, lightly filled.
      fieldConfig: { defaults: { unit: 'percent', decimals: 1, max: 0, noValue: NO_SOURCE, color: { mode: 'fixed', fixedColor: COOL.loss },
        custom: { drawStyle: 'line', lineWidth: 1, fillOpacity: 18, gradientMode: 'opacity', showPoints: 'never', spanNulls: true } }, overrides: [] } },
    // The bubble chart's legend names the arms in the same colours; here a legend would not fit in four rows.
    Object.assign(armDays, { gridPos: gp(14, 4, 10, 4), options: { ...armDays.options, legend: { ...armDays.options.legend, showLegend: false } },
      description: `${armDays.description}顏色與右下 OPB arm 長條相同。` }),
    // Bars, not the xychart bubbles: Grafana's xychart passes PanelDataErrorView its own "No data" warning, so its noValue never
    // shows; a barchart with no rows shows noValue centred (a new context: every arm has 0 samples and no mean reward).
    hbars('OPB arm：樣本數 × 平均 reward', opbBars, 'name', 14, 8, 10, 6, { unit: 'percentunit', dec: 2, colorBy: 'arm', labelMax: 20,
      empty: '目前情境還沒有 reward 樣本',
      overrides: [{ matcher: { id: 'byName', options: 'arm' }, properties: [{ id: 'mappings', value: ARM_NAME_MAPPINGS }, { id: 'custom.hideFrom', value: { legend: true, tooltip: true, viz: false } }] }],
      desc: '一條＝一個 arm：長度＝平均 reward（往右＝正、往左＝負），名稱後＝累積樣本數與近 60 天被選用的比例，顏色同左邊「每天選到的 OPB arm」。'
        + '有在學的話，樣本多、選用比例高的 arm 會是 reward 較高的那幾條；每條都差不多長＝沒有在分辨 arm。'
        + '樣本與 reward 取最新一筆有 arm 統計的計畫（所有 arm 被壓成同一組的那天不存統計）；換情境後各 arm 還沒有 reward 時不畫，顯示「目前情境還沒有 reward 樣本」。' }),
    roster,
    // One cell per job and day (status-history): a run of minutes is invisible as a state-timeline segment over 14 days.
    // A state timeline, not a status history: the status history labels every sample on its time axis, so 14 dates overlap
    // (11/1511/16…); the timeline keeps Grafana's own tick spacing. Every job × day is a cell (none: no run that day),
    // so a day without a run does not carry the previous day's colour.
    states('state-timeline', '訓練與研究 Job（每天）', q('plan:cloud-run-job-days', { root: `($days := $sort($distinct(rows.time)); $distinct(rows.job).($j := $;
        $n := $lookup(${JOB_NAMES}, $j); $days.($d := $; $c := $$.rows[job = $j and time = $d][0].cell; { 'time': $d, 'job': $n ? $n : '其他 Job', 'cell': $c ? $c : 'none|沒跑' })))`,
      columns: [T('time', 'time'), S('job', 'job'), S('cell', 'cell')] }), 'job', 14, 14, 10, 7,
    { timeFrom: '14d', empty: '14 天內沒有執行', mappings: [...JOB_DAY_MAPPINGS, { type: 'regex', options: { pattern: '^none\\|(.*)$', result: { text: '$1', color: C.dim, index: 2 } } }],
      opts: { mergeValues: false, rowHeight: 0.8 },
      desc: '每個 Cloud Run Job 一列、每天一格：綠＝當天的執行都成功，紅＝當天有失敗，空白＝當天沒跑。滑鼠停在格子上看當天跑了幾次、共幾分鐘。'
        + '尚未接資料：每個 Job 每天的成敗要監控 Worker 新增一條 route（資料來源待查），目前畫的是示範資料。' }),
    Object.assign(kv, { gridPos: gp(0, 21, 12, 4) }),
    gauges('證據累積（距 20 日門檻）', q(CLOCKS, { root: `rows.{ 'name': $lookup(${CLOCK_SHORT}, mechanism), 'days': status = 'owner_read_unavailable' ? -1 : distinct_dates }`,
      columns: [S('name', 'name'), N('days', 'days')] }), 'name', 'days', 12, 21, 12, 4,
    { unit: 'suffix: 日', max: 20, th: th([C.run, null], [C.ok, 20]),
      mappings: [{ type: 'value', options: { '-1': { text: '讀不到', color: C.warn, index: 0 } } }],
      empty: '讀不到',
      desc: '各影子機制已累積的證據日數，滿 20 日轉綠（可以下判斷）；讀不到來源時顯示「讀不到」（琥珀），不會顯示成 0。影子 A＝Shadow A；RFS 配置＝RFS allocator；執行一致＝Execution parity，要有真實下單才會開始累積。'
        + 'RFS allocator 的證據日數、被擋的收據與滿 20 日的日數要等 RFS 比較表加上 D1 索引後 Worker 才提供（目前固定回 0），所以這一格先停在 0。' }),
  ]
}
/* ---- v6 preview (11/26 Wei: 今天頁朝圖表多樣性與配色): each panel the chart its question asks for; a normal state is a
 * muted teal instead of no colour, anomalies keep the saturated amber / red. ---- */

/** Muted teal for a normal value or a finished stage: visible, but quieter than amber and red (white text 6.3:1). */
const CALM_OK = '#1d6b73'
/** A background stat's "nothing to show" value: −1 from the selector, drawn as words in a stated colour. A null would
 * take the lowest threshold step and read as normal (or amber) when there is no data. */
const NONE = -1
const noneMapping = (text, color) => [{ type: 'value', options: { [NONE]: { text, color, index: 0 } } }]
const orNone = (expr) => `($v := ${expr}; $type($v) = 'number' ? $v : ${NONE})`
const DONE_DARK = '#173d42'
/** Chain states on the v6 timeline: waiting grey, running blue, failed red; done is a dark teal, because a state lasts
 * until the next transition and a finished stage's band runs on to now: the running (blue) stretch is the duration. */
const TIMELINE_MAPPINGS = [{ type: 'value', options: Object.fromEntries(Object.entries({
  pending: ['未開始', C.dim], waiting: ['等待中', C.idle], running: ['執行中', C.run], success: ['完成', DONE_DARK], retry_success: ['重試後完成', DONE_DARK],
  skipped: ['略過', C.skip], error: ['失敗', C.bad], blocked: ['中止', C.bad] }).map(([key, [text, color]], index) => [key, { text, color, index }])) }]
/** Minutes a history row took: to completed_at, or to the response's generated_at while it still runs. */
const DURATION = `$mins := function($r, $now) { (($r.completed_at ? $toMillis($r.completed_at) : $now) - $toMillis($r.started_at)) / ${MIN_MS} }`
const MEDIAN = `$median := function($v) { ($s := $sort($v); $c := $count($s); $c = 0 ? null : $c % 2 = 1 ? $s[$floor($c / 2)] : ($s[$c / 2 - 1] + $s[$c / 2]) / 2) }`
/** A stage's usual duration: the median of its successful runs on other business dates in the 14-day history (at least 3),
 * else 0 (Infinity's JSONata cannot compare null, so `$u >= 1` must see a number). */
const USUAL = `$usual := function($id, $day) { ($v := $all[stage_id = $id and business_date != $day and status = 'success' and started_at and completed_at].$mins($, 0);
  $count($v) >= 3 ? $median($v) : 0) }`
/** Duration ÷ usual: the usual band (0.8–1.2×) is CALM_OK, faster the deep blue, slower the grey blue, from 1.5× amber. Red is
 * for failures only (Wei 11/26): a stage twice as slow as usual is still a warning. */
const RATIO_TH = th([COOL.margin[2], null], [CALM_OK, 0.8], [COOL.margin[0], 1.2], [C.warn, 1.5])
/** Too few other business days for a usual duration: ②'s ratio grid says it in these words. */
const RATIO_EMPTY = '樣本不足：需 3 個其他業務日'
/** A row that only carries the frame's field types through an empty result; DROP_NO_ROWS removes it before drawing. */
const NO_ROWS = '__no_rows__'
const DROP_NO_ROWS = (field) => ({ id: 'filterByValue', options: { type: 'exclude', match: 'any',
  filters: [{ fieldName: field, config: { id: 'equal', options: { value: NO_ROWS } } }] } })
const RATIO_DESC = '耗時倍數＝這一站這天的耗時 ÷ 近 14 天其他業務日成功時的中位數耗時（至少 3 個其他業務日的紀錄才算；流程鏈狀態表 11/25 起寫入，之前顯示「樣本不足」）。'
  + '深藍＝比平常快（< 0.8×）、暗青＝平常（0.8–1.2×）、灰藍＝偏慢（1.2–1.5×）、琥珀＝慢一半以上（≥ 1.5×）。耗時不到 1 分鐘的站不列。'

/** ①'s numbers (Wei 12/2: 字體太小、擠在一起; a big block for one number is waste): one short strip, a block per number. */
const STRIP_TEXT = { titleSize: 13, valueSize: 24 }
/** The readiness cards' 10 px texts on ① at 12. canvas.mjs's sizes stay for the other pages. */
function largerText(panel) {
  for (const el of panel.options.root.elements) if (el.config?.size === 10) el.config = { ...el.config, size: 12 }
  return panel
}
/** ①'s 要處理: rows shown before the last row counts the rest. */
const TODO6_ROWS = 8
/** ①'s trading channel strip height (grid units): one compact row of 5 cards right above the chain. */
const CHANNEL6_H = 3
/** ①'s chain height (grid units): four bands of two box rows (wideChainElements). */
const CHAIN6_H = 22
/** ① v6, as Wei laid it out on 12/2 (plus #800-C trading channel health strip, 12/21 AQ-8): what needs doing at the top
 * (要處理 with every row; beside it the numbers in one strip and 資料就緒), then the trading channel health strip, the
 * chain (one phase per band, larger type) and the last two nights. L3 收尾 and 失敗站次 (② has their 14 days), T+5 guard
 * (④ has it) and 耗時 ÷ 平常 (the chain's +Xm tags; ② has its 14 days) are not on ①. */
function today6(q) {
  const [, , chain, todo, readiness] = today(q, TODO6_ROWS)
  const top = tableUnits(TODO6_ROWS)
  const stageName = `($n := $lookup(${SLACK_NAMES}, stage_id); $n ? $n : $lookup(${NAMES}, stage_id))`
  const channel = channelStripCanvas('交易通道健康', q(TRADING_CHANNEL, { root: channelStripPivot }), 0, top, 24, CHANNEL6_H, {
    desc: '即時監看 Shioaji 交易通道狀態（券商連線、報價連線、毒化狀態、試撮狀態、五檔新鮮度）；畫面上只列短值，詳細原因與檢查時間請滑鼠停在任一卡片上看 tooltip。'
      + '非交易時段（台灣時間 08:30–13:30 以外或休市日）不喚醒 proxy，顯示非盤中；尚未設定 proxy 位址與金鑰時顯示未設定。憑證到期倒數不在此列（另卡處理）。',
  })
  const timeline = states('state-timeline', '最近兩晚各站時間軸', q('/v1/chain/timeline?days=2', { root: `${byChainOrder('rows', 'transition_at')}.{
      'time': transition_at, 'stage': ${stageName}, 'status': to_status }`, columns: [T('time', 'time'), S('stage', 'stage'), S('status', 'status')] }),
  'stage', 0, top + CHANNEL6_H + CHAIN6_H, 24, 14, { mappings: TIMELINE_MAPPINGS, legend: true, timeFrom: '36h', opts: { rowHeight: 0.8, mergeValues: true },
    desc: '最近兩個業務日每一站的狀態變化（前一晚完整、今晚進行中），一列一站（順序同流程鏈）：藍＝執行中（藍色那段的長度＝耗時）、深青＝已完成（延續到下一次狀態變化）、紅＝失敗或中止、灰＝未開始。滑鼠停在色帶上看起訖。' })
  // Background-coloured numbers: muted teal when nothing needs doing, amber / red when something does.
  const strip = kpi('現在', [
    // Required stages done / all: blue while the round runs, teal once all are done.
    q(STATE, { root: `($c := current[active = true]; { 'k': 1, 'req': $exists($c.required_total) ? ($c.required_done = $c.required_total ? 'ok|' : 'info|')
      & $string($c.required_done) & ' / ' & $string($c.required_total) : 'na|—' })`, columns: [KPI_KEY, S('req', '必要階段')], refId: 'A' }),
    // Red only when a failure is among them (failed, stuck, missed: the critical kinds); warnings alone are amber.
    q(ALERTS, { root: `($b := counts.failed + counts.stuck + counts.missed; { 'k': 1,
      'todo': ($b > 0 ? 'bad|' : counts.total > 0 ? 'warn|' : 'ok|') & $string(counts.total) })`, columns: [KPI_KEY, S('todo', '要處理')], refId: 'B' }),
    // Red when a dataset is missing (缺漏, the red card), amber when one is only late (遲到, the amber card).
    q(READINESS, { root: `($all := $append(rows, checks[id != 'market_dashboard_materialization']); $n := $count($all[status in ['waiting', 'warn', 'blocked', 'fail']]);
      { 'k': 1, 'late': ($count($all[status in ['blocked', 'fail']]) > 0 ? 'bad|' : $n > 0 ? 'warn|' : 'ok|') & $string($n) })`, columns: [KPI_KEY, S('late', '資料遲到／缺漏')], refId: 'C' }),
    // No pending deadline is NONE (−1), not null: a null value takes the base step (amber) on a background stat.
    q(STATE, { root: `($now := $toMillis(generated_at); $m := $min(rows[active = true and optional = false and sub_stage != true and $not(completed_at)
      and expected_by != null].(($toMillis(expected_by) - $now) / 60000)[$ >= 0]); { 'k': 1, 'next': $type($m) = 'number' ? $m : ${NONE} })`,
    columns: [KPI_KEY, N('next', '下一個截止')], refId: 'D' }),
    q(D1_OVERLOADED, { root: `{ 'k': 1, 'n': summary.count }`, columns: [KPI_KEY, N('n', 'D1 過載')], refId: 'E' }),
    q(CICD, { root: `{ 'k': 1, 'v': ${CICD_UNITS_CELL} }`, columns: [KPI_KEY, S('v', '線上版本')], refId: 'F' }),
  ], 12, 0, 12, 3, [{ name: '必要階段', mappings: TONE6 }, { name: '要處理', mappings: TONE6 }, { name: '資料遲到／缺漏', mappings: TONE6 },
    // One decimal, as 要處理・接下來 writes it (剩 6.6 h): whole hours read 7 hours beside it.
    { name: '下一個截止', unit: 'm', dec: 1, th: th([C.warn, null], [CALM_OK, 15]), mappings: noneMapping('今晚無', CALM_OK) },
    { name: 'D1 過載', th: th([CALM_OK, null], [C.warn, 1], [C.bad, 5]) }, { name: '線上版本', mappings: TONE6 }])
  strip.options = { ...strip.options, colorMode: 'background', graphMode: 'none', text: STRIP_TEXT }
  strip.description = '必要階段＝這一輪已完成的必要階段／必要階段總數（全部完成轉青）；要處理＝四條鏈的失敗、逾時、卡住、漏跑，和過了 09:10 仍被擋住的盤中監控（有失敗、卡住或漏跑時紅底，只有逾時、被擋住時琥珀底），明細在左邊「要處理・接下來」；'
    + '資料遲到／缺漏＝已過寫入期限還沒到或缺漏的資料集（有缺漏紅底，只有遲到琥珀底），是哪幾個看下方資料就緒的琥珀框（遲到）與紅框（缺漏）；下一個截止＝還沒完成的必要階段裡最近的截止還剩幾分鐘（沒有待截止的階段＝今晚無）；'
    + 'D1 過載＝近 24 小時因 D1 過載（含排隊逾時）而結束的排程執行次數，任務內部重試後成功的不算（≥1 琥珀、≥5 紅）。'
    + '線上版本＝五個部署單位跟 main 比（有單位落後紅底；需手動 release、部署未完成、沒有 CD run、讀不到版本、沿用舊版本、讀不到 GitHub 琥珀底），明細在 ② 頁底「部署與 CI」。'
  // 要處理 never stands empty (Wei 12/2: 一大塊只寫「沒有」): after the alerts come the daily chain's next required stages
  // by deadline, or once the round's required stages are all done, the last ones done; alerts first, TODO6_ROWS rows in all.
  // 持續 holds 剩 23.9 h and 狀況 趕不上截止 too: wider here (the table is half the page wide; TODO_WIDTHS is the phone's).
  const wider = { 持續: 84, 狀況: 96 }
  fitColumn('要處理', '持續', ['剩 23.9 h', '07:31', '99.9 天'], wider.持續)
  fitColumn('要處理', '狀況', ['趕不上截止', '未開始', '執行中', '被擋住'], wider.狀況)
  for (const [name, width] of Object.entries(wider)) {
    todo.fieldConfig.overrides.filter((o) => o.matcher.options === name).flatMap((o) => o.properties).find((p) => p.id === 'custom.width').value = width
  }
  todo.targets.push(q(STATE, { refId: 'B', root: `($now := $toMillis(generated_at); $req := rows[active = true and optional = false and sub_stage != true];
      $next := $req[$not(completed_at) and expected_by != null and $toMillis(expected_by) >= $now and $not(display_status in ['failed', 'stuck', 'blocked', 'overdue', 'missed'])];
      $done := $req[completed_at and status in ['success', 'retry_success', 'noop']];
      $at := function($t) { $fromMillis($toMillis($t), '[M01]/[D01] [H01]:[m01]', '+0800') };
      $count($next) > 0 ? $sort($next, function($a, $b) { $toMillis($a.expected_by) > $toMillis($b.expected_by) })[[0..${TODO6_ROWS - 1}]].{ 'chain': '每日',
          'stage': $lookup(${NAMES}, stage_id), 'kind': display_status = 'at_risk' ? 'at_risk' : visual_status = 'running' ? 'running' : 'not_started',
          'minutes': ($l := ($toMillis(expected_by) - $now) / 60000; '剩 ' & ${SHORT_DURATION('$l')}), 'reason': '', 'when': '截止 ' & $at(expected_by) }
        : $sort($done, function($a, $b) { $toMillis($a.completed_at) < $toMillis($b.completed_at) })[[0..${TODO6_ROWS - 1}]].{ 'chain': '每日',
          'stage': $lookup(${NAMES}, stage_id), 'kind': 'completed', 'minutes': $fromMillis($toMillis(completed_at), '[H01]:[m01]', '+0800'),
          'reason': '', 'when': '完成 ' & $at(completed_at) })`,
  columns: todo.targets[0].columns }))
  todo.transformations = [{ id: 'merge', options: {} }, ...todo.transformations, { id: 'limit', options: { limitField: TODO6_ROWS } }]
  Object.assign(todo, { title: '要處理・接下來', gridPos: gp(0, 0, 12, top),
    description: `${todo.description.replace('全部正常時只顯示「沒有」。', '')}要處理之後，接著列每日鏈還沒完成、截止還沒到的必要階段，最近截止的在上（狀況 灰＝未開始、藍＝執行中、琥珀＝預估趕不上截止；持續＝離截止還剩多久）；`
      + '沒有這種階段時，改列最近成功完成的必要階段（持續＝完成時刻）。要處理永遠排在前面，整張最多 8 列；都沒有時顯示「沒有」。' })
  const cards = largerText(readinessCanvas(readiness.title, readiness.targets[0], READINESS_SLOTS, 12, 3, 12, top - 3, { cols: 5, desc: readiness.description }))
  chain.options.root.elements = wideChainElements(dag, CHAIN6_H)
  chain.description = chain.description.replace('右上圓點＝', '方塊右上圓點＝').replace('由左到右＝先後', '一段一排，由左到右＝先後，下排＝旁支（不擋主線）')
  Object.assign(chain, { gridPos: gp(0, top + CHANNEL6_H, 24, CHAIN6_H) })
  return [todo, strip, cards, channel, chain, timeline]
}

/** v6 ②: the deadline-margin grid becomes duration ÷ usual (Wei 11/26: 餘裕看不出資訊), same rows and cells. */
function health6(q) {
  const panels = health5(q)
  const at = panels.findIndex((panel) => panel.title?.startsWith('距截止的餘裕'))
  const old = panels[at]
  // Infinity serves an empty result as a frame without fields, which the status history reports as "Data does not have a
  // time field" instead of its noValue; too few days is one row named by the message over the window, as 出過狀況的站 does.
  const ratio = grid('耗時倍數（÷ 平常）', q(HISTORY, { root: `(${DURATION}; ${MEDIAN}; $all := rows; ${USUAL};
    $out := ${byChainOrder(SLACK_ROWS, 'time')}.($u := $usual(stage_id, business_date); $u >= 1 ? { 'time': time,
      'stage': ($n := $lookup(${SLACK_NAMES}, stage_id); $n ? $n : label), 'ratio': $round($mins($, 0) / $u, 2) });
    $count($out) > 0 ? $out : { 'time': ${DAY_TIME('from')}, 'stage': '${NO_ROWS}' })`,
  columns: [T('time', 'time'), S('stage', 'stage'), N('ratio', '倍數')] }), old.gridPos.x, old.gridPos.y, old.gridPos.w, old.gridPos.h,
  { unit: 'suffix:×', dec: 1, th: RATIO_TH, empty: RATIO_EMPTY, desc: `一列＝一個必要階段，一格＝一個業務日。${RATIO_DESC}同一列越往右越暖色＝這一站越跑越慢。只算成功完成的必要階段；失敗、略過、還沒完成的格子是空的。` })
  // Too few days: the root's one NO_ROWS row (Infinity turns an empty result into a frame without fields, which the
  // status history reports as "Data does not have a time field") is filtered out here, leaving a typed frame with no rows;
  // partitioning that yields no frames, and the status history then shows noValue centred.
  ratio.transformations.push(DROP_NO_ROWS('stage'))
  ratio.transformations.push({ id: 'partitionByValues', options: { fields: ['stage'], keepFields: false, naming: { asLabels: true } } })
  ratio.fieldConfig.defaults.displayName = '${__field.labels.stage}'
  panels[at] = ratio
  // Late is not a failure (Wei 11/26: red is for failures only): past the deadline amber, the 15 minutes before a light amber.
  const tail = panels.find((panel) => panel.title === 'L3 Pipeline 收尾時間')
  tail.fieldConfig.defaults.thresholds.steps = tail.fieldConfig.defaults.thresholds.steps.map((step) =>
    ({ ...step, color: step.color === C.bad ? C.warn : step.color === C.warn ? TONE.warn.text : step.color }))
  tail.description = tail.description.replace('紅區＝超過截止、琥珀＝截止前 15 分內。', '琥珀區＝超過截止、淡琥珀＝截止前 15 分內（晚到不算失敗，所以不用紅）。')
  // Wei 12/2: 重複失敗's count and 失敗分類 go (the 重複失敗 table lists the stages); the three rates and 耗時倍數 take the room.
  const kept = panels.flat().filter((panel) => !panel.title?.startsWith('重複失敗（') && panel.title !== '失敗分類（14 天）')
  for (const panel of kept) {
    if (panel.gridPos.y < 4) panel.gridPos = { ...panel.gridPos, x: panel.gridPos.x / 5 * 8, w: 8 }
    if (panel === ratio) panel.gridPos = { ...panel.gridPos, w: 24 }
  }
  const bottom = Math.max(...kept.map((panel) => panel.gridPos.y + panel.gridPos.h))
  // Wei 12/2: 失敗的 Job moved here from ③, beside the two source tables (disabled sources and FinLab's price and chip rows left out).
  const [sources, landed] = dataSources6(q, bottom)
  // Six enabled sources at most (公司 IR once its allowlist is on) without a scrollbar.
  const h = tableUnits(6)
  Object.assign(sources, { gridPos: gp(0, bottom, 9, h) })
  Object.assign(landed, { gridPos: gp(9, bottom, 7, h) })
  return [...kept, sources, landed, failedJobs(16, bottom, 8, h), ...cicd6(q, bottom + h)]
}

/* ---- v6 ④ and ① additions (11/26 Wei: 研究資料新鮮度 folded into ④ and ①, no new dashboard; worker/src/monitoring/modelOps.ts). ---- */
const SEAL = '/v1/policy/seal'
const LEDGER = '/v1/opb/ledger'
const SERVING = '/v1/models/serving'
const ROLLING_IC = '/v1/models/rolling-ic?days=60'
const SIGNAL_BUCKETS = '/v1/models/signal-buckets'
const GUARD = '/v1/serving-guard'
const D1_OVERLOADED = '/v1/d1/overloaded'
const TRADING_CHANNEL = '/v1/trading/channel-health'
/** Worker routes this checkout serves that prod does not yet: preview6live draws them over mock.mjs (示範資料).
 * Remove a path once the monitoring Worker that serves it is deployed (seal, ledger, serving, serving-guard and d1/overloaded
 * since monitoring ee37596f, 11/28; data-quality/sources since cdc173f6, 11/29). */
const NOT_DEPLOYED = new Set([])
/** '<tone>|<text>' cells: the tone picks the colour, the text is what the cell or tooltip shows. */
const toneMappings = (pairs) => pairs.map(([key, color], index) => ({ type: 'regex', options: { pattern: `^${key}\\|(.*)$`, result: { text: '$1', color, index } } }))
const TONE6 = toneMappings([['ok', CALM_OK], ['info', COOL.cat[1]], ['wait', C.idle], ['na', C.idle], ['warn', C.warn], ['bad', C.bad]])
/** A field that is a quantity, not a judgment: the quiet steel blue, so a background stat never shows a white tile. */
const NEUTRAL = th([COOL.calm, null])
function bgKpi(title, targets, x, y, w, h, fields, desc, textMode = 'value_and_name') {
  const panel = kpi(title, targets, x, y, w, h, fields)
  panel.options = { ...panel.options, colorMode: 'background', graphMode: 'none', textMode }
  panel.description = desc
  return panel
}
/* ---- ② 頁底「部署與 CI」(OBS-CICD-1204, worker/src/monitoring/cicd.ts): what each deploy unit serves against main, the recent CD
 * runs, approvals waiting and the main-branch ci gate (Wei 12/04: on ②, one ① cell, one phone table; gateway shows 未回報版本). ---- */
const CICD = '/v1/cicd/status'
/** Unit states as '<tone>|<words>' (desktop TONE6 keys); the phone maps the same words onto its own tones. */
const CICD_UNIT_STATES = { current: ['ok', '一致'], no_change: ['ok', '無需部署'], waiting: ['wait', '等核准'], deploying: ['info', '部署中'],
  manual: ['warn', '需手動 release'], blocked: ['warn', '部署未完成'], no_run: ['warn', '沒有 CD run'], behind: ['bad', '落後'],
  split: ['bad', '與 controller 不同版'], unreadable: ['warn', '讀不到版本'],
  stale: ['warn', '沿用舊版本'],
  github_error: ['warn', '讀不到 GitHub'], unreported: ['na', '未回報版本'], unknown: ['na', '未設定 GitHub'] }
const CICD_RUN_RESULTS = { deployed: ['ok', '已部署'], nothing: ['na', '無需部署'], noop: ['info', 'main 已前進'], failure: ['bad', '失敗'], gate_blocked: ['warn', 'CI gate 未過'],
  manual: ['warn', '需手動 release'], rejected: ['wait', '核准被拒'], cancelled_queued: ['na', '排隊時被取代'], cancelled_waiting: ['wait', '等核准時取消'],
  cancelled_running: ['warn', '執行中取消'], waiting: ['wait', '等核准'], running: ['info', '執行中'], queued: ['info', '排隊中'], unreadable: ['warn', '讀不到明細'] }
/** Results that carry minutes (waited for approval). */
const CICD_WAITED = ['waiting', 'cancelled_waiting', 'rejected']
/** Workflow job and step names as words (an unlisted step shows as it is). */
const CICD_STEP_WORDS = { plan: '規劃', cloudflare: 'Cloudflare 部署', controller: 'Controller 部署', gateway: 'Gateway 部署', 'gateway-plan': 'Gateway 規劃',
  reverify: '重新驗證', Build: 'Build', Verify: '驗證', 'Deploy Worker': '部署 Worker', 'Verify Worker': '驗證 Worker', 'Deploy monitoring Worker': '部署監控 Worker',
  'Verify monitoring Worker': '驗證監控 Worker', 'Deploy Pages': '部署 Pages', 'Verify Pages': '驗證 Pages', 'Build gateway': 'Build Gateway', 'Deploy gateway': '部署 Gateway',
  'Verify gateway': '驗證 Gateway', 'Verify from receipts': '依收據驗證', 'Alert on an unreconciled rollout': 'rollout 未對齊警示', Install: '安裝相依套件',
  '已部署但線上版本不是 main': '已部署但線上版本不是 main', '等 CD 建立 run': '等 CD 建立 run',
  'Require ci gate on every pushed commit since live': '等 CI gate', 'Refuse identity-changing releases': '身分變更檢查', 'Admission (read-only)': '准入檢查',
  'Select units': '選擇部署單位', 'Still the main tip': '確認 main 最新', 'Take the production turn': '取得部署順位', 'Require applied D1 migrations': '確認 D1 migration',
  'Wait for a rollout window': '等 rollout 時段', 'Job deadline': '工作時限', 'Decide monitoring Worker': '判斷監控 Worker', 'Decide gateway': '判斷 Gateway' }
const PHONE_TONE_OF = { ok: 'ok', info: 'run', wait: 'idle', na: 'skip', warn: 'warn', bad: 'bad' }
const cicdWords = (vocab, phone = false) => JSON.stringify(Object.fromEntries(Object.entries(vocab).map(([key, [tone, words]]) => [key, `${phone ? PHONE_TONE_OF[tone] : tone}|${words}`])))
const CICD_STEP = (field) => `(${field} ? ($w := $lookup(${JSON.stringify(CICD_STEP_WORDS)}, ${field}); $w ? $w : $substring(${field}, 0, 7) = 'Rollout' ? 'Rollout' : ${field}) : '')`
const TW_STAMP = (field) => `(${field} ? $fromMillis($toMillis(${field}), '[M01]/[D01] [H01]:[m01]', '+0800') : '—')`
/** One cell for all units: red when one still owes a deploy or splits from controller, amber for a manual release or an unreadable unit (a reused version included). */
const CICD_UNITS_CELL = `(status = 'unconfigured' ? 'na|未設定 GitHub' : ($b := $count(units[state = 'behind']); $s := $count(units[state = 'split']); $e := $count(units[state = 'github_error']);
  $m := $count(units[state = 'manual']); $k := $count(units[state in ['blocked', 'no_run']]); $u := $count(units[state in ['unreadable', 'stale']]);
  $w := $count(units[state in ['waiting', 'deploying']]);
  $b > 0 ? 'bad|' & $string($b) & ' 個落後' : $s > 0 ? 'bad|' & $string($s) & ' 個不同版' : $e > 0 ? 'warn|讀不到 GitHub' : $m > 0 ? 'warn|需手動 release' : $k > 0 ? 'warn|' & $string($k) & ' 個未完成'
    : $u > 0 ? 'warn|' & $string($u) & ' 個讀不到' : $w > 0 ? 'info|部署中' : 'ok|一致'))`
const CICD_DESC_UNITS = '每個部署單位線上跑的 commit 和 main 比（落後＝差幾個 commit）：一致＝就是 main；無需部署＝線上比 main 舊，但 main 之後的 commit 不影響這個單位'
  + '（CD 對 main 最新 commit 判定不必部署）；等核准／部署中＝main 最新 commit 的部署還在跑；需手動 release＝controller 這次改到 Paper 身分，CD 依規則停下，要走手動 release；'
  + '部署未完成＝main 最新 commit 的部署在這個單位之前就停了（CI gate、核准、別的單位失敗），還不知道它要不要部署（琥珀）；沒有 CD run＝main 最新 commit 15 分鐘後還沒有部署 run（琥珀）；'
  + '落後＝這個單位自己的部署步驟失敗，線上還是舊版（紅）；與 controller 不同版＝Cloud Run jobs 或 Modal 的版本和 controller 不一致（紅）；讀不到版本＝版本端點沒回應；沿用舊版本＝版本端點這次沒回應（例如 controller 剛部署完冷啟動），沿用 6 小時內最後讀到的版本，不做判定；'
  + '讀不到 GitHub＝GitHub 讀取失敗或 token 失效（以上都是琥珀）；Gateway 或未設定唯讀 token 的單位顯示未回報版本（灰）。'
  + '只看 main 的 push 部署；手動觸發的部署不算。'

function cicd6(q, y) {
  const strip = bgKpi('部署與 CI', [q(CICD, { root: `{ 'k': 1, 'units': ${CICD_UNITS_CELL},
      'wait': status = 'unconfigured' ? 'na|—' : runs_complete = false and summary.waiting = 0 ? 'warn|讀取不完整' : summary.waiting > 0 ? (summary.max_wait_min >= 60 ? 'warn|' : 'wait|') & $string(summary.waiting) & ' 筆・最久 ' & $string(summary.max_wait_min) & ' 分' : 'ok|沒有',
      'gate': ($g := gate.latest; $g = 'success' ? 'ok|通過' : $g = 'failure' ? 'bad|失敗' : $g = 'running' ? 'info|執行中' : $g = 'missing' ? 'warn|沒有 gate'
        : $g = 'unreadable' ? 'warn|讀不到' : 'na|—')
        & ($type(gate.red) = 'number' and gate.red > 0 ? '・近 ' & $string($count(gate.rows)) & ' 次紅 ' & $string(gate.red) : ''),
      'fail': summary.failures, 'noop': summary.noop }`,
  columns: [KPI_KEY, S('units', '線上版本'), S('wait', '等核准'), S('gate', 'main CI gate'), N('fail', 'CD 失敗'), N('noop', 'main 已前進')] })], 0, y, 24, 3,
  [{ name: '線上版本', mappings: TONE6 }, { name: '等核准', mappings: TONE6 }, { name: 'main CI gate', mappings: TONE6 },
    { name: 'CD 失敗', th: th([CALM_OK, null], [C.warn, 1], [C.bad, 3]), mappings: noneMapping('—', C.idle) }, { name: 'main 已前進', th: NEUTRAL, mappings: noneMapping('—', C.idle) }],
  '線上版本＝五個部署單位合起來（明細看下方左表）。等核准＝正在等 production 核准的部署和最久等了幾分鐘（60 分起琥珀）；'
    + '有部署流程或 run 明細讀不到時，0 筆不代表沒人等，顯示讀取不完整（琥珀）。'
    + 'main CI gate＝main 最新 commit 的 ci gate（CD 要求線上之後每個 main commit 都通過）；後面寫近 10 次 main push 裡紅了幾次。'
    + 'CD 失敗＝下方近 20 次 Cloudflare 與 Controller 部署裡真的失敗的次數（需手動 release、CI gate 未過都不算；1 次起琥珀、3 次起紅）。'
    + 'main 已前進＝部署 job 跑起來時 main 已經有更新的 commit，這次什麼都沒部署，交給新的那次（CD 顯示成功，其實沒部署）。'
    + '沒設 GitHub token 時全部顯示未設定。', 'value_and_name')
  const h = tableUnits(10)
  const units = table('各單位線上版本', q(CICD, { root: `units.{ 'unit': unit, 'state': $lookup(${cicdWords(CICD_UNIT_STATES)}, state),
      'live': live_sha ? live_sha : '—', 'behind': $type(behind_commits) = 'number' ? (behind_commits = 0 ? '0' : $string(behind_commits) & ' 個') : '—',
      'at': ${TW_STAMP('deployed_at')}, 'note': ${CICD_STEP('note')} }`,
  columns: [S('unit', '單位'), S('state', '狀態'), S('live', '線上版本'), S('behind', '落後'), S('at', '部署時間'), S('note', '卡在')] }), 0, y + 3, 10, h,
  { wd: { 狀態: 160, 線上版本: 100, 落後: 80, 部署時間: 106 }, mw: { 單位: 90 }, hidden: ['卡在'], details: { 單位: ['卡在'] }, empty: '讀不到部署狀態',
    desc: `${CICD_DESC_UNITS}點單位看落後時卡在哪一步。` })
  const runs = table('近 20 次 CD', q(CICD, { root: `runs.{ 'time': ${TW_STAMP('created_at')}, 'flow': workflow, 'commit': sha,
      'result': $lookup(${cicdWords(CICD_RUN_RESULTS)}, result) & ($type(waited_min) = 'number' ? '・' & $string(waited_min) & ' 分' : ''),
      'step': ${CICD_STEP('step')}, 'units': units ? units : '—' }`,
  columns: [S('time', '時間'), S('flow', '流程'), S('commit', 'commit'), S('result', '結果'), S('step', '停在'), S('units', '部署了')] }), 10, y + 3, 14, h,
  { wd: { 時間: 106, 流程: 104, commit: 84, 結果: 172 }, mw: { 停在: 80 }, empty: '讀不到 CD 紀錄',
    desc: 'Cloudflare（Worker、監控 Worker、Pages）與 Controller（controller、Gateway）兩條部署流程各最近 20 次，新的在上。'
      + '結果：已部署（青）；無需部署＝這個 commit 沒改到任何部署單位；main 已前進＝跑起來時 main 已有新 commit，沒部署（藍）；'
      + '排隊時被取代＝同一條流程有更新的 push 排進來，GitHub 取消較舊的排隊（正常）；等核准時取消、核准被拒＝等 production 核准時被取消或拒絕，後面寫等了幾分（灰）；'
      + '執行中取消＝部署跑到一半被取消（琥珀）；需手動 release＝改到 Paper 身分，CD 依規則停下（琥珀；這一步本身當掉也會顯示成這樣）；'
      + 'CI gate 未過＝線上之後有 main commit 的 ci gate 失敗或還沒跑完，CD 先停下等 CI（琥珀；這一步本身當掉也會顯示成這樣；部署監控 Worker 步驟內的 gate 沒過則算失敗）；'
      + '失敗＝停在哪一步看「停在」（紅）；'
      + '讀不到明細＝這次 run 的 job 讀取失敗（琥珀）。main 已前進也包含部署步驟自己發現 main 有新 commit 而跳過的情況'
      + '（controller 的 Rollout 等部署順位時 main 前進，驗證步驟幾秒就結束也算）。' })
  for (const panel of [units, runs]) {
    const col = panel === units ? '狀態' : '結果'
    panel.fieldConfig.overrides.push({ matcher: { id: 'byName', options: col }, properties: [
      { id: 'custom.cellOptions', value: { type: 'color-background', mode: 'basic' } }, { id: 'mappings', value: TONE6 }] })
  }
  fitColumn('各單位線上版本', '狀態', Object.values(CICD_UNIT_STATES).map(([, w]) => w), 160)
  fitColumn('各單位線上版本', '落後', ['999 個'], 80)
  fitColumn('各單位線上版本', '線上版本', ['a4685b2'], 100)
  fitColumn('各單位線上版本', '部署時間', ['12/31 23:59'], 106)
  fitColumn('近 20 次 CD', '結果', Object.entries(CICD_RUN_RESULTS).map(([key, [, w]]) => CICD_WAITED.includes(key) ? `${w}・999 分` : w), 172)
  fitColumn('近 20 次 CD', '時間', ['12/31 23:59'], 106, true)
  fitColumn('近 20 次 CD', '流程', ['Cloudflare', 'Controller'], 104)
  fitColumn('近 20 次 CD', 'commit', ['a4685b2'], 84)
  return [strip, units, runs]
}

/** The T+5 serving guard as one cell (expected_return_serving_forward_guard.py: 3 jointly inferior dates bypass, 3 passing recover). */
const GUARD_CELL = `($s := summary.status; $s = 'not_applicable' ? 'na|未啟用' : $s = 'mismatch' ? 'bad|版本不符' : $s = 'bypass' ? 'bad|已旁路・恢復 ' & $string(summary.recovery_streak) & '／' & $string(thresholds.pass_streak_to_recover)
  : $s = 'warning' ? 'warn|惡化 ' & $string(summary.degraded_streak) & '／' & $string(thresholds.degraded_streak_to_bypass) & ' 日' : 'ok|正常')`
const GUARD_DESC = 'Fusion 模型上線後的 T+5 前向檢查：連續 3 個預測日 IC 與價差都輸 L4 就旁路殘差修正，旁路後要連續 3 日通過才恢復（至少 5 個可評估日）。'
  + '未啟用＝目前沒有 Fusion 殘差修正在服務，不需要這道保護（灰）；正常＝青；惡化中＝琥珀；已旁路＝紅；'
  + '版本不符＝這道檢查綁的模型檔或版本指紋不是目前服務中的 Fusion（紅，日數不顯示）。'

/** ④ v6: model5 moved down one strip; the strip answers is OPB learning, is today's plan sealed, is the serving guard
 * holding; the bottom row is each model's serving days. */
/** A model version as the date it was trained ('v20261109102955' → '2026/11/09 版'); another form is shown as it is. */
const VERSION_WORDS = (field) => `($v := ${field}; $contains($v ? $v : '', /^v[0-9]{14}$/) ? $substring($v, 1, 4) & '/' & $substring($v, 5, 2) & '/' & $substring($v, 7, 2) & ' 版' : $v ? $v : '')`
/* ---- ② 資料來源品質 (OBS-FINLABQ, Wei 11/29; worker/src/monitoring/dataSources.ts). Replaces the OBS「FinLab Dagster Data
 * Quality」panel: each source read where it is stored, FinLab folded to its worst dataset, canonical tables by their newest date. ---- */
const DATA_SOURCES = '/v1/data-quality/sources'
const SOURCE_NAMES = { ptt: 'PTT 熱度', anue: '鉅亨新聞', d1_news: '個股新聞', finlab: 'FinLab', official_rss: '官方公告', company_ir_rss: '公司 IR',
  gdelt_events: 'GDELT 事件' }
/** The reason codes (writer states and root causes) in words; a code not listed reads 其他原因 (no ids on the page). */
const SOURCE_REASON_WORDS = { not_persisted: '即時抓取，沒有存進 D1', disabled_pending_allowlist: '等白名單，未啟用', present: '有資料', ok: '正常',
  formal_shadow_fetch_failed: '正式抓取失敗，只當背景參考', degraded_context_only: '降級，只當背景參考',
  no_recent_quality_rows: '最近 120 筆品質紀錄裡沒有這個來源' }
/** FinLab quality datasets in words (prod 11/27); one not listed reads 其他資料集 (no ids on the page). */
const FINLAB_DATASET_NAMES = { canonical_market_daily: '價格', canonical_chip_daily: '籌碼', canonical_institutional_amount_daily: '法人買賣金額',
  canonical_market_index_daily: '大盤指數', canonical_futures_daily: '期貨', canonical_regime_context_daily: '盤勢背景',
  canonical_broker_flow_daily: '分點進出', canonical_broker_rank_daily: '分點排行', trading_restrictions: '交易限制',
  canonical_fundamental_features: '基本面特徵', daily_price: '日價格核對', chip_diversity: '籌碼覆蓋核對', broker_flow_diversity: '分點覆蓋核對',
  institutional_amount_summary: '法人金額核對', fundamental_factor_diversity: '基本面覆蓋核對', regime_context: '盤勢背景核對',
  tw_business_indicators: '景氣指標', tw_total_pmi: '製造業 PMI', tw_total_nmi: '非製造業 NMI', tw_monetary_aggregates: '貨幣供給' }
/** ok／warn／fail／off as a cell: red only for a failure (Wei 11/26), a disabled source grey. */
const SOURCE_TONE = (status) => `(${status} = 'ok' ? 'ok|正常' : ${status} = 'warn' ? 'warn|注意' : ${status} = 'fail' ? 'bad|失敗' : 'na|停用')`
/** '2026-11-26' → '11/26'; anything else '—'. */
const MMDD = (field) => `($type(${field}) = 'string' and $length(${field}) >= 10 ? $substring(${field}, 5, 2) & '/' & $substring(${field}, 8, 2) : '—')`
const PCT = (field) => `($type(${field}) = 'number' ? $string($round(${field} * 100)) & '%' : '—')`
const COUNT = (field) => `($type(${field}) = 'number' ? $formatNumber(${field}, '#,##0') : '—')`
/** Phone (331 px inside): the three short columns fixed, the name takes the rest. */
const SOURCE_WD = { 狀態: 66, 最新: 66 }
function dataSources6(q, y) {
  const names = JSON.stringify(SOURCE_NAMES)
  const words = JSON.stringify(SOURCE_REASON_WORDS)
  const datasets = JSON.stringify(FINLAB_DATASET_NAMES)
  const sources = table('資料來源品質', q(DATA_SOURCES, { root: `rows[status != 'off'].{ 'name': ($n := $lookup(${names}, source); $n ? $n : source),
      'state': ${SOURCE_TONE('status')}, 'latest': ${MMDD('latest_date')}, 'missing': ${PCT('missing_rate')},
      'note': reason ? ($w := $lookup(${words}, reason); $w ? $w : '其他原因')
        : source = 'finlab' ? ${COUNT('rows')} & ' 個資料集；最差：' & ($d := $lookup(${datasets}, dataset); $d ? $d : '其他資料集')
          & '，缺漏最高 ' & ${PCT('missing_rate')} & '，重複最高 ' & ${PCT('duplicate_rate')}
        : source = 'ptt' ? '概念熱度表最新一天 ' & ${COUNT('rows')} & ' 列'
        : source = 'd1_news' ? '新聞表最後一筆 ' & ${MMDD('latest_date')} : '—' }`,
  columns: [S('name', '來源'), S('state', '狀態'), S('latest', '最新'), S('missing', '缺漏'), S('note', '說明')] }), 0, y, 14, tableUnits(7),
  { wd: { ...SOURCE_WD, 缺漏: 78 }, mw: { 來源: 50 }, hidden: ['說明'], details: { 來源: ['說明'] }, empty: '讀不到資料來源品質',
    desc: '各資料來源的最新狀態（取代 OBS 的 FinLab Dagster 面板）。PTT 讀選股寫下的概念熱度表、個股新聞讀新聞表；'
      + 'FinLab＝最新一天所有資料集中最差的狀態與最高缺漏；官方公告、公司 IR、GDELT 用寫入端自己的判定，再加上是否晚到。停用的來源（例如鉅亨新聞）不列。'
      + '狀態：青＝正常、琥珀＝注意（晚一個交易日或降級）、紅＝失敗（晚兩個交易日以上或沒有資料）。點來源名稱看說明。' })
  const landed = table('FinLab 落地', q(DATA_SOURCES, { root: `$append($append(canonical[table = 'canonical_revenue_monthly'].{ 'name': '月營收',
      'state': ${SOURCE_TONE('status')}, 'latest': ($type(latest_date) = 'string' ? $substring(latest_date, 5, 2) & ' 月' : '—'),
      'rows': ${COUNT('rows_on_latest')}, 'note': '月營收表最新公布月份的列數（應有 '
        & ($type($$.expected_revenue_month) = 'string' ? $number($substring($$.expected_revenue_month, 5, 2)) & ' 月公布的' : '—') & '）' },
    [{ 'name': '主題訊號', 'state': ${SOURCE_TONE('theme_signals.status')}, 'latest': ${MMDD('theme_signals.latest_date')},
      'rows': ${COUNT('theme_signals.rows_on_latest')}, 'note': '主題訊號表最新一天的列數' }]),
    gap_fill ? [{ 'name': '回補 run', 'state': gap_fill.quarantined > 0 ? 'warn|有隔離' : 'ok|正常',
      'latest': ($type(gap_fill.generated_at) = 'string' ? $fromMillis($toMillis(gap_fill.generated_at) + 28800000, '[M01]/[D01]') : '—'),
      'rows': ${COUNT('gap_fill.candidates_total')},
      'note': '最新一次 FinLab 回補：候選 ' & ${COUNT('gap_fill.candidates')} & '、隔離 ' & ${COUNT('gap_fill.quarantined')}
        & '；比對 ' & $formatNumber(gap_fill.diff_lanes - ($type(gap_fill.diff_unobserved_lanes) = 'number' ? gap_fill.diff_unobserved_lanes : 0), '#,##0')
        & ' 個資料集，StockVision 缺 ' & ${COUNT('gap_fill.diff_missing_in_stockvision')} & ' 列、值衝突 ' & ${COUNT('gap_fill.diff_value_conflicts')}
        & (gap_fill.diff_unobserved_lanes > 0 ? '；另 ' & ${COUNT('gap_fill.diff_unobserved_lanes')} & ' 個資料集沒有 StockVision 對照表，未比對' : '') }] : [])`,
  columns: [S('name', '項目'), S('state', '狀態'), S('latest', '最新'), S('rows', '列數'), S('note', '說明')] }), 14, y, 10, tableUnits(7),
  { wd: { ...SOURCE_WD, 列數: 78 }, mw: { 項目: 50 }, hidden: ['說明'], details: { 項目: ['說明'] }, empty: '讀不到 FinLab 落地資料',
    desc: 'FinLab 寫進 D1 的結果（價格、籌碼是否到齊看 ① 資料就緒，這裡不重複列）：主題訊號是最新一天的列數（截止 22:45 後算當天，晚一個交易日琥珀、兩個以上紅）；'
      + '月營收依公布月份標記（11 月＝11/10 前公布的 10 月營收），是最新公布月份的列數（每月 10 日後要有當月公布的，晚一個月琥珀、兩個月以上紅）；回補 run 是最新一次回補的候選列數（有隔離就琥珀），StockVision 缺幾列是回補寫完 D1 之後才數的；沒有對照表的資料集不算缺。點項目名稱看說明。列數只在有新寫入時重算。' })
  for (const panel of [sources, landed]) panel.fieldConfig.overrides.push({ matcher: { id: 'byName', options: '狀態' }, properties: [
    { id: 'custom.cellOptions', value: { type: 'color-background', mode: 'basic' } }, { id: 'mappings', value: TONE6 }] })
  const names6 = Object.values(SOURCE_NAMES)
  fitColumn('資料來源品質', '來源', names6, PHONE_W - SOURCE_WD.狀態 - SOURCE_WD.最新 - 78, true)
  fitColumn('資料來源品質', '狀態', ['正常', '注意', '失敗', '停用'], SOURCE_WD.狀態)
  fitColumn('資料來源品質', '最新', ['11/26', '—'], SOURCE_WD.最新)
  fitColumn('資料來源品質', '缺漏', ['100%'], 78, true)
  fitColumn('FinLab 落地', '項目', ['主題訊號', '回補 run', '月營收'], PHONE_W - SOURCE_WD.狀態 - SOURCE_WD.最新 - 78, true)
  fitColumn('FinLab 落地', '狀態', ['正常', '注意', '失敗', '有隔離'], SOURCE_WD.狀態)
  fitColumn('FinLab 落地', '最新', ['11/26', '10 月'], SOURCE_WD.最新)
  fitColumn('FinLab 落地', '列數', ['13,595'], 78, true)
  return [sources, landed]
}

/** Panels removed from ④ sv-model (#810 D, Wei AQ 7): the 5 Paper panels duplicated by /bot (PaperTradePerformanceChart + DrawdownCheckPanel). */
export const MODEL_PAPER_DROPPED = new Set(['Paper 報酬', '相對加權指數', '回撤', 'Paper NAV 與加權指數'])

/** Guard against silently dropping panels from model5() when model6() lays out panels explicitly. */
export function assertNoUnplacedModelPanels(expectedPanels, placedPanels) {
  const placed = new Set(placedPanels)
  const unplaced = expectedPanels.filter((panel) => !placed.has(panel))
  if (unplaced.length) {
    throw new Error(`④ model6: unplaced panel(s) from model5 (add to layout or MODEL_PAPER_DROPPED): ${unplaced.map((p) => p.title || '(sparkline)').join(', ')}`)
  }
}

function model6(q) {
  const raw = model5(q).flat()
  const droppedPaper = raw.filter((panel) => MODEL_PAPER_DROPPED.has(panel.title))
  const panels = raw.filter((panel) => !droppedPaper.includes(panel) && !droppedPaper.some((stat) => sparkOf(raw, stat) === panel))
  const byTitle = (title) => {
    const p = panels.find((panel) => panel.title === title)
    if (!p) throw new Error(`④ model6: expected panel not found: ${title}`)
    return p
  }
  const ledger = bgKpi('OPB reward 帳本落後', [q(LEDGER, { root: `{ 'lag': ${orNone('summary.lag_trading_days')}, 'ctx': summary.current_context_rows }`,
    columns: [N('lag', '落後交易日'), N('ctx', '目前情境樣本')] })], 0, 0, 6, 4,
  [{ name: '落後交易日', th: th([CALM_OK, null], [C.warn, 2]), mappings: noneMapping('帳本無資料', C.warn) },
    { name: '目前情境樣本', th: th([C.warn, null], [CALM_OK, 1]) }],
  'OPB v2 只從 arm 回放帳本學。落後交易日＝帳本最新的 reward 可知日距「最近一次盤後收尾能補到的日期」（收尾日的前一個交易日）幾個交易日：'
    + '0＝即時、≥2 琥珀（最多算到 20；落後不是失敗，所以不轉紅）；帳本沒有任何回放或算不出參考日＝「帳本無資料」（琥珀）。目前情境樣本＝最新計畫的情境已有幾筆回放；0＝這個情境還沒學到東西（換 L3 版本或風控設定會換情境，要等 5 個交易日後才有第一筆）。')
  const seal = bgKpi('今日正式政策', [q(SEAL, { root: `{ 'today': ($s := summary.today_status; $s = 'sealed' ? 'ok|已封存' : $s = 'waiting' ? 'wait|等待中'
      : $s = 'missing' ? 'bad|未封存' : 'na|休市'), 'at': summary.today_sealed_at ? $fromMillis($toMillis(summary.today_sealed_at), '[H01]:[m01]', '+0800') : '—',
      'miss': summary.missing_days }`, columns: [S('today', '今日'), S('at', '封存時間'), N('miss', '14 日未封存')] })], 6, 0, 6, 4,
  [{ name: '今日', mappings: TONE6 }, { name: '封存時間', th: NEUTRAL }, { name: '14 日未封存', th: th([CALM_OK, null], [C.warn, 1], [C.bad, 3]) }],
  '今天的正式計畫有沒有在盤前 08:45 截止前封存：已封存＝青、截止前還沒有＝灰（等待中）、過了截止還沒有＝紅；休市日不算。'
    + '14 日未封存＝近 14 天的交易日裡沒封存的天數。')
  const guard = bgKpi('serving guard（T+5）', [q(GUARD, { root: `{ 'g': ${GUARD_CELL}, 'd': ${orNone('summary.degraded_streak')},
      'r': ${orNone('summary.recovery_streak')}, 'n': ${orNone('summary.evaluable_date_count')} }`, columns: [S('g', '狀態'), N('d', '連續惡化'), N('r', '連續恢復'), N('n', '可評估日')] })], 12, 0, 6, 4,
  [{ name: '狀態', mappings: TONE6 }, ...[['連續惡化', th([CALM_OK, null], [C.warn, 1], [C.bad, 3])], ['連續恢復', NEUTRAL], ['可評估日', NEUTRAL]]
    .map(([name, steps]) => ({ name, th: steps, mappings: noneMapping('—', C.idle) }))],
  `${GUARD_DESC}連續惡化／恢復＝最近連續幾個預測日。`)
  // A state timeline (see 訓練與研究 Job): one cell per trading day, Grafana's own date ticks.
  const sealDays = states('state-timeline', '封存紀錄（14 日）', q(SEAL, { root: `rows.{ 'time': ${DAY_TIME('date')}, 'row': '封存',
      'cell': status = 'sealed' ? 'ok|' & $fromMillis($toMillis(sealed_at), '[H01]:[m01]', '+0800') & ' 封存' : status = 'waiting' ? 'wait|等待中' : 'bad|未封存' }`,
  columns: [T('time', 'time'), S('row', 'row'), S('cell', 'cell')] }), 'row', 18, 0, 6, 4,
  { mappings: TONE6, timeFrom: '14d', opts: { mergeValues: false, rowHeight: 0.8 }, empty: '14 天內沒有交易日', desc: '每個交易日一格：青＝盤前已封存（滑鼠停在格子上看封存時間）、紅＝過了截止還沒有封存、灰＝今天還在截止前。' })
  // Compact layout after removing the 5 Paper panels (#810 D): zero overlaps, zero gaps; monthly selection exam + #221 signal buckets stay intact.
  byTitle('OPB').gridPos = gp(0, 4, 6, 4)
  byTitle('模型').gridPos = gp(6, 4, 6, 4)
  const armDays = byTitle('每天選到的 OPB arm')
  armDays.gridPos = gp(12, 4, 12, 4)
  armDays.description = armDays.description.replace('顏色與右下 OPB arm 長條相同。', '顏色與下方 OPB arm 長條相同。')
  const serving = states('state-timeline', '模型服務狀態（14 日）', q(SERVING, { root: `rows.{ 'time': ${DAY_TIME('date')}, 'model': model_name,
      'cell': (state = 'serving' ? 'ok|' : state = 'switched' ? 'info|換版 ' : state = 'pending' ? 'wait|待寫入 ' : 'bad|缺 ') & ${VERSION_WORDS('version')} }`,
  columns: [T('time', 'time'), S('model', 'model'), S('cell', 'cell')] }), 'model', 0, 8, 14, 7,
  { mappings: TONE6, timeFrom: '14d', opts: { mergeValues: true, rowHeight: 0.8 }, empty: '沒有已發布的模型',
    desc: '上線名冊的每個模型一列、每個交易日一段：青＝當天有預測、藍＝當天換了正式版本、'
      + '紅＝下一個交易日 09:00 過後仍沒有預測、灰＝還在等（週五的預測下週一早上才寫入）。滑鼠停在色帶上看是哪一天訓練的版本。' })
  const opbBars = byTitle('OPB arm：樣本數 × 平均 reward')
  opbBars.gridPos = gp(14, 8, 10, 7)
  opbBars.description = opbBars.description.replace('顏色同左邊「每天選到的 OPB arm」', '顏色同上方「每天選到的 OPB arm」')
  byTitle('模型名冊').gridPos = gp(0, 15, 14, 7)
  byTitle('訓練與研究 Job（每天）').gridPos = gp(14, 15, 10, 7)
  byTitle('KV 設定漂移（7 天）').gridPos = gp(0, 22, 12, 4)
  byTitle('證據累積（距 20 日門檻）').gridPos = gp(12, 22, 12, 4)
  const roster = rosterSelection6(q, 26)
  const bucketY = Math.max(...roster.map((panel) => panel.gridPos.y + panel.gridPos.h))
  const buckets = signalBuckets6(q, bucketY)
  const rollingIcY = Math.max(...buckets.map((panel) => panel.gridPos.y + panel.gridPos.h))
  const out = [ledger, seal, guard, sealDays, byTitle('OPB'), byTitle('模型'), armDays, serving, opbBars,
    byTitle('模型名冊'), byTitle('訓練與研究 Job（每天）'), byTitle('KV 設定漂移（7 天）'), byTitle('證據累積（距 20 日門檻）'),
    ...roster, ...buckets, rollingIc6(q, rollingIcY)]
  assertNoUnplacedModelPanels(panels, out)
  return out
}

/** The monthly roster selection (r33_roster_selection_v1, learning 0076): every candidate (the families and the
 * allow-listed challengers, alphaModelRoster R33_SLOT_ALPHA_MODELS) sits one exam, the gates in order
 * 預檢 (challengers: can the market block be full-fit) → 有沒有 OOF → 洩漏 → 訊號 → 尾段; the ones passing all of them
 * (passed_all_gates) start a bidirectional stepwise (receipt v2, Wei 2026-12-06) whose result goes into the roster
 * (in_roster) when the equal-weight composite passes too; a passer the stepwise took out is stepwise_removed.
 * The roster route serves latest_roster_selection (0076 applied, read back 12/06).
 * Reason codes are the roster owner's (stable, only added to); a code without words here reads 其他原因. */
const ROSTER_SELECTION = ROSTER
const SELECTION_WORDS = {
  // block_precheck reasons are 'code:detail'; the code is the part before the first colon.
  precheck: { market_challenger_precheck_not_servable: '不是可上線的挑戰者', market_challenger_precheck_failed: '預檢執行失敗',
    market_challenger_precheck_prep_unreadable: '訓練資料讀不到', market_challenger_precheck_training_range_missing: '缺訓練日期範圍',
    market_challenger_precheck_block_unavailable: '市場 block 建不出來', market_challenger_precheck_block_checksum_mismatch: '市場 block 校驗不符',
    market_challenger_precheck_dates_uncovered: '市場 block 沒涵蓋訓練日' },
  leakage: { fold_missing: '缺這個 fold', fold_not_ready: 'fold 未完成', test_start_missing: '缺測試起日', train_label_known_max_missing: '缺標籤可知日',
    train_label_known_max_not_a_date: '標籤可知日格式錯',
    train_label_known_max_not_before_test_start: '標籤可知日未早於測試起日' },
  signal: { not_evaluated_no_oof: '沒有 OOF', not_in_rw_family_leakage_failed: '洩漏沒過', insufficient_signal_days: '天數不足',
    rw_p_adj_above_alpha: 'p 值超過門檻', hac90_lower_not_positive: '下界不大於 0',
    rw_hac_se_zero: 'HAC 標準誤為 0', not_evaluated_block_precheck: '預檢沒過' },
  tail: { not_evaluated_no_oof: '沒有 OOF', not_evaluated_block_precheck: '預檢沒過', insufficient_days: '天數不足', hac90_upper_below_zero: '上界低於 0' },
  composite: { not_evaluated_empty_roster: '沒有入選模型', insufficient_days: '天數不足', not_above_threshold: '未高於門檻' },
}
const SEL = 'latest_roster_selection'
const words = (kind, code) => `($w := $lookup(${lit(SELECTION_WORDS[kind])}, ${code}); $w ? $w : '其他原因')`
const round3 = (v) => `$string($round(${v}, 3))`
/** A gate's number as '<tone>|<value>': judged by the gate's own pass flag; no number and failed reads its reason, else 沒考. */
const gateCell = (value, passed, kind, reason) => `($type(${value}) = 'number' ? (${passed} = true ? 'ok|' : ${passed} = false ? 'bad|' : 'na|') & ${round3(value)}
  : ${passed} = false ? 'bad|' & ${words(kind, reason)} : 'na|沒考')`
const PRECHECK_WORD = `${words('precheck', `$substringBefore(block_precheck_reason ? block_precheck_reason : '', ':')`)}`
const CANDIDATE_WHY = `(in_roster = true ? '—' : stepwise_removed = true ? '各關都過，逐步挑選時移出' : passed_all_gates = true ? '各關都過，組合驗收沒過'
    : first_failed_gate = 'block_precheck' ? '預檢：' & ${PRECHECK_WORD} : first_failed_gate = 'no_oof' ? '沒有 OOF 預測' : $join([
    leakage_passed = false ? '洩漏：' & $join([leakage_folds[passed = false].(fold_id & ' ' & ${words('leakage', 'reason')})], '、') : [],
    signal_passed = false ? '訊號：' & $join([$split(signal_reason ? signal_reason : '', '+').${words('signal', '$')}], '、') : [],
    tail_guard_passed = false ? '尾段：' & ${words('tail', 'tail_guard_reason')} : []], '；'))`
const SELECTION_DESC = '每月所有候選（主力模型＋挑戰者）考同一套試，依序過關：挑戰者先過預檢（它的市場條件 block 能不能做 full-fit）→ 有沒有 OOF 預測'
  + ' → 洩漏（每個 fold 的訓練標籤可知日要早於測試起日）→ 訊號（Romano–Wolf 校正後 p 值 ≤ 0.10，且 HAC90 下界 > 0）→ 尾段（最後 3 個 fold 的 HAC90 上界不低於 0）。'
  + '各關都過的候選再做雙向逐步挑選：從全部過關的模型出發，輪流試移出、加入，只有讓等權組合的每日 IC 明確變好（差值 HAC90 下界 > 0）且扣成本後不明確變差（差值 HAC90 上界 ≥ 0）的一步才採用；'
  + '最後留下的這組模型，等權組合的驗收也過，才進名冊（入選）。'
function rosterSelection6(q, y) {
  const result = bgKpi('月訓選模', [q(ROSTER_SELECTION, { root: `($r := ${SEL}; $s := $r.selection; {
      'result': $exists($r) = false ? 'na|尚未接資料' : $r.available != true ? ($r.reason = 'no_selection_row' ? 'na|還沒有紀錄' : 'bad|讀取失敗')
        : $s.evidence_parse_error or $s.schema_supported = false ? 'bad|紀錄無法解讀' : $s.status = 'selected' ? 'ok|入選 ' & $string($count($s.selected)) & '／' & $string($count($s.candidates))
        : 'bad|保守失敗' & ($count($s.serving_kept.model_order) > 0 ? '，沿用原本 ' & $string($count($s.serving_kept.model_order)) & ' 個模型' : ''),
      'cutoff': $s.knowledge_cutoff_date ? $substring($s.knowledge_cutoff_date, 5, 2) & '/' & $substring($s.knowledge_cutoff_date, 8, 2) : '—',
      'days': ${orNone('$s.signal_days')} })`, columns: [S('result', '結果'), S('cutoff', '資料截止'), N('days', '訊號天數')] })], 0, y, 7, 5,
  [{ name: '結果', mappings: TONE6 }, { name: '資料截止', th: NEUTRAL }, { name: '訊號天數', th: NEUTRAL, mappings: noneMapping('—', C.idle) }],
  `${SELECTION_DESC}結果：入選 n／候選數＝青；沒有候選各關都過、或組合驗收沒過＝保守失敗（紅），線上繼續用原本那一版；紀錄的格式看不懂＝紀錄無法解讀（紅）。資料截止＝這次考試資料的最後可知日；訊號天數＝訊號關用了幾個交易日。`)
  const funnel = hbars('每關剩幾個', q(ROSTER_SELECTION, { root: `($c := ${SEL}.selection.candidates; [
      { 'g': '候選', 'x': [] }, { 'g': '過預檢', 'x': ['block_precheck'] }, { 'g': '有 OOF', 'x': ['block_precheck', 'no_oof'] },
      { 'g': '過洩漏', 'x': ['block_precheck', 'no_oof', 'leakage'] }, { 'g': '過訊號', 'x': ['block_precheck', 'no_oof', 'leakage', 'signal'] },
      { 'g': '過尾段', 'x': ['block_precheck', 'no_oof', 'leakage', 'signal', 'tail_guard'] }
    ][$count($c) > 0].($x := x; { 'g': g, 'n': $count($c[$not(first_failed_gate in $x)]) }))`, columns: [S('g', '關卡'), N('n', '個數')] }), '關卡', 7, y, 8, 5,
  { th: th([COOL.calm, null]), softMax: 16, empty: '還沒有月訓選模紀錄', desc: '依關卡順序，過到這一關還剩幾個候選：每個候選只算它第一個沒過的關，之後的關不再算它。' })
  const check = (name, pct) => `($x := $k[check = '${name}']; $exists($x) ? ($x.passed = true ? 'ok|' : $x.passed = false ? 'bad|' : 'na|')
      & ($type($x.value) = 'number' ? ${pct ? `$string($round($x.value * 100, 2)) & '%'` : round3('$x.value')} : ${words('composite', '$x.reason')}) : 'na|未算')`
  const composite = bgKpi('組合驗收', [q(ROSTER_SELECTION, { root: `($k := ${SEL}.selection.composite.checks; {
      'c0': ${check('daily_ic', false)}, 'iso': ${check('isotonic_top', true)}, 'c1': ${check('crossfit_above_cost', true)}, 'c2': ${check('net_of_cost', true)} })`,
  columns: [S('c0', 'C0 每日 IC'), S('iso', '校準前段'), S('c1', 'C1 扣成本前'), S('c2', 'C2 扣成本後')] })], 15, y, 9, 5,
  ['C0 每日 IC', '校準前段', 'C1 扣成本前', 'C2 扣成本後'].map((name) => ({ name, mappings: TONE6 })),
  '入選模型等權組合的四項驗收：C0＝每日 IC 平均要 > 0；校準前段、C1（交叉擬合預測超額報酬高於來回成本的股票，實際超額報酬，未扣成本）、C2（C1 再扣來回成本）三項是池內超額報酬，看「平均 − 標準誤」要 > 0。青＝通過、紅＝未過、灰＝沒有入選模型所以未算。')
  const exam = table('各候選考試結果', q(ROSTER_SELECTION, { root: `($s := ${SEL}.selection; $s.candidates.($short := $contains(signal_reason ? signal_reason : '', 'insufficient_signal_days'); { 'model': model_name, 'kind': is_challenger ? '挑戰者' : '主力',
      'pre': is_challenger != true ? 'na|—' : block_precheck_passed = true ? 'ok|過' : block_precheck_passed = false ? 'bad|沒過' : 'na|沒考',
      'oof': first_failed_gate = 'block_precheck' ? 'na|沒考' : first_failed_gate = 'no_oof' ? 'bad|沒有' : 'ok|有',
      'leak': leakage_passed = true ? 'ok|' & $string($count(leakage_folds)) & ' 個 fold 都過' : leakage_passed = false
        ? 'bad|' & $join([leakage_folds[passed = false].fold_id], '、') & ' 未過' : 'na|沒考',
      'ic': $type(ic_mean) = 'number' ? ${round3('ic_mean')} : '—',
      'padj': $short ? 'bad|天數不足' : ($p := $type(rw_p_adj) = 'number'; $p ? (rw_p_adj <= rw_p_adj_threshold ? 'ok|' : 'bad|') & ${round3('rw_p_adj')}
        : signal_passed = false ? 'bad|' & ${words('signal', `$split(signal_reason ? signal_reason : '', '+')[0]`)} : 'na|沒考'),
      'lower': $short ? 'bad|天數不足' : $type(hac90_lower) = 'number' ? (in_rw_family != true ? 'na|' : hac90_lower > hac90_lower_threshold ? 'ok|' : 'bad|') & ${round3('hac90_lower')} : 'na|沒考',
      'tail': ${gateCell('tail_guard_value', 'tail_guard_passed', 'tail', 'tail_guard_reason')},
      'sel': in_roster = true ? 'ok|入選' : 'na|未入選', 'why': ${CANDIDATE_WHY} }))`,
  columns: [S('model', '模型'), S('kind', '類別'), S('pre', '預檢'), S('oof', 'OOF'), S('leak', '洩漏'), S('ic', '平均 IC'), S('padj', '校正後 p'), S('lower', 'HAC90 下界'),
    S('tail', '尾段上界'), S('sel', '入選'), S('why', '沒過的原因')] }), 0, y + 5, 24, tableUnits(16),
  { empty: '還沒有月訓選模紀錄', wd: { 類別: 72, 預檢: 64, OOF: 64, 洩漏: 120, '平均 IC': 84, '校正後 p': 96, 'HAC90 下界': 104, 尾段上界: 92, 入選: 72 },
    desc: `${SELECTION_DESC}每列一個候選、每格一關：青＝過、紅＝沒過、灰＝沒考（預檢沒過或沒有 OOF 預測；訊號關只考洩漏過關的候選，洩漏沒過的 HAC90 下界只是參考值，灰色）；預檢只有挑戰者要考，主力模型顯示「—」。入選＝進了這次的名冊（各關都過、逐步挑選後留下、且組合驗收通過）；各關都過卻被逐步挑選移出的，原因寫「逐步挑選時移出」。`
      + '平均 IC＝每日池內 Spearman IC 的平均；校正後 p＝Romano–Wolf 多重檢定校正後的 p 值（≤ 0.10 過）；HAC90 下界／尾段上界＝90% HAC 信賴區間的下界／上界。沒過的原因列出每一個沒過的關。' })
  exam.fieldConfig.overrides.push(...['預檢', 'OOF', '洩漏', '校正後 p', 'HAC90 下界', '尾段上界', '入選'].map((name) => ({ matcher: { id: 'byName', options: name },
    properties: [{ id: 'custom.cellOptions', value: { type: 'color-background', mode: 'basic' } }, { id: 'mappings', value: TONE6 }] })))
  const bars = (title, filter, value, steps, x, desc) => hbars(title, q(ROSTER_SELECTION, { root: `${SEL}.selection.candidates[${filter}].{ 'model': model_name, 'v': ${value} }`,
    columns: [S('model', '模型'), N('v', title)] }), '模型', x, y + 5 + tableUnits(16), 12, 7, { dec: 3, th: steps, softMin: -0.1, softMax: 0.1, empty: '沒有算出這個值的候選', desc })
  const lower = bars('訊號關 HAC90 下界', `in_rw_family = true and $type(hac90_lower) = 'number'`, 'hac90_lower', th([C.bad, null], [CALM_OK, 1e-9]), 0,
    '進入多重檢定的候選（洩漏過關、有 OOF）每日 IC 的 90% HAC 信賴區間下界：> 0 過（青）、≤ 0 沒過（紅）。')
  const tail = bars('尾段關 HAC90 上界', `$type(tail_guard_value) = 'number'`, 'tail_guard_value', th([C.bad, null], [CALM_OK, 0]), 12,
    '最後 3 個 fold 全市場每日 IC 的 90% HAC 信賴區間上界：≥ 0 過（青）、< 0 沒過（紅），代表最近這段明確變差。至少要 3 天才算。')
  return [result, funnel, composite, exam, lower, tail]
}

/** Board #221 (OBS-SIGBUCKET): daily R33 signal strength bucket counts + pooled T+5 realized returns with HAC90.
 * Cool palette verified on #181b1f dark surface (all >= 3.1:1 contrast, adjacent ΔE >= 20 normal / >= 16 deuteranopia;
 * BUY 3 bands share one cyan-teal hue with increasing lightness L* 45 / 66 / 88; unscored is neutral grey; warm red
 * only appears when a BUY bucket's HAC90 upper bound falls below 0). */
const SIGNAL_BUCKET_SERIES = [
  ['≤0', '#496c8c'],
  ['0–0.5', '#626db0'],
  ['0.5–1', '#9c9ef0'],
  ['1–1.5', '#177494'],
  ['1.5–2', '#22add0'],
  ['>2', '#90eafb'],
  ['無分數', '#686d79'],
]
function signalBuckets6(q, y) {
  const counts = stackedBars(
    '每天各強度的檔數（Ê／成本）',
    [q(SIGNAL_BUCKETS, {
      root: `rows.{ 'd': $substring(prediction_date, 5), 's': sell, 'hl': hold_low, 'hh': hold_high, 'bl': buy_low, 'bm': buy_mid, 'bh': buy_high, 'u': unscored }`,
      columns: [S('d', '日期'), N('s', '≤0'), N('hl', '0–0.5'), N('hh', '0.5–1'), N('bl', '1–1.5'), N('bm', '1.5–2'), N('bh', '>2'), N('u', '無分數')],
    })],
    '日期', 0, y, 12, 8, SIGNAL_BUCKET_SERIES,
    {
      rotate: -45,
      empty: '還沒有 R33 訊號強度分段資料',
      desc: '只統計 R33 上線後的 ensemble 預測（買進條件為預期超額大於來回成本），依 Ê／來回成本（0.585%）固定刻度分成 6 段加無分數（左開右閉：k=1 屬 HOLD）：'
        + '≤0＝SELL（鋼藍）、0–0.5／0.5–1＝HOLD（冷藍紫）、1–1.5／1.5–2／>2＝BUY（同色相青色由暗到亮）、無分數＝灰。每日列數異常偏少時總高會直接縮短；各段檔數見 tooltip。',
    },
  )

  const perfTarget = q(SIGNAL_BUCKETS, {
    root: `buckets[group != 'unscored'].{
      'b': label,
      'net': net_return.mean,
      'ex': buy_alert = true ? null : excess_return.mean,
      'ex_alert': buy_alert = true ? excess_return.mean : null,
      'net_lo': net_return.ci90_low,
      'net_hi': net_return.ci90_high,
      'ex_lo': excess_return.ci90_low,
      'ex_hi': excess_return.ci90_high,
      'n': total_matured,
      'days': matured_days
    }`,
    columns: [
      S('b', '強度段'),
      N('net', '淨報酬'),
      N('ex', '超額報酬'),
      N('ex_alert', 'BUY 超額告警（HAC90 上界 < 0）'),
      N('net_lo', '淨報酬 HAC90 下界'),
      N('net_hi', '淨報酬 HAC90 上界'),
      N('ex_lo', '超額 HAC90 下界'),
      N('ex_hi', '超額 HAC90 上界'),
      N('n', '成熟樣本'),
      N('days', '成熟日數'),
    ],
  })
  const tooltipOnly = (name, unit = 'percentunit', dec = 2) => ({
    matcher: { id: 'byName', options: name },
    properties: [
      { id: 'unit', value: unit },
      { id: 'decimals', value: dec },
      { id: 'custom.hideFrom', value: { viz: true, legend: true, tooltip: false } },
    ],
  })
  const perf = {
    type: 'barchart',
    title: '各段 T+5 實現（pooled，附 HAC90）',
    description: '依 Ê／成本分段的跨日 pooled T+5 實現報酬（只含 R33 已到期列，驗證標籤 close-net-v4）：藍＝扣來回成本後的淨報酬，青＝相對同日全部已到期列平均的超額報酬；'
      + '虛線為 0 參考線。HAC90（Newey-West lag 4、依每日成熟樣本數加權）上下界與樣本數在 tooltip 顯示。只有當 BUY 段（>1×成本）的超額報酬 HAC90 上界 < 0 時才會轉紅提醒。',
    gridPos: gp(12, y, 12, 8),
    datasource: perfTarget.datasource,
    targets: [perfTarget],
    transformations: [{ id: 'organize', options: { excludeByName: {}, renameByName: {},
      indexByName: Object.fromEntries(perfTarget.columns.map((c, i) => [c.text, i])) } }],
    options: {
      xField: '強度段', orientation: 'vertical', stacking: 'none', showValue: 'never',
      barWidth: 0.72, groupWidth: 0.72, barRadius: 0, xTickLabelRotation: 0, xTickLabelSpacing: 0,
      fullHighlight: false, tooltip: { mode: 'multi' },
      legend: { showLegend: true, displayMode: 'list', placement: 'bottom', calcs: [] },
    },
    fieldConfig: {
      defaults: {
        unit: 'percentunit', decimals: 2, noValue: '還沒有已到期 R33 分段資料',
        thresholds: th([C.line, null], [C.line, 0]),
        custom: {
          fillOpacity: 90, lineWidth: 0, gradientMode: 'none', axisPlacement: 'auto',
          thresholdsStyle: { mode: 'line' },
        },
      },
      overrides: [
        { matcher: { id: 'byName', options: '淨報酬' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: '#6b9eff' } }] },
        { matcher: { id: 'byName', options: '超額報酬' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: '#22add0' } }] },
        { matcher: { id: 'byName', options: 'BUY 超額告警（HAC90 上界 < 0）' }, properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: C.bad } }] },
        tooltipOnly('淨報酬 HAC90 下界'),
        tooltipOnly('淨報酬 HAC90 上界'),
        tooltipOnly('超額 HAC90 下界'),
        tooltipOnly('超額 HAC90 上界'),
        tooltipOnly('成熟樣本', 'none', 0),
        tooltipOnly('成熟日數', 'none', 0),
      ],
    },
  }
  return [counts, perf]
}

/** Board #219 (OBS-IC): per-model 20-day rolling Spearman IC timeseries (0 reference line, version switch markers,
 * gaps kept disconnected via spanNulls:false, 「標籤累積中」 when fewer than 10 valid dates exist). */
function rollingIc6(q, y) {
  // Single Infinity query combining per-model rolling IC series and champion version-switch markers.
  // Empty / <10 valid days emits one typed NO_ROWS sentinel row (same pattern as health6 耗時倍數, build.mjs:1545):
  // Infinity turns an empty [] result into a fieldless frame that Grafana timeseries reports as "Data does not have a
  // time field" instead of noValue; DROP_NO_ROWS removes the sentinel leaving a typed 0-row frame, so
  // partitionByValues yields 0 frames and Grafana displays noValue (「標籤累積中」) centred.
  const target = q(ROLLING_IC, {
    root: `($has := $count(rows[rolling_ic_20d != null]) > 0;
      $series := $has ? rows.{ 'time': ${DAY_TIME('date')}, 'model': model_name, 'ic': rolling_ic_20d } : [];
      $switches := ($has and $count(version_switches) > 0) ? version_switches.{ 'time': ${DAY_TIME('date')}, 'model': '換版日', 'ic': 0 } : [];
      $out := $append($series, $switches);
      $count($out) > 0 ? $out : { 'time': ${DAY_TIME('today')}, 'model': '${NO_ROWS}', 'ic': null })`,
    columns: [T('time', 'time'), S('model', 'model'), N('ic', 'ic')],
    refId: 'A',
  })
  return {
    type: 'timeseries',
    title: '各模型 20 日滾動 IC',
    description: '現役名冊各模型的 20 日滾動 Spearman IC（最近 20 個有值預測日的平均，不滿 10 個有值日不畫線）。'
      + '虛線為 0 參考線；空值不連線；灰白點為換版日。這裡只看趨勢有沒有變差，月訓選模與品質評估仍在 App 模型池頁。',
    gridPos: gp(0, y, 24, 9),
    datasource: target.datasource,
    targets: [target],
    transformations: [
      DROP_NO_ROWS('model'),
      { id: 'partitionByValues', options: { fields: ['model'], keepFields: false, naming: { asLabels: true } } },
    ],
    options: {
      legend: { showLegend: true, displayMode: 'table', placement: 'right', calcs: ['lastNotNull', 'mean'] },
      tooltip: { mode: 'multi', sort: 'desc' },
    },
    fieldConfig: {
      defaults: {
        displayName: '${__field.labels.model}',
        unit: 'none',
        decimals: 3,
        noValue: '標籤累積中',
        color: { mode: 'palette-classic' },
        thresholds: th([C.line, null], [C.line, 0]),
        custom: {
          drawStyle: 'line',
          lineInterpolation: 'linear',
          lineWidth: 2,
          fillOpacity: 0,
          showPoints: 'auto',
          pointSize: 4,
          spanNulls: false,
          thresholdsStyle: { mode: 'dashed' },
        },
      },
      overrides: [
        {
          matcher: { id: 'byName', options: '換版日' },
          properties: [
            { id: 'color', value: { mode: 'fixed', fixedColor: COOL.other } },
            { id: 'custom.drawStyle', value: 'points' },
            { id: 'custom.pointSize', value: 8 },
            { id: 'custom.showPoints', value: 'always' },
            { id: 'custom.lineWidth', value: 0 },
            { id: 'custom.fillOpacity', value: 0 },
          ],
        },
      ],
    },
  }
}

const V5 = { 'sv-today': today5, 'sv-health': health5, 'sv-resources': resources5, 'sv-model': model5 }

/** Header buttons on every desktop page: the four pages, then the phone page. */
const PAGE_LINKS = [['① 今天', 'sv-today'], ['② 執行品質', 'sv-health'], ['③ 資源與成本', 'sv-resources'], ['④ 策略與模型', 'sv-model'], ['手機版', 'sv-mobile']]
/** Live header links to a page not in the StockVision folder yet go to the page that holds that content today. */
const LIVE_LINK_UIDS = {}
/** The four desktop pages are the v6 pages (Wei go 11/28: ③ with the Cloudflare / GCP cost split), in the v6 palette
 * (`recolor`); the phone page keeps its own. */
const PAGES = [
  // ① keeps the title it was first published under in the StockVision folder (11/26), without the number.
  { uid: 'sv-today', title: 'StockVision 今天', build: today6, recolor: true, live: { from: 'now-24h', to: 'now' }, hours: 24, refresh: '1m', links: PAGE_LINKS },
  { uid: 'sv-health', title: 'StockVision ② 執行品質', build: health6, recolor: true, live: { from: 'now-14d', to: 'now' }, hours: 14 * 24, refresh: '5m', links: PAGE_LINKS },
  { uid: 'sv-resources', title: 'StockVision ③ 資源與成本', build: resources6, recolor: true, live: { from: 'now-30d', to: 'now' }, hours: 30 * 24, refresh: '15m', links: PAGE_LINKS },
  { uid: 'sv-model', title: 'StockVision ④ 策略與模型', build: model6, recolor: true, live: { from: 'now-90d', to: 'now' }, hours: 90 * 24, refresh: '15m', links: PAGE_LINKS },
  { uid: 'sv-mobile', title: 'SV 手機', build: mobile, live: { from: 'now-24h', to: 'now' }, hours: 24, refresh: '1m', links: [['看完整版', 'sv-today']] },
]

/** Preview: routes whose live answer is already complete read the monitoring Worker. The rest read the fixtures moved to
 * the build day: history the Worker has not accumulated yet (P2 rows start 11/25), the other three chains (the deployed
 * Worker ignores `chain=` until #282), routes not deployed, billing and Cloudflare. */
// TIMELINE: the usual run times behind ①'s slow tags on the chain (v5 ② does not read it).
const PREVIEW_LIVE = new Set([STATE, ALERTS, READINESS, CAPACITY, CLOCKS, TIMELINE, '/v1/trading-day'])
/** preview: v4 (the v4 page builders); preview5: v5 (dashboard_rethink_v5.md). Each is its own uid suffix and folder. */
const V4 = { 'sv-today': (q) => today(q), 'sv-health': health, 'sv-resources': resources, 'sv-model': model }
const PREVIEWS = { preview: { version: 'v4', pages: PAGES.map((page) => ({ ...page, build: V4[page.uid] ?? page.build })) }, preview5: { version: 'v5', pages: PAGES.map((page) => ({ ...page, build: V5[page.uid] ?? page.build })) } }
function previewSource(fixtures) {
  const live = querySource('live', null, { liveRoutes: LIVE_ROUTES })
  const inline = querySource('fixture', fixtures.responses, { liveRoutes: LIVE_ROUTES, demo: new Set(Object.keys(fixtures.responses)) })
  return (path, o) => (PREVIEW_LIVE.has(path) ? live(path, o) : inline(path, o))
}

/** preview5live: the v5 pages whose Worker routes are all deployed (② ④, main 7aebf20f), every Worker route the checkout
 * serves read live (datasource sv-monitoring); only what has no source yet ('plan:', 'mock:') stays over mock.mjs.
 * Header links go to the preview uids: ② ④ here, ① ③ their v5 previews (preview5). */
const LIVE_PREVIEW = { version: 'v5live', pages: ['sv-health', 'sv-model'],
  links: { 'sv-today': 'sv-today-v5', 'sv-health': 'sv-health-v5live', 'sv-resources': 'sv-resources-v5', 'sv-model': 'sv-model-v5live' } }
/** preview6live: v6 ① ② ③ ④ (today6, health6, resources5 with Cloudflare, model6) over the live monitoring Worker; routes not deployed yet (NOT_DEPLOYED) over mock.mjs. */
/** CALM_OK's hue lifted for text and borders (Wei 11/26): 6.58:1 on the canvas card #1e2228, 7.1:1 on the page #181b1f
 * (CALM_OK itself is 2.59:1 there, below the 4.5:1 text minimum). Fills keep CALM_OK. */
const CALM_OK_LINE = '#5fb3bb'
/** v6 palette over the v5 panels the v6 pages reuse (Wei 11/26): done / normal is CALM_OK as a fill (stat background,
 * gauge, mark disc, readiness dot), CALM_OK_LINE as text or a border (canvas edge and value, table text), DONE_DARK as a
 * large done area (state timeline, status history cells); amber and red stay for warnings and failures, and 綠 in the
 * words becomes 青. The v5 builders and the live pages keep C.ok: this rewrites only the v6 output. */
const V5_OK = C.ok.toLowerCase()
function recolor6(panel) {
  const large = ['state-timeline', 'status-history'].includes(panel.type)
  // `line`: the colour in this subtree is drawn as text or a border.
  const walk = (value, key, line) => {
    if (typeof value === 'string') {
      const lower = value.toLowerCase()
      if (lower === V5_OK || lower === CALM_OK) return large ? DONE_DARK : line ? CALM_OK_LINE : CALM_OK
      return key === 'description' || key === 'title' ? value.replaceAll('綠', '青') : value
    }
    if (Array.isArray(value)) return value.map((item) => walk(item, undefined, line))
    if (!value || typeof value !== 'object') return value
    // A table's field (defaults or one override) draws its mapped colours as text unless its cells are colour-background.
    const cell = (props) => props?.find?.((p) => p.id === 'custom.cellOptions')?.value?.type
    return Object.fromEntries(Object.entries(value).map(([k, v]) => {
      let next = line
      if (panel.type === 'canvas') {
        // Canvas value mappings: mk_* (state disc) and m_* (readiness dot) are fills; every other key colours a border or text.
        if (key === 'options' && typeof v === 'object' && v && 'color' in v) next = !(k.startsWith('mk_') || k.startsWith('m_'))
        else if (k === 'background') next = false
        else if (k === 'config' || k === 'border') next = true
      }
      if (panel.type === 'table') {
        if (k === 'properties' && Array.isArray(v)) next = cell(v) !== 'color-background'
        if (k === 'defaults' && v?.custom) next = v.custom.cellOptions?.type !== 'color-background'
      }
      return [k, walk(v, k, next)]
    }))
  }
  return walk(panel)
}
const V6_PREVIEW = { version: 'v6live', recolor: recolor6, pages: ['sv-today', 'sv-health', 'sv-resources', 'sv-model'],
  builders: { 'sv-today': today6, 'sv-health': health6, 'sv-resources': resources6, 'sv-model': model6 },
  links: { 'sv-today': 'sv-today-v6live', 'sv-health': 'sv-health-v6live', 'sv-resources': 'sv-resources-v6live', 'sv-model': 'sv-model-v6live' } }
/** recolor6 copies the panel, so the targets' build-time flags (marked: not enumerable) are set again on the copy;
 * --check compares the live and fixture pages by them. */
function recolorKeepingMarks(panel) {
  const out = recolor6(panel)
  out.targets?.forEach((target, i) => { const from = panel.targets[i]
    marked(target, Object.fromEntries(Object.getOwnPropertyNames(from).filter((key) => !from.propertyIsEnumerable(key)).map((key) => [key, from[key]]))) })
  return out
}
/** Live pages leave planned panels out; a panel directly left of one, on the same rows, takes its width so no hole is
 * left (v6 ④ 模型名冊 beside 訓練與研究 Job). */
function withoutPlanned(panels) {
  const kept = panels.filter((panel) => !isPlanned(panel))
  for (const gone of panels.filter(isPlanned)) {
    const left = kept.find((panel) => panel.gridPos.y === gone.gridPos.y && panel.gridPos.h === gone.gridPos.h && panel.gridPos.x + panel.gridPos.w === gone.gridPos.x)
    if (left) left.gridPos = { ...left.gridPos, w: left.gridPos.w + gone.gridPos.w }
  }
  return kept
}
function buildLivePreview(preview = LIVE_PREVIEW) {
  const mock = mockResponses(new Date().toISOString())
  const live = querySource('live', null, { liveRoutes: LIVE_ROUTES })
  const inline = querySource('fixture', mock, { liveRoutes: LIVE_ROUTES, demo: new Set(Object.keys(mock)) })
  const deployed = (route) => LIVE_ROUTES.has(route) && !NOT_DEPLOYED.has(route)
  const q = (path, o) => (path.startsWith('/v1/') && deployed(path.split('?')[0]) ? live(path, o) : inline(path, o))
  return PAGES.filter((page) => preview.pages.includes(page.uid)).map((page) => {
    // Mark 示範資料 before recolouring: recolor copies the panel, and a target's demo flag is not enumerable, so the copy loses it.
    const panels = (preview.builders ?? V5)[page.uid](q, 'preview').flat().map((panel) => (isDemo(panel)
      ? Object.assign(panel, { title: panel.title && `${panel.title}（示範資料）`, description: `${DEMO}${panel.description ?? ''}` }) : panel))
      .map((panel) => (preview.recolor ? preview.recolor(panel) : panel))
    return dashboard({ uid: `${page.uid}-${preview.version}`, title: `${page.title}（預覽・真資料）`, panels, tag: 'stockvision-preview',
      time: page.live, refresh: page.refresh, links: page.links.map(([title, uid]) => [title, preview.links[uid] ?? uid]) })
  })
}

const DEMO = '示範資料。'
const isPlanned = (panel) => Boolean(panel.targets?.some((target) => target.planned))
const isDemo = (panel) => Boolean(panel.targets?.some((target) => target.demo))

/** Live: planned panels left out. Fixture: every panel, the ones over authored data marked 示範資料. Preview: every
 * panel on relative time, the ones not over live data titled 示範資料. */
function build(mode) {
  if (mode === 'preview5live') return buildLivePreview()
  if (mode === 'preview6live') return buildLivePreview(V6_PREVIEW)
  if (mode in PREVIEWS) return buildPreview(PREVIEWS[mode])
  const fixtures = mode === 'fixture' ? loadFixtures() : null
  const q = querySource(mode, fixtures?.responses, { liveRoutes: LIVE_ROUTES, demo: fixtures?.demo })
  return PAGES.map((page) => {
    const built = page.build(q, mode).flat()
    // Mark 示範資料 before recolouring (recolor copies the panel; recolorKeepingMarks carries the target flags over).
    const kept = mode === 'live' ? withoutPlanned(built)
      : built.map((panel) => (isDemo(panel) ? Object.assign(panel, { description: `${DEMO}${panel.description ?? ''}` }) : panel))
    const panels = page.recolor ? kept.map(recolorKeepingMarks) : kept
    return mode === 'live'
      ? dashboard({ uid: page.uid, title: page.title, panels, time: page.live, refresh: page.refresh,
        links: page.links.map(([title, uid]) => [title, LIVE_LINK_UIDS[uid] ?? uid]) })
      : dashboard({ uid: `${page.uid}-fixture`, title: `${page.title}（未接線：測試夾具與示範資料，不是 prod）`, panels, tag: 'stockvision-fixture',
        links: page.links.map(([title, uid]) => [title, `${uid}-fixture`]),
        // Fixture data is a snapshot of one evening, so the page is pinned to that evening.
        time: { from: new Date(fixtures.now - page.hours * 3600_000).toISOString(), to: new Date(fixtures.now).toISOString() } })
  })
}

function buildPreview({ version, pages }) {
  const q = previewSource(loadFixtures(Date.now()))
  const suffix = `-${version}`
  return pages.filter((page) => page.uid !== 'sv-mobile').map((page) => {
    const panels = page.build(q, 'preview').flat().map((panel) => (isDemo(panel)
      ? Object.assign(panel, { title: panel.title && `${panel.title}（示範資料）`, description: `${DEMO}${panel.description ?? ''}` }) : panel))
    return dashboard({ uid: `${page.uid}${suffix}`, title: `［預覽 ${version}${panels.some(isDemo) ? '・示範資料' : ''}］${page.title}`, panels,
      tag: 'stockvision-preview', time: page.live, refresh: page.refresh,
      links: page.links.map(([title, uid]) => [title, uid === 'sv-mobile' ? uid : `${uid}${suffix}`]) })
  })
}

/** Panels with everything that may differ between the two modes removed: where a query reads from (a billing or
 * Cloudflare query is BigQuery / the Cloudflare API live and authored rows in the fixture, so only its refId is compared), ids, the 示範資料 note, planned panels.
 * A Worker route over mock.mjs in the fixture is the live query over other data: compared in full. */
function comparable(board) {
  const strip = (target) => {
    if (target.datasource?.type === BIGQUERY_DS.type || target.datasource?.uid === CF_DS.uid || target.standIn) return { refId: target.refId }
    const { datasource, source, url, url_options, data, ...rest } = target
    return rest
  }
  const panel = ({ id, datasource, description, targets, ...rest }) => ({ ...rest, description: (description ?? '').replace(DEMO, ''), targets: targets?.map(strip) })
  // The live page's layout without its planned panels (copies: the fixture page keeps its own).
  return JSON.stringify(withoutPlanned(board.panels.map((p) => ({ ...p }))).map(panel))
}

/** Words build.mjs makes from a raw field (rawErrors.mjs skips them): a readiness detail is the Worker's own description,
 * its codes read as words. */
const RAW_WORDS = [READINESS_DETAIL('detail')]
const rawHits = (board, where) => rawErrorHits(board, where, RAW_WORDS)
/** A snake_case name (a table, field or code) in a panel's title or ⓘ description: the reader sees code, not words. */
const codeWordHits = (board, where) => board.panels.flatMap((panel) => [panel.title, panel.description]
  .flatMap((text) => (text ?? '').match(/\b[a-z][a-z0-9]*_[a-z0-9_]+\b/g) ?? []).map((word) => `${where} 「${panel.title}」: ${word}`))
/** Every dashboard JSON on disk (live and preview-live in git; fixture/, git-ignored, when it was built), so one left
 * behind by a build change fails too. */
const keptBoards = () => [join(here, '..', 'dashboards'), join(here, '..', 'dashboards', 'fixture'), join(here, '..', 'preview-live')]
  .filter((dir) => existsSync(dir)).flatMap((dir) => readdirSync(dir).filter((name) => name.endsWith('.json')).map((name) => join(dir, name)))

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2)
  if (args.includes('--check')) {
    const live = build('live'); const fixture = build('fixture')
    const raw = [...['live', 'fixture', 'preview5live', 'preview6live'].flatMap((mode) => (mode === 'live' ? live : mode === 'fixture' ? fixture : build(mode))
      .flatMap((board) => rawHits(board, `${mode} ${board.uid}`))),
      ...keptBoards().flatMap((file) => rawHits(JSON.parse(readFileSync(file, 'utf8')), file.slice(join(here, '..').length + 1)))]
    if (raw.length) { console.error(`raw error text shown (use error_brief; regenerate the JSON):\n${raw.join('\n')}`); process.exit(1) }
    const words = [...['live', 'fixture', 'preview5live', 'preview6live'].flatMap((mode) => (mode === 'live' ? live : mode === 'fixture' ? fixture : build(mode))
      .flatMap((board) => codeWordHits(board, `${mode} ${board.uid}`))),
      ...keptBoards().flatMap((file) => codeWordHits(JSON.parse(readFileSync(file, 'utf8')), file.slice(join(here, '..').length + 1)))]
    if (words.length) { console.error(`code names in a panel title or description (say it in words; regenerate the JSON):\n${words.join('\n')}`); process.exit(1) }
    // The live JSON in git is what gets published: it must be this build's output. Preview builds carry mock timestamps, so only live.
    const stale = live.filter((board) => { const file = join(here, '..', 'dashboards', `${board.uid}.json`)
      return !existsSync(file) || readFileSync(file, 'utf8') !== `${JSON.stringify(board, null, 1)}\n` }).map((board) => board.uid)
    if (stale.length) { console.error(`dashboards/*.json is not this build's output (run --mode live): ${stale.join(', ')}`); process.exit(1) }
    const differing = live.filter((board, i) => comparable(board) !== comparable(fixture[i])).map((board) => board.uid)
    if (differing.length) { console.error(`live and fixture panels differ: ${differing.join(', ')}`); process.exit(1) }
    const planned = fixture.map((board, i) => `${board.uid} +${board.panels.length - live[i].panels.length}`).join(', ')
    console.log(`${live.length} dashboards: live and fixture differ only in the query source (planned panels, fixture only: ${planned})`)
  } else {
    const mode = args[args.indexOf('--mode') + 1]
    const preview = mode in PREVIEWS || mode === 'preview5live' || mode === 'preview6live'
    if (!(['live', 'fixture'].includes(mode) || preview) || (preview && !args.includes('--out'))) {
      console.error('usage: build.mjs --mode live|fixture | --mode preview|preview5|preview5live|preview6live --out <dir> | --check'); process.exit(2)
    }
    const out = preview ? args[args.indexOf('--out') + 1] : join(here, '..', 'dashboards', mode === 'fixture' ? 'fixture' : '')
    mkdirSync(out, { recursive: true })
    for (const board of build(mode)) {
      writeFileSync(join(out, `${board.uid}.json`), `${JSON.stringify(board, null, 1)}\n`)
      console.log(`${mode}: ${board.uid} (${board.panels.length} panels)`)
    }
  }
}
