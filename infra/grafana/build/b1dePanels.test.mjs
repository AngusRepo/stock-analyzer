// node --test infra/grafana/build/b1dePanels.test.mjs
// Verifies #800-B1 (Card #807), #800-D (Card #810), and #800-E (Card #811) against SPEC §2, §5, §6 & Wei AQ 6, 7, 13:
// - B1 (#807): sv-resources Cloud SQL row uses existing Cloud Monitoring datasource (bg59sppgm7v9cb), covers
//   up (INT64, ALIGN_MAX — never ALIGN_FRACTION_TRUE), CPU/RAM/disk utilization, and postgresql/num_backends
//   (REDUCE_SUM — never MySQL-only network/connections); STOPPED / no-data renders 「未運轉」 without red errors;
//   excludes outbox/routing/parity (#808 B2); mock.mjs exercises both running and STOPPED states.
// - D (#810): sv-model removes exact 5 Paper panels duplicated by /bot, guards against silently dropping panels from
//   model5(), preserves monthly selection exam (6 panels) and #221 signal buckets (2 panels), keeps 4 desktop pages,
//   and packs cleanly (74 -> 64, zero overlaps, zero holes).
// - E (#811): sv-mobile merges the two duplicate-endpoint pairs (/v1/chain/state and /v1/chain/alerts), adds
//   「昨日 GCP 實費」 (gross/net/credit BigQuery) and 「今日封存」 (/v1/policy/seal), keeps single-column w=24 layout.
// - Layout invariant: zero gridPos overlaps across all 5 live dashboards (and no collapsible row panels).
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { assertNoUnplacedModelPanels, MODEL_PAPER_DROPPED } from './build.mjs'
import { mockResponses } from './mock.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const loadDashboard = (uid) => JSON.parse(readFileSync(join(here, `../dashboards/${uid}.json`), 'utf8'))
const byTitle = (board, title) => {
  const panel = board.panels.find((p) => p.title === title)
  assert.ok(panel, `${board.uid}: panel not found: ${title}`)
  return panel
}

const resources = loadDashboard('sv-resources')
const model = loadDashboard('sv-model')
const mobile = loadDashboard('sv-mobile')
const ALL_BOARDS = ['sv-today', 'sv-health', 'sv-resources', 'sv-model', 'sv-mobile'].map(loadDashboard)

test('#807 B1: sv-resources Cloud SQL row uses Cloud Monitoring bg59sppgm7v9cb and covers up/CPU/RAM/disk/connections', () => {
  const status = byTitle(resources, 'Cloud SQL 實例')
  const uptime = byTitle(resources, 'Cloud SQL 運轉時段')
  const util = byTitle(resources, 'Cloud SQL CPU／RAM／磁碟使用率')
  const conn = byTitle(resources, 'Cloud SQL 連線數')

  // All 4 panels sit cleanly below PR #758's y=0..36 without overlap
  for (const p of [status, uptime, util, conn]) {
    assert.ok(p.gridPos.y >= 36, `${p.title} should be placed below y=36 (got y=${p.gridPos.y})`)
    assert.deepEqual(p.datasource, { type: 'stackdriver', uid: 'bg59sppgm7v9cb' })
    assert.equal(p.fieldConfig.defaults.noValue, '未運轉', `${p.title} must show 「未運轉」 on no data`)
  }

  // INT64 GAUGE metric database/up MUST use ALIGN_MAX + REDUCE_MAX (never BOOL-only ALIGN_FRACTION_TRUE)
  for (const p of [status, uptime]) {
    const tsl = p.targets[0].timeSeriesList
    assert.ok(tsl.filters.includes('cloudsql_database'))
    assert.ok(tsl.filters.includes('cloudsql.googleapis.com/database/up'))
    assert.equal(tsl.perSeriesAligner, 'ALIGN_MAX')
    assert.notEqual(tsl.perSeriesAligner, 'ALIGN_FRACTION_TRUE', `${p.title} must not use BOOL-only ALIGN_FRACTION_TRUE on INT64 database/up`)
    assert.equal(tsl.crossSeriesReducer, 'REDUCE_MAX')
  }

  // Current status stat uses short window (15m) and maps 0 / null+nan / empty to grey 「未運轉」, >=0.5 to 「運轉中」
  assert.equal(status.timeFrom, '15m')
  const mappings = status.fieldConfig.defaults.mappings
  assert.equal(mappings.find((m) => m.type === 'value')?.options?.['0']?.text, '未運轉')
  assert.equal(mappings.find((m) => m.type === 'range')?.options?.result?.text, '運轉中')
  assert.equal(mappings.find((m) => m.type === 'special' && m.options?.match === 'null+nan')?.options?.result?.text, '未運轉')
  assert.equal(mappings.find((m) => m.type === 'special' && m.options?.match === 'empty')?.options?.result?.text, '未運轉')
  // STOPPED color must never be red (#f2495c)
  assert.notEqual(status.fieldConfig.defaults.thresholds.steps[0].color.toLowerCase(), '#f2495c')

  // CPU / RAM / Disk utilization metrics
  const utilMetrics = util.targets.map((t) => t.timeSeriesList.filters.find((f) => f.startsWith('cloudsql.googleapis.com/')))
  assert.deepEqual(utilMetrics, [
    'cloudsql.googleapis.com/database/cpu/utilization',
    'cloudsql.googleapis.com/database/memory/utilization',
    'cloudsql.googleapis.com/database/disk/utilization',
  ])
  assert.equal(util.fieldConfig.defaults.unit, 'percentunit')
  assert.equal(util.fieldConfig.defaults.custom.spanNulls, false)

  // PostgreSQL connections metric (num_backends + REDUCE_SUM; never MySQL/SQL Server-only network/connections)
  const connTsl = conn.targets[0].timeSeriesList
  assert.ok(connTsl.filters.includes('cloudsql_database'))
  assert.ok(connTsl.filters.includes('cloudsql.googleapis.com/database/postgresql/num_backends'))
  assert.equal(connTsl.filters.includes('cloudsql.googleapis.com/database/network/connections'), false, 'PostgreSQL must not use MySQL/SQL Server network/connections')
  assert.ok(['ALIGN_MAX', 'ALIGN_MEAN'].includes(connTsl.perSeriesAligner))
  assert.equal(connTsl.crossSeriesReducer, 'REDUCE_SUM', 'PostgreSQL num_backends must sum across databases with REDUCE_SUM')
  assert.match(conn.description, /PostgreSQL 連線數/)
  assert.equal(conn.fieldConfig.defaults.custom.spanNulls, false)

  // B1 Cloud SQL instance panels themselves use Cloud Monitoring only (outbox/routing/parity live in #808 B2 row below y=44)
  const b1Raw = JSON.stringify([status, uptime, util, conn])
  assert.equal(/pg_mirror|pg-mirror|outbox|db:routing|parity_runs/i.test(b1Raw), false, 'B1 instance panels must remain pure Cloud Monitoring')

  // No forbidden aligner/metric anywhere on sv-resources
  const raw = JSON.stringify(resources)
  assert.equal(raw.includes('ALIGN_FRACTION_TRUE'), false, 'sv-resources must not contain ALIGN_FRACTION_TRUE')
  assert.equal(raw.includes('database/network/connections'), false, 'sv-resources must not contain MySQL-only network/connections')
})

test('#807 B1: mock.mjs Cloud SQL fixtures exercise both running (up=1) and STOPPED (up=0 / null) states', () => {
  const m = mockResponses('2026-12-21T15:40:00Z')
  assert.equal(m['mock:cloud-sql-status'].rows[0].up, 0, 'current status fixture should model STOPPED instance')

  const upRows = m['mock:cloud-sql-up'].rows
  assert.ok(upRows.some((r) => r.up === 1), 'uptime fixture must include running samples')
  assert.ok(upRows.some((r) => r.up === 0), 'uptime fixture must include STOPPED samples')

  const utilRows = m['mock:cloud-sql-utilization'].rows
  assert.ok(utilRows.some((r) => r.cpu > 0 && r.memory > 0 && r.disk > 0), 'utilization fixture must include running metrics')
  assert.ok(utilRows.some((r) => r.cpu === null && r.memory === null && r.disk === null), 'utilization fixture must include null STOPPED gaps')

  const connRows = m['mock:cloud-sql-connections'].rows
  assert.ok(connRows.some((r) => r.connections > 0), 'connections fixture must include running connections')
  assert.ok(connRows.some((r) => r.connections === null), 'connections fixture must include null STOPPED gaps')
})

test('#810 D + #219 OBS-IC: sv-model removes exact 5 Paper panels, preserves monthly selection exam + #221 signal buckets + #219 rolling IC, and stays 4 desktop pages', () => {
  // Exact 25 - 5 + 1 (#219 rolling IC) = 21 panels
  assert.equal(model.panels.length, 21)

  // The 5 Paper panels duplicated by /bot must be gone (and zero /v1/paper/nav targets remain)
  for (const dropped of ['Paper 報酬', '相對加權指數', '回撤', 'Paper NAV 與加權指數']) {
    assert.equal(model.panels.some((p) => p.title === dropped), false, `dropped Paper panel still present: ${dropped}`)
  }
  const allUrls = model.panels.flatMap((p) => (p.targets ?? []).map((t) => t.url).filter(Boolean))
  assert.equal(allUrls.some((u) => u.startsWith('/v1/paper/nav')), false, 'sv-model should no longer query /v1/paper/nav')

  // Monthly selection exam (6 panels) + #221 signal buckets (2 panels) + #219 rolling IC (1 panel) + core model ops panels preserved
  for (const kept of [
    'OPB reward 帳本落後', '今日正式政策', 'serving guard（T+5）', '封存紀錄（14 日）',
    'OPB', '模型', '每天選到的 OPB arm', '模型服務狀態（14 日）', 'OPB arm：樣本數 × 平均 reward',
    '模型名冊', 'KV 設定漂移（7 天）', '證據累積（距 20 日門檻）',
    '月訓選模', '每關剩幾個', '組合驗收', '各候選考試結果', '訊號關 HAC90 下界', '尾段關 HAC90 上界',
    '每天各強度的檔數（Ê／成本）', '各段 T+5 實現（pooled，附 HAC90）',
    '各模型 20 日滾動 IC',
  ]) {
    byTitle(model, kept)
  }

  // Verify #219 rolling IC timeseries panel properties (including NO_ROWS + DROP_NO_ROWS empty-state guard so
  // Grafana renders 「標籤累積中」 instead of English "Data does not have a time field" when <10 days accumulated).
  const rollingIc = byTitle(model, '各模型 20 日滾動 IC')
  assert.equal(rollingIc.type, 'timeseries')
  assert.equal(rollingIc.targets.length, 1, 'single Infinity target combines series and version_switches')
  assert.equal(rollingIc.targets[0].url, '/v1/models/rolling-ic?days=60')
  assert.match(rollingIc.targets[0].root_selector, /'__no_rows__'/, 'empty/accumulating state must emit typed NO_ROWS sentinel row')
  assert.match(rollingIc.targets[0].root_selector, /version_switches/, 'target must project version_switches as 換版日')
  assert.equal(rollingIc.transformations[0]?.id, 'filterByValue', 'DROP_NO_ROWS must filter sentinel before partitionByValues')
  assert.equal(rollingIc.transformations[0]?.options?.type, 'exclude')
  assert.equal(rollingIc.transformations[0]?.options?.filters?.[0]?.fieldName, 'model')
  assert.equal(rollingIc.transformations[0]?.options?.filters?.[0]?.config?.options?.value, '__no_rows__')
  assert.equal(rollingIc.transformations[1]?.id, 'partitionByValues')
  assert.equal(rollingIc.fieldConfig.defaults.noValue, '標籤累積中')
  assert.equal(rollingIc.fieldConfig.defaults.custom.spanNulls, false)
  assert.equal(rollingIc.fieldConfig.defaults.custom.thresholdsStyle.mode, 'dashed')
  assert.ok(rollingIc.fieldConfig.defaults.thresholds.steps.some((s) => s.value === 0))
  assert.ok(rollingIc.fieldConfig.overrides.some((o) => o.matcher?.options === '換版日'))
  const mockIc = mockResponses('2026-12-27T08:00:00Z')['/v1/models/rolling-ic?days=60']
  assert.ok(mockIc && Array.isArray(mockIc.rows) && mockIc.rows.length > 0)
  assert.ok(mockIc.rows.some((r) => r.rolling_ic_20d === null), 'mock rolling-ic should include <10d null ramp/gaps')
  assert.ok(mockIc.rows.some((r) => typeof r.rolling_ic_20d === 'number'), 'mock rolling-ic should include computed 20d values')
  assert.ok(Array.isArray(mockIc.version_switches) && mockIc.version_switches.length >= 1)

  // Desktop stays 4 pages (+ mobile link = 5 header links)
  assert.equal(model.links.length, 5)
  assert.deepEqual(model.links.map((l) => l.url), ['/d/sv-today', '/d/sv-health', '/d/sv-resources', '/d/sv-model', '/d/sv-mobile'])

  // Compact height (64 + 9 = 73) with zero holes across 24 columns
  const maxY = Math.max(...model.panels.map((p) => p.gridPos.y + p.gridPos.h))
  assert.equal(maxY, 73)
  const totalArea = model.panels.reduce((sum, p) => sum + p.gridPos.w * p.gridPos.h, 0)
  assert.equal(totalArea, 24 * maxY, 'sv-model should have zero empty grid holes')
})

test('#810 D: model6 guard throws if any model5 panel is neither in MODEL_PAPER_DROPPED nor placed', () => {
  assert.deepEqual([...MODEL_PAPER_DROPPED].sort(), ['Paper NAV 與加權指數', 'Paper 報酬', '回撤', '相對加權指數'])
  const p1 = { title: 'OPB' }
  const p2 = { title: '回撤' }
  assert.doesNotThrow(() => assertNoUnplacedModelPanels([p1], [p1]))
  assert.throws(
    () => assertNoUnplacedModelPanels([p1, p2], [p1]),
    /unplaced panel\(s\) from model5.*回撤/,
  )
})

test('#811 E: sv-mobile merges duplicate endpoints and adds 今日封存 + 昨日 GCP 實費 (gross/net)', () => {
  assert.equal(mobile.panels.length, 7)

  // Removed duplicate tables
  assert.equal(mobile.panels.some((p) => p.title === '未完成的必要階段（離截止還剩多久）'), false)
  assert.equal(mobile.panels.some((p) => p.title === '失敗中的階段'), false)

  // Each monitoring endpoint queried by at most one table (verdict also reads state/alerts/readiness as top KPI)
  const tables = mobile.panels.filter((p) => p.type === 'table')
  const tableUrls = tables.flatMap((p) => p.targets.map((t) => t.url))
  assert.equal(tableUrls.filter((u) => u === '/v1/chain/state').length, 1, 'chain/state should be read by 1 merged table')
  assert.equal(tableUrls.filter((u) => u === '/v1/chain/alerts').length, 1, 'chain/alerts should be read by 1 merged table')

  // Merged 流程鏈（每日） carries ETA / deadline margin info
  const chain = byTitle(mobile, '流程鏈（每日）')
  assert.match(chain.targets[0].root_selector, /eta_margin_min/)
  assert.ok(chain.targets[0].columns.some((c) => c.text === '預估'))
  assert.ok(chain.targets[0].columns.some((c) => c.text === '截止'))

  // Merged 要處理 carries 14-day failure count
  const todo = byTitle(mobile, '要處理')
  assert.match(todo.targets[0].root_selector, /failures_14d/)
  assert.match(todo.targets[0].root_selector, /失敗 /)

  // 今日封存 reads existing /v1/policy/seal
  const seal = byTitle(mobile, '今日封存')
  assert.equal(seal.type, 'stat')
  assert.equal(seal.targets[0].url, '/v1/policy/seal')

  // 昨日 GCP 實費 queries BigQuery for Taiwan yesterday with gross, net, and credit
  const yCost = byTitle(mobile, '昨日 GCP 實費')
  assert.equal(yCost.type, 'stat')
  assert.equal(yCost.datasource.uid, 'sv-bigquery')
  const sql = yCost.targets[0].rawSql
  assert.match(sql, /SUM\(cost\) AS gross/)
  assert.match(sql, /AS net/)
  assert.match(sql, /0 - SUM\(.+\) AS credit/)
  assert.match(sql, /_PARTITIONTIME >= TIMESTAMP\(DATE_SUB\(CURRENT_DATE\('Asia\/Taipei'\), INTERVAL 2 DAY\)\)/)
  assert.match(sql, /DATE\(usage_start_time, 'Asia\/Taipei'\) = DATE_SUB\(CURRENT_DATE\('Asia\/Taipei'\), INTERVAL 1 DAY\)/)
  assert.deepEqual(yCost.transformations[0].options.renameByName, { gross: '實際花費', net: '實付', credit: '抵免' })

  // Single-column mobile width w=24 and mock:billing-yesterday fixture present
  for (const p of mobile.panels) {
    assert.equal(p.gridPos.x, 0, `sv-mobile ${p.title} must have x=0`)
    assert.equal(p.gridPos.w, 24, `sv-mobile ${p.title} must have w=24`)
  }
  const m = mockResponses('2026-12-21T15:40:00Z')
  const [yRow] = m['mock:billing-yesterday'].rows
  assert.ok(yRow.gross > 0 && yRow.net === 0 && yRow.credit === yRow.gross, 'yesterday billing fixture should demonstrate gross vs net under 100% credit')
})

test('all 5 live dashboards have zero gridPos overlaps, valid 24-col bounds, and no collapsible rows', () => {
  for (const board of ALL_BOARDS) {
    const boxes = board.panels.map((p) => ({ title: p.title || '(sparkline)', type: p.type, ...p.gridPos }))
    for (const b of boxes) {
      assert.notEqual(b.type, 'row', `${board.uid}: collapsible row panels violate Wei preference`)
      assert.ok(b.x >= 0 && b.w > 0 && b.x + b.w <= 24, `${board.uid} ${b.title} exceeds 24 cols`)
      assert.ok(b.y >= 0 && b.h > 0, `${board.uid} ${b.title} invalid y/h`)
    }
    for (let i = 0; i < boxes.length; i++) {
      for (let j = i + 1; j < boxes.length; j++) {
        const a = boxes[i], b = boxes[j]
        const overlap = a.x < b.x + b.w && a.x + a.w > b.x && a.y < b.y + b.h && a.y + a.h > b.y
        assert.equal(overlap, false, `${board.uid} gridPos overlap: ${a.title} vs ${b.title}`)
      }
    }
  }
})
