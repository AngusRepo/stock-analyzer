// node --test infra/grafana/build/costPanels.test.mjs
// Verifies #800-A P0 (Card #806, SPEC §1 & Wei 12/21 AQ 1–4):
// - Five BigQuery cost queries use gross (SUM(cost)) as primary; net and positive credit stay in tooltip/legend (custom.hideFrom.viz = true)
// - GCP 本月各服務: HAVING gross > 0, top 4 + Cloud SQL pinned + 其他, 11/28 service colours preserved + Cloud SQL colour, no dual-colour stacking
// - GCP 本月累計成本: 3 visible lines (實際累計 solid, 月底預估 dashed, 實付累計 third colour) + 抵免累計 hidden from viz
// - GCP 每日成本（服務 × 日）: heatmap (no daily stacked bars), zero gridPos overlaps on sv-resources
// - Cloud Run 延遲 p95: per-service groupBy resource.label.service_name, p95 only, 4 service colours
// - mock.mjs credit-blinding fixture reproduces net freeze from day 7+ and Cloud SQL (gross > 0, net = 0, rank #7)
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { mockResponses } from './mock.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const resources = JSON.parse(readFileSync(join(here, '../dashboards/sv-resources.json'), 'utf8'))
const byTitle = (title) => {
  const panel = resources.panels.find((p) => p.title === title)
  assert.ok(panel, `panel not found: ${title}`)
  return panel
}
const findOverride = (panel, name) => panel.fieldConfig.overrides.find((o) => o.matcher?.id === 'byName' && o.matcher?.options === name)
const findProp = (override, propId) => override?.properties?.find((p) => p.id === propId)?.value

test('sv-resources preserves currency/period titles and updates BILLING_NOTE', () => {
  for (const title of ['GCP 本月累計', 'GCP 月底預估', 'Cloudflare 本期累計', 'Cloudflare 上期帳單']) {
    byTitle(title)
  }
  const bqPanels = resources.panels.filter((p) => p.datasource?.uid === 'sv-bigquery')
  assert.equal(bqPanels.length, 6, '5 logical BQ panels (GCP 本月累計 is stat + sparkline = 2 panels)')
  for (const panel of bqPanels) {
    assert.ok(!panel.description.includes('已扣抵免'), `${panel.title} still mentions 已扣抵免`)
    assert.ok(panel.description.includes('抵免前實際花費；實付見累計圖／tooltip'), `${panel.title} missing updated BILLING_NOTE`)
  }
})

test('GCP 本月累計 and GCP 月底預估 compute KPI from gross while retaining net/credit in tooltip', () => {
  const mtdStat = byTitle('GCP 本月累計')
  const mtdLine = resources.panels.find((p) => p.title === '' && p.type === 'timeseries' && p.gridPos.x === mtdStat.gridPos.x && p.gridPos.y === mtdStat.gridPos.y + mtdStat.gridPos.h)
  assert.ok(mtdLine, 'sparkline panel missing under GCP 本月累計')

  const sql = mtdStat.targets[0].rawSql
  assert.match(sql, /SUM\(cost\) AS gross/)
  assert.match(sql, /AS net/)
  assert.match(sql, /0 - SUM\(.+\) AS credit/)
  assert.equal(mtdStat.options.reduceOptions.fields, '/^實際花費$/')
  assert.equal(mtdLine.options.tooltip.mode, 'multi')
  for (const hidden of ['實付', '抵免']) {
    assert.deepEqual(findProp(findOverride(mtdLine, hidden), 'custom.hideFrom'), { viz: true, legend: false, tooltip: false })
  }

  const forecast = byTitle('GCP 月底預估')
  const fSql = forecast.targets[0].rawSql
  assert.match(fSql, /SELECT SUM\(cost\) \/ EXTRACT\(DAY FROM/)
  assert.match(fSql, /SUM\(cost\) AS gross/)
  assert.match(fSql, /AS net/)
  assert.match(fSql, /0 - SUM\(.+\) AS credit/)
  assert.equal(forecast.options.reduceOptions.fields, '/^月底預估$/')
})

test('GCP 本月各服務 uses HAVING gross > 0, pins Cloud SQL, keeps service colours without dual-colour stacking', () => {
  const panel = byTitle('GCP 本月各服務')
  assert.equal(panel.type, 'barchart')
  assert.equal(panel.options.stacking, 'none')
  assert.equal(panel.options.colorByField, 'svc')
  assert.equal(panel.options.tooltip.mode, 'multi')

  const sql = panel.targets[0].rawSql
  assert.match(sql, /HAVING gross > 0/)
  assert.match(sql, /ORDER BY gross DESC/)
  assert.match(sql, /rk <= 4 OR svc = 'Cloud SQL'/)
  assert.match(sql, /ORDER BY IF\(label = '其他', 1, 0\), MIN\(rk\)/)
  assert.match(sql, /SUM\(credit\) AS credit/)

  const svcMappings = findProp(findOverride(panel, 'svc'), 'mappings')?.[0]?.options
  assert.ok(svcMappings, 'service colour mappings missing')
  for (const svc of ['Cloud Run', 'Cloud Storage', 'Artifact Registry', 'Cloud Build', 'Cloud Scheduler', 'Cloud SQL', '其他']) {
    assert.ok(svcMappings[svc]?.color, `missing colour mapping for ${svc}`)
  }
  for (const hidden of ['實付', '抵免']) {
    assert.deepEqual(findProp(findOverride(panel, hidden), 'custom.hideFrom'), { viz: true, legend: false, tooltip: false })
  }
})

test('GCP 本月累計成本 draws 3 lines (實際累計 solid, 月底預估 dashed, 實付累計 third colour) and hides 抵免累計 from viz', () => {
  const panel = byTitle('GCP 本月累計成本')
  assert.equal(panel.type, 'trend')
  const sql = panel.targets[0].rawSql
  assert.match(sql, /SUM\(cost\) AS gross/)
  assert.match(sql, /SUM\(gross\) OVER \(ORDER BY day\) AS gross/)
  assert.match(sql, /SUM\(net\) OVER \(ORDER BY day\) AS net/)
  assert.match(sql, /SUM\(credit\) OVER \(ORDER BY day\) AS credit/)
  assert.match(sql, /MAX\(gross\) AS mtd/)

  assert.equal(findProp(findOverride(panel, '月底預估'), 'custom.lineStyle')?.fill, 'dash')
  const netColor = findProp(findOverride(panel, '實付累計'), 'color')?.fixedColor
  assert.ok(netColor, '實付累計 missing third colour')
  assert.notEqual(netColor, panel.fieldConfig.defaults.color.fixedColor)
  assert.notEqual(netColor, findProp(findOverride(panel, '月底預估'), 'color')?.fixedColor)
  assert.equal(findProp(findOverride(panel, '實付累計'), 'custom.hideFrom'), undefined)
  assert.deepEqual(findProp(findOverride(panel, '抵免累計'), 'custom.hideFrom'), { viz: true, legend: false, tooltip: false })
})

test('GCP 每日成本（服務 × 日） is a heatmap matching D1 heatmap form (no daily stacked bar chart)', () => {
  const panel = byTitle('GCP 每日成本（服務 × 日）')
  assert.equal(panel.type, 'heatmap')
  assert.equal(panel.options.calculate, false)
  assert.equal(panel.options.color.mode, 'opacity')
  assert.equal(panel.options.cellValues.unit, 'prefix:NT$')
  assert.equal(panel.options.yAxis.reverse, true)

  const sql = panel.targets[0].rawSql
  assert.match(sql, /AS cloud_run/)
  assert.match(sql, /AS cloud_sql/)
  assert.match(sql, /AS other/)
  const rename = panel.transformations[0].options.renameByName
  assert.equal(rename.cloud_sql, 'Cloud SQL')
  assert.equal(rename.other, '其他')

  // Ensure no stacked bar chart of daily service cost exists on sv-resources
  assert.equal(resources.panels.some((p) => p.title.includes('依服務堆疊')), false)
})

test('Cloud Run 延遲 p95 groups by service_name with p95 only and 4 service colour overrides', () => {
  const panel = byTitle('Cloud Run 延遲 p95')
  assert.equal(panel.type, 'timeseries')
  assert.equal(panel.targets.length, 1)
  const tsl = panel.targets[0].timeSeriesList
  assert.deepEqual(tsl.groupBys, ['resource.label.service_name'])
  assert.equal(tsl.crossSeriesReducer, 'REDUCE_PERCENTILE_95')
  assert.equal(panel.targets[0].aliasBy, '{{resource.label.service_name}}')

  const expected = ['ml-controller', 'shioaji-proxy', 'shioaji-research', 'stockvision-execution-gateway']
  const colors = expected.map((name) => findProp(findOverride(panel, name), 'color')?.fixedColor)
  assert.equal(new Set(colors.filter(Boolean)).size, 4, 'all 4 Cloud Run services must have distinct fixed colours')
})

test('sv-resources panels have zero gridPos overlaps and fit 24 columns × height 53 (36 P0 + 8 Cloud SQL B1 + 9 Dual-Write B2)', () => {
  const boxes = resources.panels.map((p) => ({ title: p.title || '(sparkline)', ...p.gridPos }))
  for (const b of boxes) {
    assert.ok(b.x >= 0 && b.w > 0 && b.x + b.w <= 24, `${b.title} exceeds 24 cols`)
    assert.ok(b.y >= 0 && b.h > 0, `${b.title} invalid y/h`)
  }
  for (let i = 0; i < boxes.length; i++) {
    for (let j = i + 1; j < boxes.length; j++) {
      const a = boxes[i], b = boxes[j]
      const overlap = a.x < b.x + b.w && a.x + a.w > b.x && a.y < b.y + b.h && a.y + a.h > b.y
      assert.equal(overlap, false, `gridPos overlap: ${a.title} vs ${b.title}`)
    }
  }
  const maxY = Math.max(...boxes.map((b) => b.y + b.h))
  assert.equal(maxY, 53)
})

test('mock.mjs reproduces credit blinding (net freeze from day 7+) and Cloud SQL gross > 0 / net = 0', () => {
  const m = mockResponses('2026-12-21T15:40:00Z')
  const [forecast] = m['mock:billing-forecast'].rows
  assert.ok(forecast.gross > forecast.net && forecast.credit > 0)
  assert.ok(Math.abs((forecast.gross - forecast.credit) - forecast.net) < 0.05)

  const bySvc = m['mock:billing-month-by-service'].rows
  const csqlIdx = bySvc.findIndex((r) => r.svc === 'Cloud SQL')
  assert.ok(csqlIdx >= 4, `Cloud SQL should rank outside top 4 in fixture to test pinning (got rank ${csqlIdx + 1})`)
  assert.ok(bySvc[csqlIdx].gross > 0)
  assert.equal(bySvc[csqlIdx].net, 0)
  assert.equal(bySvc[csqlIdx].credit, bySvc[csqlIdx].gross)

  // Verify top-4 + Cloud SQL + 其他 selection semantics on both rank #7 and rank #1 cases
  const selectRows = (rows) => {
    const pos = rows.filter((r) => r.gross > 0)
    const top4 = pos.slice(0, 4)
    const top4Set = new Set(top4.map((r) => r.svc))
    const csql = pos.filter((r) => r.svc === 'Cloud SQL' && !top4Set.has(r.svc))
    const kept = [...top4, ...csql]
    const keptSet = new Set(kept.map((r) => r.svc))
    const rest = pos.filter((r) => !keptSet.has(r.svc))
    if (!rest.length) return kept
    return [...kept, {
      svc: '其他',
      gross: Math.round(rest.reduce((s, r) => s + r.gross, 0) * 100) / 100,
      net: Math.round(rest.reduce((s, r) => s + r.net, 0) * 100) / 100,
      credit: Math.round(rest.reduce((s, r) => s + r.credit, 0) * 100) / 100,
    }]
  }
  const caseRank7 = selectRows(bySvc)
  assert.equal(caseRank7.length, 6)
  assert.equal(caseRank7[4].svc, 'Cloud SQL')
  assert.equal(caseRank7[5].svc, '其他')
  assert.equal(caseRank7.filter((r) => r.svc === 'Cloud SQL').length, 1)
  const totalBefore = bySvc.reduce((s, r) => s + r.gross, 0)
  const totalAfter = caseRank7.reduce((s, r) => s + r.gross, 0)
  assert.ok(Math.abs(totalBefore - totalAfter) < 0.05, 'no double-counting or dropped gross')

  const boosted = [{ svc: 'Cloud SQL', gross: 4000, net: 2600, credit: 1400 }, ...bySvc.filter((r) => r.svc !== 'Cloud SQL')]
  const caseRank1 = selectRows(boosted)
  assert.equal(caseRank1.length, 5)
  assert.equal(caseRank1[0].svc, 'Cloud SQL')
  assert.equal(caseRank1.filter((r) => r.svc === 'Cloud SQL').length, 1)
  assert.equal(caseRank1[4].svc, '其他')

  // Cumulative net freezes from day 7 while gross climbs
  const cum = m['mock:billing-month-cumulative'].rows
  const d6 = cum.find((r) => r.day === 6)
  const d7 = cum.find((r) => r.day === 7)
  const d21 = cum.find((r) => r.day === 21)
  assert.equal(d7.net, d6.net)
  assert.equal(d21.net, d6.net)
  assert.ok(d21.gross > d7.gross && d7.gross > d6.gross)

  // Daily heatmap grid has Cloud SQL active days
  const grid = m['mock:billing-daily-service-grid'].rows
  assert.ok(grid.filter((r) => r.cloud_sql != null && r.cloud_sql > 0).length >= 3)

  // Per-service p95 fixture covers all 4 Cloud Run services
  const latServices = new Set(m['mock:cloud-run-latency-p95'].rows.map((r) => r.service))
  assert.deepEqual([...latServices].sort(), ['ml-controller', 'shioaji-proxy', 'shioaji-research', 'stockvision-execution-gateway'])
})
