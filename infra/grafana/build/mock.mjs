/** Authored responses for the fixture build where no Worker fixture exists (panel descriptions say 示範資料):
 * - Worker routes not deployed yet, in the shapes of worker/src/monitoring/{paperNav,modelRoster,opb,schedulerTickets}.ts
 *   (branch feat/monitoring-model-health-endpoints): /v1/paper/nav, /v1/models/roster, /v1/opb, /v1/chain/failure-classes, /v1/kv-drift;
 *   the v6 routes (modelOps.ts, d1OverloadReport): /v1/policy/seal, /v1/opb/ledger, /v1/models/serving, /v1/models/signal-buckets, /v1/serving-guard, /v1/d1/overloaded.
 *   /v1/data-quality/sources (dataSources.ts, 11/29): the prod values of 11/27 (source_quality_metrics, concept_buzz, news, canonical tables).
 *   /v1/cicd/status (cicd.ts, 12/04): shaped after the real repo's runs that evening.
 * - mock:billing-* — rows as the BigQuery billing queries return them (build.mjs costPanels).
 * - mock:cloudflare-* — rows as the Cloudflare API queries of v6 ③ return them (build.mjs resources5).
 * - plan:cloudflare-* — the v4 page's Cloudflare panels, no source wired (fixture only).
 * - /v1/models/roster's latest_roster_selection: a receipt-v2 selection as rosterSelection() serves it
 *   (roster-selection.sample.json: the current candidates, one gate passer the stepwise took out).
 * Deterministic and dated back from the fixture evening, so the page reads like that evening. */
import { readFileSync } from 'node:fs'

const ROSTER_SELECTION = JSON.parse(readFileSync(new URL('./roster-selection.sample.json', import.meta.url), 'utf8'))
const TW = 8 * 3600_000
const DAY = 86_400_000
const ARMS = ['base', 'diversified_alpha', 'diversified_all_eligible', 'liquidity_diversified', 'conservative_diversified', 'high_score_conservative']
const MODELS = ['LightGBM', 'ExtraTrees', 'TabM', 'GNN']
/** TWD per day before credits (gross), aligned to SPEC §1.1 prod Dec 2026 ranking (Cloud SQL ranks #7 with intermittent days and net = 0 under 100% PROMOTION credit). */
const SERVICES = [['Cloud Run', 54], ['Cloud Storage', 8.5], ['Cloud Build', 8.0], ['Cloud Scheduler', 7.0],
  ['Artifact Registry', 5.0], ['Secret Manager', 2.6], ['Cloud SQL', 9.2], ['BigQuery', 0.4]]
const HEATMAP_ALIASES = [['cloud_run', 'Cloud Run'], ['cloud_storage', 'Cloud Storage'], ['cloud_build', 'Cloud Build'],
  ['cloud_scheduler', 'Cloud Scheduler'], ['artifact_registry', 'Artifact Registry'], ['secret_manager', 'Secret Manager'],
  ['cloud_sql', 'Cloud SQL']]
const CLOUD_RUN_SERVICES = [['ml-controller', 420], ['shioaji-proxy', 180], ['shioaji-research', 310], ['stockvision-execution-gateway', 110]]

/** Canonical /v1/pg-mirror/learning fixture scenarios (#808 B2):
 * healthy dual-write, backlog/poison alert, pre-0035 not_enabled, and corrupt/stale unknown. */
export function pgMirrorMockScenarios(nowIso) {
  const now = Date.parse(nowIso)
  const today = new Date(now + TW).toISOString().slice(0, 10)
  const head = { generated_at: nowIso, rows_read: 0, queries: 1, cache_ttl_s: 30 }
  const isoAgo = (ms) => new Date(now - ms).toISOString()
  const unknownParity = (mode, reason) => ({
    key: `pg_mirror:parity:v1:${mode}`, mode, state: 'unknown', reason,
    run_id: null, run_date: null, finished_at: null, age_hours: null, error_class: null,
    tables_checked: null, tables_skipped: null, tables_with_diff: null, diff_count: null,
    reconcile_enqueued: null, rows_read: null, diff_tables: [], diff_tables_truncated: 0,
    skipped_tables: [], skipped_tables_truncated: 0, weekly_diff_direction: null,
  })
  const okParity = (mode, ageHours) => ({
    key: `pg_mirror:parity:v1:${mode}`, mode, state: 'ok', reason: null,
    run_id: `parity-${mode}-${today}`, run_date: today, finished_at: isoAgo(ageHours * 3600_000),
    age_hours: ageHours, error_class: null, tables_checked: 24, tables_skipped: 0,
    tables_with_diff: 0, diff_count: 0, reconcile_enqueued: 0, rows_read: 18420,
    diff_tables: [], diff_tables_truncated: 0, skipped_tables: [], skipped_tables_truncated: 0,
    weekly_diff_direction: null,
  })
  return {
    healthy: {
      ...head,
      domain: 'learning', enabled: true, status: 'ok',
      routing: {
        key: 'db:routing:v1:learning', mode: 'dual_write_read_d1', status: 'dual_write_read_d1',
        configured: true, updated_at: isoAgo(18 * 3600_000), release_ref: 'a4685b2', reason: null,
      },
      outbox: {
        status: 'ok', table_present: true, pending: 0, poison: 0, quarantined_unknown_table: 0,
        by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
        pending_by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
        oldest_pending_at: null, oldest_pending_age_min: null, reason: null,
      },
      parity: { daily: okParity('daily', 2.5), weekly: okParity('weekly', 38.0) },
    },
    backlog_alert: {
      ...head, queries: 2, rows_read: 7,
      domain: 'learning', enabled: true, status: 'alert',
      routing: {
        key: 'db:routing:v1:learning', mode: 'dual_write_read_d1', status: 'dual_write_read_d1',
        configured: true, updated_at: isoAgo(18 * 3600_000), release_ref: 'a4685b2', reason: null,
      },
      outbox: {
        status: 'alert', table_present: true, pending: 5, poison: 1, quarantined_unknown_table: 1,
        by_kind: { payload: 3, table_dirty: 3, key_dirty: 1 },
        pending_by_kind: { payload: 2, table_dirty: 2, key_dirty: 1 },
        oldest_pending_at: isoAgo(42.5 * 60_000), oldest_pending_age_min: 42.5, reason: null,
      },
      parity: {
        daily: {
          ...okParity('daily', 3.0), state: 'diff', error_class: 'parity_diff_detected',
          tables_with_diff: 1, diff_count: 3, reconcile_enqueued: 1, diff_tables: ['predictions'],
        },
        weekly: okParity('weekly', 40.0),
      },
    },
    not_enabled: {
      ...head, queries: 0,
      domain: 'learning', enabled: false, status: 'not_enabled',
      routing: {
        key: 'db:routing:v1:learning', mode: 'd1_only', status: 'not_enabled',
        configured: false, updated_at: null, release_ref: null, reason: 'missing',
      },
      outbox: {
        status: 'not_enabled', table_present: false, pending: 0, poison: 0, quarantined_unknown_table: 0,
        by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
        pending_by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
        oldest_pending_at: null, oldest_pending_age_min: null, reason: 'table_not_created',
      },
      parity: { daily: unknownParity('daily', 'missing'), weekly: unknownParity('weekly', 'missing') },
    },
    unknown: {
      ...head,
      domain: 'learning', enabled: false, status: 'unknown',
      routing: {
        key: 'db:routing:v1:learning', mode: 'unknown', status: 'unknown',
        configured: false, updated_at: null, release_ref: null, reason: 'invalid_json',
      },
      outbox: {
        status: 'ok', table_present: true, pending: 0, poison: 0, quarantined_unknown_table: 0,
        by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
        pending_by_kind: { payload: 0, table_dirty: 0, key_dirty: 0 },
        oldest_pending_at: null, oldest_pending_age_min: null, reason: null,
      },
      parity: { daily: unknownParity('daily', 'stale'), weekly: unknownParity('weekly', 'invalid_schema_version') },
    },
  }
}

export function mockResponses(nowIso) {
  const now = Date.parse(nowIso)
  const today = new Date(now + TW).toISOString().slice(0, 10)
  let seed = 20261124
  const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647
  const round = (value, digits = 2) => Math.round(value * 10 ** digits) / 10 ** digits
  const date = (offset) => new Date(Date.parse(`${today}T00:00:00Z`) + offset * DAY).toISOString().slice(0, 10)
  const weekday = (d) => ![0, 6].includes(new Date(`${d}T00:00:00Z`).getUTCDay())
  const midnight = (d) => new Date(Date.parse(`${d}T00:00:00+08:00`)).toISOString()
  const days = (count) => Array.from({ length: count }, (_, i) => date(i - count + 1))
  const head = (ttl) => ({ generated_at: nowIso, rows_read: 0, queries: 0, cache_ttl_s: ttl })

  // Realistic credit-blinding fixture (SPEC §1.1): days 1-4 partial Cloud Run discount, day 6 small promo, day 7+ 100% PROMOTION credit (net = 0 while gross keeps climbing).
  // Cloud SQL runs on intermittent days from day 13 onward, so its gross > 0 (ranks #7) while net = 0.
  const billingRows = days(30).flatMap((d) => {
    const inThisMonth = d.slice(0, 7) === today.slice(0, 7)
    const dom = Number(d.slice(8, 10))
    return SERVICES.flatMap(([svc, base]) => {
      if (svc === 'Cloud SQL' && (!inThisMonth || ![13, 17, 19, 20, 22, 24, 27, 29].includes(dom))) return []
      const factor = svc === 'Cloud SQL' ? (dom <= 17 ? 0.25 : 1.7) : (weekday(d) ? 1 : 0.65)
      const gross = round(base * factor * (0.85 + rand() * 0.3))
      const credit = !inThisMonth ? 0
        : dom >= 7 ? gross
          : dom === 6 ? round(gross * 0.18)
            : dom <= 4 && svc === 'Cloud Run' ? round(gross * 0.65)
              : 0
      const net = round(gross - credit)
      return [{ time: midnight(d), svc, gross, net, credit }]
    })
  })
  const daily = (rows) => [...new Set(rows.map((row) => row.time))].map((time) => {
    const dayRows = rows.filter((row) => row.time === time)
    return {
      time,
      gross: round(dayRows.reduce((sum, row) => sum + row.gross, 0)),
      net: round(dayRows.reduce((sum, row) => sum + row.net, 0)),
      credit: round(dayRows.reduce((sum, row) => sum + row.credit, 0)),
    }
  })
  const month = billingRows.filter((row) => new Date(Date.parse(row.time) + TW).toISOString().slice(0, 7) === today.slice(0, 7))
  const mtdGross = month.reduce((sum, row) => sum + row.gross, 0)
  const mtdNet = month.reduce((sum, row) => sum + row.net, 0)
  const mtdCredit = month.reduce((sum, row) => sum + row.credit, 0)
  const yesterdayTime = midnight(date(-1))
  const yesterdayRows = billingRows.filter((row) => row.time === yesterdayTime)
  const yesterdayBilling = {
    gross: round(yesterdayRows.reduce((sum, row) => sum + row.gross, 0)),
    net: round(yesterdayRows.reduce((sum, row) => sum + row.net, 0)),
    credit: round(yesterdayRows.reduce((sum, row) => sum + row.credit, 0)),
  }
  const elapsed = Number(today.slice(8, 10))
  const monthDays = new Date(Date.UTC(Number(today.slice(0, 4)), Number(today.slice(5, 7)), 0)).getUTCDate()

  // Paper NAV against the index over 90 calendar days of trading days, each rebased to its first value.
  let nav = 1_000_000
  let twii = 22_400
  let peak = 0
  const navDays = days(90).filter(weekday)
  const navRows = navDays.map((d, i) => {
    if (i) { nav *= 1 + (rand() - 0.47) * 0.018; twii *= 1 + (rand() - 0.48) * 0.014 }
    peak = Math.max(peak, nav)
    const navReturn = round((nav / 1_000_000 - 1) * 100)
    // The last day's index close lands after the paper snapshot.
    const twiiClose = i === navDays.length - 1 ? null : round(twii)
    const twiiReturn = twiiClose == null ? null : round((twii / 22_400 - 1) * 100)
    return { date: d, nav: round(nav, 0), cash: round(nav * 0.32, 0), positions_value: round(nav * 0.68, 0), nav_return_pct: navReturn, twii_close: twiiClose,
      twii_return_pct: twiiReturn, excess_return_pct: twiiReturn == null ? null : round(navReturn - twiiReturn), drawdown_pct: round((nav / peak - 1) * 100),
      pnl_pct_since_inception: navReturn, benchmark_0050_close: null, max_drawdown_to_date_pct: null }
  })
  const lastNav = navRows.at(-1)
  const lastIndexed = [...navRows].reverse().find((row) => row.twii_close != null)

  const opbDays = days(60).filter(weekday)
  const opbRows = opbDays.map((d, i) => {
    const inert = i < 18 && i % 3 === 0
    return { signal_date: d, plan_id: `plan-${d}`, activated: true, enabled: true, arm_id: inert ? 'base' : ARMS[Math.floor(rand() * ARMS.length)],
      status: inert ? 'arm_inert' : i === 0 ? 'cold_start_base' : 'learned_policy', arm_inert: inert, effective_groups: inert ? 1 : 6, arm_count: 6,
      context_identity: 'ctx-current', schema_version: 'opb-v2', plans_on_date: 1 }
  })
  const share = ARMS.map((arm) => ({ arm_id: arm, plan_days: opbRows.filter((row) => row.arm_id === arm).length }))
    .map((row) => ({ ...row, share: round(row.plan_days / opbRows.length, 4) })).sort((a, b) => b.plan_days - a.plan_days)
  const inertDays = opbRows.filter((row) => row.arm_inert).length

  const jobs = [['weekly-root', 'weekly'], ['allocator-ev-lifecycle-watchdog', 'watchdog'], ['finlab-v4-backfill', 'evening'], ['rescore-1230', 'intraday'],
    ['active8-oof-daily', 'daily'], ['pipeline', 'evening']]
  const CLASSES = ['final_failure', 'recovered', 'designed_retry', 'upstream_blocked', 'recovered', 'in_progress']
  const failureRows = days(14).filter(weekday).flatMap((d, i) => jobs.filter((_, j) => (i + j) % 3 === 0).map(([job, task], j) => {
    const klass = CLASSES[(i + j) % CLASSES.length]
    return { business_date: d, job_id: job, task, ticket_kind: 'root', class: klass, final_status: klass === 'final_failure' ? 'error' : 'success',
      final_ticket_id: `t-${job}-${d}`, final_known: true, non_success_tickets: 1 + j % 2, error_tickets: klass === 'final_failure' ? 1 : 0,
      detail: klass === 'final_failure' ? `${job}: upstream artifact not ready` : '', updated_at: `${d} 15:00:00`, failure_occurrence: null, failure_days_in_window: 0 }
  }))
  const classes = Object.fromEntries(['final_failure', 'upstream_blocked', 'designed_retry', 'recovered', 'orphan_running', 'unsettled_triggered', 'in_progress']
    .map((klass) => [klass, failureRows.filter((row) => row.class === klass).length]))

  const kvRows = days(7).reverse().map((d, i) => ({ business_date: d, status: i === 0 ? 'error' : 'success', completed_at: `${d} 22:00:30`, updated_at: `${d} 22:00:30`,
    drift: i === 0, drifted_keys: i === 0 ? 'trading:config' : '', 'trading:config': i === 0 ? 'drift' : 'match', 'trading:risk_config': 'match',
    stored_risk_v2: 'match', stored_risk_v2_failed: 0, summary: `kv_config_drift trading:config=${i === 0 ? 'drift' : 'match'} trading:risk_config=match` }))


  // Daily rows per hour as a day × hour grid (Taiwan time), reads and writes, shaped like the evening chain's timeline
  // (audits/evening-chain-overload-20261106): the heavy readers run 21:45–23:30, the post-close refresh and screener
  // 14:00–18:00, the small hours are nearly idle. Share of the 22:00 peak per Taiwan hour; on weekends the chains do not run.
  const D1_READS = [0.12, 0.03, 0.02, 0.02, 0.02, 0.02, 0.02, 0.04, 0.09, 0.06, 0.06, 0.06, 0.07, 0.08, 0.32, 0.42, 0.38, 0.28, 0.12, 0.10, 0.12, 0.55, 1, 0.72]
  const D1_WRITES = [0.10, 0.02, 0.01, 0.01, 0.01, 0.01, 0.01, 0.03, 0.07, 0.04, 0.04, 0.04, 0.05, 0.06, 0.48, 0.58, 0.44, 0.30, 0.10, 0.08, 0.10, 0.45, 1, 0.68]
  const d1Load = (at) => {
    const local = new Date(at + TW), hour = local.getUTCHours(), weekend = [0, 6].includes(local.getUTCDay())
    // Saturday's first hours still carry Friday night's chain.
    const quiet = weekend && !(local.getUTCDay() === 6 && hour < 1) ? 0.06 : 1
    const jitter = () => 0.85 + rand() * 0.3
    return { reads: round(Math.max(D1_READS[hour] * quiet, 0.015) * 9e6 * jitter(), 0), writes: round(Math.max(D1_WRITES[hour] * quiet, 0.01) * 1.8e5 * jitter(), 0) }
  }
  const d1Hourly = Array.from({ length: 30 * 24 }, (_, i) => {
    const at = now - (30 * 24 - 1 - i) * 3600_000
    return { at, ...d1Load(at) }
  })
  const pad = (n) => String(n).padStart(2, '0')
  const d1Grid = days(30).map((d) => {
    const row = { time: midnight(d) }
    for (const { at, reads, writes } of d1Hourly) {
      const local = new Date(at + TW)
      if (local.toISOString().slice(0, 10) !== d) continue
      row[`r${pad(local.getUTCHours())}`] = reads
      row[`w${pad(local.getUTCHours())}`] = writes
    }
    return row
  })

  // This month by service (gross, net, credit), running totals by day of month with a straight-line gross projection to month end,
  // and daily service × day gross cost grid matching the BigQuery heatmap query.
  const monthByService = SERVICES.map(([svc]) => {
    const svcRows = month.filter((row) => row.svc === svc)
    return {
      svc,
      gross: round(svcRows.reduce((sum, row) => sum + row.gross, 0)),
      net: round(svcRows.reduce((sum, row) => sum + row.net, 0)),
      credit: round(svcRows.reduce((sum, row) => sum + row.credit, 0)),
    }
  }).filter((row) => row.gross > 0).sort((a, b) => b.gross - a.gross)
  let runningGross = 0
  let runningNet = 0
  let runningCredit = 0
  const monthDaily = daily(month)
  const cumulative = Array.from({ length: monthDays }, (_, i) => {
    const day = i + 1
    if (day <= monthDaily.length) {
      runningGross += monthDaily[i].gross
      runningNet += monthDaily[i].net
      runningCredit += monthDaily[i].credit
    }
    const gross = day <= monthDaily.length ? round(runningGross) : null
    const net = day <= monthDaily.length ? round(runningNet) : null
    const credit = day <= monthDaily.length ? round(runningCredit) : null
    const forecast = day >= monthDaily.length ? round(mtdGross / Math.max(monthDaily.length, 1) * day) : null
    return { day, gross, forecast, net, credit }
  })
  const namedServices = new Set(HEATMAP_ALIASES.map(([, name]) => name))
  const billingDailyServiceGrid = days(30).map((d) => {
    const time = midnight(d)
    const dayRows = billingRows.filter((row) => row.time === time)
    const row = { time }
    for (const [alias, name] of HEATMAP_ALIASES) {
      const sum = round(dayRows.filter((item) => item.svc === name).reduce((acc, item) => acc + item.gross, 0))
      row[alias] = sum > 0 ? sum : null
    }
    const otherSum = round(dayRows.filter((item) => !namedServices.has(item.svc)).reduce((acc, item) => acc + item.gross, 0))
    row.other = otherSum > 0 ? otherSum : null
    return row
  })
  const cloudRunLatencyP95 = Array.from({ length: 30 * 4 }, (_, i) => {
    const at = new Date(now - (30 * 4 - 1 - i) * 6 * 3600_000).toISOString()
    return CLOUD_RUN_SERVICES.map(([service, baseMs]) => ({
      time: at,
      service,
      p95_ms: round(baseMs * (0.75 + rand() * 0.65), 0),
    }))
  }).flat()

  // Cloud SQL instance fixture (#807 B1): intermittent running days matching billingRows (up=1, realistic CPU/RAM/disk/connections)
  // and STOPPED periods including today (up=0, null utilization/connections) so both 運轉中 and 未運轉 states are exercised.
  const csqlActiveDays = new Set(billingRows.filter((row) => row.svc === 'Cloud SQL').map((row) => new Date(Date.parse(row.time) + TW).toISOString().slice(0, 10)))
  csqlActiveDays.delete(today)
  const cloudSqlSeries = Array.from({ length: 30 * 4 }, (_, i) => {
    const at = now - (30 * 4 - 1 - i) * 6 * 3600_000
    const localDay = new Date(at + TW).toISOString().slice(0, 10)
    const active = csqlActiveDays.has(localDay)
    return {
      time: new Date(at).toISOString(),
      up: active ? 1 : 0,
      cpu: active ? round(0.14 + rand() * 0.24, 3) : null,
      memory: active ? round(0.46 + rand() * 0.2, 3) : null,
      disk: active ? round(0.19 + i * 0.0002, 3) : null,
      connections: active ? Math.round(4 + rand() * 12) : null,
    }
  })
  const cloudSqlStatus = [{ time: nowIso, up: 0 }]

  // Training and research jobs, one row per job and Taiwan day it ran: 'ok|…' or 'fail|…' with the runs and minutes that day.
  const JOB_DAYS = [['pipeline-v2', 'weekday', 42], ['screener-v2', 'weekday', 9], ['verify-v2', 'weekday', 6], ['active8-oof-materialize', 'weekday', 18],
    ['dataset-snapshot-export', 'weekday', 4], ['realtime-runtime', 'weekday', 270], ['optuna-research-sweep', 'mon-thu', 95], ['weekly-backtest-research', 'sunday', 140]]
  const jobDays = days(14).flatMap((d, i) => {
    const dow = new Date(`${d}T00:00:00Z`).getUTCDay()
    return JOB_DAYS.filter(([, when]) => when === 'weekday' ? weekday(d) : when === 'sunday' ? dow === 0 : dow === 1 || dow === 4).map(([job, , minutes], j) => {
      const failed = (i * 5 + j * 3) % 19 === 0, runs = failed ? 2 : (i + j) % 7 === 0 ? 2 : 1
      const total = round(minutes * runs * (0.8 + rand() * 0.4), 0)
      return { time: midnight(d), job, cell: failed ? `fail|失敗 1／${runs} 次・${total} 分` : `ok|成功 ${runs} 次・${total} 分` }
    })
  })

  const cfQuota = [['Workers 請求', 41], ['D1 讀取', 87], ['D1 寫入', 34], ['D1 儲存', 62], ['KV 讀取', 9], ['R2 儲存', 18]].map(([product, pct]) => ({ product, pct }))
  return {
    'mock:cloudflare-d1-grid': { rows: d1Grid },
    'mock:cloudflare-cost-period': { rows: [{ usd: 5 }] },
    'mock:cloudflare-cost-last': { rows: [{ usd: 37.97 }] },
    'mock:billing-month-by-service': { rows: monthByService },
    'mock:billing-month-cumulative': { rows: cumulative },
    'plan:cloud-run-job-days': { rows: jobDays },
    'mock:billing-by-service': { rows: billingRows },
    'mock:billing-daily-service-grid': { rows: billingDailyServiceGrid },
    'mock:billing-month-daily': { rows: daily(month) },
    'mock:billing-recent-daily': { rows: daily(billingRows) },
    'mock:billing-yesterday': { rows: [yesterdayBilling] },
    'mock:billing-forecast': { rows: [{ forecast: round(mtdGross / elapsed * monthDays), gross: round(mtdGross), net: round(mtdNet), credit: round(mtdCredit) }] },
    'mock:cloud-run-latency-p95': { rows: cloudRunLatencyP95 },
    'mock:cloud-sql-status': { rows: cloudSqlStatus },
    'mock:cloud-sql-up': { rows: cloudSqlSeries.map(({ time, up }) => ({ time, up })) },
    'mock:cloud-sql-utilization': { rows: cloudSqlSeries.map(({ time, cpu, memory, disk }) => ({ time, cpu, memory, disk })) },
    'mock:cloud-sql-connections': { rows: cloudSqlSeries.map(({ time, connections }) => ({ time, connections })) },
    // Names fit under a gauge; the period (本月, KV 今日) is in the panel description.
    'plan:cloudflare-quota': { rows: cfQuota },
    'mock:cloudflare-quota': { rows: cfQuota },
    'plan:cloudflare-d1-rows': { rows: Array.from({ length: 30 * 24 }, (_, i) => {
      const at = now - (30 * 24 - 1 - i) * 3600_000
      return { time: new Date(at - at % 3600_000).toISOString(), ...d1Load(at) }
    }) },
    '/v1/paper/nav?days=90': { ...head(300), account_id: 1, today, since: navDays[0], days: 90, index_source: 'core.market_risk.twii_close',
      summary: { latest_date: lastNav.date, nav: lastNav.nav, nav_return_pct: lastNav.nav_return_pct, twii_as_of: lastIndexed.date, twii_return_pct: lastIndexed.twii_return_pct,
        excess_return_pct: lastIndexed.excess_return_pct, drawdown_pct: lastNav.drawdown_pct, min_drawdown_pct: Math.min(...navRows.map((row) => row.drawdown_pct)),
        pnl_pct_since_inception: lastNav.nav_return_pct, max_drawdown_to_date_pct: null, positions: 9, orders_today: 4, buys_today: 3, sells_today: 1, intents_today: 4 },
      rows: navRows, positions: [], orders_today: [], intents_today: [] },
    '/v1/models/roster': { ...head(3600), roster_status: 'published', roster_error: null, model_count: MODELS.length,
      ensemble: { artifact_id: 'ens-nov', cohort_id: 'core4', state: 'production', promoted_at: '2026-11-24T10:55:24Z', promotion_reason: 'monthly_cutover',
        knowledge_cutoff_date: '2026-10-29', training_run_id: 'run-nov', validation_decision: 'PASS', validation: { decision: 'PASS' } },
      rows: MODELS.map((model, slot) => ({ model_name: model, slot, champion_version: 'v-run-nov', champion_artifact_id: `${model}:run-nov:oof_full_fit_release`,
        champion_promoted_at: '2026-11-24 10:55:24', champion_promotion_reason: 'monthly_cutover', gate_training_run_id: 'run-nov', version: 'v-run-nov',
        state: 'production', source_run_date: '2026-11-05', gate_decision: 0.041 - slot * 0.008 < 0.02 ? 'FAIL' : 'PASS',
        failed_gates: 0.041 - slot * 0.008 < 0.02 ? ['min_oos_ic_mean'] : [],
        oos_ic: round(0.041 - slot * 0.008, 4), min_oos_ic_mean: 0.02, weak_oos_ic_mean: 0.015, strong_oos_ic_mean: 0.035, max_pbo: 0.5,
        live_gate_status: 'pending', promotion_decision: 'promoted' })),
      latest_monthly_run: { training_run_id: 'run-nov', source_run_date: '2026-11-05', is_live: true, models: [] },
      next_monthly_run: { job_id: 'active8-oof-monthly', schedule: 'first sun of month 02:00', time_zone: 'Asia/Taipei', repo_desired_state: 'ENABLED',
        next_run_at: '2026-12-05T18:00:00.000Z' },
      ...ROSTER_SELECTION },
    '/v1/opb?days=60': { ...head(900), account_id: 1, since: opbDays[0], days: 60, definitions: {},
      summary: { plan_days: opbRows.length, latest_signal_date: opbRows.at(-1).signal_date, latest_arm_id: opbRows.at(-1).arm_id, latest_status: opbRows.at(-1).status,
        arm_inert_days: inertDays, clip_rate: round(inertDays / opbRows.length, 4), receipts: opbRows.length - 2, complete_receipts: opbRows.length - 6,
        receipt_coverage: round((opbRows.length - 2) / opbRows.length, 4), replay_rows_current_context: 132, current_context_identity: 'ctx-current',
        latest_arm_samples_total: 132, linucb_ledger_rows: 80, linucb_last_reward_at: `${date(-1)} 15:10:00` },
      rows: opbRows, arm_share: share,
      latest_arm_statistics: ARMS.map((arm, i) => ({ arm_id: arm, samples: 14 + i * 5 + Math.floor(rand() * 6), effective_samples: 10 + i * 4,
        mean: round((rand() - 0.4) * 0.01, 5), lower_bound: round((rand() - 0.7) * 0.01, 5) })),
      receipts: [], replay: [], linucb_ledger: [] },
    '/v1/chain/failure-classes?days=14': { ...head(300), since: date(-13), days: 14, tickets_read: failureRows.length, truncated: false,
      final_lookups: failureRows.length, final_lookups_truncated: false, classes, rows: failureRows, by_job: [] },
    '/v1/kv-drift': { ...head(1800), job_id: 'kv-config-drift', since: date(-6), days: 7, latest: kvRows[0], rows: kvRows },
    ...v6Responses({ now, today, date, weekday, head }),
  }
}

/** v6 routes (worker/src/monitoring/modelOps.ts, schedulerTickets.ts d1OverloadReport), not deployed yet. One weekday of
 * the window has no sealed plan and no TabM predictions; the ledger stalls six trading days behind; no Fusion guard row. */
function v6Responses({ now, today, date, weekday, head }) {
  const tradingDays = Array.from({ length: 14 }, (_, i) => date(i - 13)).filter(weekday)
  const gap = tradingDays.at(-5)
  const utcStamp = (d, hhmm) => new Date(Date.parse(`${d}T${hhmm}:00+08:00`)).toISOString()
  const sealRows = tradingDays.map((d) => d === gap
    ? { date: d, status: 'missing', plan_id: null, sealed_at: null, revised_at: null, revision: null, cutoff_at: utcStamp(d, '08:45'), minutes_before_cutoff: null }
    : { date: d, status: 'sealed', plan_id: `plan-${d}`, sealed_at: utcStamp(d, '07:29'), revised_at: null, revision: 0, cutoff_at: utcStamp(d, '08:45'), minutes_before_cutoff: 76 })
  const todaySeal = sealRows.find((row) => row.date === today)
  const versions = (d) => d < tradingDays[5] ? 'v20260921071259' : 'v20261109102955'
  const servingRows = tradingDays.flatMap((d, i) => ['LightGBM', 'ExtraTrees', 'TabM', 'GNN'].map((model) => {
    const state = d === today ? 'pending' : model === 'TabM' && d === gap ? 'missing' : i === 5 ? 'switched' : 'serving'
    return { date: d, model_name: model, state, version: versions(d), cell: `${state}|${versions(d)}` }
  }))
  const lastKnown = tradingDays.at(-7)
  const overloads = [[2, 'daily-snapshot'], [5, 'daily-snapshot'], [9, 'strategy-learning-watchdog']].map(([hoursAgo, task], i) => ({ ticket_id: `t-${i}`,
    job_id: task, task, business_date: today, status: 'error', error: 'Error: D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.',
    updated_at: new Date(now - hoursAgo * 3600_000).toISOString() }))
  return {
    '/v1/policy/seal': { ...head(300), account_id: 1, today, since: date(-13), days: 14, definitions: {},
      summary: { today_trading: Boolean(todaySeal), today_status: todaySeal?.status ?? 'not_trading', today_sealed_at: todaySeal?.sealed_at ?? null,
        today_cutoff_at: todaySeal?.cutoff_at ?? null, trading_days: sealRows.length, sealed_days: sealRows.length - 1, missing_days: 1, latest_missing_date: gap },
      rows: sealRows },
    '/v1/opb/ledger': { ...head(900), today, expected_known_date: tradingDays.at(-2), last_closure_date: today, definitions: {},
      summary: { ledger_last_known_date: lastKnown, ledger_last_signal_date: tradingDays.at(-12), lag_trading_days: 6, lag_capped: false,
        current_context_identity: 'ctx-current', current_context_since: tradingDays.at(-3), current_context_rows: 0, current_context_last_known_date: null,
        current_context_lag_trading_days: null, current_context_lag_capped: false, latest_plan_signal_date: tradingDays.at(-2) },
      rows: [{ ledger: 'all_contexts', last_known_date: lastKnown, lag_trading_days: 6 }, { ledger: 'current_context', last_known_date: null, lag_trading_days: null }] },
    '/v1/models/serving': { ...head(900), today, since: date(-13), days: 14, models: ['LightGBM', 'ExtraTrees', 'TabM', 'GNN'], definitions: {},
      summary: { model_count: 4, trading_days: tradingDays.length, latest_finished_date: tradingDays.at(-2), missing_cells: 1, latest_missing_models: [] },
      rows: servingRows },
    '/v1/models/rolling-ic?days=60': (() => {
      const icDays = Array.from({ length: 60 }, (_, i) => date(i - 59)).filter(weekday)
      const icModels = ['LightGBM', 'ExtraTrees', 'TabM', 'GNN']
      const switchDate = tradingDays[5] ?? icDays.at(-10)
      const icRows = []
      const baseIc = { LightGBM: 0.042, ExtraTrees: 0.036, TabM: 0.025, GNN: 0.018 }
      for (const model of icModels) {
        const win = []
        icDays.forEach((d, idx) => {
          // Leave a null gap on `gap` for TabM so spanNulls:false is visibly exercised.
          const isGap = model === 'TabM' && d === gap
          const dailyIc = isGap ? null : Math.round((baseIc[model] + Math.sin((idx + icModels.indexOf(model) * 2) * 0.35) * 0.032) * 1e6) / 1e6
          if (dailyIc !== null) {
            win.push(dailyIc)
            if (win.length > 20) win.shift()
          }
          const rolling = dailyIc !== null && win.length >= 10
            ? Math.round((win.reduce((s, v) => s + v, 0) / win.length) * 1e6) / 1e6
            : null
          icRows.push({ date: d, model_name: model, daily_ic: dailyIc, rolling_ic_20d: rolling, valid_days: win.length })
        })
      }
      icRows.sort((a, b) => a.date.localeCompare(b.date) || icModels.indexOf(a.model_name) - icModels.indexOf(b.model_name))
      return {
        ...head(900),
        today,
        since: date(-59),
        days: 60,
        window_days: 20,
        min_days: 10,
        models: icModels,
        definitions: {},
        summary: {
          model_count: icModels.length,
          models_with_rolling_ic: icModels.length,
          row_count: icRows.length,
          latest_date: icRows.at(-1)?.date ?? null,
          switch_count: switchDate ? 1 : 0,
        },
        version_switches: switchDate
          ? [{
            date: switchDate,
            models: icModels,
            versions: Object.fromEntries(icModels.map((m) => [m, { from: 'v20260921071259', to: 'v20261109102955' }])),
          }]
          : [],
        rows: icRows,
      }
    })(),
    '/v1/models/signal-buckets': (() => {
      // 17 R33 trading days modeled on prod 11/20..12/14 (SPEC §0: ~600 rows/day, ~88% k<=0, 21-31 BUY/day, 1 low-count day).
      const r33Days = Array.from({ length: 25 }, (_, i) => date(i - 24)).filter(weekday).slice(-17)
      const cost = 0.00585
      const daily = r33Days.map((d, idx) => {
        const lowDay = idx === r33Days.length - 2
        const matured = idx < r33Days.length - 5
        const sell = lowDay ? 186 : 540 + ((idx * 37) % 95)
        const holdLow = lowDay ? 12 : 20 + ((idx * 7) % 10)
        const holdHigh = lowDay ? 7 : 10 + ((idx * 5) % 10)
        const buyLow = lowDay ? 6 : 10 + ((idx * 3) % 7)
        const buyMid = lowDay ? 4 : 6 + ((idx * 5) % 8)
        const buyHigh = lowDay ? 2 : 2 + (idx % 3)
        const unscored = idx % 4 === 0 ? 2 : 0
        const dayRows = sell + holdLow + holdHigh + buyLow + buyMid + buyHigh + unscored
        return {
          prediction_date: d, day_rows: dayRows, matured_rows: matured ? dayRows : 0, round_trip_cost: cost,
          sell, hold_low: holdLow, hold_high: holdHigh, buy_low: buyLow, buy_mid: buyMid, buy_high: buyHigh, unscored,
          counts: { 'k<=0': sell, '0-0.5': holdLow, '0.5-1': holdHigh, '1-1.5': buyLow, '1.5-2': buyMid, '>2': buyHigh, unscored },
        }
      })
      const buckets = [
        { bucket: 'k<=0', label: '≤0', group: 'sell', order: 0, meanK: -0.195, net: [-0.0042, 0.0018], ex: [-0.0011, 0.0005] },
        { bucket: '0-0.5', label: '0–0.5', group: 'hold', order: 1, meanK: 0.26, net: [-0.0008, 0.0029], ex: [0.0023, 0.0019] },
        { bucket: '0.5-1', label: '0.5–1', group: 'hold', order: 2, meanK: 0.74, net: [0.0026, 0.0038], ex: [0.0057, 0.0028] },
        { bucket: '1-1.5', label: '1–1.5', group: 'buy', order: 3, meanK: 1.24, net: [0.0068, 0.0044], ex: [0.0099, 0.0036] },
        { bucket: '1.5-2', label: '1.5–2', group: 'buy', order: 4, meanK: 1.73, net: [0.0112, 0.0056], ex: [0.0143, 0.0047] },
        { bucket: '>2', label: '>2', group: 'buy', order: 5, meanK: 2.38, net: [0.0165, 0.0079], ex: [0.0196, 0.0068] },
        { bucket: 'unscored', label: '無分數', group: 'unscored', order: 6, meanK: null, net: [null, null], ex: [null, null] },
      ].map((b) => {
        const key = b.bucket === 'k<=0' ? 'sell' : b.bucket === '0-0.5' ? 'hold_low' : b.bucket === '0.5-1' ? 'hold_high'
          : b.bucket === '1-1.5' ? 'buy_low' : b.bucket === '1.5-2' ? 'buy_mid' : b.bucket === '>2' ? 'buy_high' : 'unscored'
        const totalRows = daily.reduce((s, r) => s + r[key], 0)
        const maturedRows = daily.filter((r) => r.matured_rows > 0).reduce((s, r) => s + r[key], 0)
        const z = 1.6448536269514722
        const mk = ([m, se]) => m == null ? { mean: null, se: null, ci90_low: null, ci90_high: null }
          : { mean: m, se, ci90_low: Math.round((m - z * se) * 1e6) / 1e6, ci90_high: Math.round((m + z * se) * 1e6) / 1e6 }
        const net = mk(b.net), ex = mk(b.ex)
        return {
          bucket: b.bucket, label: b.label, group: b.group, order: b.order,
          days_present: daily.filter((r) => r[key] > 0).length,
          matured_days: b.group === 'unscored' ? 0 : daily.filter((r) => r.matured_rows > 0 && r[key] > 0).length,
          total_rows: totalRows, total_matured: b.group === 'unscored' ? 0 : maturedRows,
          mean_ehat_over_cost: b.meanK, net_return: net, excess_return: ex,
          buy_alert: b.group === 'buy' && ex.ci90_high != null && ex.ci90_high < 0,
        }
      })
      return {
        ...head(900), today, since: r33Days[0], bucket_scheme: 'ehat-over-cost-v1', max_trading_days: 120, hac_lag: 4, hac_level: 0.9,
        definitions: {},
        summary: {
          trading_days: daily.length, matured_days: daily.filter((r) => r.matured_rows > 0).length,
          latest_date: daily.at(-1)?.prediction_date ?? null, latest_day_rows: daily.at(-1)?.day_rows ?? 0,
          latest_round_trip_cost: cost, any_buy_hac90_upper_below_zero: false,
          monotonicity: {
            buy_excess_mean: 0.0128, hold_excess_mean: 0.0036, sell_excess_mean: -0.0011,
            buy_excess_ci90: [0.0067, 0.0189], hold_excess_ci90: [0.0001, 0.0071], sell_excess_ci90: [-0.0019, -0.0003],
            group_monotone: true, all_buy_buckets_ge_hold_ge_sell: true,
            ci90_overlaps: { buy_vs_hold: true, hold_vs_sell: false, buy_vs_sell: false, any_overlap: true },
          },
        },
        buckets, rows: daily,
      }
    })(),
    '/v1/serving-guard': { ...head(900), thresholds: { degraded_streak_to_bypass: 3, pass_streak_to_recover: 3, min_evaluable_dates: 5 }, definitions: {},
      summary: { status: 'not_applicable', state: null, degraded_streak: null, recovery_streak: null, evaluable_date_count: null, last_prediction_date: null,
        model_version: null, reason: null, updated_at: null }, rows: [] },
    '/v1/d1/overloaded': { ...head(300), hours: 24, since: new Date(now - 24 * 3600_000).toISOString(), tickets_read: 40,
      summary: { count: overloads.length, tasks: 2, last_at: overloads[0].updated_at },
      by_task: [{ task: 'daily-snapshot', count: 2, last_at: overloads[0].updated_at }, { task: 'strategy-learning-watchdog', count: 1, last_at: overloads[2].updated_at }],
      rows: overloads },
    '/v1/trading/channel-health': {
      ...head(30),
      status: 'healthy',
      reason_code: null,
      reason_brief: '交易通道正常',
      configured: true,
      probed: true,
      missing: [],
      market_window: { open: true, reason: 'continuous', tw_date: today },
      proxy_status: 'ok',
      connected: true,
      quote_session: { up: true, event_code: 16, event_at: new Date(now - 15 * 60_000).toISOString(), subscribed_count: 14, bidask_subscribed_count: 8 },
      poisoned: { active: false, reason_brief: null, poisoned_at: null },
      simtrade: { active: false, active_symbols: 0, bidask_symbols: 0, excluded_board_lot: 0, excluded_odd_lot: 0 },
      orderbook: { market_hours: true, watch_count: 8, watch_capacity: 80, fresh_bidasks: 8, stale_bidasks: 0, waiting_bidasks: 0, deferred_bidasks: 0 },
      watchdog_alive: true,
      subscription_healthy: true,
      execution_ready: true,
      session_epoch: 3,
      reconnect_count: 0,
      last_reconnect_at: null,
      checked_at: new Date(now).toISOString(),
      rows: [
        { id: 'connection', label: '券商連線', tone: 'ok', value: '已連線', tip_status: '正常・已連線', tip_note: 'Session #3｜重連 0 次', tip_meta: '檢查 09:15｜執行就緒' },
        { id: 'quote_session', label: '報價連線', tone: 'ok', value: '正常', tip_status: '正常・報價運作中', tip_note: '訂閱 14 檔｜五檔 8 檔', tip_meta: '事件碼 16｜09:00｜監看 正常' },
        { id: 'poisoned', label: '毒化狀態', tone: 'ok', value: '正常', tip_status: '正常・無毒化', tip_note: '行程與券商查詢正常，無毒化標記', tip_meta: '檢查 09:15｜Proxy 狀態 正常' },
        { id: 'simtrade', label: '試撮狀態', tone: 'ok', value: '無試撮', tip_status: '正常・無活躍試撮', tip_note: '活躍試撮 0 檔｜累計排除涉及 0 檔', tip_meta: '已排除五檔：整股 0 筆｜零股 0 筆' },
        { id: 'orderbook', label: '五檔新鮮度', tone: 'ok', value: '新鮮 8／8', tip_status: '正常・新鮮 8／8', tip_note: '監看 8／80 檔｜新鮮 8・過期 0・等待 0', tip_meta: '訂閱健康 是｜執行就緒 是' },
      ],
    },
    // /v1/cicd/status (cicd.ts): shaped after the 12/04 evening read of the real repo (OBS-CICD-1204).
    '/v1/cicd/status': (() => {
      const at = (min) => new Date(now - min * 60_000).toISOString()
      const run = (workflow, run_id, sha, min, result, step = null, units = '', waited_min = null) => ({ workflow, run_id, url: `https://github.com/AngusRepo/stock-analyzer/actions/runs/${run_id}`,
        sha, created_at: at(min), finished_at: result === 'waiting' || result === 'running' ? null : at(min - 20), result, step, units, waited_min })
      const runs = [
        run('Controller', 47316858711, 'a4685b2', 30, 'waiting', 'controller', '', 25), run('Cloudflare', 47316858914, 'a4685b2', 30, 'nothing'),
        run('Cloudflare', 47311297897, 'cf22302', 65, 'deployed', null, 'Pages'), run('Controller', 47311297906, 'cf22302', 65, 'nothing'),
        run('Controller', 47288048010, '6ee6c86', 225, 'deployed', null, 'Controller'), run('Cloudflare', 47288048023, '6ee6c86', 225, 'noop'),
        run('Cloudflare', 47279075457, '3b444eb', 290, 'deployed', null, 'Worker、監控 Worker、Pages'), run('Controller', 47279075375, '3b444eb', 290, 'manual', 'Refuse identity-changing releases'),
        run('Controller', 47228317491, '507e610', 690, 'cancelled_waiting', 'controller', '', 19), run('Cloudflare', 47228317480, '507e610', 690, 'deployed', null, 'Worker、監控 Worker'),
        run('Cloudflare', 47070088126, '9c47ca3', 1560, 'cancelled_queued'), run('Controller', 47070087963, '9c47ca3', 1560, 'manual', 'Refuse identity-changing releases'),
        run('Cloudflare', 46832775788, 'b83834f', 2950, 'gate_blocked', 'Require ci gate on every pushed commit since live'), run('Cloudflare', 46168870581, '2f1c0aa', 8000, 'rejected', 'cloudflare', '', 501),
      ]
      const gate = ['running', 'success', 'success', 'failure', 'success', 'success', 'success', 'success', 'success', 'success']
        .map((result, i) => ({ sha: ['a4685b2', 'cf22302', '6ee6c86', '3b444eb', '507e610', '9c47ca3', 'c8c3073', '84ced3c', '0a19403', 'abdcd2c'][i], created_at: at(30 + i * 90), result,
          url: 'https://github.com/AngusRepo/stock-analyzer/actions' }))
      return { ...head(300), status: 'ok', repo: 'AngusRepo/stock-analyzer', errors: [], main: { sha: 'a4685b2', committed_at: at(32) },
        units: [
          { unit: 'Worker', live_sha: '3b444eb', behind_commits: 7, state: 'no_change', note: null, deployed_at: at(272) },
          { unit: '監控 Worker', live_sha: '3b444eb', behind_commits: 7, state: 'no_change', note: null, deployed_at: at(272) },
          { unit: 'Pages', live_sha: 'cf22302', behind_commits: 3, state: 'no_change', note: null, deployed_at: at(37) },
          { unit: 'Controller', live_sha: '6ee6c86', behind_commits: 5, state: 'waiting', note: null, deployed_at: at(178) },
          { unit: 'Gateway', live_sha: null, behind_commits: null, state: 'unreported', note: null, deployed_at: null },
        ],
        runs, waiting: runs.filter((r) => r.result === 'waiting'), runs_complete: true,
        gate: { rows: gate, latest: gate[0].result, red: gate.filter((g) => g.result === 'failure').length },
        summary: { units_behind: 0, waiting: 1, max_wait_min: 25, gate_latest: 'running', gate_red: 1, failures: 0, gate_blocked: 1, noop: 1, manual: 2 } }
    })(),
    '/v1/data-quality/sources': (() => {
      const last = tradingDays.at(-2)
      return { ...head(900), finlab_target_date: last, screener_target_date: last, expected_revenue_month: '2026-11',
        rows: [
          { source: 'ptt', status: 'ok', rows: 500, latest_date: last, lag_trading_days: 0, missing_rate: null, duplicate_rate: null, dataset: 'concept_buzz', reason: null },
          { source: 'anue', status: 'off', rows: null, latest_date: null, lag_trading_days: null, missing_rate: null, duplicate_rate: null, dataset: null, reason: 'not_persisted' },
          { source: 'd1_news', status: 'fail', rows: null, latest_date: '2026-05-19', lag_trading_days: 5, missing_rate: null, duplicate_rate: null, dataset: 'news', reason: null },
          { source: 'finlab', status: 'ok', rows: 20, latest_date: last, lag_trading_days: 0, missing_rate: 0, duplicate_rate: 0, dataset: 'broker_flow_diversity', reason: null },
          { source: 'official_rss', status: 'ok', rows: 12, latest_date: last, lag_trading_days: 0, missing_rate: 0, duplicate_rate: 0, dataset: 'official_event_evidence', reason: 'present' },
          { source: 'company_ir_rss', status: 'off', rows: 0, latest_date: last, lag_trading_days: 0, missing_rate: 1, duplicate_rate: 0, dataset: 'company_first_party_feed', reason: 'disabled_pending_allowlist' },
          { source: 'gdelt_events', status: 'warn', rows: 1, latest_date: last, lag_trading_days: 0, missing_rate: 0.5, duplicate_rate: 0, dataset: 'global_event_pressure', reason: 'formal_shadow_fetch_failed' },
        ],
        canonical: [
          { table: 'canonical_market_daily', latest_date: last, rows_on_latest: 2416, lag_trading_days: 0, status: 'ok' },
          { table: 'canonical_chip_daily', latest_date: last, rows_on_latest: 2408, lag_trading_days: 0, status: 'ok' },
          { table: 'canonical_revenue_monthly', latest_date: '2026-11', rows_on_latest: 2356, lag_trading_days: null, status: 'ok' },
        ],
        theme_signals: { latest_date: last, rows_on_latest: 504, lag_trading_days: 0, status: 'ok' },
        gap_fill: { run_id: `finlab-v4-daily-${last}`, generated_at: `${last}T15:00:00.000Z`, status: 'ready', dataset_count: 9, finlab_rows: 18000,
          gap_fill_rows: 9, value_conflicts: 0, candidates_total: 9, candidates: 9, quarantined: 0, diff_lanes: 9, diff_unobserved_lanes: 3, diff_missing_in_stockvision: 388, diff_value_conflicts: 0 } }
    })(),
    '/v1/pg-mirror/learning': pgMirrorMockScenarios(new Date(now).toISOString()).healthy,
  }
}
