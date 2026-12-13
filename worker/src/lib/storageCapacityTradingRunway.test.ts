import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import type { StorageHealthResult } from './artifactLifecycle'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import {
  STORAGE_ADMISSION_MANAGED_TASKS,
  classifyStorageAdmission,
  inspectStorageAdmission,
} from './storageAdmissionControl'
import {
  STORAGE_CAPACITY_HISTORY_SQL,
  STORAGE_CAPACITY_RUNWAY_ALERT_TRADING_NIGHTS,
  applyTradingNightCapacityRunway,
  buildTradingNightCapacityRunway,
  countTradingNightsBetween,
  inspectEveningMarketDrainRunway,
} from './storageCapacityTradingRunway'
import { reportStorageHealthSeverity, summarizeStorageCapacityRunway } from './storageHealthSeverity'

function makeOfflineKv(holidays: string[] = []): KVNamespace & { store: Map<string, string> } {
  const store = new Map<string, string>([
    [
      'market:twse_holiday_schedule:v2:2026',
      JSON.stringify({
        schemaVersion: 'twse-holiday-schedule-v2',
        dates: ['2026-01-01', ...holidays],
        loadedAt: '2026-01-01T00:00:00.000Z',
        source: 'twse.rwd.holidaySchedule',
      }),
    ],
  ])
  return {
    store,
    get: async (key: string, type?: string) => {
      const raw = store.get(key)
      if (raw == null) return null
      return type === 'json' ? JSON.parse(raw) : raw
    },
    put: async (key: string, value: string) => {
      store.set(key, value)
    },
  } as unknown as KVNamespace & { store: Map<string, string> }
}

function makeMockDb(options: {
  sizeAfter?: number | null
  historyRows?: Array<{ binding_name: string; used_bytes: number; observed_date: string }>
  baselineRows?: Array<{ domain: string; baseline_after: string }>
  throwOnPrepare?: Error
} = {}) {
  let prepareCalls = 0
  const loggedRuns: Array<{ sql: string; values: unknown[] }> = []
  const db = {
    prepare(sql: string) {
      prepareCalls += 1
      if (options.throwOnPrepare) throw options.throwOnPrepare
      let bound: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          bound = values
          return stmt
        },
        async all() {
          if (sql.includes('storage_capacity_probe')) {
            return { results: [{ storage_capacity_probe: 1 }], meta: { size_after: options.sizeAfter } }
          }
          if (sql.includes('FROM storage_capacity_daily')) {
            return { results: options.historyRows ?? [], meta: {} }
          }
          if (sql.includes('FROM data_domain_backfill_cursors')) {
            return { results: options.baselineRows ?? [], meta: {} }
          }
          return { results: [], meta: {} }
        },
        async first() {
          return null
        },
        async run() {
          loggedRuns.push({ sql, values: bound })
          return { success: true }
        },
      }
      return stmt
    },
  } as unknown as D1Database
  return { db, prepareCalls: () => prepareCalls, loggedRuns }
}

function baseHealth(domains: StorageHealthResult['capacity_domains']): StorageHealthResult {
  return {
    enforcement_scope: 'scheduler_and_producer_admission',
    admission_control: true,
    blocks_storage_producers: true,
    blocks_trading_path: false,
    healthy: true,
    integrity_blocked: 0,
    cleanup_backlog_over_24h: 0,
    dlq_pending: 0,
    allocator_ev_snapshot_rows: 1600,
    allocator_ev_snapshot_dates: 10,
    allocator_snapshot_incomplete_runs: 0,
    allocator_snapshot_staging_orphans: 0,
    artifact_hard_ref_drift: 0,
    artifact_active_references: 10,
    artifact_true_orphan_references: 0,
    artifact_true_orphan_ids: [],
    domain_schema: [],
    expected_lineage_date: null,
    canonical_execution_lineage_ready: true,
    paper_shadow_lineage_ready: true,
    legacy_retention_backlog_cohorts: 0,
    legacy_retention_progress_24h: 0,
    legacy_retention_stalled: false,
    legacy_retention_audit: 'skipped_frozen_rollback_source',
    d1_bytes: 9_125_700_000,
    d1_utilization: 0.91257,
    capacity_status: 'critical',
    capacity_error: null,
    legacy_capacity_role: 'frozen_rollback_source',
    blocking_capacity_domains: [],
    capacity_domains: domains,
    capacity_runway: [],
    capacity_runway_alert_days: 30,
    capacity_runway_alert_domains: [],
    capacity_runway_error: null,
  }
}

test('countTradingNightsBetween excludes weekends and official TW holidays', () => {
  // 2026-12-04 (Fri) -> 2026-12-05 (Sat): Fri night = 1 trading night
  assert.equal(countTradingNightsBetween('2026-12-04', '2026-12-05'), 1)
  // Sat -> Sun -> Mon: 0 trading nights
  assert.equal(countTradingNightsBetween('2026-12-05', '2026-12-07'), 0)
  // 2026-12-04 (Fri) -> 2026-12-11 (Fri): Fri, Mon, Tue, Wed, Thu = 5 trading nights
  assert.equal(countTradingNightsBetween('2026-12-04', '2026-12-11'), 5)
  // With Wed 2026-12-09 as holiday -> 4 trading nights
  const holidays = new Set(['2026-12-09'])
  assert.equal(countTradingNightsBetween('2026-12-04', '2026-12-11', (d) => holidays.has(d)), 4)
})

test('buildTradingNightCapacityRunway: SPEC scenario (MARKET 76%, +20 MB/night x 5 trading nights -> 70 nights to 90%)', () => {
  // 2026-12-04 (Fri) .. 2026-12-11 (Fri): 5 trading nights (Fri, Mon, Tue, Wed, Thu), flat on Sat/Sun.
  const history = [
    { observed_date: '2026-12-04', used_bytes: 7_500_000_000 },
    { observed_date: '2026-12-05', used_bytes: 7_520_000_000 }, // +20MB (Fri night)
    { observed_date: '2026-12-06', used_bytes: 7_520_000_000 }, // 0 (Sat night)
    { observed_date: '2026-12-07', used_bytes: 7_520_000_000 }, // 0 (Sun night)
    { observed_date: '2026-12-08', used_bytes: 7_540_000_000 }, // +20MB (Mon night)
    { observed_date: '2026-12-09', used_bytes: 7_560_000_000 }, // +20MB (Tue night)
    { observed_date: '2026-12-10', used_bytes: 7_580_000_000 }, // +20MB (Wed night)
    { observed_date: '2026-12-11', used_bytes: 7_600_000_000 }, // +20MB (Thu night)
  ]
  const est = buildTradingNightCapacityRunway({
    currentUsedBytes: 7_600_000_000,
    history,
  })
  assert.equal(est.status, 'ready')
  assert.equal(est.trading_night_count, 5)
  assert.equal(est.trading_night_growth_bytes, 20_000_000)
  assert.equal(est.projected_trading_nights_to_critical_90pct, 70)
  assert.equal(est.projected_trading_nights_to_max, 120)

  // Fewer than 5 trading nights stays awaiting_post_cutover_observations
  const shortEst = buildTradingNightCapacityRunway({
    currentUsedBytes: 7_580_000_000,
    history: history.slice(0, -1),
  })
  assert.equal(shortEst.status, 'awaiting_post_cutover_observations')
  assert.equal(shortEst.trading_night_count, 4)
  assert.equal(shortEst.projected_trading_nights_to_critical_90pct, null)

  // Already at >= 90% reports 0 trading nights even if flat/shrinking
  const fullEst = buildTradingNightCapacityRunway({
    currentUsedBytes: 9_000_000_000,
    history: history.map((h) => ({ ...h, used_bytes: 9_000_000_000 })),
  })
  assert.equal(fullEst.status, 'ready')
  assert.equal(fullEst.projected_trading_nights_to_critical_90pct, 0)
})

test('A-4 alert threshold boundary: 29 trading nights alerts & pushes to Wei; 30 does not; holiday calendar tightens runway', async (t) => {
  const paged: string[] = []
  t.mock.method(globalThis, 'fetch', async (url: unknown, init?: RequestInit) => {
    paged.push(`${String(url)} ${JSON.parse(String(init?.body)).content}`)
    return new Response(null, { status: 204 })
  })
  t.mock.method(console, 'warn', () => {})

  // 5 trading nights (2026-12-04 Fri -> 2026-12-11 Fri), +20 MB/night = +100 MB total.
  // Boundary 30 nights: remaining = 30 * 20 MB = 600 MB => current = 8,400,000,000 (84.0%).
  // Boundary 29 nights: remaining = 29 * 20 MB = 580 MB => current = 8,420,000,000 (84.2%).
  const makeHistory = (binding: string, endBytes: number, perNight: number) => [
    { binding_name: binding, observed_date: '2026-12-04', used_bytes: endBytes - 5 * perNight },
    { binding_name: binding, observed_date: '2026-12-05', used_bytes: endBytes - 4 * perNight },
    { binding_name: binding, observed_date: '2026-12-06', used_bytes: endBytes - 4 * perNight },
    { binding_name: binding, observed_date: '2026-12-07', used_bytes: endBytes - 4 * perNight },
    { binding_name: binding, observed_date: '2026-12-08', used_bytes: endBytes - 3 * perNight },
    { binding_name: binding, observed_date: '2026-12-09', used_bytes: endBytes - 2 * perNight },
    { binding_name: binding, observed_date: '2026-12-10', used_bytes: endBytes - 1 * perNight },
  ]

  // Case A: exactly 30 trading nights -> NO runway alert (healthy at 84.0% only if below drain, so test 70% + 66.67 MB/night -> 30 nights!)
  // At 70.0% (7,000 MB), remaining to 90% = 2,000 MB.
  // With 66,666,666 B/night: floor(2,000,000,000 / 66,666,666) = 30 trading nights (NO alert).
  // With 68,000,000 B/night: floor(2,000,000,000 / 68,000,000) = 29 trading nights (ALERTS!).
  const ops30 = makeMockDb({ historyRows: makeHistory('MARKET_DB', 7_000_000_000, 66_666_666) })
  const kvNoHoliday = makeOfflineKv()
  const env30 = { DB: ops30.db, KV: kvNoHoliday, DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook' }
  const h30 = await applyTradingNightCapacityRunway(
    env30,
    baseHealth([
      { domain: 'legacy', binding_name: 'DB', utilization_pct: 91.257, status: 'critical' },
      { domain: 'market', binding_name: 'MARKET_DB', utilization_pct: 70, status: 'warning' },
    ]),
    '2026-12-11',
  )
  assert.equal(h30.capacity_runway_alert_days, STORAGE_CAPACITY_RUNWAY_ALERT_TRADING_NIGHTS)
  assert.deepEqual(h30.capacity_runway_alert_domains, [])
  const m30 = h30.capacity_runway.find((r) => r.domain === 'market') as any
  assert.equal(m30.projected_trading_nights_to_critical_90pct, 30)
  assert.equal(await reportStorageHealthSeverity(env30, 'storage-health-check', h30), '')
  assert.equal(paged.length, 0)

  // Case B: 29 trading nights -> alerts & pushes to Wei with exact trading-night count; frozen legacy still ignored!
  const ops29 = makeMockDb({
    historyRows: [
      ...makeHistory('MARKET_DB', 7_000_000_000, 68_000_000),
      ...makeHistory('DB', 9_125_700_000, 50_000_000),
    ],
  })
  const kv29 = makeOfflineKv()
  const env29 = { DB: ops29.db, KV: kv29, DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook' }
  const h29 = await applyTradingNightCapacityRunway(
    env29,
    baseHealth([
      { domain: 'legacy', binding_name: 'DB', utilization_pct: 91.257, status: 'critical' },
      { domain: 'market', binding_name: 'MARKET_DB', utilization_pct: 70, status: 'warning' },
    ]),
    '2026-12-11',
  )
  assert.deepEqual(h29.capacity_runway_alert_domains, ['market'])
  const summary29 = summarizeStorageCapacityRunway(h29)
  assert.equal(summary29.runway_unit, 'trading_nights')
  assert.deepEqual(summary29.alert_domains, ['market'])
  const prefix = await reportStorageHealthSeverity(env29, 'storage-health-check', h29)
  assert.equal(prefix, 'warning capacity_runway_alert=market capacity_runway_trading_nights=market:29 ')
  assert.equal(paged.length, 1)
  assert.match(paged[0], /capacity_runway_alert=market capacity_runway_trading_nights=market:29/)

  // Zh summary uses 交易夜
  const zh = schedulerSummaryZh('storage-health-check', `storage_health_check ${prefix}${JSON.stringify(h29)}`)
  assert.match(String(zh), /將在 30 個交易夜內達 90%/)

  // Case C: Official TWSE holiday inside the window (2026-12-09) turns the same 6-day net growth into 4 trading nights -> faster per-night rate -> alerts!
  const kvWithHoliday = makeOfflineKv(['2026-12-09'])
  const opsHoliday = makeMockDb({
    historyRows: [
      { binding_name: 'MARKET_DB', observed_date: '2026-12-03', used_bytes: 6_666_666_670 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-04', used_bytes: 6_733_333_336 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-05', used_bytes: 6_800_000_002 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-08', used_bytes: 6_866_666_668 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-09', used_bytes: 6_933_333_334 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-10', used_bytes: 6_933_333_334 }, // holiday flat
    ],
  })
  // 2026-12-03 (Thu) -> 2026-12-11 (Fri) has 6 weekdays minus 1 holiday (12/09) = 5 trading nights
  // Net growth = 333,333,330 over 5 nights = 66,666,666/night -> 30 nights without extra holiday; add 12/10 holiday (total 4 nights -> awaiting) or test 12/02..12/11 (5 trading nights with 2 holidays -> higher rate < 30).
  const kvTwoHolidays = makeOfflineKv(['2026-12-08'])
  const opsHolidayAlert = makeMockDb({
    historyRows: [
      { binding_name: 'MARKET_DB', observed_date: '2026-12-03', used_bytes: 6_600_000_000 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-10', used_bytes: 6_920_000_000 },
    ],
  })
  const hHoliday = await applyTradingNightCapacityRunway(
    { DB: opsHolidayAlert.db, KV: kvTwoHolidays },
    baseHealth([{ domain: 'market', binding_name: 'MARKET_DB', utilization_pct: 70, status: 'warning' }]),
    '2026-12-11',
  )
  // 2026-12-03 (Thu) .. 2026-12-11 (Fri): Thu 03, Fri 04, Mon 07, (Tue 08 holiday), Wed 09, Thu 10 = 5 trading nights!
  // Net growth = 400,000,000 / 5 = 80,000,000 / trading night -> floor(2,000,000,000 / 80,000,000) = 25 trading nights (< 30 -> ALERTS!)
  const mHoliday = hHoliday.capacity_runway.find((r) => r.domain === 'market') as any
  assert.equal(mHoliday.trading_night_count, 5)
  assert.equal(mHoliday.projected_trading_nights_to_critical_90pct, 25)
  assert.deepEqual(hHoliday.capacity_runway_alert_domains, ['market'])
  assert.ok(opsHoliday)
})

test('A-4 evening-chain MARKET drain summary note: silent below 75%, carries runway nights in drain, pushes alert when < 30, fail-open on error', async (t) => {
  const paged: string[] = []
  t.mock.method(globalThis, 'fetch', async (url: unknown, init?: RequestInit) => {
    paged.push(`${String(url)} ${JSON.parse(String(init?.body)).content}`)
    return new Response(null, { status: 204 })
  })
  t.mock.method(console, 'warn', () => {})

  // Below drain (54.7%): 0 OPS_DB queries, empty note, 0 alerts
  const marketHealthy = makeMockDb({ sizeAfter: 5_470_000_000 })
  const opsUnused = makeMockDb({ throwOnPrepare: new Error('must not query ops below drain') })
  const healthySnap = await inspectEveningMarketDrainRunway(
    { DB: opsUnused.db, OPS_DB: opsUnused.db, MARKET_DB: marketHealthy.db, MULTI_D1_ACTIVE_DOMAINS: 'market,ops', MULTI_D1_STRICT: 'true', KV: makeOfflineKv() },
    '2026-12-11',
  )
  assert.equal(healthySnap.inDrain, false)
  assert.equal(healthySnap.note, '')
  assert.equal(opsUnused.prepareCalls(), 0)
  assert.equal(paged.length, 0)

  // SPEC Scenario: MARKET 76%, +20 MB/night x 5 trading nights -> 70 trading nights in summary, no push (>= 30)
  const market76 = makeMockDb({ sizeAfter: 7_600_000_000 })
  const ops76 = makeMockDb({
    historyRows: [
      { binding_name: 'MARKET_DB', observed_date: '2026-12-04', used_bytes: 7_500_000_000 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-05', used_bytes: 7_520_000_000 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-08', used_bytes: 7_540_000_000 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-09', used_bytes: 7_560_000_000 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-10', used_bytes: 7_580_000_000 },
    ],
  })
  const drain76 = await inspectEveningMarketDrainRunway(
    {
      DB: ops76.db,
      OPS_DB: ops76.db,
      MARKET_DB: market76.db,
      MULTI_D1_ACTIVE_DOMAINS: 'market,ops', MULTI_D1_STRICT: 'true',
      KV: makeOfflineKv(),
      DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook',
    },
    '2026-12-11',
  )
  assert.equal(drain76.inDrain, true)
  assert.equal(drain76.tradingNightsTo90Pct, 70)
  assert.equal(drain76.note, '; market_storage_drain=76.00% market_runway_trading_nights_to_90pct=70')
  assert.equal(paged.length, 0)

  // Zh summary for evening-chain DAG complete carries MARKET drain runway and MUST NOT misparse "none;" as excluded (PR #591 F1)
  const eveningZh = schedulerSummaryZh(
    'evening-chain',
    `evening-chain durable DAG complete date=2026-12-11 run_id=r1 stages=5 strategy_learning=success dataset_snapshot=success active8_oof_daily=success historical_excluded=none${drain76.note}`,
  )
  assert.match(String(eveningZh), /MARKET 容量 76\.00%（清理區間），距 90% 約 70 個交易夜/)
  assert.doesNotMatch(String(eveningZh), /正式證據排除/, 'historical_excluded=none; must not produce a bogus exclusion clause')

  const eveningZhWithExclusion = schedulerSummaryZh(
    'evening-chain',
    `evening-chain durable DAG complete date=2026-12-11 run_id=r1 stages=5 strategy_learning=success dataset_snapshot=success active8_oof_daily=success historical_excluded=2026-10-27${drain76.note}`,
  )
  assert.match(String(eveningZhWithExclusion), /正式證據排除 1 日（2026-10-27）/)
  assert.doesNotMatch(String(eveningZhWithExclusion), /2026-10-27;/)
  assert.match(String(eveningZhWithExclusion), /MARKET 容量 76\.00%（清理區間），距 90% 約 70 個交易夜/)

  // PR #591 F2: storage-capacity-report Zh summary renders 個交易夜 when runway_unit === 'trading_nights' (both alert & no-alert) and keeps 天 for legacy
  const tradingRunwayPayload = JSON.stringify({
    alert_days: 30,
    runway_unit: 'trading_nights',
    alert_domains: ['learning'],
    domains: [
      { domain: 'learning', role: 'live', judged: true, days_to_90pct: 19, trading_nights_to_90pct: 19, alert: true },
      { domain: 'market', role: 'live', judged: true, days_to_90pct: 63, trading_nights_to_90pct: 63, alert: false },
    ],
  })
  const capReportAlertZh = schedulerSummaryZh(
    'storage-capacity-report',
    `storage_capacity_report observed_date=2026-12-12 runway=${tradingRunwayPayload}`,
  )
  assert.match(String(capReportAlertZh), /注意：learning 將在 30 個交易夜內達 90%/)
  assert.match(String(capReportAlertZh), /最接近 90% 的是 learning（約 19 個交易夜）、market（約 63 個交易夜）/)
  assert.doesNotMatch(String(capReportAlertZh), /30 天內|19 天|63 天/)

  const tradingRunwayOkPayload = JSON.stringify({
    alert_days: 30,
    runway_unit: 'trading_nights',
    alert_domains: [],
    domains: [
      { domain: 'market', role: 'live', judged: true, days_to_90pct: 63, trading_nights_to_90pct: 63, alert: false },
    ],
  })
  const capReportOkZh = schedulerSummaryZh(
    'storage-capacity-report',
    `storage_capacity_report observed_date=2026-12-12 runway=${tradingRunwayOkPayload}`,
  )
  assert.match(String(capReportOkZh), /1 個使用中 D1 皆無 30 個交易夜內達 90% 的告警/)
  assert.match(String(capReportOkZh), /market（約 63 個交易夜）/)

  const legacyRunwayPayload = JSON.stringify({
    alert_days: 30,
    alert_domains: ['learning'],
    domains: [
      { domain: 'learning', role: 'live', judged: true, days_to_90pct: 19, alert: true },
    ],
  })
  const capReportLegacyZh = schedulerSummaryZh(
    'storage-capacity-report',
    `storage_capacity_report observed_date=2026-12-12 runway=${legacyRunwayPayload}`,
  )
  assert.match(String(capReportLegacyZh), /將在 30 天內達 90%/)
  assert.match(String(capReportLegacyZh), /learning（約 19 天）/)

  // MARKET 84.2% (+20 MB/night -> 29 trading nights < 30): note + 1x/day push to Wei
  const market842 = makeMockDb({ sizeAfter: 8_420_000_000 })
  const ops842 = makeMockDb({
    historyRows: [
      { binding_name: 'MARKET_DB', observed_date: '2026-12-04', used_bytes: 8_320_000_000 },
      { binding_name: 'MARKET_DB', observed_date: '2026-12-10', used_bytes: 8_400_000_000 },
    ],
  })
  const kv842 = makeOfflineKv()
  const env842 = {
    DB: ops842.db,
    OPS_DB: ops842.db,
    MARKET_DB: market842.db,
    MULTI_D1_ACTIVE_DOMAINS: 'market,ops', MULTI_D1_STRICT: 'true',
    KV: kv842,
    DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook',
  }
  const drain29 = await inspectEveningMarketDrainRunway(env842, '2026-12-11')
  assert.equal(drain29.tradingNightsTo90Pct, 29)
  assert.equal(drain29.note, '; market_storage_drain=84.20% market_runway_trading_nights_to_90pct=29')
  assert.equal(paged.length, 1)
  assert.match(paged[0], /runway=29 trading nights to 90%/)
  // Same TW day: deduplicated
  await inspectEveningMarketDrainRunway(env842, '2026-12-11')
  assert.equal(paged.length, 1)

  // Fail-open on probe error: never blocks evening-chain
  const brokenMarket = makeMockDb({ throwOnPrepare: new Error('D1 overloaded') })
  const broken = await inspectEveningMarketDrainRunway(
    { DB: ops76.db, MARKET_DB: brokenMarket.db, MULTI_D1_ACTIVE_DOMAINS: 'market,ops', MULTI_D1_STRICT: 'true', KV: makeOfflineKv() },
    '2026-12-11',
  )
  assert.equal(broken.inDrain, false)
  assert.equal(broken.note, '')
})

test('C-0r + 4.3 admission matrix: renamed to HIGH_WRITE_PRODUCER_TASKS with zero behavior change across all capacities', async () => {
  const src = fs.readFileSync(path.resolve('src/lib/storageAdmissionControl.ts'), 'utf8')
  assert.match(src, /\bconst HIGH_WRITE_PRODUCER_TASKS = new Set\(/)
  assert.doesNotMatch(src, /\bDRAIN_BLOCKED_TASKS\b/)
  assert.match(src, /const D1_MAX_BYTES = 10_000_000_000/)
  assert.match(src, /const DRAIN_UTILIZATION_PCT = 75/)
  assert.match(src, /const CRITICAL_UTILIZATION_PCT = 90/)

  const capacities: Array<number | null> = [65, 75, 89.9, 90, 97, null]
  for (const task of STORAGE_ADMISSION_MANAGED_TASKS) {
    for (const pct of capacities) {
      const d = classifyStorageAdmission(task, pct)
      assert.equal(d.managed, true)
      if (pct == null) {
        assert.equal(d.allowed, false)
        assert.equal(d.reason, 'legacy_d1_capacity_unknown')
      } else if (pct >= 90) {
        assert.equal(d.allowed, false)
        assert.equal(d.reason, 'critical_blocks_high_write_producer')
      } else if (pct >= 75) {
        assert.equal(d.allowed, true)
        assert.equal(d.reason, 'drain_monitors_writes_below_90_percent')
      } else {
        assert.equal(d.allowed, true)
        assert.equal(d.reason, 'capacity_available')
      }
    }
  }
  // Trading-path exemptions (evening-chain, finlab-backfill-watchdog) remain 100% exempt & unprobed
  for (const exempt of ['evening-chain', 'finlab-backfill-watchdog']) {
    for (const pct of capacities) {
      const d = classifyStorageAdmission(exempt, pct)
      assert.equal(d.managed, false)
      assert.equal(d.allowed, true)
    }
    const stub = makeMockDb({ sizeAfter: 9_700_000_000 })
    const probed = await inspectStorageAdmission({ DB: stub.db, MARKET_DB: stub.db }, exempt)
    assert.equal(stub.prepareCalls(), 0)
    assert.equal(probed.allowed, true)
    assert.equal(probed.reason, 'exempt_capacity_not_probed')
  }
})

test('4.7 EXPLAIN QUERY PLAN: STORAGE_CAPACITY_HISTORY_SQL uses PK range SEARCH on storage_capacity_daily with zero SCAN', () => {
  const db = new DatabaseSync(':memory:')
  const migDir = path.resolve('domain-migrations/ops')
  for (const f of fs.readdirSync(migDir).filter((x) => x.endsWith('.sql')).sort()) {
    db.exec(fs.readFileSync(path.join(migDir, f), 'utf8'))
  }
  const plan = db.prepare(`EXPLAIN QUERY PLAN ${STORAGE_CAPACITY_HISTORY_SQL}`).all('2026-12-11') as Array<{ detail: string }>
  const details = plan.map((r) => r.detail)
  assert.ok(
    details.some((d) => d.includes('SEARCH storage_capacity_daily USING INDEX sqlite_autoindex_storage_capacity_daily_1 (observed_date>?)')),
    `expected PK range SEARCH on storage_capacity_daily, got: ${JSON.stringify(details)}`,
  )
  assert.ok(!details.some((d) => /\bSCAN\b/.test(d)), `unexpected SCAN in plan: ${JSON.stringify(details)}`)
})
