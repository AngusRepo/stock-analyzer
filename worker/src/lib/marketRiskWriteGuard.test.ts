import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { adminConfigCoreRoutes } from '../routes/adminConfigCoreRoutes'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { calcMarketRisk } from './marketRisk'
import { MARKET_RISK_LATEST_CACHE_KEYS, recomputeDailyMarketRisk } from './marketRiskMaterialization'
import { marketRiskLevelPolicy } from './marketRiskStressV2'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { riskScoringPolicy } from './riskConfig'
import { fixtureQuality } from './riskProtocol.testSupport'

const frozen = JSON.parse(
  fs.readFileSync(new URL('../../test-fixtures/daily-market-risk/readonly-sources.json', import.meta.url), 'utf8'),
)

const HOLIDAY_SCHEDULE_2026 = JSON.stringify({
  schemaVersion: 'twse-holiday-schedule-v2',
  dates: ['2026-01-01', '2026-10-09'],
  loadedAt: '2026-01-01T00:00:00Z',
  source: 'twse.rwd.holidaySchedule',
})

function buildMaterializationHarness(options: {
  seedHolidaySchedule?: boolean
  seedAdHocOpenDates?: string[]
  omitIndex?: boolean
} = {}) {
  const f = l4NativeFixture()
  const nativeMarket = f.env.MARKET_DB
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  if (options.seedHolidaySchedule !== false) {
    f.kvs.set('market:twse_holiday_schedule:v2:2026', HOLIDAY_SCHEDULE_2026)
  }
  for (const d of options.seedAdHocOpenDates ?? [frozen.date]) {
    f.kvs.set(`market:twse_adhoc_closure_check:v1:${d}`, 'open')
  }
  f.env.ML_CONTROLLER_URL = 'https://frozen-controller.invalid'
  f.env.STOCKVISION_AUTH_TOKEN = 'fixture-token'
  f.env.MARKET_DB = {
    ...nativeMarket,
    prepare(sql: string) {
      let args: unknown[] = []
      const base = () => nativeMarket.prepare(sql).bind(...args)
      return {
        bind(...values: unknown[]) { args = values; return this },
        first: async () => base().first(),
        run: async () => base().run(),
        all: async () => {
          if (sql.includes('canonical_market_index_daily')) {
            return { results: options.omitIndex ? [] : frozen.index }
          }
          if (sql.includes('canonical_institutional_amount_daily') && sql.includes('daily_net')) {
            return { results: frozen.foreign.slice(-5) }
          }
          if (sql.includes('market_breadth') && sql.includes('LIMIT 5')) {
            return { results: frozen.adl.slice(0, 5) }
          }
          if (sql.includes('canonical_market_daily') && sql.includes('ROW_NUMBER')) {
            return { results: frozen.alignment }
          }
          if (sql.includes('market_trading_sessions') && sql.includes('LIMIT 21')) {
            return { results: frozen.sessions }
          }
          if (sql.includes('market_trading_sessions') && sql.includes('session_date<?')) {
            return { results: [{ session_date: frozen.previous_session }] }
          }
          return base().all()
        },
      }
    },
  }
  f.sqls.market
    .prepare('INSERT INTO market_breadth(date,advance_count,decline_count,advance_ratio,sample_size) VALUES(?,1000,700,.419,1952)')
    .run(frozen.date)
  return f
}

function rowCount(db: any, table: string, date?: string): number {
  if (date) return Number((db.prepare(`SELECT COUNT(*) AS n FROM ${table} WHERE date=?`).get(date) as any).n)
  return Number((db.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get() as any).n)
}

test('1. weekend dates skip writing market_risk, quality, v2, packet, and keep latest KV caches intact', async () => {
  const f = buildMaterializationHarness()
  const realFetch = globalThis.fetch
  let fetchCalled = 0
  globalThis.fetch = (async (input: unknown) => {
    fetchCalled += 1
    throw new Error(`unexpected_fetch_on_weekend:${String(input)}`)
  }) as typeof fetch
  try {
    for (const key of MARKET_RISK_LATEST_CACHE_KEYS) f.kvs.set(key, 'cached-sentinel')
    for (const weekendDate of ['2026-10-03', '2026-10-04']) {
      const result = await recomputeDailyMarketRisk(f.env, weekendDate)
      assert.equal(result.skipped, true)
      assert.equal(result.written, false)
      assert.equal(result.skip_reason, 'weekend')
      assert.equal(result.quality_status, 'skipped')
      assert.equal(result.known_score, null)
      assert.equal(result.upper_score, null)
      assert.equal(result.quality_checksum, null)
      assert.equal(result.risk_config_unavailable, false)
      assert.equal(rowCount(f.sqls.core, 'market_risk', weekendDate), 0)
      assert.equal(rowCount(f.sqls.core, 'market_risk_quality_v1', weekendDate), 0)
      assert.equal(rowCount(f.sqls.core, 'market_risk_stress_v2', weekendDate), 0)
      assert.equal(rowCount(f.sqls.market, 'market_regime_factor_packets', weekendDate), 0)
    }
    assert.equal(fetchCalled, 0, 'weekend skip must happen before any network fetch')
    for (const key of MARKET_RISK_LATEST_CACHE_KEYS) {
      assert.equal(f.kvs.get(key), 'cached-sentinel', `cache key ${key} must not be cleared on skipped weekend`)
    }
    const routeRes = await adminConfigCoreRoutes.request('http://test/api/admin/risk/recompute', {
      method: 'POST',
      headers: { Authorization: 'Bearer fixture-token', 'Content-Type': 'application/json' },
      body: JSON.stringify({ run_date: '2026-10-03' }),
    }, f.env)
    assert.equal(routeRes.status, 200)
    const body = await routeRes.json() as any
    assert.equal(body.skipped, true)
    assert.equal(body.written, false)
    assert.equal(body.skip_reason, 'weekend')
  } finally {
    globalThis.fetch = realFetch
    f.close()
  }
})

test('2. national holidays (both TWSE schedule and holiday:{date} KV) skip writing and leave DB and caches untouched', async () => {
  const f = buildMaterializationHarness()
  const realFetch = globalThis.fetch
  let fetchCalled = 0
  globalThis.fetch = (async (input: unknown) => {
    fetchCalled += 1
    throw new Error(`unexpected_fetch_on_holiday:${String(input)}`)
  }) as typeof fetch
  try {
    for (const key of MARKET_RISK_LATEST_CACHE_KEYS) f.kvs.set(key, 'cached-sentinel')
    // 2a: 2026-10-09 (Fri) is in market:twse_holiday_schedule:v2:2026 (National Day observed).
    const scheduleHoliday = await recomputeDailyMarketRisk(f.env, '2026-10-09')
    assert.equal(scheduleHoliday.skipped, true)
    assert.equal(scheduleHoliday.written, false)
    assert.equal(scheduleHoliday.skip_reason, 'twse_schedule')
    assert.equal(scheduleHoliday.quality_status, 'skipped')
    assert.equal(rowCount(f.sqls.core, 'market_risk', '2026-10-09'), 0)
    assert.equal(rowCount(f.sqls.core, 'market_risk_quality_v1', '2026-10-09'), 0)

    // 2b: 2026-10-26 (Mon) is set via holiday:{date} KV key (Retrocession Day observed).
    f.kvs.set('holiday:2026-10-26', '臺灣光復暨金門古寧頭大捷紀念日補假')
    const kvHoliday = await recomputeDailyMarketRisk(f.env, '2026-10-26')
    assert.equal(kvHoliday.skipped, true)
    assert.equal(kvHoliday.written, false)
    assert.equal(kvHoliday.skip_reason, 'holiday_kv')
    assert.equal(kvHoliday.quality_status, 'skipped')
    assert.equal(rowCount(f.sqls.core, 'market_risk', '2026-10-26'), 0)
    assert.equal(rowCount(f.sqls.core, 'market_risk_quality_v1', '2026-10-26'), 0)

    assert.equal(fetchCalled, 0, 'known holiday skip must happen before any network fetch')
    for (const key of MARKET_RISK_LATEST_CACHE_KEYS) {
      assert.equal(f.kvs.get(key), 'cached-sentinel', `cache key ${key} must not be cleared on skipped holiday`)
    }
  } finally {
    globalThis.fetch = realFetch
    f.close()
  }
})

test('3a. unreadable annual holiday schedule keeps current write behavior and emits warning + operator alert', async () => {
  const f = buildMaterializationHarness({ seedHolidaySchedule: false, seedAdHocOpenDates: [frozen.date] })
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/hook'
  const realFetch = globalThis.fetch
  const realWarn = console.warn
  const warnings: string[] = []
  const alerts: string[] = []
  console.warn = (...args: unknown[]) => { warnings.push(args.map(String).join(' ')) }
  globalThis.fetch = (async (input: unknown, init?: RequestInit) => {
    const url = String(input)
    if (url === 'https://discord.test/hook') {
      alerts.push(String(init?.body ?? ''))
      return new Response('ok', { status: 200 })
    }
    if (url.includes('holidaySchedule')) throw new Error('twse_holiday_upstream_down')
    if (url.includes('%5EVIX')) return Response.json(frozen.vix)
    if (url.includes('/twse/margin-summary?run_date=' + frozen.date)) return Response.json(frozen.margin)
    throw new Error('unexpected_fetch:' + url)
  }) as typeof fetch
  try {
    const result = await recomputeDailyMarketRisk(f.env, frozen.date)
    assert.equal(result.skipped, false)
    assert.equal(result.written, true)
    assert.equal(result.quality_status, 'bounded')
    assert.equal(result.known_score, 21)
    assert.equal(result.upper_score, 21)
    assert.equal(result.holiday_calendar_unavailable, true)
    assert.equal(rowCount(f.sqls.core, 'market_risk', frozen.date), 1)
    assert.equal(rowCount(f.sqls.core, 'market_risk_quality_v1', frozen.date), 1)
    assert.equal(rowCount(f.sqls.core, 'market_risk_stress_v2', frozen.date), 1)
    assert.ok(
      warnings.some((w) => w.includes('Holiday calendar unavailable') && w.includes(frozen.date)),
      `expected console.warn for unavailable holiday calendar, got: ${JSON.stringify(warnings)}`,
    )
    assert.equal(alerts.length, 1, 'expected one operator alert when holiday calendar cannot be read')
    assert.ok(
      alerts[0].includes('market-risk-materialization') && alerts[0].includes(frozen.date),
      `alert payload must identify source and date, got: ${alerts[0]}`,
    )
  } finally {
    console.warn = realWarn
    globalThis.fetch = realFetch
    f.close()
  }
})

test('3b. KV read error during trading-session check keeps current write behavior and records ops warn alert', async () => {
  const f = buildMaterializationHarness({ seedHolidaySchedule: false, seedAdHocOpenDates: [] })
  const baseKv = f.env.KV
  f.env.KV = {
    ...baseKv,
    get: async (key: string, type?: string) => {
      if (key.startsWith('holiday:') || key.startsWith('market:twse_holiday_schedule:')) {
        throw new Error('kv_holiday_read_error')
      }
      return baseKv.get(key, type)
    },
  }
  const realFetch = globalThis.fetch
  const realWarn = console.warn
  const warnings: string[] = []
  console.warn = (...args: unknown[]) => { warnings.push(args.map(String).join(' ')) }
  globalThis.fetch = (async (input: unknown) => {
    const url = String(input)
    if (url.includes('%5EVIX')) return Response.json(frozen.vix)
    if (url.includes('/twse/margin-summary?run_date=' + frozen.date)) return Response.json(frozen.margin)
    throw new Error('unexpected_fetch:' + url)
  }) as typeof fetch
  try {
    const result = await recomputeDailyMarketRisk(f.env, frozen.date)
    assert.equal(result.skipped, false)
    assert.equal(result.written, true)
    assert.equal(result.quality_status, 'bounded')
    assert.equal(result.holiday_calendar_unavailable, true)
    assert.equal(rowCount(f.sqls.core, 'market_risk', frozen.date), 1)
    assert.ok(
      warnings.some((w) => w.includes('kv_holiday_read_error') && w.includes(frozen.date)),
      `expected console.warn with kv error, got: ${JSON.stringify(warnings)}`,
    )
    const opsAlerts = f.sqls.ops
      .prepare("SELECT level, cron_name, message, meta FROM system_logs WHERE cron_name='operator-alert'")
      .all() as Array<{ level: string; cron_name: string; message: string; meta: string }>
    assert.ok(
      opsAlerts.some((row) => row.level === 'warn' && `${row.message} ${row.meta}`.includes('market-risk-materialization') && `${row.message} ${row.meta}`.includes(frozen.date)),
      `expected ops system_logs warn alert when no external channel is configured, got: ${JSON.stringify(opsAlerts)}`,
    )
  } finally {
    console.warn = realWarn
    globalThis.fetch = realFetch
    f.close()
  }
})

test('4. trading day with missing TAIEX index writes blocked row column-for-column identical to main', async () => {
  const f = buildMaterializationHarness({ omitIndex: true })
  const realFetch = globalThis.fetch
  globalThis.fetch = (async (input: unknown) => {
    const url = String(input)
    if (url.includes('%5EVIX')) return Response.json(frozen.vix)
    if (url.includes('/twse/margin-summary?run_date=' + frozen.date)) return Response.json(frozen.margin)
    if (url.includes('MI_5MINS_HIST')) return new Response('not arrived', { status: 404 })
    throw new Error('unexpected_fetch:' + url)
  }) as typeof fetch
  try {
    const levelPolicy = marketRiskLevelPolicy(riskScoringPolicy(RISK_CONFIG_FIXTURE.portfolio))!
    const expected = await calcMarketRisk(
      f.env.MARKET_DB,
      f.env.ML_CONTROLLER_URL,
      f.env.ML_CONTROLLER_SECRET,
      frozen.date,
      levelPolicy.storedV1,
    )
    assert.equal(expected.twiiClose, null)
    assert.equal(expected.quality.status, 'blocked')

    const result = await recomputeDailyMarketRisk(f.env, frozen.date)
    assert.equal(result.skipped, false)
    assert.equal(result.written, true)
    assert.equal(result.quality_status, 'blocked')
    assert.equal(result.known_score, expected.quality.known_score)
    assert.equal(result.upper_score, expected.quality.upper_score)
    assert.equal(result.risk_config_unavailable, false)

    const persisted: any = f.sqls.core.prepare('SELECT * FROM market_risk WHERE date=?').get(frozen.date)
    assert.ok(persisted, 'blocked trading-day row must still be written to market_risk')
    const actualColumns = {
      date: persisted.date,
      vix: persisted.vix,
      vix_level: persisted.vix_level,
      twii_close: persisted.twii_close,
      twii_vol20: persisted.twii_vol20,
      twii_ma20: persisted.twii_ma20,
      twii_bias: persisted.twii_bias,
      foreign_consecutive_sell: persisted.foreign_consecutive_sell,
      foreign_net_5d: persisted.foreign_net_5d,
      margin_ratio: persisted.margin_ratio,
      limit_down_count: persisted.limit_down_count,
      limit_down_pct: persisted.limit_down_pct,
      risk_score: persisted.risk_score,
      risk_level: persisted.risk_level,
      risk_summary: persisted.risk_summary,
      adl_value: persisted.adl_value,
      adl_trend: persisted.adl_trend,
      bull_alignment_count: persisted.bull_alignment_count,
      bull_alignment_pct: persisted.bull_alignment_pct,
    }
    const expectedColumns = {
      date: expected.date,
      vix: expected.vix,
      vix_level: expected.vixLevel,
      twii_close: expected.twiiClose,
      twii_vol20: expected.twiiVol20,
      twii_ma20: expected.twiiMa20,
      twii_bias: expected.twiiBias,
      foreign_consecutive_sell: expected.foreignConsecutiveSell,
      foreign_net_5d: expected.foreignNet5d,
      margin_ratio: expected.marginRatio,
      limit_down_count: expected.limitDownCount,
      limit_down_pct: expected.limitDownPct,
      risk_score: expected.riskScore,
      risk_level: expected.riskLevel,
      risk_summary: expected.riskSummary,
      adl_value: expected.adlValue,
      adl_trend: expected.adlTrend,
      bull_alignment_count: expected.bullAlignmentCount,
      bull_alignment_pct: expected.bullAlignmentPct,
    }
    assert.deepEqual(actualColumns, expectedColumns, 'missing-index trading day row must match main column-for-column')
    assert.equal(actualColumns.twii_close, null)
    assert.equal(actualColumns.twii_vol20, null)
    assert.equal(actualColumns.twii_ma20, null)
    assert.equal(actualColumns.twii_bias, null)

    const qualityRow: any = f.sqls.core.prepare('SELECT * FROM market_risk_quality_v1 WHERE date=?').get(frozen.date)
    assert.equal(qualityRow.status, 'blocked')
    const decodedQuality = JSON.parse(qualityRow.json)
    assert.ok(decodedQuality.critical_missing.includes('twii_close'))
    assert.ok(decodedQuality.critical_missing.includes('twii_vol20'))
    assert.ok(decodedQuality.critical_missing.includes('twii_bias'))
    assert.equal(rowCount(f.sqls.core, 'market_risk_stress_v2', frozen.date), 1)
    assert.equal(rowCount(f.sqls.market, 'market_regime_factor_packets', frozen.date), 1)
  } finally {
    globalThis.fetch = realFetch
    f.close()
  }
})

test('5. dates earlier than earliest qualified market_risk_quality_v1 row are dynamically rejected with clear reason', async () => {
  // Intentionally anchor earliest qualified date at 2026-08-10 (NOT 2026-07-27) and test 2026-08-07
  // (> 2026-07-27) so any hardcoded 2026-07-27 check fails immediately. Also seed earlier unqualified
  // rows (blocked & uncertain bounded) so an unfiltered MIN(date) fails immediately.
  const f = buildMaterializationHarness({ seedAdHocOpenDates: ['2026-08-07', '2026-08-10', frozen.date] })
  const realFetch = globalThis.fetch
  let fetchCalled = 0
  globalThis.fetch = (async (input: unknown) => {
    fetchCalled += 1
    const url = String(input)
    if (url.includes('%5EVIX')) return Response.json(frozen.vix)
    if (url.includes('/twse/margin-summary?run_date=' + frozen.date)) return Response.json(frozen.margin)
    throw new Error('unexpected_fetch:' + url)
  }) as typeof fetch
  try {
    // Earlier UNQUALIFIED blocked row (2026-07-15) — must NOT lower the earliest qualified floor.
    const blocked = {
      ...fixtureQuality('2026-07-15', 10),
      status: 'blocked',
      upper_score: 45,
      critical_missing: ['twii_close'],
    }
    f.sqls.core
      .prepare('INSERT INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)')
      .run('2026-07-15', blocked.schema_version, blocked.status, 10, 45, blocked.json, blocked.checksum, '2026-07-15T14:00:00Z')

    // Earlier UNQUALIFIED uncertain bounded row (2026-07-20, known_score != upper_score) — must NOT lower floor.
    const uncertain = fixtureQuality('2026-07-20', 15)
    f.sqls.core
      .prepare('INSERT INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)')
      .run('2026-07-20', uncertain.schema_version, 'bounded', 15, 25, uncertain.json, uncertain.checksum, '2026-07-20T14:00:00Z')

    // Earliest QUALIFIED row at dynamic date 2026-08-10.
    const earliest = fixtureQuality('2026-08-10', 22)
    f.sqls.core
      .prepare('INSERT INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)')
      .run('2026-08-10', earliest.schema_version, earliest.status, 22, 22, earliest.json, earliest.checksum, '2026-08-10T14:00:00Z')

    await assert.rejects(
      () => recomputeDailyMarketRisk(f.env, '2026-08-07'),
      (error: any) => {
        const msg = String(error?.message ?? error)
        assert.match(msg, /market_risk_pre_qualified_history_forbidden/)
        assert.ok(msg.includes('2026-08-07'), `error must name target date: ${msg}`)
        assert.ok(msg.includes('2026-08-10'), `error must name dynamic earliest qualified date: ${msg}`)
        assert.ok(msg.includes('HMM v2'), `error must explain HMM v2 history length reason: ${msg}`)
        return true
      },
    )
    assert.equal(fetchCalled, 0, 'pre-qualified-history rejection must happen before calcMarketRisk network calls')
    assert.equal(rowCount(f.sqls.core, 'market_risk', '2026-08-07'), 0)
    assert.equal(rowCount(f.sqls.core, 'market_risk_quality_v1', '2026-08-07'), 0)
    assert.equal(rowCount(f.sqls.core, 'market_risk_stress_v2', '2026-08-07'), 0)
    assert.equal(rowCount(f.sqls.market, 'market_regime_factor_packets', '2026-08-07'), 0)

    // Admin HTTP route exposes the rejection detail with HTTP 409.
    const routeRes = await adminConfigCoreRoutes.request('http://test/api/admin/risk/recompute', {
      method: 'POST',
      headers: { Authorization: 'Bearer fixture-token', 'Content-Type': 'application/json' },
      body: JSON.stringify({ run_date: '2026-08-07' }),
    }, f.env)
    assert.equal(routeRes.status, 409)
    const routeBody = await routeRes.json() as any
    assert.equal(routeBody.error, 'dated_market_risk_materialization_failed')
    assert.match(String(routeBody.detail), /market_risk_pre_qualified_history_forbidden/)
    assert.ok(String(routeBody.detail).includes('2026-08-10'))

    // Date after earliest qualified (frozen.date = 2026-10-06 > 2026-08-10) is allowed and writes normally.
    const allowed = await recomputeDailyMarketRisk(f.env, frozen.date)
    assert.equal(allowed.skipped, false)
    assert.equal(allowed.written, true)
    assert.equal(rowCount(f.sqls.core, 'market_risk', frozen.date), 1)
  } finally {
    globalThis.fetch = realFetch
    f.close()
  }
})
