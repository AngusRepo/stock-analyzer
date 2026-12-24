import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { app } from '../index'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_TRADING_CONFIG, type TradingConfig } from './tradingConfig'
import { checkP1Mdd, resolveDrawdownHalt } from './riskChecks/p1Mdd'
import { checkP5Losses, p5WindowSessions, type P5LossGuardPolicy } from './riskChecks/p5Losses'
import { checkP8DailyPnl } from './riskChecks/p8DailyPnl'
import { accountRiskCutoff, mergeTotalExposure } from './riskChain'
import { signJWT } from './auth'
import { resetWorkerReadCacheMemory } from './workerReadCache'
import {
  isAccountRiskStateCacheable,
  loadAccountRiskState,
} from './accountRiskState'

const PAPER_SCHEMA = fs.readFileSync('domain-schemas/paper.sql', 'utf8')
const CORE_SCHEMA = fs.readFileSync('domain-schemas/core.sql', 'utf8')

const LOSS_GUARD_POLICY: P5LossGuardPolicy = {
  lookbackSessions: 20,
  releaseAfterSessions: 10,
  channel: 'stopouts',
  minimumLossValue: 0,
  minimumClosedTrades: 3,
  maximumClosedTrades: 5,
  scale: 0.5,
}

function makeTradingConfig(overrides: Partial<TradingConfig['circuit']> = {}): TradingConfig {
  return {
    ...DEFAULT_TRADING_CONFIG,
    circuit: {
      ...DEFAULT_TRADING_CONFIG.circuit,
      maxPositionPct: 0.08,
      buyConfThreshold: 0.60,
      sellConfThreshold: 0.65,
      drawdownScaleStart: 0.03,
      mddMultFloor: 0.20,
      lossGuard: LOSS_GUARD_POLICY,
      ...overrides,
    },
    exit: {
      ...DEFAULT_TRADING_CONFIG.exit,
      swingHardStopPct: -0.07,
      swingMaxHoldSessions: 10,
    },
  }
}

function makeRiskConfig(overrides: Partial<typeof RISK_CONFIG_FIXTURE.portfolio> = {}) {
  return {
    ...RISK_CONFIG_FIXTURE,
    portfolio: {
      ...RISK_CONFIG_FIXTURE.portfolio,
      drawdownHalt: 0.15,
      dailyPnlLossLimit: -30000,
      dailyPnlLossLimitPct: -0.03,
      intradayDrawdownHalt: 0.05,
      ...overrides,
    },
  }
}

function makeDeps(cfg: TradingConfig) {
  return {
    defaults: {
      halt: false,
      maxPositionPct: cfg.circuit.maxPositionPct,
      buyConfThreshold: cfg.circuit.buyConfThreshold,
      sellConfThreshold: cfg.circuit.sellConfThreshold,
    },
    effectiveBuy: cfg.circuit.buyConfThreshold,
    effectiveSell: cfg.circuit.sellConfThreshold,
  }
}

interface KvEntry {
  value: string
  expiration?: number
}

function makeReadOnlyKv(
  initial: Record<string, KvEntry | string>,
  hooks: {
    onGet?: (key: string) => void
    onList?: (prefix: string) => void
  } = {},
) {
  const store = new Map<string, KvEntry>()
  for (const [k, v] of Object.entries(initial)) {
    store.set(k, typeof v === 'string' ? { value: v } : v)
  }
  const getCalls: string[] = []
  const listCalls: string[] = []
  const kv = {
    async get(key: string, type?: string) {
      getCalls.push(key)
      hooks.onGet?.(key)
      const entry = store.get(key)
      if (!entry) return null
      return type === 'json' ? JSON.parse(entry.value) : entry.value
    },
    async list(opts?: { prefix?: string; cursor?: string }) {
      const prefix = opts?.prefix ?? ''
      listCalls.push(prefix)
      hooks.onList?.(prefix)
      const keys = [...store.entries()]
        .filter(([k]) => k.startsWith(prefix))
        .map(([name, e]) => ({ name, ...(e.expiration != null ? { expiration: e.expiration } : {}) }))
      return { keys, list_complete: true }
    },
    async put(key: string) {
      throw new Error(`FORBIDDEN_KV_WRITE:put:${key}`)
    },
    async delete(key: string) {
      throw new Error(`FORBIDDEN_KV_WRITE:delete:${key}`)
    },
  } as unknown as KVNamespace
  return { kv, store, getCalls, listCalls }
}

function wrapReadOnlyDb(
  db: D1Database,
  options: {
    onPrepare?: (sql: string) => void
    recordedSql?: Array<{ sql: string; binds: unknown[] }>
  } = {},
): D1Database {
  const WRITE_RE = /^\s*(INSERT|UPDATE|DELETE|REPLACE|CREATE|DROP|ALTER|VACUUM|PRAGMA\s+\w+\s*=)/i
  const wrap = (target: any): any => ({
    prepare(sql: string) {
      if (WRITE_RE.test(sql)) {
        throw new Error(`FORBIDDEN_DB_WRITE_SQL:${sql}`)
      }
      options.onPrepare?.(sql)
      let stmt = target.prepare(sql)
      let boundValues: unknown[] = []
      const wrappedStmt = {
        bind(...values: unknown[]) {
          boundValues = values
          stmt = stmt.bind(...values)
          return wrappedStmt
        },
        async first<T = unknown>(col?: string) {
          options.recordedSql?.push({ sql, binds: boundValues })
          return col !== undefined ? stmt.first(col) : stmt.first() as Promise<T>
        },
        async all<T = unknown>() {
          options.recordedSql?.push({ sql, binds: boundValues })
          return stmt.all() as Promise<D1Result<T>>
        },
        async run() {
          throw new Error(`FORBIDDEN_DB_RUN:${sql}`)
        },
      }
      return wrappedStmt
    },
    withSession(constraint: string) {
      return typeof target.withSession === 'function' ? wrap(target.withSession(constraint)) : wrap(target)
    },
    async batch() {
      throw new Error('FORBIDDEN_DB_BATCH')
    },
    async exec() {
      throw new Error('FORBIDDEN_DB_EXEC')
    },
  })
  return wrap(db) as D1Database
}

async function seedSchemas(paperDb: D1Database, coreDb: D1Database) {
  await paperDb.exec(PAPER_SCHEMA)
  await coreDb.exec(CORE_SCHEMA)
  await paperDb.prepare("INSERT OR IGNORE INTO paper_accounts (id, name, cash, initial_cash) VALUES (1, 'AI', 1000000, 1000000)").run()
  await coreDb.prepare("INSERT OR IGNORE INTO stocks (id, symbol, name, market, sector) VALUES (1, '2330', '台積電', 'TWSE', '半導體')").run()
  await coreDb.prepare("INSERT OR IGNORE INTO stocks (id, symbol, name, market, sector) VALUES (2, '2454', '聯發科', 'TWSE', '半導體')").run()
}

async function insertSnapshots(paperDb: D1Database, rows: Array<{ date: string; nav: number }>) {
  for (const r of rows) {
    await paperDb.prepare(
      'INSERT OR REPLACE INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) VALUES (1, ?, ?, 0, ?, 0, 0)',
    ).bind(r.date, r.nav, r.nav).run()
  }
}

async function insertStopoutSells(
  paperDb: D1Database,
  sells: Array<{ symbol: string; entryDate: string; createdAt: string; entryPrice: number; exitPrice: number; shares?: number; reason?: string }>,
) {
  for (const s of sells) {
    const shares = s.shares ?? 1000
    const note = JSON.stringify({
      entry_date: s.entryDate,
      entry_price: s.entryPrice,
      exit_category: s.reason ?? 'hard_stop',
    })
    await paperDb.prepare(
      `INSERT INTO paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, note, created_at)
       VALUES (1, ?, ?, 'sell', ?, ?, 0, 0, ?, 'auto', ?, ?)`,
    ).bind(s.symbol, s.symbol, shares, s.exitPrice, s.exitPrice * shares, note, s.createdAt).run()
  }
}

// 2026-12-22 10:42 TW (Tuesday, intraday trading session)
const INTRADAY_NOW_MS = Date.parse('2026-12-22T02:42:00.000Z')
// 2026-12-22 14:45 TW (Tuesday, post-close)
const POST_CLOSE_NOW_MS = Date.parse('2026-12-22T06:45:00.000Z')

test('parity + read-only: normal, P1 scale, P1 halt, P5 trigger, P8 abs-only, P8 pct-only, P9 latched, intraday NA, post-close', async () => {
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)

    const tradingCfg = makeTradingConfig()
    const riskCfg = makeRiskConfig()
    const deps = makeDeps(tradingCfg)
    const cutoff = accountRiskCutoff(INTRADAY_NOW_MS)
    assert.equal(cutoff.snapshotsBefore, '2026-12-22')

    const exp2330 = Math.floor(Date.parse('2026-12-28T15:15:00.000Z') / 1000)
    const expExpired = Math.floor(Date.parse('2026-12-20T00:00:00.000Z') / 1000)
    const baseKvEntries: Record<string, KvEntry | string> = {
      'trading:config': JSON.stringify(tradingCfg),
      'trading:risk_config': JSON.stringify(riskCfg),
      'paper:cooldown:2330': {
        value: JSON.stringify({ symbol: '2330', category: 'HardStop', days: 5, set_at: '2026-12-21T03:15:00.000Z' }),
        expiration: exp2330,
      },
      'paper:cooldown:9999': {
        value: JSON.stringify({ symbol: '9999', category: 'InitStop', days: 1, set_at: '2026-12-18T03:00:00.000Z' }),
        expiration: expExpired,
      },
    }

    const paperDb = wrapReadOnlyDb(rawPaperDb)
    const coreDb = wrapReadOnlyDb(rawCoreDb)

    // ── 1) Normal scenario (intraday) ────────────────────────────────────────
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1063100 },
      { date: '2026-12-18', nav: 1055000 },
      { date: '2026-12-21', nav: 1043380 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1052620, 1048200, 0, '2026-12-22T02:40:00.000Z')",
    ).run()

    const { kv: kvNormal, getCalls: normalKvGets } = makeReadOnlyKv(baseKvEntries)
    const normalState = await loadAccountRiskState({ paperDb, coreDb, kv: kvNormal, accountId: 1, nowMs: INTRADAY_NOW_MS })
    // Never read legacy P9 KV key
    assert.ok(!normalKvGets.some((k) => k.startsWith('risk:intraday_nav_peak:')), 'must never read legacy P9 KV key')

    const rtP1Normal = await checkP1Mdd(paperDb, tradingCfg, deps, cutoff.snapshotsBefore, riskCfg)
    const rtP5Sessions = await p5WindowSessions(coreDb, kvNormal, LOSS_GUARD_POLICY, INTRADAY_NOW_MS)
    const rtP5Normal = await checkP5Losses(paperDb, deps, { policy: LOSS_GUARD_POLICY, sessions: rtP5Sessions }, cutoff.sellsBefore)
    const rtP8Normal = await checkP8DailyPnl(paperDb, riskCfg, deps, {
      tradeDate: '2026-12-22', previousSession: '2026-12-21', currentNav: 1048200, netExternalFlow: 0,
    })

    assert.equal(rtP1Normal, null)
    assert.equal(rtP5Normal, null)
    assert.equal(rtP8Normal, null)
    assert.equal(normalState.overall.status, 'ok')
    assert.equal(normalState.overall.new_buy_halt, false)
    assert.equal(normalState.overall.account_exposure_scale, 1)
    assert.equal(normalState.p1.halt_threshold, resolveDrawdownHalt(tradingCfg.circuit, riskCfg.portfolio).value)
    assert.equal(normalState.p1.new_buy_halt, false)
    assert.equal(normalState.p1.exposure_scale, 1)
    assert.equal(normalState.p1.nav_date, '2026-12-21')
    assert.equal(normalState.p5.triggered, false)
    assert.equal(normalState.p8.new_buy_halt, false)
    assert.equal(normalState.p8.basis, 'p9_last_nav')
    assert.equal(normalState.p8.pnl, 1048200 - 1043380)
    assert.equal(normalState.p9.latched, false)
    assert.equal(normalState.p9.target_exposure_pct, null)
    assert.equal(normalState.cooldowns_state.status, 'ok')
    assert.equal(normalState.cooldowns_state.items.length, 1)
    assert.equal(normalState.cooldowns_state.items[0].symbol, '2330')
    assert.equal(normalState.cooldowns_state.items[0].name, '台積電')
    assert.equal(normalState.cooldowns_state.items[0].expires_date_tw, '12/28')
    assert.equal(isAccountRiskStateCacheable(normalState), true)

    // ── 2) P1 scale + P5 trigger ─────────────────────────────────────────────
    await rawPaperDb.prepare('DELETE FROM paper_daily_snapshots').run()
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1049500 },
      { date: '2026-12-18', nav: 1030000 },
      { date: '2026-12-21', nav: 1002800 }, // 4.45% drawdown -> P1 CPPI scale
    ])
    await insertStopoutSells(rawPaperDb, [
      { symbol: '2330', entryDate: '2026-12-01', createdAt: '2026-12-14 02:00:00', entryPrice: 100, exitPrice: 92 },
      { symbol: '2454', entryDate: '2026-12-02', createdAt: '2026-12-15 02:00:00', entryPrice: 100, exitPrice: 91 },
      { symbol: '2317', entryDate: '2026-12-03', createdAt: '2026-12-16 02:00:00', entryPrice: 100, exitPrice: 93 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005180, 988600, 0, '2026-12-22T02:40:00.000Z')",
    ).run()

    const { kv: kvScale } = makeReadOnlyKv(baseKvEntries)
    const scaleState = await loadAccountRiskState({ paperDb, coreDb, kv: kvScale, accountId: 1, nowMs: INTRADAY_NOW_MS })
    const rtP1Scale = await checkP1Mdd(paperDb, tradingCfg, deps, cutoff.snapshotsBefore, riskCfg)
    const rtP5Trig = await checkP5Losses(paperDb, deps, { policy: LOSS_GUARD_POLICY, sessions: rtP5Sessions }, cutoff.sellsBefore)
    const rtMerged = mergeTotalExposure(1, [['P1', rtP1Scale], ['P5', rtP5Trig]], tradingCfg.circuit.maxPositionPct)

    assert.ok(rtP1Scale && !rtP1Scale.halt)
    assert.ok(rtP5Trig && !rtP5Trig.halt)
    assert.equal(scaleState.p1.trigger_kind, 'scale')
    assert.equal(scaleState.p1.new_buy_halt, false)
    assert.ok(Math.abs((scaleState.p1.exposure_scale ?? 0) - rtP1Scale.maxPositionPct / tradingCfg.circuit.maxPositionPct) < 1e-9)
    assert.equal(scaleState.p5.trigger_kind, 'scale')
    assert.equal(scaleState.p5.triggered, true)
    assert.equal(scaleState.p5.losses, 3)
    assert.equal(scaleState.p5.total, 3)
    assert.equal(scaleState.p5.exposure_scale, 0.5)
    assert.equal(scaleState.overall.new_buy_halt, false)
    assert.ok(Math.abs(scaleState.overall.account_exposure_scale - rtMerged.scale) < 1e-9)
    assert.equal(scaleState.p8.status, 'ok')
    assert.equal(scaleState.p9.status, 'ok')

    // ── 3) P1 halt + P9 latched (even after intraday bounce) + stop_day_freeze
    await rawPaperDb.prepare('DELETE FROM paper_daily_snapshots').run()
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1050000 },
      { date: '2026-12-18', nav: 940000 },
      { date: '2026-12-21', nav: 886200 }, // 15.60% > 15% -> P1 halt with floor 0.20
    ])
    // P9 latched even though last_nav bounced to 895000 (drawdown only 0.67% < 5%)
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 901000, 895000, 1, '2026-12-22T03:15:00.000Z')",
    ).run()
    const { kv: kvHalt } = makeReadOnlyKv({
      ...baseKvEntries,
      'paper:stop_day_freeze:2026-12-22': JSON.stringify({
        date: '2026-12-22', trigger_symbol: '3017', category: 'HardStop', set_at: '2026-12-22T02:52:00.000Z',
      }),
    })
    const haltState = await loadAccountRiskState({ paperDb, coreDb, kv: kvHalt, accountId: 1, nowMs: INTRADAY_NOW_MS })
    const rtP1Halt = await checkP1Mdd(paperDb, tradingCfg, deps, cutoff.snapshotsBefore, riskCfg)
    const rtMergedHalt = mergeTotalExposure(1, [['P1', rtP1Halt], ['P5', rtP5Trig]], tradingCfg.circuit.maxPositionPct)

    assert.equal(rtP1Halt?.halt, true)
    assert.equal(rtP1Halt?.haltExposureScale, 0.20)
    assert.equal(haltState.p1.trigger_kind, 'breach')
    assert.equal(haltState.p1.new_buy_halt, true)
    assert.equal(haltState.p1.exposure_scale, 0.20)
    assert.equal(haltState.overall.account_exposure_scale, rtMergedHalt.scale)
    assert.equal(haltState.p9.latched, true)
    assert.equal(haltState.p9.new_buy_halt, true)
    assert.equal(haltState.p9.de_risk_existing_positions, true)
    assert.equal(haltState.p9.target_exposure_pct, 0)
    assert.equal(haltState.overall.p9_target_exposure_pct, 0)
    assert.equal(haltState.overall.de_risk_existing_positions, true)
    assert.deepEqual(haltState.overall.halt_layers, ['P1', 'P9'])
    assert.equal(haltState.stop_day_freeze.active, true)
    assert.equal(haltState.stop_day_freeze.trigger_symbol, '3017')

    // ── 4) P8 dollar-only (hit_abs=true, hit_pct=false) ──────────────────────
    // Previous NAV = 2,000,000, current = 1,965,000 -> pnl = -35,000 (<= -30,000), pct = -1.75% (> -3%)
    await rawPaperDb.prepare('DELETE FROM paper_daily_snapshots').run()
    await rawPaperDb.prepare('DELETE FROM paper_orders').run()
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 2000000 },
      { date: '2026-12-18', nav: 2000000 },
      { date: '2026-12-21', nav: 2000000 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 2000000, 1965000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()
    const { kv: kvP8Abs } = makeReadOnlyKv(baseKvEntries)
    const p8AbsState = await loadAccountRiskState({ paperDb, coreDb, kv: kvP8Abs, accountId: 1, nowMs: INTRADAY_NOW_MS })
    const rtP8Abs = await checkP8DailyPnl(paperDb, riskCfg, deps, {
      tradeDate: '2026-12-22', previousSession: '2026-12-21', currentNav: 1965000, netExternalFlow: 0,
    })
    assert.equal(rtP8Abs?.halt, true)
    assert.equal(p8AbsState.p8.new_buy_halt, true)
    assert.equal(p8AbsState.p8.trigger_kind, 'breach')
    assert.equal(p8AbsState.p8.hit_abs, true)
    assert.equal(p8AbsState.p8.hit_pct, false)
    assert.equal(p8AbsState.overall.account_exposure_scale, 1) // P8 does not alter scale
    assert.deepEqual(p8AbsState.overall.halt_layers, ['P8'])

    // ── 5) P8 pct-only (hit_abs=false, hit_pct=true) ─────────────────────────
    // Previous NAV = 500,000, current = 480,000 -> pnl = -20,000 (> -30,000), pct = -4.0% (<= -3%)
    await rawPaperDb.prepare('DELETE FROM paper_daily_snapshots').run()
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 500000 },
      { date: '2026-12-18', nav: 500000 },
      { date: '2026-12-21', nav: 500000 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 500000, 480000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()
    const { kv: kvP8Pct } = makeReadOnlyKv(baseKvEntries)
    const p8PctState = await loadAccountRiskState({ paperDb, coreDb, kv: kvP8Pct, accountId: 1, nowMs: INTRADAY_NOW_MS })
    const rtP8Pct = await checkP8DailyPnl(paperDb, riskCfg, deps, {
      tradeDate: '2026-12-22', previousSession: '2026-12-21', currentNav: 480000, netExternalFlow: 0,
    })
    assert.equal(rtP8Pct?.halt, true)
    assert.equal(p8PctState.p8.new_buy_halt, true)
    assert.equal(p8PctState.p8.trigger_kind, 'breach')
    assert.equal(p8PctState.p8.hit_abs, false)
    assert.equal(p8PctState.p8.hit_pct, true)
    assert.equal(p8PctState.overall.account_exposure_scale, 1)

    // ── 6) Intraday with NO today P9 row -> P8 & P9 return na, overall MUST NOT be ok (SPEC §3.4 / CR r2 F1)
    await rawPaperDb.prepare('DELETE FROM paper_intraday_nav_risk_v1').run()
    const { kv: kvNoP9 } = makeReadOnlyKv(baseKvEntries)
    const noP9State = await loadAccountRiskState({ paperDb, coreDb, kv: kvNoP9, accountId: 1, nowMs: INTRADAY_NOW_MS })
    assert.equal(noP9State.p9.status, 'na')
    assert.equal(noP9State.p9.trigger_kind, 'na')
    assert.equal(noP9State.p8.status, 'na')
    assert.equal(noP9State.p8.trigger_kind, 'na')
    assert.equal(noP9State.p8.basis, 'awaiting_session')
    assert.equal(noP9State.overall.status, 'na')

    // ── 7) Post-close with today snapshot -> P8 evaluates daily_snapshot ─────
    await insertSnapshots(rawPaperDb, [{ date: '2026-12-22', nav: 480000 }])
    const { kv: kvPostClose } = makeReadOnlyKv(baseKvEntries)
    const postCloseState = await loadAccountRiskState({ paperDb, coreDb, kv: kvPostClose, accountId: 1, nowMs: POST_CLOSE_NOW_MS })
    const rtP8Post = await checkP8DailyPnl(paperDb, riskCfg, deps, {
      tradeDate: '2026-12-22', previousSession: '2026-12-21', currentNav: 480000, netExternalFlow: 0,
    })
    assert.equal(postCloseState.cutoff_mode, 'post_close_or_off_session')
    assert.equal(postCloseState.p8.basis, 'daily_snapshot')
    assert.equal(postCloseState.p8.new_buy_halt, Boolean(rtP8Post?.halt))
    assert.equal(postCloseState.p8.hit_pct, true)
  } finally {
    await mf.dispose()
  }
})

test('read-failure isolation: breaking each layer individually -> fail_closed, scale unchanged, uncached; cooldown error never shown as empty ok', async () => {
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)

    // Baseline fixture: P1 is normal (1.0), P5 is triggered (0.50), P8/P9 ok -> baseline scale = 0.50
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1000000 },
      { date: '2026-12-18', nav: 1000000 },
      { date: '2026-12-21', nav: 990000 },
    ])
    await insertStopoutSells(rawPaperDb, [
      { symbol: '2330', entryDate: '2026-12-01', createdAt: '2026-12-14 02:00:00', entryPrice: 100, exitPrice: 92 },
      { symbol: '2454', entryDate: '2026-12-02', createdAt: '2026-12-15 02:00:00', entryPrice: 100, exitPrice: 91 },
      { symbol: '2317', entryDate: '2026-12-03', createdAt: '2026-12-16 02:00:00', entryPrice: 100, exitPrice: 93 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 995000, 992000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()

    const tradingCfg = makeTradingConfig()
    const riskCfg = makeRiskConfig()
    const coreDb = wrapReadOnlyDb(rawCoreDb)
    const baseEntries = {
      'trading:config': JSON.stringify(tradingCfg),
      'trading:risk_config': JSON.stringify(riskCfg),
    }

    // 1) Break P1 (drawdownHalt missing -> trading:risk_config fails validation)
    {
      const brokenRisk = makeRiskConfig({ drawdownHalt: undefined })
      const { kv } = makeReadOnlyKv({ ...baseEntries, 'trading:risk_config': JSON.stringify(brokenRisk) })
      const res = await loadAccountRiskState({ paperDb: wrapReadOnlyDb(rawPaperDb), coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.p1.trigger_kind, 'fail_closed')
      assert.equal(res.p1.new_buy_halt, true)
      assert.equal(res.p1.exposure_scale, null)
      assert.equal(res.overall.new_buy_halt, true)
      assert.deepEqual(res.overall.halt_layers, ['P1', 'P8', 'P9']) // board#688 Phase 3: a missing halt invalidates the whole trading:risk_config
      assert.equal(res.overall.account_exposure_scale, 0.5) // P5 scale preserved, P1 did not alter scale
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // 2a) Break P5 (DB error on paper_orders)
    {
      const { kv } = makeReadOnlyKv(baseEntries)
      const brokenP5Db = wrapReadOnlyDb(rawPaperDb, {
        onPrepare(sql) {
          if (sql.includes('FROM paper_orders')) throw new Error('p5_orders_db_down')
        },
      })
      const res = await loadAccountRiskState({ paperDb: brokenP5Db, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.p5.trigger_kind, 'fail_closed')
      assert.equal(res.p5.new_buy_halt, true)
      assert.equal(res.p5.exposure_scale, null)
      assert.deepEqual(res.overall.halt_layers, ['P5'])
      assert.equal(res.overall.account_exposure_scale, 1) // P1 is 1.0, P5 fail-closed does not change scale
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // 2b) Break P5 (rows.length === 1000 coverage limit, per SPEC §3.1)
    {
      const { kv } = makeReadOnlyKv(baseEntries)
      const fake1000Rows = Array.from({ length: 1000 }, (_, i) => ({
        id: i + 1, symbol: '2330', price: 90, shares: 1000, commission: 0, tax: 0,
        note: JSON.stringify({ entry_date: '2026-12-01', entry_price: 100, exit_reason: 'HardStop' }),
        created_at: '2026-12-16 02:00:00',
      }))
      const origPrepare = rawPaperDb.prepare.bind(rawPaperDb)
      const stub1000Db = {
        prepare(sql: string) {
          if (sql.includes('FROM paper_orders')) {
            const stmt = {
              bind() { return stmt },
              async all() { return { results: fake1000Rows } },
              async first() { return null },
            }
            return stmt as any
          }
          return origPrepare(sql)
        },
      } as unknown as D1Database
      const res = await loadAccountRiskState({ paperDb: stub1000Db, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.p5.trigger_kind, 'fail_closed')
      assert.match(res.p5.read_error ?? '', /p5_window_coverage_limit/)
      assert.equal(res.p5.exposure_scale, null)
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // 3) Break P8 (previous_session snapshot query fails)
    {
      const { kv } = makeReadOnlyKv(baseEntries)
      const brokenP8Db = wrapReadOnlyDb(rawPaperDb, {
        onPrepare(sql) {
          if (sql.includes('WHERE account_id=? AND date=?')) throw new Error('p8_snapshot_db_down')
        },
      })
      const res = await loadAccountRiskState({ paperDb: brokenP8Db, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.p8.trigger_kind, 'fail_closed')
      assert.equal(res.p8.new_buy_halt, true)
      assert.deepEqual(res.overall.halt_layers, ['P8'])
      assert.equal(res.overall.account_exposure_scale, 0.5) // P5 scale unchanged
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // 4) Break P9 (paper_intraday_nav_risk_v1 throws)
    {
      const { kv } = makeReadOnlyKv(baseEntries)
      const brokenP9Db = wrapReadOnlyDb(rawPaperDb, {
        onPrepare(sql) {
          if (sql.includes('paper_intraday_nav_risk_v1')) throw new Error('p9_table_down')
        },
      })
      const res = await loadAccountRiskState({ paperDb: brokenP9Db, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.p9.trigger_kind, 'fail_closed')
      assert.equal(res.p9.new_buy_halt, true)
      assert.equal(res.p9.de_risk_existing_positions, false)
      assert.equal(res.p9.target_exposure_pct, null)
      assert.deepEqual(res.overall.halt_layers, ['P9'])
      assert.equal(res.overall.account_exposure_scale, 0.5) // unchanged
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // 5) Break Cooldowns (kv.list throws) -> NEVER shown as empty ok
    {
      const { kv } = makeReadOnlyKv(baseEntries, {
        onList() { throw new Error('kv_list_outage') },
      })
      const res = await loadAccountRiskState({ paperDb: wrapReadOnlyDb(rawPaperDb), coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.cooldowns_state.status, 'error')
      assert.match(res.cooldowns_state.error ?? '', /kv_cooldown_read_failed/)
      assert.equal(res.overall.status, 'fail')
      assert.equal(res.overall.account_exposure_scale, 0.5) // unchanged
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // 6) Break stop_day_freeze (kv.get throws for freeze key)
    {
      const { kv } = makeReadOnlyKv(baseEntries, {
        onGet(key) {
          if (key.startsWith('paper:stop_day_freeze:')) throw new Error('kv_freeze_outage')
        },
      })
      const res = await loadAccountRiskState({ paperDb: wrapReadOnlyDb(rawPaperDb), coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assert.equal(res.stop_day_freeze.status, 'error')
      assert.match(res.stop_day_freeze.error ?? '', /kv_stop_day_freeze_read_failed/)
      assert.equal(res.overall.account_exposure_scale, 0.5) // unchanged
      assert.equal(isAccountRiskStateCacheable(res), false)
    }
  } finally {
    await mf.dispose()
  }
})

test('F1: trading:risk_config unavailable (KV throw & missing key) with prod trading:config -> P1/P8/P9 fail_closed, thresholds null, uncached, scale unchanged, P9 latch preserved', async () => {
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)

    // Baseline: P1 normal (1.0), P5 triggered (0.50) -> scale = 0.50
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1000000 },
      { date: '2026-12-18', nav: 1000000 },
      { date: '2026-12-21', nav: 990000 },
    ])
    await insertStopoutSells(rawPaperDb, [
      { symbol: '2330', entryDate: '2026-12-01', createdAt: '2026-12-14 02:00:00', entryPrice: 100, exitPrice: 92 },
      { symbol: '2454', entryDate: '2026-12-02', createdAt: '2026-12-15 02:00:00', entryPrice: 100, exitPrice: 91 },
      { symbol: '2317', entryDate: '2026-12-03', createdAt: '2026-12-16 02:00:00', entryPrice: 100, exitPrice: 93 },
    ])

    // Match prod after board#688 Phase 3: trading:config no longer carries circuit.drawdownHalt
    const prodTradingCfg = makeTradingConfig()
    const customRiskCfg = makeRiskConfig({
      dailyPnlLossLimit: -25000,
      dailyPnlLossLimitPct: -0.02,
      intradayDrawdownHalt: 0.04,
    })
    const paperDb = wrapReadOnlyDb(rawPaperDb)
    const coreDb = wrapReadOnlyDb(rawCoreDb)

    const assertRiskConfigUnavailableState = (
      res: Awaited<ReturnType<typeof loadAccountRiskState>>,
      expectLatched: boolean,
    ) => {
      assert.equal(res.p1.status, 'fail')
      assert.equal(res.p1.trigger_kind, 'fail_closed')
      assert.equal(res.p1.new_buy_halt, true)
      assert.equal(res.p1.read_error, 'risk_config_unavailable')
      assert.equal(res.p1.scale_start, null)
      assert.equal(res.p1.halt_threshold, null)
      assert.equal(res.p1.mdd_mult_floor, null)
      assert.equal(res.p1.exposure_scale, null)

      assert.equal(res.p8.status, 'fail')
      assert.equal(res.p8.trigger_kind, 'fail_closed')
      assert.equal(res.p8.new_buy_halt, true)
      assert.equal(res.p8.read_error, 'risk_config_unavailable')
      assert.equal(res.p8.limit_abs, null)
      assert.equal(res.p8.limit_pct, null)
      assert.equal(res.p8.pnl, null)
      assert.equal(res.p8.pnl_pct, null)

      assert.equal(res.p9.status, 'fail')
      assert.equal(res.p9.trigger_kind, 'fail_closed')
      assert.equal(res.p9.new_buy_halt, true)
      assert.equal(res.p9.read_error, 'risk_config_unavailable')
      assert.equal(res.p9.halt_threshold, null)
      assert.equal(res.p9.latched, expectLatched)
      assert.equal(res.p9.de_risk_existing_positions, expectLatched)
      assert.equal(res.p9.target_exposure_pct, expectLatched ? 0 : null)

      assert.equal(res.overall.status, 'fail')
      assert.equal(res.overall.new_buy_halt, true)
      assert.deepEqual(res.overall.halt_layers, ['P1', 'P8', 'P9'])
      assert.equal(res.overall.account_exposure_scale, 0.5) // P5 scale preserved, fail_closed does not alter scale
      assert.equal(res.overall.p9_target_exposure_pct, expectLatched ? 0 : null)
      assert.equal(res.overall.de_risk_existing_positions, expectLatched)
      assert.equal(isAccountRiskStateCacheable(res), false)
    }

    // (a) trading:risk_config KV get throws
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 995000, 992000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(
        {
          'trading:config': JSON.stringify(prodTradingCfg),
          'trading:risk_config': JSON.stringify(customRiskCfg),
        },
        {
          onGet(key) {
            if (key === 'trading:risk_config') throw new Error('kv_risk_config_outage')
          },
        },
      )
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assertRiskConfigUnavailableState(res, false)
    }

    // (a-latched) Same KV throw when today's P9 row is already latched -> latched & target_exposure_pct=0 MUST be preserved
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 995000, 940000, 1, '2026-12-22T02:40:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(
        {
          'trading:config': JSON.stringify(prodTradingCfg),
          'trading:risk_config': JSON.stringify(customRiskCfg),
        },
        {
          onGet(key) {
            if (key === 'trading:risk_config') throw new Error('kv_risk_config_outage')
          },
        },
      )
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assertRiskConfigUnavailableState(res, true)
      assert.equal(res.p9.peak_nav, 995000)
      assert.equal(res.p9.last_nav, 940000)
      assert.equal(res.p9.updated_at, '2026-12-22T02:40:00.000Z')
    }

    // (b) trading:risk_config key missing (null) with latched P9 row
    {
      const { kv } = makeReadOnlyKv({
        'trading:config': JSON.stringify(prodTradingCfg),
      })
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assertRiskConfigUnavailableState(res, true)
    }

    // (b-unlatched) trading:risk_config key missing (null) with unlatched P9 row
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 995000, 992000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv({
        'trading:config': JSON.stringify(prodTradingCfg),
      })
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
      assertRiskConfigUnavailableState(res, false)
    }
  } finally {
    await mf.dispose()
  }
})

test('S1: intraday cutoff excludes same-day snapshot (P1 as of yesterday close) and post-09:00 TW sells (P5)', async () => {
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)

    // Pre-open snapshots (up to 2026-12-21): drawdown 1% -> P1 normal (1.0)
    // Same-day snapshot (2026-12-22): drawdown 20% -> would halt P1 if intraday cutoff were removed!
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1000000 },
      { date: '2026-12-18', nav: 1000000 },
      { date: '2026-12-21', nav: 990000 },
      { date: '2026-12-22', nav: 800000 },
    ])

    // 2 stopouts before today's 09:00 TW open (01:00 UTC) -> below P5 min 3 (normal)
    // 1 stopout after 09:00 TW (01:30 UTC = 09:30 TW) -> would trigger P5 (3/3, scale 0.5) if intraday cutoff were removed!
    await insertStopoutSells(rawPaperDb, [
      { symbol: '2330', entryDate: '2026-12-01', createdAt: '2026-12-14 02:00:00', entryPrice: 100, exitPrice: 92 },
      { symbol: '2454', entryDate: '2026-12-02', createdAt: '2026-12-15 02:00:00', entryPrice: 100, exitPrice: 91 },
      { symbol: '2317', entryDate: '2026-12-18', createdAt: '2026-12-22 01:30:00', entryPrice: 100, exitPrice: 90 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 995000, 992000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()

    const { kv } = makeReadOnlyKv({
      'trading:config': JSON.stringify(makeTradingConfig()),
      'trading:risk_config': JSON.stringify(makeRiskConfig()),
    })
    const paperDb = wrapReadOnlyDb(rawPaperDb)
    const coreDb = wrapReadOnlyDb(rawCoreDb)

    // Intraday (10:42 TW): MUST exclude 2026-12-22 snapshot and post-09:00 TW sell
    const intradayRes = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
    assert.equal(intradayRes.cutoff_mode, 'intraday_before_open')
    assert.equal(intradayRes.p1.nav_date, '2026-12-21')
    assert.equal(intradayRes.p1.trigger_kind, 'none')
    assert.equal(intradayRes.p1.new_buy_halt, false)
    assert.equal(intradayRes.p1.exposure_scale, 1)
    assert.equal(intradayRes.p5.triggered, false)
    assert.equal(intradayRes.p5.losses, 2)
    assert.equal(intradayRes.p5.total, 2)
    assert.equal(intradayRes.p5.exposure_scale, 1)
    assert.equal(intradayRes.overall.new_buy_halt, false)
    assert.equal(intradayRes.overall.account_exposure_scale, 1)

    // Post-close (14:45 TW): includes both same-day snapshot and post-09:00 sell
    const postCloseRes = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: POST_CLOSE_NOW_MS })
    assert.equal(postCloseRes.cutoff_mode, 'post_close_or_off_session')
    assert.equal(postCloseRes.p1.nav_date, '2026-12-22')
    assert.equal(postCloseRes.p1.trigger_kind, 'breach')
    assert.equal(postCloseRes.p1.new_buy_halt, true)
    assert.equal(postCloseRes.p5.triggered, true)
    assert.equal(postCloseRes.p5.losses, 3)
    assert.equal(postCloseRes.p5.total, 3)
    assert.equal(postCloseRes.p5.exposure_scale, 0.5)
  } finally {
    await mf.dispose()
  }
})

test('HTTP route /api/paper/account-risk-state: memoryOnly cache (zero KV put), skips cache on read failure, enforces RBAC', async () => {
  resetWorkerReadCacheMemory()
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1000000 },
      { date: '2026-12-18', nav: 1000000 },
      { date: '2026-12-21', nav: 995000 },
    ])

    let listShouldFail = true
    let paperQueryCount = 0
    const paperDb = wrapReadOnlyDb(rawPaperDb, {
      onPrepare() { paperQueryCount += 1 },
    })
    const coreDb = wrapReadOnlyDb(rawCoreDb)
    const { kv } = makeReadOnlyKv(
      {
        'trading:config': JSON.stringify(makeTradingConfig()),
        'trading:risk_config': JSON.stringify(makeRiskConfig()),
      },
      {
        onList() {
          if (listShouldFail) throw new Error('temporary_kv_list_failure')
        },
      },
    )

    const env = {
      DB: coreDb,
      CORE_DB: coreDb,
      PAPER_DB: paperDb,
      MARKET_DB: coreDb,
      LEARNING_DB: coreDb,
      OPS_DB: coreDb,
      EXECUTION_DB: coreDb,
      RESEARCH_DB: coreDb,
      KV: kv,
      JWT_SECRET: 'test-secret-account-risk',
      STOCKVISION_AUTH_TOKEN: 'test-service-token-account-risk',
      ADMIN_EMAIL: 'wei@example.com',
      ENVIRONMENT: 'production',
      MULTI_D1_ACTIVE_DOMAINS: 'paper,core',
    } as any

    const exp = Math.floor(Date.now() / 1000) + 3600
    const userJwt = await signJWT({ sub: '2', email: 'user@example.com', name: 'User', role: 'user', exp }, env.JWT_SECRET)
    const headersService = { Authorization: `Bearer ${env.STOCKVISION_AUTH_TOKEN}` }

    // Role=user must get 403
    const userRes = await app.request('/api/paper/account-risk-state', {
      headers: { Authorization: `Bearer ${userJwt}` },
    }, env)
    assert.equal(userRes.status, 403)

    // 1st call fails cooldown list -> returns 200 with cooldowns_state.status='error' and MUST NOT cache
    const res1 = await app.request('/api/paper/account-risk-state', { headers: headersService }, env)
    assert.equal(res1.status, 200)
    assert.equal(res1.headers.get('Cache-Control'), 'no-store')
    const body1 = await res1.json() as any
    assert.equal(body1.cooldowns_state.status, 'error')
    const queriesAfter1 = paperQueryCount
    assert.ok(queriesAfter1 > 0)

    // 2nd call after KV recovers -> MUST execute fresh read (proving failed response was NOT cached)
    listShouldFail = false
    const res2 = await app.request('/api/paper/account-risk-state', { headers: headersService }, env)
    assert.equal(res2.status, 200)
    const body2 = await res2.json() as any
    assert.equal(body2.cooldowns_state.status, 'ok')
    const queriesAfter2 = paperQueryCount
    assert.ok(queriesAfter2 > queriesAfter1, 'failed read must not have been cached')

    // 3rd call within 60s -> served from memoryOnly cache (zero new DB queries, zero KV puts)
    const res3 = await app.request('/api/paper/account-risk-state', { headers: headersService }, env)
    assert.equal(res3.status, 200)
    assert.equal(paperQueryCount, queriesAfter2, 'healthy response must be cached in memory for 60s')
  } finally {
    resetWorkerReadCacheMemory()
    await mf.dispose()
  }
})

test('SQL EXPLAIN QUERY PLAN: every SQL query has 0 full-table SCAN and bounded rows_read', async () => {
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)

    // Seed 35 daily snapshots, 5 sell orders, 2 positions, 1 P9 row, 2 cooldowns
    const snaps = Array.from({ length: 35 }, (_, i) => {
      const d = new Date(Date.parse('2026-11-10T00:00:00Z') + i * 86400_000).toISOString().slice(0, 10)
      return { date: d, nav: 1000000 - i * 1000 }
    })
    snaps.push({ date: '2026-12-21', nav: 990000 })
    await insertSnapshots(rawPaperDb, snaps)
    await insertStopoutSells(rawPaperDb, [
      { symbol: '2330', entryDate: '2026-12-01', createdAt: '2026-12-14 02:00:00', entryPrice: 100, exitPrice: 92 },
      { symbol: '2454', entryDate: '2026-12-02', createdAt: '2026-12-15 02:00:00', entryPrice: 100, exitPrice: 91 },
      { symbol: '2317', entryDate: '2026-12-03', createdAt: '2026-12-16 02:00:00', entryPrice: 100, exitPrice: 93 },
    ])
    await rawPaperDb.prepare(
      "INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, entry_date) VALUES (1, '2330', '台積電', 1000, 100, '2026-12-18')",
    ).run()
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 995000, 992000, 0, '2026-12-22T02:40:00.000Z')",
    ).run()

    const paperQueries: Array<{ sql: string; binds: unknown[] }> = []
    const coreQueries: Array<{ sql: string; binds: unknown[] }> = []
    const paperDb = wrapReadOnlyDb(rawPaperDb, { recordedSql: paperQueries })
    const coreDb = wrapReadOnlyDb(rawCoreDb, { recordedSql: coreQueries })

    const exp = Math.floor(Date.parse('2026-12-28T15:15:00.000Z') / 1000)
    const { kv } = makeReadOnlyKv({
      'trading:config': JSON.stringify(makeTradingConfig()),
      'trading:risk_config': JSON.stringify(makeRiskConfig()),
      'paper:cooldown:2330': { value: JSON.stringify({ symbol: '2330', category: 'HardStop', days: 5, set_at: '2026-12-21T03:15:00.000Z' }), expiration: exp },
      'paper:cooldown:2454': { value: JSON.stringify({ symbol: '2454', category: 'InitStop', days: 3, set_at: '2026-12-21T05:05:00.000Z' }), expiration: exp },
    })

    // Intraday run
    await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_NOW_MS })
    // Post-close run (with today snapshot)
    await insertSnapshots(rawPaperDb, [{ date: '2026-12-22', nav: 985000 }])
    await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: POST_CLOSE_NOW_MS })

    assert.ok(paperQueries.length >= 5, `expected paper queries, got ${paperQueries.length}`)
    assert.ok(coreQueries.length >= 1, `expected core stock-name query, got ${coreQueries.length}`)

    const checkPlans = async (db: D1Database, queries: Array<{ sql: string; binds: unknown[] }>, label: string) => {
      const seen = new Set<string>()
      for (const q of queries) {
        const key = q.sql.replace(/\s+/g, ' ').trim()
        if (seen.has(key)) continue
        seen.add(key)
        const { results } = await db.prepare(`EXPLAIN QUERY PLAN ${q.sql}`).bind(...q.binds).all<{ detail: string }>()
        const details = (results ?? []).map((r) => String(r.detail))
        // Allow only SQLite's 1-row scalar CTE `bounds` (`SCAN CONSTANT ROW` / `SCAN b`); forbid ANY table SCAN.
        const scans = details.filter((d) => /\bSCAN\b/i.test(d) && !/^SCAN (CONSTANT ROW|b)$/i.test(d.trim()))
        assert.deepEqual(scans, [], `${label} query has table SCAN:\nSQL: ${key}\nPLAN:\n${details.join('\n')}`)
      }
    }

    await checkPlans(rawPaperDb, paperQueries, 'paperDb')
    await checkPlans(rawCoreDb, coreQueries, 'coreDb')
  } finally {
    await mf.dispose()
  }
})

test('CR r2 F1 & S3: stale/missing P8 & P9 valuation, preserved P9 latch & P8 halt, post-close vs 13:30 TW, P1 < 3 snapshots, and P1 expected_nav_date', async () => {
  const mf = createLocalBindings({ d1Databases: ['PAPER', 'CORE'] })
  try {
    const rawPaperDb = await mf.getD1Database('PAPER') as unknown as D1Database
    const rawCoreDb = await mf.getD1Database('CORE') as unknown as D1Database
    await seedSchemas(rawPaperDb, rawCoreDb)

    const baseKvEntries = {
      'trading:config': JSON.stringify(makeTradingConfig()),
      'trading:risk_config': JSON.stringify(makeRiskConfig()),
    }
    const paperDb = wrapReadOnlyDb(rawPaperDb)
    const coreDb = wrapReadOnlyDb(rawCoreDb)

    // 2026-12-22 12:50 TW (intraday) and 14:30 TW (post-close)
    const INTRADAY_1250_MS = Date.parse('2026-12-22T04:50:00.000Z')
    const POST_CLOSE_1430_MS = Date.parse('2026-12-22T06:30:00.000Z')

    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-17', nav: 1000000 },
      { date: '2026-12-18', nav: 1000000 },
      { date: '2026-12-21', nav: 1000000 },
    ])

    // (1) Intraday missing P9 row -> P8 & P9 na, overall !== 'ok'
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p1.status, 'ok')
      assert.equal(res.p5.status, 'ok')
      assert.equal(res.p8.status, 'na')
      assert.equal(res.p8.reason_code, 'p8_awaiting_session')
      assert.equal(res.p9.status, 'na')
      assert.equal(res.p9.reason_code, 'p9_awaiting_session')
      assert.equal(res.overall.status, 'na')
      assert.notEqual(res.overall.status, 'ok')
    }

    // (2a) Intraday stale P9 row (updated_at = 09:05 TW ISO Z, now = 12:50 TW) -> p8_nav_stale / p9_nav_stale, numbers & updated_at preserved, overall !== 'ok'
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22T01:05:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p8.status, 'na')
      assert.equal(res.p8.trigger_kind, 'na')
      assert.equal(res.p8.reason_code, 'p8_nav_stale')
      assert.equal(res.p8.pnl, -2000)
      assert.equal(res.p8.updated_at, '2026-12-22T01:05:00.000Z')
      assert.equal(res.p9.status, 'na')
      assert.equal(res.p9.trigger_kind, 'na')
      assert.equal(res.p9.reason_code, 'p9_nav_stale')
      assert.equal(res.p9.updated_at, '2026-12-22T01:05:00.000Z')
      assert.equal(res.p9.last_nav, 998000)
      assert.equal(res.overall.status, 'na')
      assert.notEqual(res.overall.status, 'ok')
    }

    // (2b) SQLite UTC space-separated timestamp ('2026-12-22 01:05:00' = 09:05 TW) parsed identically as stale
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22 01:05:00')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p8.reason_code, 'p8_nav_stale')
      assert.equal(res.p9.reason_code, 'p9_nav_stale')
      assert.equal(res.overall.status, 'na')
    }

    // (2c) Already-triggered P8 halt while P9 row is stale -> P8 MUST remain halt/fail (NEVER revert to ok or na)
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1000000, 965000, 0, '2026-12-22T01:05:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p8.status, 'fail')
      assert.equal(res.p8.trigger_kind, 'breach')
      assert.equal(res.p8.new_buy_halt, true)
      assert.equal(res.p8.reason_code, 'p8_daily_pnl_halt')
      assert.equal(res.p9.status, 'na')
      assert.equal(res.p9.reason_code, 'p9_nav_stale')
      assert.equal(res.overall.status, 'fail')
      assert.equal(res.overall.new_buy_halt, true)
      assert.deepEqual(res.overall.halt_layers, ['P8'])
    }

    // (3) Intraday stale P9 row that is ALREADY latched -> P9 MUST stay latched with target_exposure_pct = 0
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1000000, 945000, 1, '2026-12-22T01:05:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p9.status, 'fail')
      assert.equal(res.p9.trigger_kind, 'breach')
      assert.equal(res.p9.latched, true)
      assert.equal(res.p9.new_buy_halt, true)
      assert.equal(res.p9.de_risk_existing_positions, true)
      assert.equal(res.p9.target_exposure_pct, 0)
      assert.equal(res.p9.reason_code, 'p9_intraday_drawdown_halt')
      assert.equal(res.overall.status, 'fail')
      assert.equal(res.overall.p9_target_exposure_pct, 0)
      assert.equal(res.overall.de_risk_existing_positions, true)
      assert.ok(res.overall.halt_layers.includes('P9'))
    }

    // (4) Post-close (14:30 TW, with today's closing snapshot): compare against 13:30 TW, NOT now
    await insertSnapshots(rawPaperDb, [{ date: '2026-12-22', nav: 998000 }])

    // (4a) P9 row stopped at 09:05 TW -> gap vs 13:30 TW is 265m > 5m -> stale p9_nav_stale, overall !== 'ok'
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22T01:05:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: POST_CLOSE_1430_MS })
      assert.equal(res.cutoff_mode, 'post_close_or_off_session')
      assert.equal(res.p8.basis, 'daily_snapshot')
      assert.equal(res.p8.status, 'ok')
      assert.equal(res.p9.status, 'na')
      assert.equal(res.p9.reason_code, 'p9_nav_stale')
      assert.equal(res.p9.updated_at, '2026-12-22T01:05:00.000Z')
      assert.equal(res.overall.status, 'na')
      assert.notEqual(res.overall.status, 'ok')
    }

    // (4b) Positive control: P9 row at 13:28 TW (2m before 13:30 TW) -> fresh ok post-close!
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22T05:28:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: POST_CLOSE_1430_MS })
      assert.equal(res.p9.status, 'ok')
      assert.equal(res.p9.reason_code, 'p9_ok')
      assert.equal(res.p8.status, 'ok')
      assert.equal(res.overall.status, 'ok')
    }

    // (4c) Exact boundary vs 13:30 TW: 13:24 TW (6m) is stale, 13:25 TW (5m) is fresh
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22T05:24:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: POST_CLOSE_1430_MS })
      assert.equal(res.p9.reason_code, 'p9_nav_stale')
      assert.equal(res.overall.status, 'na')
    }
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22T05:25:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: POST_CLOSE_1430_MS })
      assert.equal(res.p9.reason_code, 'p9_ok')
      assert.equal(res.overall.status, 'ok')
    }

    // (5) P1 < 3 snapshots -> p1 is na, overall !== 'ok' even when P5/P8/P9 are ok
    await rawPaperDb.prepare('DELETE FROM paper_daily_snapshots').run()
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-18', nav: 1000000 },
      { date: '2026-12-21', nav: 1000000 },
    ])
    await rawPaperDb.prepare(
      "INSERT OR REPLACE INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (1, '2026-12-22', 1005000, 998000, 0, '2026-12-22T04:48:00.000Z')",
    ).run()
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p1.status, 'na')
      assert.equal(res.p1.reason_code, 'p1_insufficient_snapshots')
      assert.equal(res.p5.status, 'ok')
      assert.equal(res.p8.status, 'ok')
      assert.equal(res.p9.status, 'ok')
      assert.equal(res.overall.status, 'na')
      assert.notEqual(res.overall.status, 'ok')
    }

    // (6) S3: when yesterday's snapshot (2026-12-21) is missing, P1 nav_date is 2026-12-18 while expected_nav_date is 2026-12-21
    await rawPaperDb.prepare('DELETE FROM paper_daily_snapshots').run()
    await insertSnapshots(rawPaperDb, [
      { date: '2026-12-16', nav: 1000000 },
      { date: '2026-12-17', nav: 1000000 },
      { date: '2026-12-18', nav: 995000 },
    ])
    {
      const { kv } = makeReadOnlyKv(baseKvEntries)
      const res = await loadAccountRiskState({ paperDb, coreDb, kv, accountId: 1, nowMs: INTRADAY_1250_MS })
      assert.equal(res.p1.nav_date, '2026-12-18')
      assert.equal(res.p1.expected_nav_date, '2026-12-21')
    }
  } finally {
    await mf.dispose()
  }
})
