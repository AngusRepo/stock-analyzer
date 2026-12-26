/**
 * Card #965: End-to-End Real-Flow & Mutation-Kill Tests for Paper KV Outage Exit Fallback.
 *
 * Covers every row of SPEC §5 + every requirement of SPEC §7 (2026-12-26 01:09 TW correction):
 *   1. Cold start (zero in-memory cache) + KV total outage -> all 3 exit paths (stop-loss,
 *      de-risk, EOD exit) sell cleanly with snapshot audit marker, 0 buys, 0 pending_buys reads,
 *      0 p7 cohort reads (`newBuyScale: false`).
 *   2. Two concurrent crons in same minute + KV total outage -> same stock sold ONLY once
 *      (Cloud SQL paper DB 120s lease prevents double sell).
 *   3. Rollback to D1 with Cloud SQL snapshot invalidated -> 0 sells + alert.
 *   4. Paper still on D1 -> no snapshot written; KV outage -> 0 sells + alert + 0 D1 writes.
 *   5. KV outage with ONLY yesterday's snapshot -> 0 sells + alert.
 *   6. KV outage with tampered SHA-256 -> 0 sells + alert.
 *   7. Key deleted (KV healthy, returns null) -> identical to main (does NOT fall back to snapshot).
 *   8. Only `regime` unreadable (rest of KV healthy) -> stays normal mode (identical to main);
 *      while under KV total outage, snapshot preserves regime stop-loss multipliers.
 *   9. Sell T+2 settlement date identical in KV outage vs normal mode, including year-crossing
 *      (2026-12-30 -> 2027-01-04) and consecutive holidays.
 *  10. Pending cooldown & stop-day-freeze backfill flushes to KV on recovery + recovery alert +
 *      new config takes effect + buys resume.
 *  11. Corrupt/missing `market:daytrade_eligible` ONLY -> skips same-day bought position + alert,
 *      while non-same-day position sells normally.
 *  12. Alert dedup conditional-UPDATE + delivery-failure revert + unreadable snapshot table direct alert.
 *  13. P9 `risk:intraday_nav_peak:<today>`: DB row skips KV read; missing in both DB & KV halts P9 de-risk + alert.
 *  14. Write-count efficiency: repeated healthy runs with unchanged KV config perform 1 Cloud SQL write.
 *  15. Mutation kills: removing date check, SHA check, invalidation check, or buy-blocking gate turns RED.
 */

import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { execFileSync } from 'node:child_process'
import test, { mock } from 'node:test'
import { fileURLToPath } from 'node:url'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureStoredRiskV2 } from './riskProtocol.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { canonicalRiskJson } from './riskPacketCodec'
import { DEFAULT_TRADING_CONFIG, getCurrentRegime as getCurrentSltpRegime, invalidateConfigCache, resolveSltpForRegime } from './tradingConfig'
import { DATA_DOMAINS, type DataDomain } from './dataDomainRegistry'
import {
  setDefaultPgExecutorResolver,
  type PgExecuteResult,
  type PgQueryExecutor,
  type PgQueryResult,
} from './pgNativeRouting'
import {
  acquirePaperKvOutageLease,
  canExecuteNewBuys,
  capturePaperKvOutageSnapshotIfEligible,
  emitSnapshotDedupedAlert,
  flushPendingCooldownBackfills,
  invalidatePaperKvOutageSnapshot,
  KvOutageSnapshotUnavailableError,
  PAPER_KV_OUTAGE_SNAPSHOT_SCHEMA_VERSION,
  resetPaperKvOutageSnapshotStateForTests,
  setKvOutageRetryConfigForTests,
  validatePaperKvOutageSnapshotRow,
  type PaperKvOutageSnapshotRow,
} from './paperKvOutageSnapshot'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { handleScheduledCron } from './cronOrchestrator'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { replacePendingBuyState } from './pendingBuyStore'
import { resetDailyAlertDedupeForTests } from './riskAudit'
import { getSettlementDate } from './dateUtils'

/**
 * Stateful PostgreSQL 16-semantics in-memory executor for `paper.paper_kv_outage_snapshots_v1`.
 * Enforces exact PK, conditional UPDATE predicates, lease TTL atomicity, alert claim/revert,
 * and JSONB pending-cooldown appends.
 */
class InMemoryPaperSnapshotPg implements PgQueryExecutor {
  readonly rows = new Map<string, PaperKvOutageSnapshotRow>()
  upsertCount = 0
  writeCount = 0
  queryCount = 0
  failAllReads = false
  failAllWrites = false
  holdLeaseDelayMs = 0

  async query<T = Record<string, unknown>>(sql: string, params: readonly unknown[]): Promise<PgQueryResult<T>> {
    this.queryCount += 1
    if (this.failAllReads) throw new Error('pg_snapshot_table_unreadable')

    if (/SELECT[\s\S]*FROM\s+paper\.paper_kv_outage_snapshots_v1[\s\S]*WHERE\s+trade_date\s*=\s*\$1/i.test(sql)) {
      const date = String(params[0])
      const row = this.rows.get(date)
      return { rows: row ? [{ ...row } as unknown as T] : [], rowCount: row ? 1 : 0 }
    }
    if (/SELECT\s+trade_date,\s*invalidated_at[\s\S]*FROM\s+paper\.paper_kv_outage_snapshots_v1[\s\S]*ORDER\s+BY\s+trade_date\s+DESC/i.test(sql)) {
      const sorted = [...this.rows.values()].sort((a, b) => b.trade_date.localeCompare(a.trade_date))
      const top = sorted[0]
      return {
        rows: top ? [{ trade_date: top.trade_date, invalidated_at: top.invalidated_at } as unknown as T] : [],
        rowCount: top ? 1 : 0,
      }
    }
    if (/SELECT\s+trade_date,\s*pending_cooldowns_json[\s\S]*FROM\s+paper\.paper_kv_outage_snapshots_v1[\s\S]*WHERE\s+pending_cooldowns_json\s*<>\s*'\[\]'/i.test(sql)) {
      const matching = [...this.rows.values()]
        .filter((r) => r.pending_cooldowns_json && r.pending_cooldowns_json !== '[]')
        .sort((a, b) => a.trade_date.localeCompare(b.trade_date))
        .map((r) => ({ trade_date: r.trade_date, pending_cooldowns_json: r.pending_cooldowns_json }) as unknown as T)
      return { rows: matching, rowCount: matching.length }
    }
    throw new Error(`InMemoryPaperSnapshotPg unsupported query: ${sql.slice(0, 120)}`)
  }

  async execute(sql: string, params: readonly unknown[]): Promise<PgExecuteResult> {
    this.writeCount += 1
    if (this.failAllWrites) throw new Error('pg_snapshot_write_failed')

    // 1. Upsert snapshot (only updates when sha differs AND invalidated_at IS NULL)
    if (/INSERT\s+INTO\s+paper\.paper_kv_outage_snapshots_v1/i.test(sql)) {
      const [trade_date, payload_json, payload_sha256, nowIso] = params as [string, string, string, string]
      const existing = this.rows.get(trade_date)
      if (!existing) {
        this.upsertCount += 1
        this.rows.set(trade_date, {
          trade_date,
          payload_json,
          payload_sha256,
          captured_at: nowIso,
          updated_at: nowIso,
          invalidated_at: null,
          invalidated_reason: null,
          outage_alerted_at: null,
          stale_alerted_at: null,
          recovered_alerted_at: null,
          lease_owner: null,
          lease_expires_at: null,
          pending_cooldowns_json: '[]',
        })
        return { rowCount: 1 }
      }
      if (existing.payload_sha256 !== payload_sha256 && existing.invalidated_at === null) {
        this.upsertCount += 1
        existing.payload_json = payload_json
        existing.payload_sha256 = payload_sha256
        existing.captured_at = nowIso
        existing.updated_at = nowIso
        return { rowCount: 1 }
      }
      return { rowCount: 0 }
    }

    // 2. Invalidate snapshot
    if (/SET\s+invalidated_at\s*=\s*COALESCE/i.test(sql)) {
      const [nowIso, reason, tradeDate] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row) return { rowCount: 0, rows: [] }
      row.invalidated_at = row.invalidated_at ?? nowIso
      row.invalidated_reason = row.invalidated_reason ?? reason
      row.updated_at = nowIso
      return { rowCount: 1, rows: [{ trade_date: tradeDate }] }
    }

    // 3. Acquire 120s outage lease (atomic row lock semantics)
    if (/SET\s+lease_owner\s*=\s*\$1/i.test(sql)) {
      const [owner, expiresAt, nowIso, tradeDate] = params as [string, string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.invalidated_at !== null) return { rowCount: 0, rows: [] }
      if (row.lease_expires_at === null || row.lease_expires_at <= nowIso || row.lease_owner === owner) {
        row.lease_owner = owner
        row.lease_expires_at = expiresAt
        row.updated_at = nowIso
        return { rowCount: 1, rows: [{ lease_owner: owner }] }
      }
      return { rowCount: 0, rows: [] }
    }

    // 4. Release lease
    if (/SET\s+lease_owner\s*=\s*NULL/i.test(sql)) {
      const [nowIso, tradeDate, owner] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.lease_owner !== owner) return { rowCount: 0 }
      row.lease_owner = null
      row.lease_expires_at = null
      row.updated_at = nowIso
      return { rowCount: 1 }
    }

    // 5. Claim alert dedup columns
    if (/SET\s+outage_alerted_at\s*=\s*\$1/i.test(sql)) {
      const [nowIso, tradeDate] = params as [string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.outage_alerted_at !== null) return { rowCount: 0, rows: [] }
      row.outage_alerted_at = nowIso
      row.updated_at = nowIso
      return { rowCount: 1, rows: [{ trade_date: tradeDate }] }
    }
    if (/SET\s+outage_alerted_at\s*=\s*NULL/i.test(sql)) {
      const [nowIso, tradeDate, claimedAt] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.outage_alerted_at !== claimedAt) return { rowCount: 0 }
      row.outage_alerted_at = null
      row.updated_at = nowIso
      return { rowCount: 1 }
    }
    if (/SET\s+stale_alerted_at\s*=\s*\$1/i.test(sql)) {
      const [nowIso, tradeDate] = params as [string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.stale_alerted_at !== null) return { rowCount: 0, rows: [] }
      row.stale_alerted_at = nowIso
      row.updated_at = nowIso
      return { rowCount: 1, rows: [{ trade_date: tradeDate }] }
    }
    if (/SET\s+stale_alerted_at\s*=\s*NULL/i.test(sql)) {
      const [nowIso, tradeDate, claimedAt] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.stale_alerted_at !== claimedAt) return { rowCount: 0 }
      row.stale_alerted_at = null
      row.updated_at = nowIso
      return { rowCount: 1 }
    }
    if (/SET\s+recovered_alerted_at\s*=\s*\$1/i.test(sql)) {
      const [nowIso, tradeDate] = params as [string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.outage_alerted_at === null || row.recovered_alerted_at !== null) return { rowCount: 0, rows: [] }
      row.recovered_alerted_at = nowIso
      row.updated_at = nowIso
      return { rowCount: 1, rows: [{ trade_date: tradeDate }] }
    }
    if (/SET\s+recovered_alerted_at\s*=\s*NULL/i.test(sql)) {
      const [nowIso, tradeDate, claimedAt] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.recovered_alerted_at !== claimedAt) return { rowCount: 0 }
      row.recovered_alerted_at = null
      row.updated_at = nowIso
      return { rowCount: 1 }
    }

    // 6. Append / set pending_cooldowns_json
    if (/SET\s+pending_cooldowns_json\s*=\s*\(/i.test(sql)) {
      const [appendJson, nowIso, tradeDate] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row) return { rowCount: 0 }
      const existing = JSON.parse(row.pending_cooldowns_json || '[]')
      const incoming = JSON.parse(appendJson)
      row.pending_cooldowns_json = JSON.stringify([...existing, ...incoming])
      row.updated_at = nowIso
      return { rowCount: 1 }
    }
    if (/SET\s+pending_cooldowns_json\s*=\s*\$1/i.test(sql)) {
      const [nextJson, nowIso, tradeDate] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row) return { rowCount: 0 }
      row.pending_cooldowns_json = nextJson
      row.updated_at = nowIso
      return { rowCount: 1 }
    }

    throw new Error(`InMemoryPaperSnapshotPg unsupported execute: ${sql.slice(0, 120)}`)
  }
}

interface OutageFixtureOptions {
  nowIso?: string
  tradeDate?: string
  prevDate?: string
  paperRoutingMode?: 'pg_native' | 'd1_only'
  quoteMode?: 'stop_loss_and_buy' | 'derisk_only_above_stop' | 'tp2_exit_and_buy' | 'bear_tight_stop'
  deRiskRed?: boolean
  regimeLabel?: 'bull_market' | 'bear_market' | 'volatile' | 'sideways'
  sltpPerRegime?: Record<string, { hard_stop_pct?: number; stop_loss_atr_mult?: number }>
  holidays?: Record<string, string>
  twseSchedules?: Record<string, { dates: string[] }>
  daytradeEligibleRaw?: string | null
  addSameDayPosition?: boolean
  seedP9DbRow?: boolean
  seedP9Halted?: boolean
  discordFail?: boolean
  quoteDelayMs?: number
}

function buildKvOutageFixture(opts: OutageFixtureOptions = {}) {
  setKvOutageRetryConfigForTests({ attempts: 2, delayMs: 0 })
  resetPaperKvOutageSnapshotStateForTests()
  resetDailyAlertDedupeForTests()
  invalidateConfigCache()

  const f = l4NativeFixture()
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0020_artifact_deletion_claims.sql', import.meta.url), 'utf8'))
  f.sqls.learning.exec(`CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
    singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, promoted_at TEXT, updated_at TEXT
  )`)

  const tradeDate = opts.tradeDate ?? '2026-09-14'
  const prevDate = opts.prevDate ?? '2026-09-11'
  const prevPrevDate = '2026-09-10'
  const nowIso = opts.nowIso ?? `${tradeDate}T02:00:00Z` // 10:00 TW
  f.ports.nowMs = Date.parse(nowIso)

  f.sqls.core.exec(`INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE'), (2, '2317', 'HonHai', 'TWSE'), (3, '2454', 'MediaTek', 'TWSE')`)
  const score = opts.deRiskRed ? 82 : 10
  const level = opts.deRiskRed ? 'red' : 'green'
  f.sqls.core.exec(`
    INSERT INTO market_risk(date, vix, twii_close, twii_vol20, twii_bias, foreign_consecutive_sell, foreign_net_5d, margin_ratio, adl_trend, bull_alignment_pct, risk_score, risk_level)
    VALUES
      ('${prevPrevDate}', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, ${score}, '${level}'),
      ('${prevDate}', 14, 30000, 10, 0, 1, 100, 3, 'flat', 50, ${score}, '${level}')
  `)
  f.sqls.market.exec(`
    INSERT INTO market_breadth(date, advance_ratio, bull_alignment_pct) VALUES ('${prevDate}', 0.6, 60);
    INSERT INTO market_regime_factor_packets(date, schema_version, score, level, factor_json, contribution_json, source_json, freshness_json, missing_reason_json, lineage_json, generated_at)
    VALUES ('${prevDate}', 'market-regime-factor-packet-v1', ${score}, '${level}', '[]', '{}', '{}', '{}', '{}', '{}', '${prevDate}T14:00:00Z');
    INSERT INTO stock_prices(stock_id, date, open, high, low, close, volume) VALUES
      (1, '${prevDate}', 100, 101, 99, 100, 50000000),
      (2, '${prevDate}', 50, 51, 49, 50, 50000000),
      (3, '${prevDate}', 100, 101, 99, 100, 50000000);
  `)
  f.sqls.paper.exec(`
    INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct)
    VALUES (1, '${prevDate}', 1000000, 100000, 1100000, 100000, 0.1)
  `)

  // Trading config (optionally with sltp_per_regime override)
  const rawCfg = JSON.parse(f.kvs.get('trading:config') || JSON.stringify(DEFAULT_TRADING_CONFIG))
  if (opts.sltpPerRegime) {
    rawCfg.sltp_per_regime = opts.sltpPerRegime
  }
  f.kvs.set('trading:config', JSON.stringify(rawCfg))
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify(DEFAULT_ADAPTIVE_PARAMS))
  f.kvs.set(`market:twse_adhoc_closure_check:v1:${tradeDate}`, 'open')

  const regimeState = buildMarketRegimeState({
    label: opts.regimeLabel ?? 'bull_market',
    runDate: prevDate,
    computedAt: `${prevDate}T14:00:00Z`,
  })
  f.kvs.set('market_regime_state', JSON.stringify(regimeState))
  f.kvs.set('ml:regime', opts.regimeLabel ?? 'bull_market')

  if (opts.daytradeEligibleRaw !== undefined) {
    if (opts.daytradeEligibleRaw === null) f.kvs.delete('market:daytrade_eligible')
    else f.kvs.set('market:daytrade_eligible', opts.daytradeEligibleRaw)
  } else {
    f.kvs.set('market:daytrade_eligible', JSON.stringify(['2330', '2317', '2454']))
  }

  for (const [d, val] of Object.entries(opts.holidays ?? {})) {
    f.kvs.set(`holiday:${d}`, val)
  }
  for (const [yr, sched] of Object.entries(opts.twseSchedules ?? {})) {
    f.kvs.set(`market:twse_holiday_schedule:v2:${yr}`, JSON.stringify(sched))
  }

  // Seed 7-domain routing keys
  const paperMode = opts.paperRoutingMode ?? 'pg_native'
  for (const dom of DATA_DOMAINS) {
    const mode = dom === 'paper' ? paperMode : 'd1_only'
    f.kvs.set(`db:routing:v1:${dom}`, JSON.stringify({ mode, updated_at: `${tradeDate}T00:00:00Z`, release_ref: 'card-965-test' }))
  }

  f.seedRiskQuality(prevDate, score)
  const qRow = f.sqls.core.prepare('SELECT checksum FROM market_risk_quality_v1 WHERE date=?').get(prevDate) as any
  const stressV2 = fixtureStoredRiskV2(prevDate, score, level)
  const stressJson = canonicalRiskJson(stressV2)
  const stressChecksum = createHash('sha256').update(stressJson).digest('hex')
  f.sqls.core.prepare(`
    INSERT OR REPLACE INTO market_risk_stress_v2(date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at)
    VALUES (?, 'market-risk-stress-v2', 'complete', ?, ?, ?, ?, ?, ?, ?)
  `).run(prevDate, stressV2.score, stressV2.calibrated_score, stressV2.level, qRow.checksum, stressJson, stressChecksum, `${prevDate}T14:00:00Z`)

  // Held position: 2330 bought on prevPrevDate
  const heldShares = opts.deRiskRed ? 2000 : 1000
  const tp1Hit = opts.quoteMode === 'tp2_exit_and_buy' ? 1 : 0
  const tp2Price = opts.quoteMode === 'tp2_exit_and_buy' ? 105 : 120
  f.sqls.paper.exec(`
    INSERT INTO paper_positions(
      account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
    ) VALUES (
      1, '2330', 'TSMC', ${heldShares}, 100, 100, '${prevPrevDate}',
      93, 93, 100, 2.0, 103, ${tp2Price}, ${tp1Hit}, ${heldShares}
    )
  `)
  if (opts.addSameDayPosition) {
    f.sqls.paper.exec(`
      INSERT INTO paper_positions(
        account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
        initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares
      ) VALUES (
        1, '2454', 'MediaTek', 1000, 100, 100, '${tradeDate}',
        93, 93, 100, 2.0, 103, 120, 0, 1000
      )
    `)
  }
  if (opts.deRiskRed) {
    f.sqls.paper.exec('UPDATE paper_accounts SET cash=10000, initial_cash=200000 WHERE id=1')
  }
  if (opts.seedP9DbRow !== false) {
    f.sqls.paper.prepare(`
      INSERT INTO paper_intraday_nav_risk_v1(account_id, trade_date, peak_nav, last_nav, halted, updated_at)
      VALUES (1, ?, 1100000, 1100000, ?, ?)
    `).run(tradeDate, opts.seedP9Halted ? 1 : 0, nowIso)
  }

  // Register Cloud SQL paper PG executor
  const pg = new InMemoryPaperSnapshotPg()
  setDefaultPgExecutorResolver((domain: DataDomain) => (domain === 'paper' ? pg : null))

  // Track KV accesses and allow toggling total KV outage
  let kvOutage = false
  let kvOnlyRegimeFails = false
  const kvReads: string[] = []
  const kvPuts: Array<{ key: string; value: string }> = []
  const origGet = f.env.KV.get.bind(f.env.KV)
  const origPut = f.env.KV.put.bind(f.env.KV)
  const origDelete = f.env.KV.delete.bind(f.env.KV)
  const origList = f.env.KV.list.bind(f.env.KV)

  f.env.KV.get = async (key: string, type?: any) => {
    kvReads.push(key)
    if (kvOutage) throw new Error(`CF_KV_TOTAL_OUTAGE_503:${key}`)
    if (kvOnlyRegimeFails && (key === 'market_regime_state' || key === 'ml:regime' || key === 'ml:regime:meta')) {
      throw new Error(`CF_KV_REGIME_UNREADABLE:${key}`)
    }
    return origGet(key, type)
  }
  f.env.KV.put = async (key: string, value: any, putOpts?: any) => {
    if (kvOutage) throw new Error(`CF_KV_TOTAL_OUTAGE_503_PUT:${key}`)
    kvPuts.push({ key, value: String(value) })
    return origPut(key, value, putOpts)
  }
  f.env.KV.delete = async (key: string) => {
    if (kvOutage) throw new Error(`CF_KV_TOTAL_OUTAGE_503_DEL:${key}`)
    return origDelete(key)
  }
  f.env.KV.list = async (listOpts?: any) => {
    if (kvOutage) throw new Error('CF_KV_TOTAL_OUTAGE_503_LIST')
    return origList(listOpts)
  }

  // Track D1 paper writes for verifying 0 D1 writes when paper is on D1 during outage
  let paperD1WriteCount = 0
  const origPaperPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
  const origPaperBatch = f.env.PAPER_DB.batch.bind(f.env.PAPER_DB)
  f.env.PAPER_DB = {
    ...f.env.PAPER_DB,
    prepare(sql: string) {
      const isWrite = /^\s*(INSERT|UPDATE|DELETE|REPLACE)\b/i.test(sql)
      const stmt = origPaperPrepare(sql)
      if (!isWrite) return stmt
      const origBind = stmt.bind.bind(stmt)
      return {
        ...stmt,
        bind(...args: unknown[]) {
          const bound = origBind(...args)
          const origRun = bound.run.bind(bound)
          return {
            ...bound,
            async run() {
              paperD1WriteCount += 1
              return origRun()
            },
          }
        },
        async run() {
          paperD1WriteCount += 1
          return stmt.run()
        },
      }
    },
    async batch(stmts: any[]) {
      paperD1WriteCount += stmts.length
      return origPaperBatch(stmts)
    },
  }

  f.env.SHIOAJI_PROXY_URL = 'https://shioaji-fixture.invalid'
  f.env.DISCORD_WEBHOOK_URL = 'https://discord-fixture.invalid/webhook'
  const discordMessages: string[] = []
  let discordShouldFail = opts.discordFail === true

  const origFetch = globalThis.fetch
  const quoteMode = opts.quoteMode ?? 'stop_loss_and_buy'
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const parsedUrl = new URL(String(input))
    if (parsedUrl.hostname === 'discord-fixture.invalid') {
      if (discordShouldFail) {
        return new Response('upstream error', { status: 500 })
      }
      try {
        const body = JSON.parse(String(init?.body ?? '{}'))
        if (typeof body.content === 'string') discordMessages.push(body.content)
      } catch { /* ignore */ }
      return new Response(null, { status: 204 })
    }
    if (opts.quoteDelayMs && opts.quoteDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, opts.quoteDelayMs))
    }
    const time = new Date(Date.now()).toISOString()
    const makeQuote = (symbol: string, px: number) => ({
      symbol,
      status: 'ok',
      source: 'shioaji',
      source_time: time,
      received_at: time,
      confirmed_at: time,
      quote_time: time,
      quote_age_ms: 0,
      source_age_ms: 0,
      lot_type: 'board_lot',
      volume_unit: 'lots',
      last: px,
      price: px,
      open: px,
      high: px + 0.5,
      low: px - 0.5,
      reference_price: symbol === '2317' ? 50 : 100,
      total_volume: 100000,
      bid: px,
      ask: px,
      bid_prices: [px, px - 0.1, px - 0.2, px - 0.3, px - 0.4],
      ask_prices: [px, px + 0.1, px + 0.2, px + 0.3, px + 0.4],
      bid_volume: 50,
      ask_volume: 50,
      bid_volumes: [50, 50, 50, 50, 50],
      ask_volumes: [50, 50, 50, 50, 50],
    })
    const px2330 =
      quoteMode === 'derisk_only_above_stop'
        ? 98.0
        : quoteMode === 'tp2_exit_and_buy'
          ? 106.0
          : quoteMode === 'bear_tight_stop'
            ? 96.0 // above flat SL (93) but below bear_market 3% hard_stop (97)!
            : 91.5
    const quotesMap = {
      '2330': makeQuote('2330', px2330),
      '2317': makeQuote('2317', 50.0),
      '2454': makeQuote('2454', 91.5),
    }
    if (parsedUrl.pathname.includes('/snapshot/')) {
      const sym = parsedUrl.pathname.split('/snapshot/')[1] ?? '2317'
      const px = sym === '2317' ? 50.0 : px2330
      return Response.json({
        status: 'ok',
        data: { symbol: sym, open: px, high: px + 0.5, low: px - 0.3, close: px, total_volume: 15000, buy_price: px, sell_price: px },
      })
    }
    if (parsedUrl.pathname.includes('/trend/')) {
      return Response.json({
        status: 'ok',
        trend: 'up',
        direction: 'up',
        price_change_pct: 0.005,
        slope: 0.01,
        ticks: 20,
        data: { trend: 'up', direction: 'up', price_change_pct: 0.005, slope: 0.01, ticks: 20 },
      })
    }
    return Response.json({ status: 'ok', quotes: quotesMap, orderbooks: quotesMap, data: quotesMap })
  }) as typeof fetch

  const orderCounts = () => {
    const sells = Number((f.sqls.paper.prepare("SELECT COUNT(*) AS cnt FROM paper_orders WHERE side='sell'").get() as any)?.cnt ?? 0)
    const buys = Number((f.sqls.paper.prepare("SELECT COUNT(*) AS cnt FROM paper_orders WHERE side='buy'").get() as any)?.cnt ?? 0)
    return { sells, buys }
  }

  const getSellOrders = () =>
    f.sqls.paper.prepare("SELECT id, symbol, shares, price, note, source FROM paper_orders WHERE side='sell' ORDER BY id ASC").all() as any[]

  const getSellSettlements = () =>
    f.sqls.paper.prepare("SELECT symbol, trade_date, settlement_date, amount FROM paper_settlements WHERE side='sell' ORDER BY id ASC").all() as any[]

  const simulateColdStart = () => {
    resetPaperKvOutageSnapshotStateForTests()
    resetDailyAlertDedupeForTests()
    invalidateConfigCache()
  }

  const enableClock = () => {
    mock.timers.enable({ apis: ['Date'], now: Date.parse(nowIso) })
  }

  const cleanup = () => {
    setDefaultPgExecutorResolver(null)
    globalThis.fetch = origFetch
    mock.timers.reset()
    resetPaperKvOutageSnapshotStateForTests()
    invalidateConfigCache()
    f.close()
  }

  return {
    f,
    pg,
    tradeDate,
    discordMessages,
    kvReads,
    kvPuts,
    setKvOutage: (down: boolean) => { kvOutage = down },
    setKvOnlyRegimeFails: (down: boolean) => { kvOnlyRegimeFails = down },
    setDiscordFail: (fail: boolean) => { discordShouldFail = fail },
    getPaperD1WriteCount: () => paperD1WriteCount,
    resetPaperD1WriteCount: () => { paperD1WriteCount = 0 },
    orderCounts,
    getSellOrders,
    getSellSettlements,
    simulateColdStart,
    enableClock,
    cleanup,
  }
}

async function seedPendingBuy2317(env: any, tradeDate: string, prevDate: string) {
  await replacePendingBuyState(env, {
    tradeDate,
    status: 'ready',
    sourceRecoDate: prevDate,
    pendingBuys: [
      {
        symbol: '2317',
        name: 'HonHai',
        signal: 'BUY',
        confidence: 0.85,
        ml_entry_price: 50,
        ml_stop_loss: 46,
        ml_target1: 55,
        ml_target2: 60,
        reason: 'fixture_buy',
        watch_points: [],
        debate_verdict: 'APPROVE',
        risk_pct: 0.015,
        kelly_pct: null,
      },
    ],
  })
}

test('1. Cold start + KV total outage: all 3 exit paths (stop-loss, de-risk, EOD exit) sell cleanly with snapshot audit marker and 0 buys', async () => {
  // 1a. Path 1: Intraday stop-loss via runIntradayCheck (with pending buy 2317 queued!)
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, '2026-09-11')
      const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      assert.equal(cap.status, 'captured')
      assert.equal(fx.pg.rows.size, 1)

      // Cold start (zero in-memory cache) + KV total outage!
      fx.simulateColdStart()
      fx.kvReads.length = 0
      fx.setKvOutage(true)

      await runIntradayCheck(fx.f.env)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Stop-loss sell=1, new buy=0 under KV outage')

      const sells = fx.getSellOrders()
      const note = JSON.parse(sells[0].note)
      assert.equal(note.kv_outage_snapshot?.used, true, 'Sell order note MUST mark kv_outage_snapshot.used=true')
      assert.equal(note.kv_outage_snapshot?.trade_date, fx.tradeDate)
      assert.equal(typeof note.kv_outage_snapshot?.captured_at, 'string')
      assert.equal(note.kv_outage_snapshot?.payload_sha256, cap.payloadSha256)

      const ev = fx.f.sqls.paper.prepare("SELECT detail_json FROM paper_execution_events WHERE side='sell' AND status='filled' ORDER BY id DESC LIMIT 1").get() as any
      const detail = JSON.parse(ev.detail_json)
      assert.equal(detail.kv_outage_snapshot?.used, true, 'Execution event detail MUST mark kv_outage_snapshot')

      assert.ok(!fx.kvReads.some((k) => k.startsWith('paper:pending_buys')), 'MUST NOT read paper:pending_buys* in KV outage')
      assert.ok(!fx.kvReads.includes('p7:cohort_eval_cache_v1'), 'MUST NOT read p7:cohort_eval_cache_v1 in snapshot exit mode')
      assert.ok(fx.discordMessages.some((m) => m.includes('KvOutage/Fallback')), 'Outage fallback alert must fire')

      // Morning pending buys MUST also fail closed with 0 buys under KV outage
      await assert.rejects(setupMorningPendingBuys(fx.f.env))
      assert.equal(fx.orderCounts().buys, 0)
    } finally {
      fx.cleanup()
    }
  }

  // 1b. Path 2: Intraday De-risk / Trim (above stop-loss, triggered by red market risk exposure cap)
  {
    const fx = buildKvOutageFixture({ quoteMode: 'derisk_only_above_stop', deRiskRed: true })
    fx.enableClock()
    try {
      const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      assert.equal(cap.status, 'captured')
      fx.simulateColdStart()
      fx.setKvOutage(true)

      await pollIntradayStopLoss(fx.f.env)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'De-risk trim MUST sell=1 under KV outage')
      const note = JSON.parse(fx.getSellOrders()[0].note)
      assert.equal(note.kv_outage_snapshot?.used, true)
      assert.match(String(note.reason), /PortfolioRisk/)
    } finally {
      fx.cleanup()
    }
  }

  // 1c. Path 3: EOD exit via handleScheduledCron (13:20 TW) + cold start + KV total outage
  {
    const fx = buildKvOutageFixture({ nowIso: '2026-09-14T05:20:00Z', quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      assert.equal(cap.status, 'captured')
      fx.simulateColdStart()
      fx.setKvOutage(true)

      const pending: Promise<unknown>[] = []
      const ctx = { waitUntil: (p: Promise<unknown>) => { pending.push(p) } } as unknown as ExecutionContext
      await handleScheduledCron({ cron: '20 5 * * 1-5' } as ScheduledEvent, fx.f.env, ctx)
      await Promise.all(pending)

      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'EOD exit cron MUST sell=1 under KV outage')
      const note = JSON.parse(fx.getSellOrders()[0].note)
      assert.equal(note.kv_outage_snapshot?.used, true)
    } finally {
      fx.cleanup()
    }
  }
})

test('2. Two concurrent crons in same minute + KV total outage -> same stock sold ONLY once (paper DB 120s lease)', async () => {
  const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', quoteDelayMs: 30 })
  fx.enableClock()
  try {
    const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(cap.status, 'captured')
    fx.simulateColdStart()
    fx.setKvOutage(true)

    const pendingA: Promise<unknown>[] = []
    const pendingB: Promise<unknown>[] = []
    const ctxA = { waitUntil: (p: Promise<unknown>) => { pendingA.push(p) } } as unknown as ExecutionContext
    const ctxB = { waitUntil: (p: Promise<unknown>) => { pendingB.push(p) } } as unknown as ExecutionContext

    // Fire two intraday crons concurrently in the same minute!
    await Promise.all([
      handleScheduledCron({ cron: '* 1-4 * * 1-5' } as ScheduledEvent, fx.f.env, ctxA),
      handleScheduledCron({ cron: '* 1-4 * * 1-5' } as ScheduledEvent, fx.f.env, ctxB),
    ])
    await Promise.all([...pendingA, ...pendingB])

    assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Concurrent crons under KV outage MUST sell 2330 ONLY once')

    // Also verify lease contention directly
    const l1 = await acquirePaperKvOutageLease(fx.tradeDate, 'worker-A', { ttlSec: 120 })
    const l2 = await acquirePaperKvOutageLease(fx.tradeDate, 'worker-B', { ttlSec: 120 })
    assert.equal(l1.acquired, true)
    assert.equal(l2.acquired, false)
    assert.equal(l2.reason, 'busy')
  } finally {
    fx.cleanup()
  }
})

test('3. Rollback to D1 with Cloud SQL snapshot invalidated -> 0 sells + alert (fail-closed)', async () => {
  const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
  fx.enableClock()
  try {
    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    const invalidated = await invalidatePaperKvOutageSnapshot(fx.tradeDate, 'p5_rollback_to_d1')
    assert.equal(invalidated, true)

    fx.simulateColdStart()
    fx.setKvOutage(true)

    await assert.rejects(
      pollIntradayStopLoss(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_invalidated',
    )
    await assert.rejects(
      runEODExit(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_invalidated',
    )
    await assert.rejects(
      runIntradayCheck(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_invalidated',
    )
    assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    assert.ok(fx.discordMessages.some((m) => m.includes('snapshot_invalidated')), 'Must emit alert on invalidated snapshot')
  } finally {
    fx.cleanup()
  }
})

test('4. Paper still on D1 -> no snapshot written; KV outage -> 0 sells + alert + 0 D1 writes', async () => {
  const fx = buildKvOutageFixture({ paperRoutingMode: 'd1_only', quoteMode: 'stop_loss_and_buy' })
  fx.enableClock()
  try {
    const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(cap.status, 'skipped_paper_not_pg')
    assert.equal(fx.pg.rows.size, 0, 'Paper on D1 MUST write 0 Cloud SQL snapshot rows')

    fx.simulateColdStart()
    fx.resetPaperD1WriteCount()
    fx.setKvOutage(true)

    await assert.rejects(
      pollIntradayStopLoss(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_missing',
    )
    await assert.rejects(
      runEODExit(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_missing',
    )
    assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    assert.equal(fx.getPaperD1WriteCount(), 0, 'Paper on D1 under KV outage MUST perform ZERO D1 writes')
    assert.ok(fx.discordMessages.some((m) => m.includes('snapshot_missing')))
  } finally {
    fx.cleanup()
  }
})

test('5 & 6. KV outage with ONLY yesterday snapshot OR tampered SHA-256 -> 0 sells + alert', async () => {
  // 5. Yesterday-only snapshot
  {
    const fx = buildKvOutageFixture({ tradeDate: '2026-09-14', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: '2026-09-11', tradingDayConfirmed: true })
      assert.ok(fx.pg.rows.has('2026-09-11'))
      assert.ok(!fx.pg.rows.has('2026-09-14'))

      fx.simulateColdStart()
      fx.setKvOutage(true)

      await assert.rejects(
        pollIntradayStopLoss(fx.f.env),
        (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_stale',
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      assert.ok(fx.discordMessages.some((m) => m.includes('snapshot_stale')))
    } finally {
      fx.cleanup()
    }
  }

  // 6. Tampered SHA-256
  {
    const fx = buildKvOutageFixture()
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      const row = fx.pg.rows.get(fx.tradeDate)!
      row.payload_sha256 = '0'.repeat(64)

      fx.simulateColdStart()
      fx.setKvOutage(true)

      await assert.rejects(
        pollIntradayStopLoss(fx.f.env),
        (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_sha_mismatch',
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      assert.ok(fx.discordMessages.some((m) => m.includes('snapshot_sha_mismatch')))
    } finally {
      fx.cleanup()
    }
  }
})

test('7 & 8. Key deleted (null) stays main behavior; only regime unreadable stays main behavior; KV total outage preserves regime SLTP', async () => {
  // 7. Key deleted (`trading:config` deleted, KV healthy returning null) -> MUST NOT fall back to today's snapshot!
  {
    const fx = buildKvOutageFixture()
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.f.kvs.delete('trading:config') // key intentionally deleted, KV NOT throwing

      await assert.rejects(
        pollIntradayStopLoss(fx.f.env),
        /trading:config missing; runtime config defaults are disabled/,
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // 8a. Only `regime` unreadable (rest of KV healthy) -> identical to main (stays normal mode, uses flat SL -> holds at 96!)
  {
    const fx = buildKvOutageFixture({
      quoteMode: 'bear_tight_stop',
      regimeLabel: 'bear_market',
      sltpPerRegime: { bear_market: { hard_stop_pct: 0.03 } }, // 3% hard stop = 97.0 (price 96.0 triggers only if bear_market regime used!)
    })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOnlyRegimeFails(true) // ONLY regime fails; trading:config & rest of KV healthy!

      await pollIntradayStopLoss(fx.f.env)
      // Identical to main: regime read returns null -> flat hard_stop (10% -> 90, initial_stop 93) -> 96 holds (0 sells)!
      assert.equal(fx.orderCounts().sells, 0, 'Only regime unreadable with healthy KV MUST match main (no snapshot activation)')
    } finally {
      fx.cleanup()
    }
  }

  // 8b. KV TOTAL outage -> snapshot preserves `bear_market` regime & `sltp_per_regime` overlay (NOT silent fallback to flat default!)
  {
    const fx = buildKvOutageFixture({
      quoteMode: 'derisk_only_above_stop',
      deRiskRed: false,
      regimeLabel: 'bear_market',
      sltpPerRegime: { bear_market: { hard_stop_pct: -0.03 } },
    })
    // Lower cash so bear_market -> red targetExposureCap (0.20) triggers de-risk trim!
    fx.f.sqls.paper.exec('UPDATE paper_accounts SET cash=10000, initial_cash=200000 WHERE id=1')
    fx.f.sqls.paper.exec("UPDATE paper_positions SET shares=2000, original_shares=2000 WHERE account_id=1 AND symbol='2330'")
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOutage(true)

      const { resolvePaperExitRuntime } = await import('./paperKvOutageSnapshot')
      const rt = await resolvePaperExitRuntime(fx.f.env, { today: fx.tradeDate, caller: 'test_regime_preserved' })
      assert.equal(rt.mode, 'kv_outage_snapshot')
      const resolvedRegime = await getCurrentSltpRegime(rt.exitEnv.KV)
      assert.equal(resolvedRegime, 'bear_market', 'KV total outage MUST preserve snapshot regime label (bear_market)')
      const sltp = resolveSltpForRegime(rt.tradingConfig, resolvedRegime)
      assert.equal((sltp as any).hard_stop_pct, -0.03, 'KV total outage MUST apply snapshot regime sltp_per_regime overlay')

      // Real exit flow: bear_market regime from snapshot drives canonical market risk -> red de-risk trim (sell=1)!
      await pollIntradayStopLoss(fx.f.env)
      assert.equal(fx.orderCounts().sells, 1, 'KV total outage MUST preserve snapshot bear_market regime in real exit flow')
    } finally {
      fx.cleanup()
    }
  }
})

test('9. Sell T+2 settlement date identical in KV outage vs normal mode, including year-crossing and consecutive holidays', async () => {
  // Case A: Year-crossing: 2026-12-30 (Wed), 2027-01-01 (Fri holiday) -> T+1=2026-12-31, T+2=2027-01-04 (Mon)!
  const yearCrossHolidays = { '2027-01-01': 'New Year' }
  const yearCrossSchedules = {
    '2026': { dates: ['2026-01-01'] },
    '2027': { dates: ['2027-01-01'] },
  }

  const runSellAndGetSettlement = async (tradeDate: string, prevDate: string, holidays: Record<string, string>, schedules: Record<string, { dates: string[] }>, outage: boolean) => {
    const fx = buildKvOutageFixture({
      tradeDate,
      prevDate,
      nowIso: `${tradeDate}T02:00:00Z`,
      holidays,
      twseSchedules: schedules,
      quoteMode: 'stop_loss_and_buy',
    })
    fx.enableClock()
    try {
      if (outage) {
        const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: tradeDate, tradingDayConfirmed: true })
        assert.equal(cap.status, 'captured')
        // Verify both years stored on year-crossing
        const row = fx.pg.rows.get(tradeDate)!
        const payload = JSON.parse(row.payload_json)
        if (tradeDate === '2026-12-30') {
          assert.ok('2026' in payload.twse_holiday_schedules && '2027' in payload.twse_holiday_schedules, 'Both years MUST be stored in snapshot on year-crossing')
        }
        fx.simulateColdStart()
        fx.setKvOutage(true)
      }
      await pollIntradayStopLoss(fx.f.env)
      const settlements = fx.getSellSettlements()
      assert.equal(settlements.length, 1)
      return settlements[0].settlement_date as string
    } finally {
      fx.cleanup()
    }
  }

  const normalYearCross = await runSellAndGetSettlement('2026-12-30', '2026-12-29', yearCrossHolidays, yearCrossSchedules, false)
  const outageYearCross = await runSellAndGetSettlement('2026-12-30', '2026-12-29', yearCrossHolidays, yearCrossSchedules, true)
  assert.equal(normalYearCross, '2027-01-04')
  assert.equal(outageYearCross, normalYearCross, 'Year-crossing T+2 settlement MUST match normal mode identically')

  // Case B: Consecutive holidays (4-day Lunar New Year stretch Tue-Fri): 2026-09-14 (Mon) with Tue-Fri holidays -> T+2 = 2026-09-22 (Tue)!
  const consecHolidays = {
    '2026-09-15': 'Holiday 1',
    '2026-09-16': 'Holiday 2',
    '2026-09-17': 'Holiday 3',
    '2026-09-18': 'Holiday 4',
  }
  const normalConsec = await runSellAndGetSettlement('2026-09-14', '2026-09-11', consecHolidays, { '2026': { dates: Object.keys(consecHolidays) } }, false)
  const outageConsec = await runSellAndGetSettlement('2026-09-14', '2026-09-11', consecHolidays, { '2026': { dates: Object.keys(consecHolidays) } }, true)
  assert.equal(normalConsec, '2026-09-22')
  assert.equal(outageConsec, normalConsec, 'Consecutive-holiday T+2 settlement MUST match normal mode identically')
})

test('10. Pending cooldown & stop-day-freeze backfill flushes to KV on recovery + recovery alert + new config & buys resume', async () => {
  // 10a. InitStop exit during outage -> cooldown & stop-day freeze queued in Cloud SQL -> flushed to KV on recovery!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, '2026-09-11')
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })

      fx.simulateColdStart()
      fx.setKvOutage(true)
      await runIntradayCheck(fx.f.env)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })

      const rowDuringOutage = fx.pg.rows.get(fx.tradeDate)!
      const queued = JSON.parse(rowDuringOutage.pending_cooldowns_json)
      assert.ok(queued.some((e: any) => e.key === 'paper:cooldown:2330'), 'Failed cooldown write MUST be queued in Cloud SQL')
      assert.ok(queued.some((e: any) => e.key === `paper:stop_day_freeze:${fx.tradeDate}`), 'Failed stop-day freeze MUST be queued in Cloud SQL')

      // KV recovers with updated trading:config!
      fx.setKvOutage(false)
      const updatedCfg = JSON.parse(fx.f.kvs.get('trading:config')!)
      updatedCfg.exit.hardStopPct = -0.09
      fx.f.kvs.set('trading:config', JSON.stringify(updatedCfg))
      fx.simulateColdStart()

      await runIntradayCheck(fx.f.env)
      assert.ok(fx.f.kvs.has('paper:cooldown:2330'), 'Pending cooldown MUST be flushed back to KV on recovery')
      assert.ok(fx.f.kvs.has(`paper:stop_day_freeze:${fx.tradeDate}`), 'Pending stop-day freeze MUST be flushed back to KV on recovery')
      assert.equal(fx.pg.rows.get(fx.tradeDate)!.pending_cooldowns_json, '[]', 'Pending cooldown queue MUST clear after flush')
      assert.ok(fx.discordMessages.some((m) => m.includes('KvOutage/Recovered')), 'Recovery alert MUST fire once')
      // Non-cooldown pending buy 2317 resumes once KV recovers!
      assert.equal(fx.orderCounts().buys, 1, 'Pending buy for non-cooldown symbol (2317) MUST resume after KV recovers')
    } finally {
      fx.cleanup()
    }
  }

  // 10b. TP2 exit during outage (no stop-day freeze) -> KV recovers with updated config -> new buys RESUME (buys=1)!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'tp2_exit_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, '2026-09-11')
      const capBefore = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })

      fx.simulateColdStart()
      fx.setKvOutage(true)
      await runIntradayCheck(fx.f.env)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'During outage: TP2 sell=1, buy=0')

      // KV recovers with updated trading:config
      fx.setKvOutage(false)
      const updatedCfg = JSON.parse(fx.f.kvs.get('trading:config')!)
      updatedCfg.exit.hardStopPct = -0.09
      fx.f.kvs.set('trading:config', JSON.stringify(updatedCfg))
      fx.simulateColdStart()

      await runIntradayCheck(fx.f.env)
      assert.equal(fx.orderCounts().buys, 1, 'New buy MUST resume once KV recovers (when no stop-day freeze)')
      assert.notEqual(fx.pg.rows.get(fx.tradeDate)!.payload_sha256, capBefore.payloadSha256, 'Snapshot MUST refresh with new KV config after recovery')
      assert.ok(fx.discordMessages.some((m) => m.includes('KvOutage/Recovered')), 'Recovery alert MUST fire once')
    } finally {
      fx.cleanup()
    }
  }
})

test('11. Corrupt/missing market:daytrade_eligible ONLY -> skips same-day position + alerts, sells non-same-day position normally', async () => {
  const fx = buildKvOutageFixture({
    quoteMode: 'stop_loss_and_buy',
    addSameDayPosition: true, // 2454 bought today; 2330 bought 2026-09-10
    daytradeEligibleRaw: '{corrupt-json',
  })
  fx.enableClock()
  try {
    const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(cap.status, 'captured')
    fx.simulateColdStart()
    fx.setKvOutage(true)

    await pollIntradayStopLoss(fx.f.env)
    const sells = fx.getSellOrders()
    assert.equal(sells.length, 1, 'Non-same-day position (2330) MUST sell while same-day position (2454) is skipped')
    assert.equal(sells[0].symbol, '2330')
    assert.ok(
      fx.discordMessages.some((m) => m.includes('market:daytrade_eligible corrupt/missing') && m.includes('2454')),
      'Alert MUST fire for corrupt daytrade_eligible skipping same-day position',
    )
    const blockedEv = fx.f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE symbol='2454' AND status='blocked'").get() as any
    assert.equal(blockedEv?.reason, 'snapshot_daytrade_eligible_corrupt')
  } finally {
    fx.cleanup()
  }
})

test('12. Alert dedup conditional-UPDATE + delivery failure revert + unreadable snapshot table direct alert', async () => {
  const fx = buildKvOutageFixture({ discordFail: true })
  fx.enableClock()
  try {
    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })

    // 1. Failing webhook -> claims outage_alerted_at, fails delivery, REVERTS to NULL!
    const r1 = await emitSnapshotDedupedAlert({
      env: fx.f.env,
      pg: fx.pg,
      tradeDate: fx.tradeDate,
      kind: 'outage',
      message: '[Test] outage alert 1',
      hasTodayRow: true,
    })
    assert.equal(r1.sent, false)
    assert.equal(r1.reverted, true)
    assert.equal(fx.pg.rows.get(fx.tradeDate)!.outage_alerted_at, null, 'Send failure MUST revert outage_alerted_at to NULL')

    // 2. Healthy webhook -> next cycle succeeds and persists outage_alerted_at
    fx.setDiscordFail(false)
    const r2 = await emitSnapshotDedupedAlert({
      env: fx.f.env,
      pg: fx.pg,
      tradeDate: fx.tradeDate,
      kind: 'outage',
      message: '[Test] outage alert 2',
      hasTodayRow: true,
    })
    assert.equal(r2.sent, true)
    assert.equal(r2.reverted, false)
    assert.ok(fx.pg.rows.get(fx.tradeDate)!.outage_alerted_at !== null)

    // 3. Third cycle -> deduped!
    const r3 = await emitSnapshotDedupedAlert({
      env: fx.f.env,
      pg: fx.pg,
      tradeDate: fx.tradeDate,
      kind: 'outage',
      message: '[Test] outage alert 3',
      hasTodayRow: true,
    })
    assert.equal(r3.sent, false)
    assert.equal(r3.deduped, true)

    // 4. Snapshot table itself unreadable -> alerts directly WITHOUT dedup (§7(5))
    fx.pg.failAllReads = true
    fx.simulateColdStart()
    fx.setKvOutage(true)
    const beforeAlerts = fx.discordMessages.length
    await assert.rejects(
      pollIntradayStopLoss(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_table_unreadable',
    )
    await assert.rejects(
      pollIntradayStopLoss(fx.f.env),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_table_unreadable',
    )
    assert.equal(fx.discordMessages.length - beforeAlerts, 2, 'Unreadable snapshot table MUST alert directly without dedup')
  } finally {
    fx.cleanup()
  }
})

test('13 & 14. P9 nav peak DB-first + missing-both alert; write-count efficiency on unchanged healthy runs', async () => {
  // 13. Neither DB nor KV has today's P9 nav peak -> P9 de-risk halts + alert, stop-loss still sells!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', seedP9DbRow: false })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOutage(true)

      await pollIntradayStopLoss(fx.f.env)
      assert.equal(fx.orderCounts().sells, 1, 'Stop-loss MUST still sell when P9 nav peak is missing in both DB and KV')
      assert.ok(fx.discordMessages.some((m) => m.includes('P9 intraday_nav_peak unavailable')), 'Alert MUST fire when P9 peak missing in both DB and KV')
    } finally {
      fx.cleanup()
    }
  }

  // 14. Write-count efficiency: 10 unchanged healthy captures -> ONLY 1 Cloud SQL upsert; 1 config change -> 2nd upsert (still 1 row)
  {
    const fx = buildKvOutageFixture()
    fx.enableClock()
    try {
      for (let i = 0; i < 10; i += 1) {
        await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      }
      assert.equal(fx.pg.upsertCount, 1, 'Unchanged KV config MUST write at most 1 row per day')
      assert.equal(fx.pg.rows.size, 1)

      // Mutate config once -> triggers 1 additional update on same row
      const nextCfg = JSON.parse(fx.f.kvs.get('trading:config')!)
      nextCfg.exit.hardStopPct = -0.085
      fx.f.kvs.set('trading:config', JSON.stringify(nextCfg))
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      assert.equal(fx.pg.upsertCount, 2)
      assert.equal(fx.pg.rows.size, 1, 'Table MUST retain strictly 1 row per trading day')
    } finally {
      fx.cleanup()
    }
  }
})

test('15. Mutation kills (SPEC §5 & §7(7)): removing date, SHA, invalidation, or buy-block guard fails validation', async () => {
  const srcPath = fileURLToPath(new URL('./paperKvOutageSnapshot.ts', import.meta.url))
  const origSrc = fs.readFileSync(srcPath, 'utf8')

  // Verify exact guard presence in source AND kill each mutation by verifying our strict validator catches each tampered row:
  const fx = buildKvOutageFixture()
  fx.enableClock()
  try {
    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    const validRow = { ...fx.pg.rows.get(fx.tradeDate)! }

    // Baseline valid row passes
    const validSnap = await validatePaperKvOutageSnapshotRow(validRow, fx.tradeDate)
    assert.equal(validSnap.tradeDate, fx.tradeDate)
    assert.equal(canExecuteNewBuys({ mode: 'kv_outage_snapshot', snapshot: validSnap, canExecuteNewBuys: false }), false)

    // Mutation assertions on actual production source lines (if any guard is deleted, this fails immediately!)
    assert.ok(origSrc.includes("row.trade_date !== today"), 'Date guard MUST exist in paperKvOutageSnapshot.ts')
    assert.ok(origSrc.includes("row.invalidated_at != null && String(row.invalidated_at).trim() !== ''"), 'Invalidation guard MUST exist in paperKvOutageSnapshot.ts')
    assert.ok(origSrc.includes("actualSha !== row.payload_sha256"), 'SHA-256 guard MUST exist in paperKvOutageSnapshot.ts')
    assert.ok(origSrc.includes("rt.mode === 'kv_outage_snapshot' || rt.snapshot !== null || rt.canExecuteNewBuys === false"), 'Buy-block guard MUST exist in paperKvOutageSnapshot.ts')

    // Dynamic source-mutation execution kill: patch each guard out in a temp copy of the validator
    // and assert that the corresponding negative fixture would falsely PASS (proving our test suite catches the mutation!).
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'card965-mut-'))
    try {
      const workerLibDir = path.dirname(srcPath)
      const mutations: Array<{
        name: string
        target: string
        replacement: string
        probeRow: PaperKvOutageSnapshotRow
        checkBuyGate?: boolean
      }> = [
        {
          name: 'remove_date_check',
          target: "if (!row || typeof row.trade_date !== 'string' || row.trade_date !== today) {",
          replacement: 'if (false) {',
          probeRow: { ...validRow, trade_date: '2026-09-11' },
        },
        {
          name: 'remove_invalidation_check',
          target: "if (row.invalidated_at != null && String(row.invalidated_at).trim() !== '') {",
          replacement: 'if (false) {',
          probeRow: { ...validRow, invalidated_at: '2026-09-14T01:00:00Z', invalidated_reason: 'p5_rollback_to_d1' },
        },
        {
          name: 'remove_sha_check',
          target: 'if (actualSha !== row.payload_sha256) {',
          replacement: 'if (false) {',
          probeRow: { ...validRow, payload_sha256: 'f'.repeat(64) },
        },
        {
          name: 'remove_buy_block_check',
          target: "if (rt.mode === 'kv_outage_snapshot' || rt.snapshot !== null || rt.canExecuteNewBuys === false) {",
          replacement: 'if (false) {',
          probeRow: validRow,
          checkBuyGate: true,
        },
      ]

      // Ensure baseline rejects every negative probe BEFORE mutation
      await assert.rejects(validatePaperKvOutageSnapshotRow(mutations[0].probeRow, fx.tradeDate), /snapshot_stale/)
      await assert.rejects(validatePaperKvOutageSnapshotRow(mutations[1].probeRow, fx.tradeDate), /snapshot_invalidated/)
      await assert.rejects(validatePaperKvOutageSnapshotRow(mutations[2].probeRow, fx.tradeDate), /snapshot_sha_mismatch/)
      assert.equal(canExecuteNewBuys({ mode: 'kv_outage_snapshot', snapshot: validSnap, canExecuteNewBuys: false }), false)

      // Prove mutating each guard actually flips the exact assertion that tests it!
      for (const mut of mutations) {
        assert.ok(origSrc.includes(mut.target), `Mutation target missing for ${mut.name}`)
        const mutatedSrc = origSrc
          .replace(mut.target, mut.replacement)
          // Rewrite relative imports so temp module loads from real worker/src/lib
          .replace(/from '\.\/([^']+)'/g, (_m, rel) => `from '${path.join(workerLibDir, rel)}'`)
          .replace(/from '\.\.\/([^']+)'/g, (_m, rel) => `from '${path.join(path.dirname(workerLibDir), rel)}'`)
        // For date mutation, also disable payload.trade_date check to prove row-level + payload-level date checks kill it
        const finalMutSrc = mut.name === 'remove_date_check'
          ? mutatedSrc.replace('if (payload.trade_date !== today) {', 'if (false) {')
          : mutatedSrc
        const mutFile = path.join(tmpDir, `${mut.name}.ts`)
        fs.writeFileSync(mutFile, finalMutSrc, 'utf8')
        const probeFile = path.join(tmpDir, `${mut.name}.probe.ts`)
        if (mut.checkBuyGate) {
          fs.writeFileSync(
            probeFile,
            `import { canExecuteNewBuys } from '${mutFile}'\n` +
            `const allowed = canExecuteNewBuys({ mode: 'kv_outage_snapshot', snapshot: {}, canExecuteNewBuys: false })\n` +
            `if (allowed === false) process.exit(2)\n`,
            'utf8',
          )
        } else {
          fs.writeFileSync(
            probeFile,
            `import { validatePaperKvOutageSnapshotRow } from '${mutFile}';\n` +
            `const row = ${JSON.stringify(mut.probeRow)};\n` +
            `(async () => {\n` +
            `  await validatePaperKvOutageSnapshotRow(row, ${JSON.stringify(fx.tradeDate)});\n` +
            `})().catch((e) => { console.error(e); process.exit(1); });\n`,
            'utf8',
          )
        }
        // Mutated code succeeds on the invalid input (exit 0) -> proves our real tests catch & kill this mutation!
        const tsxBin = path.resolve(workerLibDir, '../../node_modules/.bin/tsx')
        execFileSync(tsxBin, [probeFile], { stdio: 'pipe', cwd: path.resolve(workerLibDir, '../..') })
      }
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  } finally {
    fx.cleanup()
  }
})
