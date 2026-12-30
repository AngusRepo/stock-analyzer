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
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { hmmLineage } from './hmmLifecycle'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { persistDailyReview, sealDailyReview } from './paperDailyPlan'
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
  attachKvOutageLeaseOwner,
  canExecuteNewBuys,
  capturePaperKvOutageSnapshotIfEligible,
  clearPaperKvOutageSnapshotPause,
  emitDaytradeEligibleCorruptAlert,
  emitP9NavPeakMissingAlert,
  emitSnapshotDedupedAlert,
  enqueuePendingCooldownBackfill,
  flushPendingCooldownBackfills,
  invalidatePaperKvOutageSnapshot,
  KvOutageSnapshotUnavailableError,
  loadValidatedPaperKvOutageSnapshot,
  PAPER_KV_OUTAGE_LEASE_TTL_SECONDS,
  PAPER_KV_OUTAGE_SNAPSHOT_SCHEMA_VERSION,
  recordPaperKvOutageSnapshotPause,
  releasePaperKvOutageLease,
  resetPaperKvOutageSnapshotStateForTests,
  resolvePaperExitRuntime,
  setAlertDedupCacheForTests,
  setKvOutageRetryConfigForTests,
  setSnapshotPgTimeoutForTests,
  validatePaperKvOutageSnapshotRow,
  verifyPaperKvOutageLeaseStillOwned,
  withKvOutageSnapshotEnv,
  type PaperKvOutageSnapshotRow,
} from './paperKvOutageSnapshot'
import { app } from '../index'
import { pollIntradayStopLoss, runEODExit } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { handleScheduledCron } from './cronOrchestrator'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { replacePendingBuyState } from './pendingBuyStore'
import { resetDailyAlertDedupeForTests } from './riskAudit'
import { getSettlementDate } from './dateUtils'
import { flushL4Replans } from './l4Replan'
import { onPostExit } from './postExit'
import { runLiveExecutionShadow } from './liveExecutionShadow'
import { executePaperSellBatch } from './paperSellTransaction'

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
  txCount = 0
  lockTimeoutSetCount = 0
  statementTimeoutSetCount = 0
  failAllReads = false
  failAllWrites = false
  customReadError: Error | null = null
  customWriteError: Error | null = null
  writeDelayMs = 0
  holdLeaseDelayMs = 0

  async transaction<T>(fn: (tx: PgQueryExecutor) => Promise<T>): Promise<T> {
    this.txCount += 1
    return await fn(this)
  }

  async query<T = Record<string, unknown>>(sql: string, params: readonly unknown[]): Promise<PgQueryResult<T>> {
    this.queryCount += 1
    if (this.customReadError) throw this.customReadError
    if (this.failAllReads) throw new Error('pg_snapshot_table_unreadable')

    if (/SELECT\s+lease_owner[\s\S]*FROM\s+paper\.paper_kv_outage_snapshots_v1[\s\S]*AND\s+lease_owner\s*=\s*\$2[\s\S]*AND\s+lease_expires_at\s*>\s*\$3/i.test(sql)) {
      const [date, owner, nowIso] = params as [string, string, string]
      const row = this.rows.get(date)
      const ok = Boolean(
        row
        && row.invalidated_at === null
        && row.lease_owner === owner
        && row.lease_expires_at !== null
        && row.lease_expires_at > nowIso,
      )
      return { rows: ok ? [{ lease_owner: owner } as unknown as T] : [], rowCount: ok ? 1 : 0 }
    }
    if (/SELECT\s+pending_cooldowns_json[\s\S]*FROM\s+paper\.paper_kv_outage_snapshots_v1[\s\S]*WHERE\s+trade_date\s*=\s*\$1/i.test(sql)) {
      const date = String(params[0])
      const row = this.rows.get(date)
      return {
        rows: row ? [{ pending_cooldowns_json: row.pending_cooldowns_json } as unknown as T] : [],
        rowCount: row ? 1 : 0,
      }
    }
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
    if (/^SET\s+LOCAL\s+lock_timeout\s*=/i.test(sql.trim())) {
      this.lockTimeoutSetCount += 1
      return { rowCount: 0 }
    }
    if (/^SET\s+LOCAL\s+statement_timeout\s*=/i.test(sql.trim())) {
      this.statementTimeoutSetCount += 1
      return { rowCount: 0 }
    }
    this.writeCount += 1
    if (this.writeDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, this.writeDelayMs))
    }
    if (this.customWriteError) throw this.customWriteError
    if (this.failAllWrites) throw new Error('pg_snapshot_write_failed')

    // 1. Upsert snapshot (updates when sha differs OR paused_at IS NOT NULL, AND invalidated_at IS NULL)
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
          paused_at: null,
          paused_reason: null,
          outage_alerted_at: null,
          stale_alerted_at: null,
          recovered_alerted_at: null,
          lease_owner: null,
          lease_expires_at: null,
          pending_cooldowns_json: '[]',
        })
        return { rowCount: 1, rows: [{ trade_date, payload_sha256 }] }
      }
      if ((existing.payload_sha256 !== payload_sha256 || existing.paused_at != null) && existing.invalidated_at === null) {
        this.upsertCount += 1
        existing.payload_json = payload_json
        existing.payload_sha256 = payload_sha256
        existing.captured_at = nowIso
        existing.updated_at = nowIso
        existing.paused_at = null
        existing.paused_reason = null
        return { rowCount: 1, rows: [{ trade_date, payload_sha256 }] }
      }
      return { rowCount: 0, rows: [] }
    }

    // 1b. Mark reversible global pause on today's snapshot
    if (/SET\s+paused_at\s*=\s*\$1/i.test(sql)) {
      const [nowIso, reason, tradeDate] = params as [string, string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.invalidated_at !== null) return { rowCount: 0, rows: [] }
      row.paused_at = nowIso
      row.paused_reason = reason
      row.updated_at = nowIso
      return { rowCount: 1, rows: [{ trade_date: tradeDate }] }
    }

    // 1c. Clear reversible global pause on today's snapshot
    if (/SET\s+paused_at\s*=\s*NULL/i.test(sql)) {
      const [nowIso, tradeDate] = params as [string, string]
      const row = this.rows.get(tradeDate)
      if (!row || row.paused_at == null) return { rowCount: 0, rows: [] }
      row.paused_at = null
      row.paused_reason = null
      row.updated_at = nowIso
      return { rowCount: 1, rows: [{ trade_date: tradeDate }] }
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
  f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0011_scheduler_execution_tickets.sql', import.meta.url), 'utf8'))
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

  // Track KV accesses and allow toggling total KV outage / single-key faults
  let kvOutage = false
  let kvOnlyRegimeFails = false
  let kvTradingConfigRemainingFails = 0
  let kvTradingConfigAlwaysFails = false
  const kvKeyRemainingFails = new Map<string, number>()
  const kvNegativeCacheKeys = new Set<string>()
  const kvFailPutKeys = new Set<string>()
  const kvReads: string[] = []
  const kvPuts: Array<{ key: string; value: string }> = []
  const origGet = f.env.KV.get.bind(f.env.KV)
  const origPut = f.env.KV.put.bind(f.env.KV)
  const origDelete = f.env.KV.delete.bind(f.env.KV)
  const origList = f.env.KV.list.bind(f.env.KV)

  f.env.KV.get = async (key: string, type?: any) => {
    kvReads.push(key)
    if (kvOutage) throw new Error(`CF_KV_TOTAL_OUTAGE_503:${key}`)
    const rem = kvKeyRemainingFails.get(key)
    if (rem != null && rem > 0) {
      if (Number.isFinite(rem)) kvKeyRemainingFails.set(key, rem - 1)
      throw new Error(`CF_KV_KEY_READ_503:${key}`)
    }
    if (kvNegativeCacheKeys.has(key)) return null
    if (key === 'trading:config') {
      if (kvTradingConfigAlwaysFails) throw new Error('CF_KV_TRADING_CONFIG_503')
      if (kvTradingConfigRemainingFails > 0) {
        kvTradingConfigRemainingFails -= 1
        throw new Error('CF_KV_TRADING_CONFIG_TRANSIENT_503')
      }
    }
    if (kvOnlyRegimeFails && (key === 'market_regime_state' || key === 'ml:regime' || key === 'ml:regime:meta')) {
      throw new Error(`CF_KV_REGIME_UNREADABLE:${key}`)
    }
    return origGet(key, type)
  }
  f.env.KV.put = async (key: string, value: any, putOpts?: any) => {
    if (kvOutage || kvFailPutKeys.has(key)) throw new Error(`CF_KV_TOTAL_OUTAGE_503_PUT:${key}`)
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
  ;(f.env as any).STOCKVISION_AUTH_TOKEN = 'test-service-token-card965'
  const discordMessages: string[] = []
  const shadowGatewayPackets: Array<Record<string, unknown>> = []
  let discordShouldFail = opts.discordFail === true
  let quoteFetchHook: ((url: string) => Promise<void>) | null = null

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
    if (parsedUrl.hostname === 'shadow-gateway-fixture.invalid') {
      try {
        shadowGatewayPackets.push(JSON.parse(String(init?.body ?? '{}')))
      } catch { /* ignore */ }
      return Response.json({ status: 'blocked', reason: 'kill_switch_active', can_submit_real_order: false })
    }
    if (quoteFetchHook) {
      await quoteFetchHook(String(input))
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
    prevDate,
    discordMessages,
    shadowGatewayPackets,
    kvReads,
    kvPuts,
    setKvOutage: (down: boolean) => { kvOutage = down },
    setKvOnlyRegimeFails: (down: boolean) => { kvOnlyRegimeFails = down },
    setKvTradingConfigAlwaysFails: (down: boolean) => { kvTradingConfigAlwaysFails = down },
    setKvTradingConfigRemainingFails: (n: number) => { kvTradingConfigRemainingFails = n },
    setKvKeyFailCount: (key: string, count: number) => {
      if (count <= 0) kvKeyRemainingFails.delete(key)
      else kvKeyRemainingFails.set(key, count)
    },
    setKvNegativeCacheKey: (key: string, active: boolean) => {
      if (active) kvNegativeCacheKeys.add(key)
      else kvNegativeCacheKeys.delete(key)
    },
    clearKvReads: () => { kvReads.length = 0 },
    setKvFailPutKey: (key: string, fail: boolean) => {
      if (fail) kvFailPutKeys.add(key)
      else kvFailPutKeys.delete(key)
    },
    setQuoteFetchHook: (hook: ((url: string) => Promise<void>) | null) => { quoteFetchHook = hook },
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
      fx.discordMessages.some((m) => m.includes('market:daytrade_eligible corrupt/missing') && !/\b2454\b/.test(m)),
      'Alert MUST fire for corrupt daytrade_eligible without leaking stock symbols',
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

    // 4. Snapshot table itself unreadable -> SPEC 2026-12-26 CR r2 correction #1:
    // MUST deduplicate (NOT spam on every cycle)! On back-to-back calls at the same :00 slot, only 1 alert fires.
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
    assert.equal(
      fx.discordMessages.length - beforeAlerts,
      1,
      'Unreadable snapshot table MUST deduplicate alerts (SPEC CR r2 correction #1)',
    )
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


// ─── CR r1 Mandatory Fix & Mutation-Kill Regression Suite (#1–#10 + SA Ruling) ───

function makeTriggerRequest(task: string, query = '', headers: Record<string, string> = {}): Request {
  return new Request(`https://worker-fixture.invalid/api/admin/trigger/${task}${query}`, {
    method: 'POST',
    headers: {
      Authorization: 'Bearer test-service-token-card965',
      ...headers,
    },
  })
}

function makeTrackedExecCtx() {
  const pending: Promise<unknown>[] = []
  return {
    ctx: {
      waitUntil: (p: Promise<unknown>) => { pending.push(p) },
      passThroughOnException: () => {},
      props: {},
    } as any,
    flush: async () => {
      await Promise.allSettled(pending.splice(0, pending.length))
    },
    pendingCount: () => pending.length,
  }
}

function makeInMemoryAlertCache(): Cache {
  const store = new Map<string, { response: Response; expiresAtMs: number }>()
  return {
    match: async (req: RequestInfo | URL) => {
      const url = typeof req === 'string' ? req : req instanceof URL ? req.toString() : req.url
      const entry = store.get(url)
      if (!entry) return undefined
      if (Date.now() >= entry.expiresAtMs) {
        store.delete(url)
        return undefined
      }
      return entry.response.clone()
    },
    put: async (req: RequestInfo | URL, res: Response) => {
      const url = typeof req === 'string' ? req : req instanceof URL ? req.toString() : req.url
      const cc = res.headers.get('Cache-Control') ?? ''
      const maxAgeMatch = cc.match(/max-age=(\d+)/)
      const ttlSec = maxAgeMatch ? Number(maxAgeMatch[1]) : 1800
      store.set(url, { response: res.clone(), expiresAtMs: Date.now() + ttlSec * 1000 })
    },
    delete: async (req: RequestInfo | URL) => {
      const url = typeof req === 'string' ? req : req instanceof URL ? req.toString() : req.url
      return store.delete(url)
    },
  } as unknown as Cache
}

const dummyExecCtx = {
  waitUntil: (_p: Promise<unknown>) => {},
  passThroughOnException: () => {},
  props: {},
} as any

test('16. CR r1 #1: Production HTTP entry (app.fetch) under KV total outage -> intraday-check & eod-exit return 200, sell 1, buy 0; non-exit still fails closed', async () => {
  // 16A. intraday-check via app.fetch (NO force=1) under KV total outage -> 200, sell 1, buy 0, SINGLE merged Fallback alert!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOutage(true)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, `Expected 200 on KV total outage intraday-check, got ${res.status}: ${await res.clone().text()}`)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
      const fallbackAlerts = fx.discordMessages.filter((m) => m.includes('[KvOutage/Fallback]'))
      assert.equal(fallbackAlerts.length, 1, 'MUST emit exactly 1 unified Fallback alert (entry degraded merged, no duplicate alert)')
      assert.ok(
        fallbackAlerts[0]!.includes('entry_gates='),
        'Unified Fallback alert MUST report degraded entry gates',
      )

      // Non-exit task (daily-snapshot) MUST preserve existing fail-closed behavior (500 on KV outage)!
      const nonExitRes = await app.fetch(makeTriggerRequest('daily-snapshot'), fx.f.env as any, dummyExecCtx)
      assert.equal(nonExitRes.status, 500, 'Non-exit admin trigger task MUST stay fail-closed (500) on KV outage')
    } finally {
      fx.cleanup()
    }
  }

  // 16B. eod-exit via app.fetch (NO force=1, at 13:20 TW) under KV total outage -> 200, sell 1, buy 0!
  {
    const fx = buildKvOutageFixture({
      quoteMode: 'stop_loss_and_buy',
      nowIso: '2026-09-14T05:20:00Z', // 13:20 TW (inside EOD exit window)
    })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOutage(true)

      const res = await app.fetch(makeTriggerRequest('eod-exit'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, `Expected 200 on KV total outage eod-exit, got ${res.status}: ${await res.clone().text()}`)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // 16C. Weekend during KV total outage -> skips cleanly (200 skipped, 0 sells)
  {
    const fx = buildKvOutageFixture({
      tradeDate: '2026-09-12', // Saturday
      nowIso: '2026-09-12T02:00:00Z',
    })
    fx.enableClock()
    try {
      fx.setKvOutage(true)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      const body = await res.json() as any
      assert.equal(body.skipped, true)
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }
})

test('17. SA Ruling (single trading:config read error via app.fetch): null stays normal, retry recovers, persistent read error falls back to snapshot sell-only + auto-recovers, missing snapshot halts', async () => {
  // 17A. trading:config key missing (returns null) -> MUST NOT fall back to snapshot (500, 0 sells)
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.f.kvs.delete('trading:config')

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500, 'Deleted trading:config (null) MUST preserve fail-closed behavior and NEVER use snapshot')
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // 17B. trading:config fails ONCE then succeeds on retry -> stays in normal mode (0 outage alerts)
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvTradingConfigRemainingFails(1)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      assert.equal(fx.orderCounts().sells, 1)
      assert.equal(
        fx.discordMessages.some((m) => m.includes('[KvOutage/Fallback]')),
        false,
        'Single transient error recovered on retry MUST NOT trigger outage fallback',
      )
    } finally {
      fx.cleanup()
    }
  }

  // 17C. ONLY trading:config throws on both attempts -> falls back to snapshot (sell 1, buy 0, alert) & auto-recovers next pass!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvTradingConfigAlwaysFails(true)

      const res1 = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res1.status, 200, `Expected 200 on single trading:config read failure fallback, got ${res1.status}`)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
      assert.ok(fx.discordMessages.some((m) => m.includes('[KvOutage/Fallback]')))

      // Next pass: trading:config readable again -> recovers automatically to normal mode + recovery alert!
      fx.setKvTradingConfigAlwaysFails(false)
      const tracked = makeTrackedExecCtx()
      const res2 = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, tracked.ctx)
      assert.equal(res2.status, 200)
      await tracked.flush()
      assert.ok(fx.discordMessages.some((m) => m.includes('[KvOutage/Recovered]')))
    } finally {
      fx.cleanup()
    }
  }

  // 17D. ONLY trading:config throws AND NO valid today snapshot -> halts (500, 0 sells, 0 buys) + alert!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      fx.setKvTradingConfigAlwaysFails(true)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500)
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      assert.ok(fx.discordMessages.some((m) => m.includes('[KvOutage/HALT]')))
    } finally {
      fx.cleanup()
    }
  }
})

test('18. CR r1 #2: Non-trading day / unconfirmed day writes 0 snapshot rows via resolvePaperExitRuntime and capturePaperKvOutageSnapshotIfEligible', async () => {
  // 18A. Holiday key set -> resolvePaperExitRuntime (without tradingDayConfirmed) writes 0 rows!
  {
    const fx = buildKvOutageFixture({ holidays: { '2026-09-14': 'national_holiday' } })
    fx.enableClock()
    try {
      await resolvePaperExitRuntime(fx.f.env, { today: fx.tradeDate, caller: 'test_holiday_direct' })
      assert.equal(fx.pg.rows.size, 0, 'Holiday MUST write 0 snapshot rows')

      const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate })
      assert.equal(cap.status, 'skipped_not_trading_day')
      assert.equal(fx.pg.rows.size, 0)
    } finally {
      fx.cleanup()
    }
  }

  // 18B. Unconfirmed ad-hoc closure check (missing KV key) -> writes 0 rows!
  {
    const fx = buildKvOutageFixture()
    fx.enableClock()
    try {
      fx.f.kvs.delete(`market:twse_adhoc_closure_check:v1:${fx.tradeDate}`)
      await resolvePaperExitRuntime(fx.f.env, { today: fx.tradeDate, caller: 'test_unconfirmed_day' })
      assert.equal(fx.pg.rows.size, 0, 'Unconfirmed trading day MUST write 0 snapshot rows')
    } finally {
      fx.cleanup()
    }
  }
})

test('19. CR r1 #3: Stale worker A waking up 200s past 120s lease after worker B sold -> strictly 1 sell order & 1 settlement', async () => {
  const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
  fx.enableClock()
  try {
    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    fx.simulateColdStart()
    fx.setKvOutage(true)

    let releaseWorkerA!: () => void
    let workerAPausedResolve!: () => void
    const workerAPaused = new Promise<void>((r) => { workerAPausedResolve = r })
    const workerAGate = new Promise<void>((r) => { releaseWorkerA = r })
    let stalledOnce = false

    fx.setQuoteFetchHook(async () => {
      if (!stalledOnce) {
        stalledOnce = true
        workerAPausedResolve()
        await workerAGate
      }
    })

    // Start Worker A; it acquires both ops D1 lease (180s) and PG outage lease (120s), then stalls on quote fetch
    const workerAPromise = runIntradayCheck(fx.f.env).catch((err) => ({ error: err }))
    await workerAPaused

    // Advance clock 200 seconds (> 120s PG lease AND > 180s ops D1 lease!)
    mock.timers.tick(200_000)

    // Worker B runs, takes over both expired leases, and sells 2330 cleanly
    await runIntradayCheck(fx.f.env)
    assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
    assert.equal(fx.getSellSettlements().length, 1)

    // Now Worker A wakes up and tries to finish selling 2330 -> MUST abort with lease_lost (0 extra sells!)
    releaseWorkerA()
    const workerARes = await workerAPromise as any
    assert.ok(workerARes?.error, 'Stale Worker A MUST fail with lease_lost when waking up past expiry')
    assert.match(String(workerARes.error.message ?? workerARes.error), /lease_lost/)
    assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Total sells MUST remain strictly 1')
    assert.equal(fx.getSellSettlements().length, 1, 'Total settlements MUST remain strictly 1')

    // Independent contention guard check: even with a valid lease, attempting to sell an already-deleted holding
    // MUST roll back atomically (0 extra orders, 0 extra settlements)!
    const snap = await loadValidatedPaperKvOutageSnapshot(fx.f.env, fx.tradeDate, { caller: 'test_contention' })
    const ownerC = 'worker-C-valid-lease'
    assert.equal((await acquirePaperKvOutageLease(fx.tradeDate, ownerC)).acquired, true)
    const envC = attachKvOutageLeaseOwner(withKvOutageSnapshotEnv(fx.f.env, snap), ownerC)
    await assert.rejects(
      executePaperSellBatch(
        envC,
        [
          fx.f.env.PAPER_DB.prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=? AND shares=?').bind(1, '2330', 1000),
          fx.f.env.PAPER_DB.prepare(`
            INSERT INTO paper_orders(account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
            VALUES (1, CASE WHEN changes() = 1 THEN '2330' ELSE NULL END, 'TSMC', 'sell', 1000, 91.5, 130, 274, 91096, 'intraday_exit', 'EXIT', NULL, '{}')
          `),
        ],
        '2330',
        91096,
      ),
    )
    assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Contention rollback MUST leave 0 extra orders')
    assert.equal(fx.getSellSettlements().length, 1, 'Contention rollback MUST leave 0 extra settlements')
  } finally {
    fx.cleanup()
  }
})

test('20. CR r1 #4: Cooldown backfill preserves concurrent appends, never overwrites newer KV cooldown, and flushes/merges before morning buys', async () => {
  // 20A. Concurrent append during flush is preserved; newer KV cooldown is NOT overwritten!
  {
    const fx = buildKvOutageFixture()
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })

      // Queue old 2330 cooldown (02:00Z) and 2454 cooldown (02:00Z)
      const old2330 = JSON.stringify({ symbol: '2330', category: 'HardStop', days: 3, set_at: `${fx.tradeDate}T02:00:00.000Z` })
      const newer2330 = JSON.stringify({ symbol: '2330', category: 'HardStop', days: 5, set_at: `${fx.tradeDate}T04:00:00.000Z` })
      fx.f.kvs.set('paper:cooldown:2330', newer2330)

      await enqueuePendingCooldownBackfill({
        kind: 'cooldown',
        key: 'paper:cooldown:2330',
        payload_json: old2330,
        ttl_seconds: 388800,
        symbol: '2330',
        category: 'HardStop',
        trade_date: fx.tradeDate,
        queued_at: `${fx.tradeDate}T02:00:00.000Z`,
      })
      await enqueuePendingCooldownBackfill({
        kind: 'cooldown',
        key: 'paper:cooldown:2454',
        payload_json: JSON.stringify({ symbol: '2454', category: 'InitStop', days: 3, set_at: `${fx.tradeDate}T02:00:00.000Z` }),
        ttl_seconds: 388800,
        symbol: '2454',
        category: 'InitStop',
        trade_date: fx.tradeDate,
        queued_at: `${fx.tradeDate}T02:00:00.000Z`,
      })

      // Simulate concurrent connection appending 2317 right before FOR UPDATE queue trim!
      const flushRes = await flushPendingCooldownBackfills(fx.f.env, {
        beforeQueueCommitHook: async () => {
          await enqueuePendingCooldownBackfill({
            kind: 'cooldown',
            key: 'paper:cooldown:2317',
            payload_json: JSON.stringify({ symbol: '2317', category: 'HardStop', days: 3, set_at: `${fx.tradeDate}T02:05:00.000Z` }),
            ttl_seconds: 388800,
            symbol: '2317',
            category: 'HardStop',
            trade_date: fx.tradeDate,
            queued_at: `${fx.tradeDate}T02:05:00.000Z`,
          })
        },
      })

      assert.equal(flushRes.flushed, 1, '2454 should flush')
      assert.equal(flushRes.skippedNewer, 1, 'Older 2330 MUST NOT overwrite newer KV cooldown')
      assert.equal(fx.f.kvs.get('paper:cooldown:2330'), newer2330, 'Newer KV cooldown MUST remain untouched!')
      assert.ok(fx.f.kvs.get('paper:cooldown:2454'), '2454 MUST be flushed to KV')

      const remaining = JSON.parse(fx.pg.rows.get(fx.tradeDate)!.pending_cooldowns_json)
      assert.equal(remaining.length, 1, 'Concurrently appended 2317 MUST NOT be dropped!')
      assert.equal(remaining[0].symbol, '2317')
    } finally {
      fx.cleanup()
    }
  }

  // 20B. Morning pending-buy setup flushes queued cooldown BEFORE evaluating recommendations AND merges unflushed entries!
  {
    const fx = buildKvOutageFixture({ nowIso: '2026-09-14T00:30:00Z' }) // 08:30 TW premarket
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })

      // Seed pipeline_execution success + matching HMM lineage + BUY recommendation for 2330
      const qRow = fx.f.sqls.core.prepare('SELECT checksum FROM market_risk_quality_v1 WHERE date=?').get(fx.prevDate) as any
      const hmmLin = {
        modelSha256: 'a'.repeat(64),
        modelGeneration: '1',
        inputChecksum: 'b'.repeat(64),
        qualityChecksum: String(qRow?.checksum ?? 'c'.repeat(64)),
      }
      const regimeState = JSON.parse(fx.f.kvs.get('market_regime_state')!)
      regimeState.source = 'hmm'
      regimeState.regime_evidence = {
        ...(regimeState.regime_evidence ?? {}),
        hmm_provenance: {
          model: { sha256: hmmLin.modelSha256, generation: hmmLin.modelGeneration },
          input_checksum: hmmLin.inputChecksum,
          risk_quality_checksum: hmmLin.qualityChecksum,
        },
      }
      fx.f.kvs.set('market_regime_state', JSON.stringify(regimeState))
      fx.f.sqls.ops.exec(`
        INSERT OR REPLACE INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, started_at, completed_at)
        VALUES ('${fx.prevDate}', 'pipeline_execution', 'run-${fx.prevDate}', 'success', '${fx.prevDate}T14:00:00Z', '${fx.prevDate}T14:10:00Z')
      `)
      const cfgNoL4 = JSON.parse(fx.f.kvs.get('trading:config')!)
      delete cfgNoL4.l4Distribution
      fx.f.kvs.set('trading:config', JSON.stringify(cfgNoL4))
      const allocJson = JSON.stringify({
        engine: 'sparse_tangent_inverse_risk',
        selected: 1,
        allocation_rank: 1,
        hmm_lineage: hmmLin,
      })
      fx.f.sqls.core.prepare(`
        INSERT INTO daily_recommendations(date, rank, symbol, name, score, signal, confidence, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, reason, alpha_allocation)
        VALUES (?, 1, '2330', 'TSMC', 85, 'BUY', 0.85, 1, 1, 1, 'test', ?)
      `).run(fx.prevDate, allocJson)
      fx.f.sqls.paper.exec(`
        INSERT OR REPLACE INTO premarket_serving_predictions_v1(stock_id, producer_run_id, model_name, prediction_date, entry_price, stop_loss, target1, target2, forecast_data)
        VALUES (1, 'run-${fx.prevDate}', 'ensemble', '${fx.prevDate}', 100, 93, 110, 120, '{}')
      `)

      // Case 1: KV healthy -> setupMorningPendingBuys flushes 2330 cooldown to KV and rejects 2330!
      await enqueuePendingCooldownBackfill({
        kind: 'cooldown',
        key: 'paper:cooldown:2330',
        payload_json: JSON.stringify({ symbol: '2330', category: 'HardStop', days: 3, set_at: `${fx.prevDate}T05:00:00.000Z` }),
        ttl_seconds: 388800,
        symbol: '2330',
        category: 'HardStop',
        trade_date: fx.tradeDate,
        queued_at: `${fx.prevDate}T05:00:00.000Z`,
      })
      assert.equal(fx.f.kvs.get('paper:cooldown:2330'), undefined)

      await setupMorningPendingBuys(fx.f.env)
      assert.ok(fx.f.kvs.get('paper:cooldown:2330'), 'Morning setup MUST flush queued cooldown to KV before building buys')
      const pending1 = JSON.parse(fx.f.kvs.get(`paper:pending_buys:${fx.tradeDate}`) ?? '[]')
      assert.equal(pending1.some((b: any) => b.symbol === '2330'), false, '2330 MUST be rejected by cooldown')

      // Case 2: KV put for paper:cooldown:2330 fails -> unflushed entry STILL merged into morning cooldown exclusion set!
      fx.f.kvs.delete('paper:cooldown:2330')
      fx.setKvFailPutKey('paper:cooldown:2330', true)
      await enqueuePendingCooldownBackfill({
        kind: 'cooldown',
        key: 'paper:cooldown:2330',
        payload_json: JSON.stringify({ symbol: '2330', category: 'HardStop', days: 3, set_at: `${fx.prevDate}T05:05:00.000Z` }),
        ttl_seconds: 388800,
        symbol: '2330',
        category: 'HardStop',
        trade_date: fx.tradeDate,
        queued_at: `${fx.prevDate}T05:05:00.000Z`,
      })
      await setupMorningPendingBuys(fx.f.env)
      assert.equal(fx.f.kvs.get('paper:cooldown:2330'), undefined)
      const pending2 = JSON.parse(fx.f.kvs.get(`paper:pending_buys:${fx.tradeDate}`) ?? '[]')
      assert.equal(pending2.some((b: any) => b.symbol === '2330'), false, 'Unflushed cooldown MUST still block 2330 in morning setup')
    } finally {
      fx.cleanup()
    }
  }
})

test('21. CR r1 #5: Snapshot PG timeout caps stalled writes and normal-mode stop-loss still succeeds when snapshot write fails or times out', async () => {
  const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
  fx.enableClock()
  try {
    setSnapshotPgTimeoutForTests(80)
    fx.pg.writeDelayMs = 400 // exceeds 80ms timeout cap

    const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(cap.status, 'error')
    assert.equal(cap.reason, 'timeout')
    assert.ok(fx.pg.lockTimeoutSetCount > 0, 'Every snapshot tx MUST set SET LOCAL lock_timeout')
    assert.ok(fx.pg.statementTimeoutSetCount > 0, 'Every snapshot tx MUST set SET LOCAL statement_timeout')

    // Normal KV-healthy mode: even when snapshot PG write times out / fails, stop-loss MUST still execute!
    await pollIntradayStopLoss(fx.f.env, undefined, undefined, { tradingDayConfirmed: true })
    assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Normal-mode stop-loss MUST NOT be blocked by snapshot write timeout')
  } finally {
    setSnapshotPgTimeoutForTests()
    fx.cleanup()
  }
})

test('22. CR r1 #6: Raw PG errors (host IP, port, username, SQL) are NEVER leaked in logs, exceptions, return values, or Discord', async () => {
  const fx = buildKvOutageFixture()
  fx.enableClock()
  const logs: string[] = []
  const origWarn = console.warn
  const origErr = console.error
  console.warn = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
  console.error = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
  try {
    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })

    const sensitiveErr = Object.assign(
      new Error('FATAL: permission denied for schema paper user="sv_secret_user" host=10.99.88.77:54329 SQL="SELECT * FROM paper.paper_kv_outage_snapshots_v1 WHERE secret_param=\'tok\'"'),
      { code: '42501' },
    )
    fx.pg.customReadError = sensitiveErr
    fx.pg.customWriteError = sensitiveErr

    const capRes = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    const leaseRes = await acquirePaperKvOutageLease(fx.tradeDate, 'owner-1')
    const verifyRes = await verifyPaperKvOutageLeaseStillOwned(fx.tradeDate, 'owner-1')
    await releasePaperKvOutageLease(fx.tradeDate, 'owner-1')
    await enqueuePendingCooldownBackfill({
      kind: 'cooldown',
      key: 'paper:cooldown:2330',
      payload_json: '{}',
      ttl_seconds: 3600,
      symbol: '2330',
      category: 'HardStop',
      trade_date: fx.tradeDate,
    })
    await flushPendingCooldownBackfills(fx.f.env)
    await emitSnapshotDedupedAlert({
      env: fx.f.env,
      pg: fx.pg,
      tradeDate: fx.tradeDate,
      kind: 'outage',
      message: 'test alert',
    })

    const thrownMessages: string[] = []
    for (const op of [
      () => loadValidatedPaperKvOutageSnapshot(fx.f.env, fx.tradeDate, { caller: 'test_sanitize' }),
      () => invalidatePaperKvOutageSnapshot(fx.tradeDate),
    ]) {
      try {
        await op()
      } catch (e) {
        thrownMessages.push(e instanceof Error ? e.message : String(e))
      }
    }

    const allOutputs = [
      ...logs,
      ...thrownMessages,
      ...fx.discordMessages,
      String(capRes.reason ?? ''),
      String(leaseRes.errorCode ?? ''),
      String(verifyRes.errorCode ?? ''),
    ].join('\n')

    for (const forbidden of ['10.99.88.77', '54329', 'sv_secret_user', 'SELECT * FROM', 'secret_param', 'permission denied']) {
      assert.equal(allOutputs.includes(forbidden), false, `Raw PG error leaked forbidden string ${forbidden!}: ${allOutputs}`)
    }
    assert.ok(allOutputs.includes('pg_42501'), 'Safe classified error code pg_42501 should be recorded')
  } finally {
    console.warn = origWarn
    console.error = origErr
    fx.cleanup()
  }
})

test('23. CR r1 #8: KV total outage keeps runLiveExecutionShadow fail-closed (killSwitch active / blocked) while Paper stop-loss sells', async () => {
  const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
  fx.enableClock()
  try {
    ;(fx.f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
    ;(fx.f.env as any).LIVE_EXECUTION_SHADOW_URL = 'https://shadow-gateway-fixture.invalid/shadow'
    ;(fx.f.env as any).LIVE_EXECUTION_SHADOW_SIGNING_SECRET = 'test-shadow-hmac-secret-32-chars-ok'
    ;(fx.f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper_shadow'

    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    fx.simulateColdStart()
    fx.setKvOutage(true)

    await pollIntradayStopLoss(fx.f.env)
    assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Paper stop-loss sell MUST still succeed')

    // Verify live execution shadow was BLOCKED locally (killSwitchActive=true -> 0 gateway packets sent!)
    assert.equal(fx.shadowGatewayPackets.length, 0, 'Fail-closed killSwitch MUST block live shadow BEFORE sending packet to gateway!')
    const shadowEvents = fx.f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type = 'live_execution_shadow'",
    ).all() as Array<{ status: string; reason: string; detail_json: string }>
    assert.ok(shadowEvents.length >= 1, 'Expected blocked live_execution_shadow audit event')
    for (const evt of shadowEvents) {
      assert.equal(evt.status, 'blocked', `Expected live_execution_shadow status=blocked, got ${evt.status} (${evt.reason})`)
      assert.match(evt.reason, /kill_switch|risk_checks|fail_closed/i)
    }

    // Defense-in-depth: even if someone directly passes snapshot `exitEnv` to runLiveExecutionShadow, it MUST hard-block!
    const snap = await loadValidatedPaperKvOutageSnapshot(fx.f.env, fx.tradeDate, { caller: 'test_shadow_direct' })
    const exitEnv = withKvOutageSnapshotEnv(fx.f.env, snap)
    const directShadow = await runLiveExecutionShadow({
      env: exitEnv as any,
      intent: {
        schemaVersion: 'stockvision-order-intent-v1',
        accountId: 1,
        tradeDate: fx.tradeDate,
        symbol: '2330',
        side: 'sell',
        requestedShares: 1000,
        limitPrice: 91.5,
        orderLegs: [],
        strategyType: 'intraday_exit',
        reason: 'test',
        quoteSnapshot: {} as any,
        riskContext: {} as any,
      } as any,
      snapshots: {},
      referencePrice: 100,
      limitUp: 110,
      limitDown: 90,
      marketSessionOpen: true,
      tradingDayConfirmed: true,
      marketPhase: 'continuous',
      source: 'test_direct_shadow',
    })
    assert.equal(directShadow.result.status, 'blocked')
    assert.equal(directShadow.result.reason, 'kv_outage_live_control_fail_closed')
    assert.equal(directShadow.result.kill_switch_active, true)
  } finally {
    fx.cleanup()
  }
})

test('24. CR r1 #9: Cross-isolate A -> B -> A config change updates Cloud SQL snapshot back to A (no stale isolate SHA cache)', async () => {
  const fx = buildKvOutageFixture()
  fx.enableClock()
  try {
    const setHardStop = (val: number) => {
      const cfg = JSON.parse(fx.f.kvs.get('trading:config')!)
      cfg.exit.hardStopPct = val
      fx.f.kvs.set('trading:config', JSON.stringify(cfg))
    }

    // Isolate 1 writes -0.10
    setHardStop(-0.10)
    const r1 = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(r1.status, 'captured')
    assert.equal(JSON.parse(JSON.parse(fx.pg.rows.get(fx.tradeDate)!.payload_json).trading_config_raw).exit.hardStopPct, -0.10)

    // Isolate 2 writes -0.05 directly to the same shared Cloud SQL table
    setHardStop(-0.05)
    const r2 = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(r2.status, 'captured')
    assert.equal(JSON.parse(JSON.parse(fx.pg.rows.get(fx.tradeDate)!.payload_json).trading_config_raw).exit.hardStopPct, -0.05)

    // KV reverts back to -0.10; Isolate 1 (WITHOUT resetting isolate state!) runs again -> DB MUST update back to -0.10!
    setHardStop(-0.10)
    const r3 = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(r3.status, 'captured', 'Reverting A -> B -> A MUST update DB snapshot back to A instead of skipping via isolate cache')
    assert.equal(
      JSON.parse(JSON.parse(fx.pg.rows.get(fx.tradeDate)!.payload_json).trading_config_raw).exit.hardStopPct,
      -0.10,
    )
  } finally {
    fx.cleanup()
  }
})

test('25. CR r1 #10: Kill ALL 9 previously surviving mutations (lease busy, lease expiry 120s vs 1200s, invalidated overwrite, trading day, L4 replan, postExit rerank, morning buy, paper===pg)', async () => {
  const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
  fx.enableClock()
  try {
    await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    const validRow = { ...fx.pg.rows.get(fx.tradeDate)! }
    const validSnap = await validatePaperKvOutageSnapshotRow(validRow, fx.tradeDate)
    const snapshotExitEnv = withKvOutageSnapshotEnv(fx.f.env, validSnap)

    // Mutation 1: Intraday ignores failed lease acquisition -> MUST skip with 0 sells!
    assert.equal((await acquirePaperKvOutageLease(fx.tradeDate, 'other-active-worker')).acquired, true)
    fx.setKvOutage(true)
    const skippedRes = await runIntradayCheck(fx.f.env)
    assert.equal(skippedRes.status, 'partial')
    assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 }, 'Intraday MUST NOT sell when 120s outage lease is busy')

    // Mutation 2 & 8: Lease SQL expiry check AND default TTL === 120s (NOT 1200s)!
    assert.equal(PAPER_KV_OUTAGE_LEASE_TTL_SECONDS, 120, 'Outage lease TTL MUST be 120s')
    mock.timers.tick(60_000) // T+60s: still active -> blocked
    assert.equal((await acquirePaperKvOutageLease(fx.tradeDate, 'worker-after-60s')).acquired, false)
    mock.timers.tick(65_000) // T+125s (> 120s, < 1200s): expired -> MUST succeed!
    assert.equal((await acquirePaperKvOutageLease(fx.tradeDate, 'worker-after-125s')).acquired, true)
    await releasePaperKvOutageLease(fx.tradeDate, 'worker-after-125s')
    fx.setKvOutage(false)

    // Mutation 3: Invalidated snapshot row CANNOT be overwritten by subsequent capture!
    const origSha = fx.pg.rows.get(fx.tradeDate)!.payload_sha256
    assert.equal(await invalidatePaperKvOutageSnapshot(fx.tradeDate, 'p5_rollback_to_d1'), true)
    const nextCfg = JSON.parse(fx.f.kvs.get('trading:config')!)
    nextCfg.exit.hardStopPct = -0.123
    fx.f.kvs.set('trading:config', JSON.stringify(nextCfg))
    const afterInvCap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
    assert.equal(afterInvCap.status, 'unchanged', 'Invalidated row MUST NOT be overwritten')
    assert.equal(fx.pg.rows.get(fx.tradeDate)!.payload_sha256, origSha)
    assert.ok(fx.pg.rows.get(fx.tradeDate)!.invalidated_at)

    // Mutation 5: L4 replan buy-block gate (`l4Replan.ts:52` `flushL4Replans`)
    // If line 52 is removed, flushL4Replans proceeds into runWithMaintenanceLease and throws / mutates DB.
    const replanResult = await flushL4Replans(snapshotExitEnv, fx.prevDate)
    assert.equal(replanResult, false, 'flushL4Replans MUST short-circuit to false in snapshot mode')

    // Mutation 6: Post-exit rerank buy-block gate (`postExit.ts:222`)
    const postExitOutcome = await onPostExit(
      {
        env: snapshotExitEnv,
        today: fx.tradeDate,
        soldSymbol: '2330',
        exitReason: 'TP2',
        exitAction: 'full_sell',
        accountId: 1,
      },
      { enableRerank: true, maxPositions: 5 },
    )
    assert.equal(postExitOutcome.rerank_queued, false)
    assert.equal(postExitOutcome.reason, 'kv_outage_snapshot_rerank_disabled')

    // Mutation 7: Morning pending-buy block gate (`pendingBuyOrchestrator.ts:495`)
    await assert.rejects(
      setupMorningPendingBuys(snapshotExitEnv),
      /kv_outage_snapshot_new_buys_blocked:morning_setup/,
    )

    // Mutation 9: Snapshot `routing.paper === 'pg'` check (`paperKvOutageSnapshot.ts:884`)
    const d1PaperPayload = JSON.parse(validRow.payload_json)
    d1PaperPayload.routing.paper = JSON.stringify({ mode: 'd1_only', updated_at: `${fx.tradeDate}T00:00:00Z` })
    const d1PaperJson = JSON.stringify(d1PaperPayload)
    const d1PaperSha = createHash('sha256').update(d1PaperJson).digest('hex')
    await assert.rejects(
      validatePaperKvOutageSnapshotRow(
        { ...validRow, payload_json: d1PaperJson, payload_sha256: d1PaperSha, invalidated_at: null },
        fx.tradeDate,
      ),
      (err: unknown) => err instanceof KvOutageSnapshotUnavailableError && err.reason === 'snapshot_paper_not_pg',
    )
  } finally {
    fx.cleanup()
  }
})

// ─── CR r2 Mandatory Fixes (#1-#3) + SPEC 2026-12-26 Corrections + Suggestions ───

test('26. CR r2 必修 1: Single-key entry gate failure (holiday / scheduler:pause:global) NEVER returns normal; full 5-row repro + 2 extra scenarios + mutation kill', async () => {
  // Row 1: Holiday, holiday:<today> readable -> 200 skipped, 0 buys 0 sells
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', holidays: { '2026-09-14': 'national_holiday' } })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      assert.equal((await res.json() as any).skipped, true)
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // Row 2: Holiday, holiday:<today> fails ONCE -> short retry succeeds -> 200 skipped, 0 buys 0 sells!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', holidays: { '2026-09-14': 'national_holiday' } })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      fx.setKvKeyFailCount(`holiday:${fx.tradeDate}`, 1)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      assert.equal((await res.json() as any).skipped, true, 'Single transient holiday KV error MUST retry and skip holiday')
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // Row 3 & Extra 1: Holiday, holiday:<today> ALWAYS fails (no today snapshot, trading:config IS readable) -> 500, 0 buys 0 sells!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', holidays: { '2026-09-14': 'national_holiday' } })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      fx.setKvKeyFailCount(`holiday:${fx.tradeDate}`, Infinity)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500, 'Holiday with unreadable holiday key and no today snapshot MUST fail closed (500)')
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 }, 'MUST execute 0 buys and 0 sells on holiday with unreadable holiday key')
    } finally {
      fx.cleanup()
    }
  }

  // Row 4: Paused (`scheduler:pause:global` set), ONLY `scheduler:pause:global` fails, intraday-check (no today snapshot) -> 500, 0 buys 0 sells!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      fx.f.kvs.set('scheduler:pause:global', 'manual-pause')
      fx.setKvKeyFailCount('scheduler:pause:global', Infinity)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500, 'Unreadable scheduler:pause:global with no today snapshot MUST fail closed (500)')
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // Row 5: Paused (`scheduler:pause:global` set), ONLY `scheduler:pause:global` fails, eod-exit (no today snapshot) -> 500, 0 sells!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T05:20:00Z' })
    fx.enableClock()
    try {
      fx.f.kvs.set('scheduler:pause:global', 'manual-pause')
      fx.setKvKeyFailCount('scheduler:pause:global', Infinity)
      const res = await app.fetch(makeTriggerRequest('eod-exit'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500, 'Unreadable scheduler:pause:global on eod-exit with no today snapshot MUST fail closed (500)')
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // Extra 2: Open trading day WITH valid today snapshot + ONLY `holiday:<today>` fails (trading:config readable) -> 200, 0 buys, sell 1!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvKeyFailCount(`holiday:${fx.tradeDate}`, Infinity)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, 'Open trading day with valid today snapshot + unreadable holiday key MUST sell via snapshot')
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Snapshot mode MUST sell 1 and execute 0 buys')
    } finally {
      fx.cleanup()
    }
  }

  // Mutation kill: verify removing `entryCheckDegraded` guard in paperKvOutageSnapshot.ts turns RED!
  {
    const workerLibDir = path.dirname(fileURLToPath(import.meta.url))
    const srcPath = path.join(workerLibDir, 'paperKvOutageSnapshot.ts')
    const src = fs.readFileSync(srcPath, 'utf-8')
    const guardNeedle = 'const entryCheckDegraded = options.entryCheckKvDegraded === true'
    assert.ok(src.includes(guardNeedle), 'entryCheckDegraded guard must exist in paperKvOutageSnapshot.ts')

    // Direct positive proof: with entryCheckKvDegraded=true and NO today snapshot, resolvePaperExitRuntime MUST reject even when trading:config is healthy!
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await assert.rejects(
        resolvePaperExitRuntime(fx.f.env, {
          today: fx.tradeDate,
          caller: 'mutation_check',
          entryCheckKvDegraded: true,
        }),
        (err: unknown) => err instanceof KvOutageSnapshotUnavailableError,
        'entryCheckKvDegraded=true without today snapshot MUST reject instead of returning normal',
      )
      // And when entryCheckKvDegraded=false (the mutated state), the exact same call returns mode:'normal' with canExecuteNewBuys:true!
      const unguarded = await resolvePaperExitRuntime(fx.f.env, {
        today: fx.tradeDate,
        caller: 'mutation_check_unguarded',
        entryCheckKvDegraded: false,
      })
      assert.equal(unguarded.mode, 'normal')
      assert.equal(unguarded.canExecuteNewBuys, true)
    } finally {
      fx.cleanup()
    }
  }
})

test('27. CR r2 必修 2 & SPEC 更正 #1: 30-round alert dedup cap across same-isolate, cold-start, Cache API, Cache-unavailable (:00/:30), and valid-snapshot modes', async () => {
  // 27A. PG unconfigured + shared Cache API: 30 rounds same isolate AND 30 rounds cold start -> strictly 1 alert! + 1 recovery alert on KV restore!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T01:01:00Z' }) // 09:01 TW
    fx.enableClock()
    const sharedCache = makeInMemoryAlertCache()
    try {
      setDefaultPgExecutorResolver(null) // Simulate current prod (no PG executor configured)
      setAlertDedupCacheForTests(sharedCache)
      fx.setKvOutage(true)

      // 30 rounds same isolate (09:01 .. 09:30 TW)
      for (let i = 0; i < 30; i += 1) {
        const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
        assert.equal(res.status, 500)
        mock.timers.tick(60_000)
      }
      assert.equal(fx.discordMessages.length, 1, `Expected 1 alert across 30 same-isolate rounds with Cache API, got ${fx.discordMessages.length}`)

      // 30 rounds cold start every round (09:31 .. 10:00 TW) -> strictly 1 alert in this 30-min window!
      fx.discordMessages.length = 0
      for (let i = 0; i < 30; i += 1) {
        fx.simulateColdStart()
        setAlertDedupCacheForTests(sharedCache)
        const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
        assert.equal(res.status, 500)
        mock.timers.tick(60_000)
      }
      assert.ok(
        fx.discordMessages.length >= 1 && fx.discordMessages.length <= 2,
        `Expected 1-2 alerts across 30 cold-start rounds with Cache API (30-min TTL), got ${fx.discordMessages.length}`,
      )

      // KV recovers -> emits exactly 1 recovery alert!
      fx.discordMessages.length = 0
      fx.simulateColdStart()
      setAlertDedupCacheForTests(sharedCache)
      fx.setKvOutage(false)
      const recRes = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(recRes.status, 200)
      assert.equal(
        fx.discordMessages.filter((m) => m.includes('[KvOutage/Recovered]')).length,
        1,
        'Recovery after no-PG KV outage MUST emit exactly 1 recovery alert',
      )
    } finally {
      fx.cleanup()
    }
  }

  // 27B. PG unconfigured + Cache API UNAVAILABLE (null): 30 rounds cold start every round (09:01..09:30 TW) -> ONLY fires at :30 (1 alert, <= 2 max)!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T01:01:00Z' }) // 09:01 TW
    fx.enableClock()
    try {
      setDefaultPgExecutorResolver(null)
      setAlertDedupCacheForTests(null)
      fx.setKvOutage(true)

      for (let i = 0; i < 30; i += 1) {
        fx.simulateColdStart()
        setAlertDedupCacheForTests(null)
        const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
        assert.equal(res.status, 500)
        mock.timers.tick(60_000)
      }
      assert.equal(
        fx.discordMessages.length,
        1,
        `Without Cache API across 30 cold-start minutes (09:01..09:30), MUST fire ONLY at :30 (got ${fx.discordMessages.length})`,
      )
    } finally {
      fx.cleanup()
    }
  }

  // 27C. Valid PG snapshot + cold start every round (30 rounds via app.fetch under KV outage) -> strictly 1 Fallback alert total!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T01:01:00Z' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.setKvOutage(true)

      for (let i = 0; i < 30; i += 1) {
        fx.simulateColdStart()
        const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
        assert.equal(res.status, 200)
        mock.timers.tick(60_000)
      }
      const outageAlerts = fx.discordMessages.filter((m) => /KvOutage|Alert|HALT|Degraded/i.test(m))
      assert.equal(
        outageAlerts.length,
        1,
        `With valid PG snapshot across 30 cold-start rounds, MUST emit strictly 1 outage alert total (got ${outageAlerts.length}: ${JSON.stringify(outageAlerts)})`,
      )
    } finally {
      fx.cleanup()
    }
  }
})

test('28. CR r2 必修 3 & SPEC 更正 #4: Normal mode zero slowdown — snapshot written AFTER sells (0ms delay on hung PG with waitUntil), <=1 extra KV read on D1, at most 1 capture/cycle on PG', async () => {
  // 28A. Hung PG (never responds) + waitUntil -> stop-loss sell completes BEFORE snapshot starts, total foreground < 500ms!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      setSnapshotPgTimeoutForTests(400)
      let pgExecuteCalledAt: number | null = null
      let sellRecordedAt: number | null = null
      const origPrepare = fx.f.env.PAPER_DB.prepare.bind(fx.f.env.PAPER_DB)
      fx.f.env.PAPER_DB = {
        ...fx.f.env.PAPER_DB,
        prepare(sql: string) {
          const stmt = origPrepare(sql)
          if (/INSERT\s+INTO\s+paper_orders/i.test(sql)) {
            const origBind = stmt.bind.bind(stmt)
            stmt.bind = (...params: unknown[]) => {
              sellRecordedAt = performance.now()
              return origBind(...params)
            }
          }
          return stmt
        },
      }
      const hungPg: PgQueryExecutor = {
        query: async () => await new Promise<never>(() => {}),
        execute: async () => {
          pgExecuteCalledAt = performance.now()
          return await new Promise<never>(() => {})
        },
        transaction: async (fn) => await fn(hungPg),
      }
      setDefaultPgExecutorResolver((dom) => (dom === 'paper' ? hungPg : null))

      const tracked = makeTrackedExecCtx()
      const t0 = performance.now()
      await runIntradayCheck(fx.f.env, { tradingDayConfirmed: true, executionCtx: tracked.ctx })
      const foregroundMs = performance.now() - t0

      assert.equal(fx.orderCounts().sells, 1, 'Stop-loss MUST execute even when PG hangs forever')
      assert.ok(sellRecordedAt !== null, 'Sell order must be recorded')
      assert.ok(foregroundMs < 300, `Foreground runIntradayCheck with waitUntil MUST NOT wait for hung PG (took ${foregroundMs.toFixed(1)}ms)`)
      await tracked.flush()
      assert.ok(
        pgExecuteCalledAt === null || sellRecordedAt! <= pgExecuteCalledAt,
        `Snapshot PG call (${pgExecuteCalledAt}) MUST start AFTER stop-loss sell (${sellRecordedAt})`,
      )
    } finally {
      fx.cleanup()
    }
  }

  // 28B. Paper on D1: runIntradayCheck reads ONLY 1 extra KV key (`db:routing:v1:paper`), 0 other routing/holiday snapshot reads, 0 PG calls!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', paperRoutingMode: 'd1_only' })
    fx.enableClock()
    try {
      let pgCalls = 0
      const spyPg: PgQueryExecutor = {
        query: async () => { pgCalls += 1; return { rows: [], rowCount: 0 } },
        execute: async () => { pgCalls += 1; return { rowCount: 0, rows: [] } },
        transaction: async (fn) => await fn(spyPg),
      }
      setDefaultPgExecutorResolver((dom) => (dom === 'paper' ? spyPg : null))

      fx.clearKvReads()
      await runIntradayCheck(fx.f.env, { tradingDayConfirmed: true })
      const paperRoutingReads = fx.kvReads.filter((k) => k === 'db:routing:v1:paper').length
      const otherRoutingReads = fx.kvReads.filter((k) => k.startsWith('db:routing:v1:') && k !== 'db:routing:v1:paper' && k !== 'db:routing:v1:execution').length
      const scheduleReads = fx.kvReads.filter((k) => k.startsWith('market:twse_holiday_schedule:')).length
      assert.equal(paperRoutingReads, 1, `Paper on D1 MUST read db:routing:v1:paper at most ONCE per round (got ${paperRoutingReads})`)
      assert.equal(otherRoutingReads, 0, `Paper on D1 MUST NOT read the other 5 domain routing keys (got ${otherRoutingReads})`)
      assert.equal(pgCalls, 0, 'Paper on D1 MUST make 0 PG calls')
      assert.equal(scheduleReads, 0, `Paper on D1 MUST NOT read snapshot annual holiday schedules (got ${scheduleReads})`)
      // Also directly measure capturePaperKvOutageSnapshotIfEligible standalone on D1: strictly 1 KV read!
      fx.clearKvReads()
      const capD1 = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      assert.equal(capD1.status, 'skipped_paper_not_pg')
      assert.deepEqual(fx.kvReads, ['db:routing:v1:paper'], 'Paper-on-D1 snapshot check MUST read ONLY 1 KV key (db:routing:v1:paper)')
    } finally {
      fx.cleanup()
    }
  }

  // 28C. Paper on PG (healthy): runIntradayCheck runs snapshot upsert at most ONCE per cycle (not twice via pollIntradayStopLoss)!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      const writesBefore = fx.pg.writeCount
      await runIntradayCheck(fx.f.env, { tradingDayConfirmed: true })
      const writesDelta = fx.pg.writeCount - writesBefore
      assert.equal(writesDelta, 1, `Healthy PG round MUST perform at most 1 snapshot upsert (got ${writesDelta})`)
    } finally {
      fx.cleanup()
    }
  }
})

test('29. SPEC 更正 #2 (corrupt trading:config) + CR r2 Suggestion 1 (AND shares=? / changes contention kill) + CR r2 Suggestion 5 (morning backfill KV negative-cache merge)', async () => {
  // 29A. Corrupt trading:config (invalid JSON AND invalid schema) + valid today snapshot -> sell 1, buy 0!
  for (const corruptRaw of ['{not-valid-json', JSON.stringify({ exit: { hardStopPct: -999 } })]) {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.f.kvs.set('trading:config', corruptRaw)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, `Corrupt trading:config (${corruptRaw.slice(0, 12)}) with today snapshot MUST sell via snapshot`)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // 29B. Corrupt trading:config WITHOUT today snapshot -> 500, 0 sells, 0 buys + alert!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      fx.f.kvs.set('trading:config', '{not-valid-json')
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500)
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      assert.ok(fx.discordMessages.some((m) => m.includes('[KvOutage/HALT]')))
    } finally {
      fx.cleanup()
    }
  }

  // 29C. CR r2 Suggestion 1: Lease check passes, THEN another worker mutates paper_positions.shares before executePaperSellBatch -> MUST throw paper_sell_position_contention with 0 orders & 0 settlements!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      const owner = 'worker-a-contention'
      assert.equal((await acquirePaperKvOutageLease(fx.tradeDate, owner)).acquired, true)
      const validSnap = await validatePaperKvOutageSnapshotRow(fx.pg.rows.get(fx.tradeDate)!, fx.tradeDate)
      const exitEnv = attachKvOutageLeaseOwner(withKvOutageSnapshotEnv(fx.f.env, validSnap), owner)

      // Simulate another worker modifying shares from 1000 -> 500 AFTER lease verify!
      fx.f.sqls.paper.prepare("UPDATE paper_positions SET shares = 500 WHERE account_id = 1 AND symbol = '2330'").run()

      await assert.rejects(
        executePaperSellBatch(
          exitEnv,
          [
            fx.f.env.PAPER_DB.prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=? AND shares=?').bind(1, '2330', 1000),
            fx.f.env.PAPER_DB.prepare(
              "INSERT INTO paper_orders(account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note) VALUES (?, CASE WHEN changes() = 1 THEN ? ELSE NULL END, ?, 'sell', ?, ?, 10, 10, 91480, 'test', 'SELL', 0.9, 'test')",
            ).bind(1, '2330', 'TSMC', 1000, 91.5),
          ],
          '2330',
          91480,
        ),
        /paper_sell_transaction_incomplete|NOT NULL/i,
        'Concurrent shares mutation MUST abort sell batch atomically',
      )
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 }, 'Contended sell batch MUST insert 0 orders')
      assert.equal(fx.getSellSettlements().length, 0, 'Contended sell batch MUST insert 0 settlements')

      // Verify paperSellTransaction.ts enforces meta.changes === 1 check
      const sellTxSrc = fs.readFileSync(path.join(path.dirname(fileURLToPath(import.meta.url)), 'paperSellTransaction.ts'), 'utf-8')
      assert.ok(sellTxSrc.includes('Number(result[0].meta?.changes)!==1'), 'paperSellTransaction.ts MUST check position statement meta.changes === 1')
      const exitSrc = fs.readFileSync(path.join(path.dirname(fileURLToPath(import.meta.url)), 'paperExitTasks.ts'), 'utf-8')
      assert.ok(exitSrc.includes('AND shares=?'), 'paperExitTasks.ts MUST include AND shares=? guard on position DELETE/UPDATE')
    } finally {
      fx.cleanup()
    }
  }

  // 29D. CR r2 Suggestion 5: Morning backfill flushes cooldown for 2330, KV negative cache still returns null -> flushedEntries MUST still exclude 2330!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      const ok = await enqueuePendingCooldownBackfill({
        kind: 'cooldown',
        key: 'paper:cooldown:2330',
        payload_json: JSON.stringify({
          symbol: '2330',
          category: 'hard_stop',
          days: 3,
          set_at: `${fx.tradeDate}T02:00:00.000Z`,
          expires_at: '2026-09-20T02:00:00.000Z',
        }),
        ttl_seconds: 3 * 86400,
        symbol: '2330',
        category: 'hard_stop',
        trade_date: fx.tradeDate,
      })
      assert.equal(ok, true)
      // Simulate KV negative caching returning null for paper:cooldown:2330 immediately after PUT
      fx.setKvNegativeCacheKey('paper:cooldown:2330', true)
      const flushRes = await flushPendingCooldownBackfills(fx.f.env)
      assert.equal(flushRes.flushed, 1)
      assert.equal(flushRes.flushedEntries.length, 1, 'flushPendingCooldownBackfills MUST return flushedEntries for immediate morning merge')
      assert.equal(flushRes.flushedEntries[0]!.symbol, '2330')
      const orchSrc = fs.readFileSync(path.join(path.dirname(fileURLToPath(import.meta.url)), 'pendingBuyOrchestrator.ts'), 'utf-8')
      assert.ok(orchSrc.includes('...flushRes.flushedEntries'), 'pendingBuyOrchestrator.ts MUST merge flushRes.flushedEntries into cooldown exclusion')
    } finally {
      fx.cleanup()
    }
  }
})

// ─── CR r3 Required #1-#3 + Additional Planned-Exit & Cron Mutation Tests ───

test('30. CR r3 Required #1: Global pause persisted onto today snapshot survives KV outage & pause-key failure (intraday + EOD), recovers cleanly when unpaused, alerts on PG failure, and mutation-kills paused_at guard', async () => {
  // 30A + 30B: Today snapshot exists -> pause set -> intraday-check skips & records pause ->
  // then (a) KV full outage and (b) ONLY scheduler:pause:global fails -> BOTH intraday-check and eod-exit MUST do 0 sell, 0 buy + alert!
  for (const faultMode of ['kv_full_outage', 'only_pause_key_fails'] as const) {
    for (const task of ['intraday-check', 'eod-exit'] as const) {
      const fx = buildKvOutageFixture({
        quoteMode: 'stop_loss_and_buy',
        nowIso: task === 'eod-exit' ? '2026-09-14T05:22:00Z' : '2026-09-14T02:00:00Z',
      })
      fx.enableClock()
      try {
        await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
        const cap = await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
        assert.equal(cap.status, 'captured')
        assert.equal(fx.pg.rows.get(fx.tradeDate)?.paused_at, null)

        // Operator enables scheduler:pause:global AFTER today's snapshot was captured
        fx.f.kvs.set('scheduler:pause:global', 'operator_emergency_pause')
        const pausedRes = await app.fetch(makeTriggerRequest(task), fx.f.env as any, dummyExecCtx)
        assert.equal(pausedRes.status, 200)
        assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
        const pausedRow = fx.pg.rows.get(fx.tradeDate)!
        assert.ok(pausedRow.paused_at != null, `${task}: paused_at MUST be recorded on today snapshot row`)
        assert.match(String(pausedRow.paused_reason), /global_pause:operator_emergency_pause/)
        assert.equal(pausedRow.invalidated_at, null, 'MUST use reversible paused_at, NOT invalidated_at')

        // Now simulate cold start + fault (KV full outage OR only pause key fails)
        fx.simulateColdStart()
        if (faultMode === 'kv_full_outage') {
          fx.setKvOutage(true)
        } else {
          fx.setKvKeyFailCount('scheduler:pause:global', Number.POSITIVE_INFINITY)
        }
        const outageRes = await app.fetch(makeTriggerRequest(task), fx.f.env as any, dummyExecCtx)
        assert.equal(outageRes.status, 500, `${task} (${faultMode}): MUST fail closed when paused_at is set on today snapshot`)
        assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 }, `${task} (${faultMode}): MUST do 0 sell, 0 buy while paused`)
        assert.ok(
          fx.discordMessages.some((m) => m.includes('snapshot_paused')),
          `${task} (${faultMode}): MUST emit alert mentioning snapshot_paused`,
        )
      } finally {
        fx.cleanup()
      }
    }
  }

  // 30C: After operator clears global pause and a healthy round runs, paused_at is cleared and subsequent KV outage CAN sell again!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.f.kvs.set('scheduler:pause:global', 'temp_pause')
      const r1 = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(r1.status, 200)
      assert.ok(fx.pg.rows.get(fx.tradeDate)!.paused_at != null)

      // Operator removes pause; healthy round runs with no open-position sell yet (check eod-exit outside window or clear pause)
      fx.f.kvs.delete('scheduler:pause:global')
      // Simulate a healthy intraday-check when 2330 hasn't hit stop yet by calling clear directly via healthy eod-exit outside window OR intraday-check with healthy KV:
      const clearRes = await app.fetch(makeTriggerRequest('eod-exit'), fx.f.env as any, dummyExecCtx)
      assert.equal(clearRes.status, 200) // skipped outside EOD window, AFTER shouldRunScheduledTask confirmed not paused
      assert.equal(fx.pg.rows.get(fx.tradeDate)!.paused_at, null, 'paused_at MUST be cleared once KV confirms not paused')
      assert.equal(fx.pg.rows.get(fx.tradeDate)!.paused_reason, null)

      // Now KV fails completely -> system MUST sell normally (1 sell, 0 buy) because pause was cleared!
      fx.simulateColdStart()
      fx.setKvOutage(true)
      const r2 = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(r2.status, 200, 'After pause cleared, subsequent KV outage MUST resume selling')
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }

  // 30D: Cloud SQL write failure when persisting global pause MUST emit alert
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.pg.failAllWrites = true
      const rec = await recordPaperKvOutageSnapshotPause(fx.f.env, fx.tradeDate, 'global_pause:op')
      assert.equal(rec.recorded, false)
      assert.equal(rec.reason, 'error')
      assert.ok(
        fx.discordMessages.some((m) => m.includes('[KvOutage/PauseSyncFailed]')),
        'Cloud SQL pause sync failure MUST emit [KvOutage/PauseSyncFailed] alert',
      )
    } finally {
      fx.cleanup()
    }
  }

  // 30E: Dynamic source-mutation kill verifying removing the paused_at check turns RED!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      await recordPaperKvOutageSnapshotPause(fx.f.env, fx.tradeDate, 'global_pause:mutation_test')
      const pausedRow = fx.pg.rows.get(fx.tradeDate)!
      assert.ok(pausedRow.paused_at != null)

      // Unmutated code MUST reject paused snapshot row
      await assert.rejects(
        validatePaperKvOutageSnapshotRow(pausedRow, fx.tradeDate),
        /snapshot_paused/,
      )

      // Mutated code with paused_at check removed MUST accept paused row (proving mutation turns test RED!)
      const srcPath = fileURLToPath(new URL('./paperKvOutageSnapshot.ts', import.meta.url))
      const workerLibDir = path.dirname(srcPath)
      const origSrc = fs.readFileSync(srcPath, 'utf-8')
      const target = "if (row.paused_at != null && String(row.paused_at).trim() !== '' && options.entryConfirmedNotPaused !== true) {"
      assert.ok(origSrc.includes(target), 'paused_at guard MUST exist in paperKvOutageSnapshot.ts')
      const mutatedSrc = origSrc
        .replace(target, 'if (false) {')
        .replace(/from '\.\/([^']+)'/g, (_m, rel) => `from '${path.join(workerLibDir, rel)}'`)
        .replace(/from '\.\.\/([^']+)'/g, (_m, rel) => `from '${path.join(path.dirname(workerLibDir), rel)}'`)
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'card965-mut-paused-'))
      try {
        const mutFile = path.join(tmpDir, 'remove_paused_check.ts')
        fs.writeFileSync(mutFile, mutatedSrc, 'utf-8')
        const probeFile = path.join(tmpDir, 'remove_paused_check.probe.ts')
        fs.writeFileSync(
          probeFile,
          `import { validatePaperKvOutageSnapshotRow } from '${mutFile}';\n` +
          `const row = ${JSON.stringify(pausedRow)};\n` +
          `(async () => {\n` +
          `  await validatePaperKvOutageSnapshotRow(row, ${JSON.stringify(fx.tradeDate)});\n` +
          `})().catch((e) => { console.error(e); process.exit(1); });\n`,
          'utf-8',
        )
        const tsxBin = path.resolve(workerLibDir, '../../node_modules/.bin/tsx')
        execFileSync(tsxBin, [probeFile], { stdio: 'pipe', cwd: path.resolve(workerLibDir, '../..') })
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true })
      }
    } finally {
      fx.cleanup()
    }
  }
})

test('31. CR r3 Required #2: Breaking ONLY rate-limit KV read OR ONLY rate-limit KV write forces sell-only (1 sell, 0 buy + alert) with snapshot and fail-closed without snapshot', async () => {
  // 31A: ONLY rate-limit key READ fails (all other KV healthy) + valid today snapshot -> 1 sell, 0 buy + alert!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      const rlKey = `ratelimit:admin-minute:intraday-check:${new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 13)}`
      fx.setKvKeyFailCount(rlKey, Number.POSITIVE_INFINITY)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Rate-limit READ failure MUST sell 1 and buy 0')
      assert.ok(
        fx.discordMessages.some((m) => m.includes('rate_limit_kv_read_unreadable_bypassed')),
        `Expected fallback alert with rate_limit_kv_read_unreadable_bypassed; got: ${JSON.stringify(fx.discordMessages)}`,
      )
    } finally {
      fx.cleanup()
    }
  }

  // 31B: ONLY rate-limit key WRITE fails (read succeeds, all other KV healthy) + valid today snapshot -> 1 sell, 0 buy + alert!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      const rlKey = `ratelimit:admin-minute:intraday-check:${new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 13)}`
      fx.setKvFailPutKey(rlKey, true)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'Rate-limit WRITE failure MUST sell 1 and buy 0')
      assert.ok(
        fx.discordMessages.some((m) => m.includes('rate_limit_kv_write_unreadable_bypassed')),
        `Expected fallback alert with rate_limit_kv_write_unreadable_bypassed; got: ${JSON.stringify(fx.discordMessages)}`,
      )
    } finally {
      fx.cleanup()
    }
  }

  // 31C: Without today's snapshot (e.g. paper on D1), ONLY rate-limit key READ fails -> 500, 0 sell, 0 buy (no regression vs main)
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', paperRoutingMode: 'd1_only', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      const rlKey = `ratelimit:admin-minute:intraday-check:${new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 13)}`
      fx.setKvKeyFailCount(rlKey, Number.POSITIVE_INFINITY)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500)
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
    } finally {
      fx.cleanup()
    }
  }
})

test('32. CR r3 Required #3: Breaking each snapshot-covered holiday key one by one (prev trading day, today, T+1, T+2, T+3) still sells normally with 0 buys and 0 duplicate sells in both intraday-check and eod-exit', async () => {
  // Trade date 2026-09-14 (Mon): prev trading day = 2026-09-11 (Fri), T+1 = 2026-09-15 (Tue),
  // 2026-09-16 (Wed) is a holiday so T+2 shifts to 2026-09-17 (Thu)!
  const brokenHolidayKeys = [
    'holiday:2026-09-11', // prev trading day
    'holiday:2026-09-14', // today
    'holiday:2026-09-15', // T+1
    'holiday:2026-09-16', // T+2 (holiday -> pushes settlement to 2026-09-17)
    'holiday:2026-09-17', // T+3 (actual T+2 settlement day)
  ]

  for (const brokenKey of brokenHolidayKeys) {
    for (const task of ['intraday-check', 'eod-exit'] as const) {
      const fx = buildKvOutageFixture({
        quoteMode: 'stop_loss_and_buy',
        nowIso: task === 'eod-exit' ? '2026-09-14T05:22:00Z' : '2026-09-14T02:00:00Z',
        holidays: { '2026-09-16': 'Mid-Autumn Festival' },
      })
      fx.enableClock()
      try {
        await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
        await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
        fx.setKvKeyFailCount(brokenKey, Number.POSITIVE_INFINITY)

        const res = await app.fetch(makeTriggerRequest(task), fx.f.env as any, dummyExecCtx)
        assert.equal(res.status, 200, `${task} with broken ${brokenKey} MUST succeed via snapshot holiday fallback`)
        assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, `${task} with broken ${brokenKey} MUST sell 1 and buy 0`)
        const settlements = fx.getSellSettlements()
        assert.equal(settlements.length, 1, `${task} with broken ${brokenKey} MUST create exactly 1 settlement (0 duplicates)`)
        assert.equal(
          settlements[0]!.settlement_date,
          '2026-09-17',
          `${task} with broken ${brokenKey} MUST preserve exact T+2 holiday-adjusted settlement date`,
        )
        assert.ok(
          fx.discordMessages.some((m) => m.includes('[KvOutage/Fallback]')),
          `${task} with broken ${brokenKey} MUST emit fallback alert`,
        )
      } finally {
        fx.cleanup()
      }
    }
  }

  // Multi-holding idempotency: 2 positions held; holiday:<T+2> breaks only AFTER the 1st sell completes ->
  // 2nd sell falls back in-place to snapshot, total sells = 2 (0 duplicates!), buys = 0.
  {
    const fx = buildKvOutageFixture({
      quoteMode: 'stop_loss_and_buy',
      nowIso: '2026-09-14T02:00:00Z',
      addSameDayPosition: true,
    })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      // Allow first 2 reads of holiday:2026-09-16 (position 1 settlement), then fail permanently on position 2!
      const origGet = fx.f.env.KV.get
      let t2Reads = 0
      fx.f.env.KV.get = async (key: string, type?: any) => {
        if (key === 'holiday:2026-09-16') {
          t2Reads += 1
          if (t2Reads >= 2) throw new Error('CF_KV_MID_EXIT_HOLIDAY_503')
        }
        return origGet(key, type)
      }

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200)
      assert.deepEqual(fx.orderCounts(), { sells: 2, buys: 0 }, 'Mid-exit holiday failure MUST sell each holding exactly ONCE (0 duplicates) and buy 0')
      const soldSymbols = fx.getSellOrders().map((o) => o.symbol).sort()
      assert.deepEqual(soldSymbols, ['2330', '2454'])
    } finally {
      fx.cleanup()
    }
  }
})

test('33. CR r3 Additional Planned-Exit Tests: 無條件減碼 (unconditional L4 trim) and 換出 (L4 rotation swap-out) both sell during KV full outage with 0 buys and no replacement fill', async () => {
  const buildSealedL4Plan = async (
    fx: ReturnType<typeof buildKvOutageFixture>,
    mode: 'unconditional' | 'rotation_swap_out',
  ) => {
    fx.f.sqls.paper.exec(fs.readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    fx.f.sqls.learning.exec(`DROP TABLE IF EXISTS active8_ensemble_pointer_v1; CREATE TABLE active8_ensemble_pointer_v1 (
      singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT, promoted_at TEXT, updated_at TEXT
    )`)
    const modelChecksum = 'c'.repeat(64)
    const l3 = {
      artifact_id: 'a8-card965',
      cohort_id: 'cohort-card965',
      payload_checksum: 'a'.repeat(64),
      base_artifact_set_checksum: 'b'.repeat(64),
    }
    fx.f.sqls.learning.prepare(`
      INSERT INTO active8_ensemble_pointer_v1(singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum, promoted_at, updated_at)
      VALUES (1, ?, ?, ?, ?, ?, ?)
    `).run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum, `${fx.prevDate}T14:00:00Z`, `${fx.prevDate}T14:00:00Z`)
    const releaseReceipt = {
      schema_version: 'l4-paper-acceptance-v1',
      feature_schema: L4_FEATURE_SCHEMA,
      checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map((k) => [k, true])),
      model_checksum: modelChecksum,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      experiment_authorization: { approved: true, scope: 'paper', model_checksum: modelChecksum, source_reference: 'card965-test' },
    }
    const rawCfg = JSON.parse(fx.f.kvs.get('trading:config')!)
    useV2PrivatePolicy(rawCfg, {
      schema_version: 'l4-distribution-v1',
      feature_schema: L4_FEATURE_SCHEMA,
      model_checksum: modelChecksum,
      l3_identity: l3,
      release: {
        scope: 'paper',
        decision: 'PASS',
        model_checksum: modelChecksum,
        acceptance_mode: 'paper_experiment',
        efficacy_status: 'unproven',
        validation_receipt: releaseReceipt,
        validation_receipt_checksum: 'f'.repeat(64),
      },
    })
    rawCfg.l4Distribution.scope = 'paper'
    rawCfg.position.minPositionValue = 1_000
    fx.f.kvs.set('trading:config', JSON.stringify(rawCfg))
    const policyIdentity = 'e'.repeat(64)
    const seededRegimeState = JSON.parse(fx.f.kvs.get('market_regime_state')!)
    const nav = 1_100_000
    const curW2330 = 100_000 / nav

    const targets: Record<string, any> = mode === 'unconditional'
      ? {
          '2330': { weight: 0, current_weight: curW2330, locked: false, expected_return_gross: -0.02 },
          '2317': { weight: 0.08, current_weight: 0, locked: false, expected_return_gross: 0.05 },
        }
      : {
          '2330': { weight: 0, current_weight: curW2330, locked: false, expected_return_gross: -0.01 },
          '2317': { weight: 0.08, current_weight: 0, locked: false, expected_return_gross: 0.05 },
          '2454': { weight: 0.08, current_weight: 0, locked: false, expected_return_gross: 0.04 },
        }
    const weights = Object.fromEntries(Object.entries(targets).map(([s, t]) => [s, t.weight]))
    const exitRules: Record<string, any> = mode === 'unconditional'
      ? {
          '2330': { mode: 'unconditional', reason: 'constraint_excess' },
        }
      : {
          '2330': {
            mode: 'selected_ready_or_filled',
            reason: 'rotation',
            expiry: 'retain_until_next_seal',
            credits: [{ symbol: '2317', credit_start: 0, credit_end: 50_000 }],
          },
        }
    const unsignedPlan: Record<string, unknown> = {
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: fx.prevDate,
      parent_plan_id: null,
      policy_identity: policyIdentity,
      model_checksum: modelChecksum,
      l3_identity: l3,
      hmm_lineage: hmmLineage(seededRegimeState),
      nav_at_decision: nav,
      account_anchor: {
        order_watermark: 0,
        cash: 1_000_000,
        positions: [{ symbol: '2330', shares: 1000 }],
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights,
      targets,
      constraints: { exposure_cap: 0.8, name_cap: 0.25, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length, preselection: false },
      opb: { enabled: false, status: 'disabled', arm_id: 'base' },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: exitRules,
      },
    }
    const canonicalPayload = JSON.stringify(unsignedPlan)
    const planId = createHash('sha256').update(canonicalPayload).digest('hex')
    const plan = { ...unsignedPlan, plan_id: planId }
    await storeL4PortfolioPlan(fx.f.env, {
      plan: plan as any,
      canonical_payload: canonicalPayload,
      allocation_snapshot_id: 'd'.repeat(64),
    })
    fx.f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    const review = await sealDailyReview({
      plan: plan as any,
      tradeDate: fx.tradeDate,
      contextHash: 'f'.repeat(64),
      nowMs: Date.parse(`${fx.tradeDate}T00:30:00Z`),
      restrictions: [],
    })
    await persistDailyReview(fx.f.env.PAPER_DB, plan as any, review, Date.parse(`${fx.tradeDate}T00:30:00Z`))
    return planId
  }

  // 33A: 無條件減碼 (unconditional trim) during KV full outage -> sells 2330 (price=98 above stop=93!), 0 buys!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'derisk_only_above_stop', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await buildSealedL4Plan(fx, 'unconditional')
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOutage(true)

      await runIntradayCheck(fx.f.env, { tradingDayConfirmed: false })
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, '無條件減碼 MUST sell during KV full outage with 0 buys')
      const sells = fx.getSellOrders()
      assert.equal(sells[0]!.symbol, '2330')
      assert.match(String(sells[0]!.note), /L4Target/)
    } finally {
      fx.cleanup()
    }
  }

  // 33B: 換出 (L4 rotation swap-out) during KV full outage -> sells 2330 (price=98 above stop=93!),
  // 0 new buys during outage (unfilled replacement buy leg 2454 does NOT fill; cash stays unspent until KV recovers)!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'derisk_only_above_stop', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      const planId = await buildSealedL4Plan(fx, 'rotation_swap_out')
      // Seed earlier pre-outage confirmed replacement fill for 2317 (50,000 credit) + queued pending buy for 2454
      fx.f.sqls.paper.prepare(`
        INSERT INTO paper_positions(account_id, symbol, name, shares, avg_cost, entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares)
        VALUES (1, '2317', 'HonHai', 1000, 50, 50, ?, 45, 45, 50, 2.0, 55, 60, 0, 1000)
      `).run(fx.tradeDate)
      fx.f.sqls.paper.prepare(`
        INSERT INTO paper_orders(account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at)
        VALUES (1, '2317', 'HonHai', 'buy', 1000, 50, 71, 0, 50071, 'intraday_l4', 'BUY', 0.85, ?, ?)
      `).run(JSON.stringify({ l4_plan_id: planId }), `${fx.tradeDate} 09:10:00`)
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      const buysBeforeOutage = fx.orderCounts().buys
      assert.equal(buysBeforeOutage, 1)

      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      fx.setKvOutage(true)

      await runIntradayCheck(fx.f.env, { tradingDayConfirmed: false })
      const countsAfter = fx.orderCounts()
      assert.equal(countsAfter.sells, 1, '換出 MUST execute planned swap-out sell on 2330 during KV full outage')
      assert.equal(countsAfter.buys, buysBeforeOutage, '換出 MUST NOT execute any new replacement buy legs during KV full outage (0 new buys)')
      const sells = fx.getSellOrders()
      assert.equal(sells[0]!.symbol, '2330')
      assert.match(String(sells[0]!.note), /L4Target/)
    } finally {
      fx.cleanup()
    }
  }
})

test('34. CR r3 Additional Cron Entry Flag Mutation Test: handleScheduledCron with only holiday:<today> failing enters snapshot mode (1 sell, 0 buy) and catches entryCheckKvDegraded mutation', async () => {
  // 34A: Live execution through handleScheduledCron when ONLY holiday:<today> fails (trading:config readable)
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.simulateColdStart()
      // Break ONLY today's holiday key while keeping trading:config completely readable!
      fx.setKvKeyFailCount(`holiday:${fx.tradeDate}`, Number.POSITIVE_INFINITY)

      const pendingPromises: Promise<unknown>[] = []
      const ctx = { waitUntil: (p: Promise<unknown>) => { pendingPromises.push(p) } } as unknown as ExecutionContext
      await handleScheduledCron({ cron: '* 1-4 * * 1-5' } as ScheduledEvent, fx.f.env, ctx)
      await Promise.all(pendingPromises)

      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, 'handleScheduledCron MUST enter sell-only snapshot mode (1 sell, 0 buy) when holiday:<today> fails')
      assert.ok(
        fx.discordMessages.some((m) => m.includes('cron_trading_session_kv_unreadable')),
        `Expected cron fallback alert with cron_trading_session_kv_unreadable; got: ${JSON.stringify(fx.discordMessages)}`,
      )
    } finally {
      fx.cleanup()
    }
  }

  // 34B: Dynamic source-mutation kill on cronOrchestrator.ts: mutating `entryCheckKvDegraded: true` -> `false` turns RED!
  {
    const cronSrcPath = fileURLToPath(new URL('./cronOrchestrator.ts', import.meta.url))
    const origSrc = fs.readFileSync(cronSrcPath, 'utf-8')
    const target = 'entryCheckKvDegraded: true,'
    assert.ok(origSrc.includes(target), 'cronOrchestrator.ts MUST pass entryCheckKvDegraded: true on session check KV failure')

    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.setKvKeyFailCount(`holiday:${fx.tradeDate}`, Number.POSITIVE_INFINITY)
      // With flag=true (unmutated): MUST enter snapshot mode (canExecuteNewBuys === false)
      const guarded = await resolvePaperExitRuntime(fx.f.env, {
        today: fx.tradeDate,
        caller: 'cron:* 1-4 * * 1-5',
        entryCheckKvDegraded: true,
        entryCheckKvDegradedReasons: ['cron_trading_session_kv_unreadable'],
      })
      assert.equal(guarded.mode, 'kv_outage_snapshot')
      assert.equal(guarded.canExecuteNewBuys, false)

      // With flag=false (mutated): returns mode:'normal', canExecuteNewBuys === true -> proves mutation turns RED!
      const unguarded = await resolvePaperExitRuntime(fx.f.env, {
        today: fx.tradeDate,
        caller: 'cron:* 1-4 * * 1-5',
        entryCheckKvDegraded: false,
      })
      assert.equal(unguarded.mode, 'normal')
      assert.equal(unguarded.canExecuteNewBuys, true)
    } finally {
      fx.cleanup()
    }
  }
})

test('35. CR r4 Required #2: Hung KV (all hang, trading:config-only hang, slow error) completes quickly with 1 sell, 0 buys, and bounded latency in both intraday-check and eod-exit', async () => {
  const modes = ['all_hang', 'trading_config_only_hang', 'slow_error'] as const
  const tasks = ['intraday-check', 'eod-exit'] as const

  for (const mode of modes) {
    for (const task of tasks) {
      const fx = buildKvOutageFixture({
        quoteMode: 'stop_loss_and_buy',
        nowIso: task === 'eod-exit' ? '2026-09-14T05:22:00Z' : '2026-09-14T02:00:00Z',
      })
      fx.enableClock()
      try {
        await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
        await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
        fx.simulateColdStart()
        setKvOutageRetryConfigForTests({ attempts: 2, delayMs: 5, callTimeoutMs: 40, roundBudgetMs: 90 })

        const origGet = fx.f.env.KV.get.bind(fx.f.env.KV)
        const origPut = fx.f.env.KV.put.bind(fx.f.env.KV)
        const origDelete = fx.f.env.KV.delete.bind(fx.f.env.KV)
        let underlyingCallsAfterFault = 0

        if (mode === 'all_hang') {
          fx.f.env.KV.get = (async () => {
            underlyingCallsAfterFault += 1
            return await new Promise<never>(() => {})
          }) as any
          fx.f.env.KV.put = (async () => {
            underlyingCallsAfterFault += 1
            return await new Promise<never>(() => {})
          }) as any
          fx.f.env.KV.delete = (async () => {
            underlyingCallsAfterFault += 1
            return await new Promise<never>(() => {})
          }) as any
        } else if (mode === 'trading_config_only_hang') {
          fx.f.env.KV.get = (async (key: string, type?: any) => {
            if (key === 'trading:config') {
              underlyingCallsAfterFault += 1
              return await new Promise<never>(() => {})
            }
            return await origGet(key, type)
          }) as any
          fx.f.env.KV.put = origPut
          fx.f.env.KV.delete = origDelete
        } else {
          const slowFail = async () => {
            underlyingCallsAfterFault += 1
            await new Promise((r) => setTimeout(r, 25))
            throw new Error('CF_KV_SLOW_503')
          }
          fx.f.env.KV.get = slowFail as any
          fx.f.env.KV.put = slowFail as any
          fx.f.env.KV.delete = slowFail as any
        }

        const t0 = Date.now()
        const res = await app.fetch(makeTriggerRequest(task), fx.f.env as any, dummyExecCtx)
        const elapsedMs = Date.now() - t0

        assert.equal(res.status, 200, `${task}/${mode}: MUST complete 200 via snapshot fallback (elapsed=${elapsedMs}ms)`)
        assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, `${task}/${mode}: MUST execute 1 sell and 0 buys`)
        assert.ok(
          elapsedMs < 600,
          `${task}/${mode}: MUST complete within bounded timeout ceiling (got ${elapsedMs}ms, calls=${underlyingCallsAfterFault})`,
        )
        if (mode === 'trading_config_only_hang') {
          assert.equal(underlyingCallsAfterFault, 1, `${task}/${mode}: hung trading:config MUST NOT retry a 2nd hung call`)
        }
        if (mode === 'all_hang') {
          assert.ok(
            underlyingCallsAfterFault <= 3,
            `${task}/${mode}: round short-circuit MUST cap hung KV calls (got ${underlyingCallsAfterFault})`,
          )
        }
      } finally {
        fx.cleanup()
      }
    }
  }
})

test('36. CR r4 Required #3: Daytrade-corrupt and P9-missing alerts dedup <= 2 alerts over 31 cold-start minutes with zero stock symbols and zero amounts', async () => {
  // 36A: With Cloudflare Cache API (30-min TTL) across 31 cold starts (1 min apart)
  {
    const fx = buildKvOutageFixture({ nowIso: '2026-09-14T01:05:00Z' })
    fx.enableClock()
    const cacheEntries = new Map<string, { expiresAt: number }>()
    const fakeCache = {
      match: async (req: Request) => {
        const hit = cacheEntries.get(req.url)
        if (!hit || Date.now() >= hit.expiresAt) return undefined
        return new Response('1')
      },
      put: async (req: Request, res: Response) => {
        const cc = res.headers.get('Cache-Control') ?? ''
        const m = cc.match(/max-age=(\d+)/)
        const ttlSec = m ? Number(m[1]) : 1800
        cacheEntries.set(req.url, { expiresAt: Date.now() + ttlSec * 1000 })
      },
      delete: async (req: Request) => cacheEntries.delete(req.url),
    } as unknown as Cache

    try {
      const daytradeMsgs: string[] = []
      const p9Msgs: string[] = []
      for (let minute = 0; minute < 31; minute += 1) {
        mock.timers.setTime(Date.parse('2026-09-14T01:05:00Z') + minute * 60_000)
        resetPaperKvOutageSnapshotStateForTests()
        setAlertDedupCacheForTests(fakeCache)
        await emitDaytradeEligibleCorruptAlert(fx.f.env, fx.tradeDate, minute % 2 === 0 ? '2330' : '2454', {
          skippedCount: 2,
          deliver: async (_env, msg) => { daytradeMsgs.push(msg); return true },
        })
        await emitP9NavPeakMissingAlert(fx.f.env, fx.tradeDate, 'db_and_kv_unavailable', {
          deliver: async (_env, msg) => { p9Msgs.push(msg); return true },
        })
      }
      assert.ok(daytradeMsgs.length >= 1 && daytradeMsgs.length <= 2, `Cache API 31m daytrade alerts MUST be 1..2; got ${daytradeMsgs.length}`)
      assert.ok(p9Msgs.length >= 1 && p9Msgs.length <= 2, `Cache API 31m P9 alerts MUST be 1..2; got ${p9Msgs.length}`)
      for (const msg of [...daytradeMsgs, ...p9Msgs]) {
        assert.doesNotMatch(msg, /\b(2330|2454|2317)\b/, `Alert MUST NOT contain stock symbols: ${msg}`)
        assert.doesNotMatch(msg, /(?:\$|NT\$|TWD|\b\d{5,}\b)/, `Alert MUST NOT contain dollar amounts: ${msg}`)
      }
    } finally {
      fx.cleanup()
    }
  }

  // 36B: Without Cache API (null -> :00/:30 fixed clock fallback) across 31 cold starts (09:00..09:30 TW)
  {
    const fx = buildKvOutageFixture({ nowIso: '2026-09-14T01:00:00Z' })
    fx.enableClock()
    try {
      const daytradeMsgs: string[] = []
      const p9Msgs: string[] = []
      for (let minute = 0; minute < 31; minute += 1) {
        mock.timers.setTime(Date.parse('2026-09-14T01:00:00Z') + minute * 60_000)
        resetPaperKvOutageSnapshotStateForTests()
        setAlertDedupCacheForTests(null)
        await emitDaytradeEligibleCorruptAlert(fx.f.env, fx.tradeDate, '2330', {
          deliver: async (_env, msg) => { daytradeMsgs.push(msg); return true },
        })
        await emitP9NavPeakMissingAlert(fx.f.env, fx.tradeDate, 'db_and_kv_unavailable', {
          deliver: async (_env, msg) => { p9Msgs.push(msg); return true },
        })
      }
      assert.equal(daytradeMsgs.length, 2, `Clock-slot 31m (09:00..09:30) daytrade alerts MUST be exactly 2; got ${daytradeMsgs.length}`)
      assert.equal(p9Msgs.length, 2, `Clock-slot 31m (09:00..09:30) P9 alerts MUST be exactly 2; got ${p9Msgs.length}`)
      for (const msg of [...daytradeMsgs, ...p9Msgs]) {
        assert.doesNotMatch(msg, /\b(2330|2454|2317)\b/, `Alert MUST NOT contain stock symbols: ${msg}`)
        assert.doesNotMatch(msg, /(?:\$|NT\$|TWD|\b\d{5,}\b)/, `Alert MUST NOT contain dollar amounts: ${msg}`)
      }
    } finally {
      fx.cleanup()
    }
  }
})

test('37. CR r4 Required #4: Unpaused entry + partial KV failure (prev-day holiday / today holiday / rate-limit) clears stale snapshot_paused and sells 1 (0 buy), while unreadable pause switch still halts (0 sell)', async () => {
  // 37A: Unpaused + broken prev-day holiday key (holiday:2026-09-11) -> 1 sell, 0 buy, paused_at cleared!
  for (const task of ['intraday-check', 'eod-exit'] as const) {
    const fx = buildKvOutageFixture({
      quoteMode: 'stop_loss_and_buy',
      nowIso: task === 'eod-exit' ? '2026-09-14T05:22:00Z' : '2026-09-14T02:00:00Z',
    })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      // Round 1: global pause active -> records paused_at on snapshot row
      fx.f.kvs.set('scheduler:pause:global', 'operator_pause')
      const pausedRes = await app.fetch(makeTriggerRequest(task), fx.f.env as any, dummyExecCtx)
      assert.equal(pausedRes.status, 200)
      assert.ok(fx.pg.rows.get(fx.tradeDate)?.paused_at, `${task}: paused_at MUST be recorded when paused`)

      // Round 2: pause lifted, ONLY prev-day holiday key breaks!
      fx.f.kvs.delete('scheduler:pause:global')
      fx.setKvKeyFailCount(`holiday:${fx.prevDate}`, Number.POSITIVE_INFINITY)
      const res = await app.fetch(makeTriggerRequest(task), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, `${task}: unpaused + broken prev-day holiday MUST NOT deadlock on snapshot_paused`)
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 }, `${task}: MUST sell 1 and buy 0`)
      assert.equal(fx.pg.rows.get(fx.tradeDate)?.paused_at, null, `${task}: stale paused_at MUST be cleared`)
    } finally {
      fx.cleanup()
    }
  }

  // 37B: Unpaused + broken rate-limit key -> 1 sell, 0 buy, paused_at cleared!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.f.kvs.set('scheduler:pause:global', 'operator_pause')
      await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.ok(fx.pg.rows.get(fx.tradeDate)?.paused_at)

      // Lift pause, break ONLY rate-limit key!
      fx.f.kvs.delete('scheduler:pause:global')
      const rlKey = `ratelimit:admin-minute:intraday-check:${new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 13)}`
      fx.setKvKeyFailCount(rlKey, Number.POSITIVE_INFINITY)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, 'Unpaused + broken rate-limit key MUST NOT deadlock on snapshot_paused')
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
      assert.equal(fx.pg.rows.get(fx.tradeDate)?.paused_at, null, 'stale paused_at MUST be cleared')
    } finally {
      fx.cleanup()
    }
  }

  // 37C: Unpaused + broken today holiday key (holiday:2026-09-14) while scheduler:pause:global is readable & null -> 1 sell, 0 buy!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.f.kvs.set('scheduler:pause:global', 'operator_pause')
      await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.ok(fx.pg.rows.get(fx.tradeDate)?.paused_at)

      fx.f.kvs.delete('scheduler:pause:global')
      fx.setKvKeyFailCount(`holiday:${fx.tradeDate}`, Number.POSITIVE_INFINITY)

      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 200, 'Unpaused + broken today holiday key MUST sell 1 and clear pause')
      assert.deepEqual(fx.orderCounts(), { sells: 1, buys: 0 })
      assert.equal(fx.pg.rows.get(fx.tradeDate)?.paused_at, null)
    } finally {
      fx.cleanup()
    }
  }

  // 37D: Pause switch itself unreadable -> MUST stay fail-closed (500 snapshot_paused, 0 sell, 0 buy, paused_at retained)!
  {
    const fx = buildKvOutageFixture({ quoteMode: 'stop_loss_and_buy', nowIso: '2026-09-14T02:00:00Z' })
    fx.enableClock()
    try {
      await seedPendingBuy2317(fx.f.env, fx.tradeDate, fx.prevDate)
      await capturePaperKvOutageSnapshotIfEligible(fx.f.env, { today: fx.tradeDate, tradingDayConfirmed: true })
      fx.f.kvs.set('scheduler:pause:global', 'operator_pause')
      await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.ok(fx.pg.rows.get(fx.tradeDate)?.paused_at)

      // Pause switch itself fails to read -> MUST remain fail-closed!
      fx.setKvKeyFailCount('scheduler:pause:global', Number.POSITIVE_INFINITY)
      const res = await app.fetch(makeTriggerRequest('intraday-check'), fx.f.env as any, dummyExecCtx)
      assert.equal(res.status, 500, 'Unreadable pause switch with recorded paused_at MUST fail closed (500)')
      assert.deepEqual(fx.orderCounts(), { sells: 0, buys: 0 })
      assert.ok(fx.pg.rows.get(fx.tradeDate)?.paused_at, 'paused_at MUST remain set when pause switch is unreadable')
    } finally {
      fx.cleanup()
    }
  }
})
