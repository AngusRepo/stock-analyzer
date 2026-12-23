import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import {
  CONSECUTIVE_ATTENTION_BY_SOURCE_SQL,
  EXISTING_ATTENTION_SNAPSHOT_SQL,
  HELD_PAPER_POSITIONS_SQL,
  L0_PRE_REFRESH_SOURCES,
  OFFICIAL_SOURCE_FAILURE_BACKOFF_MS,
  assertTradingRestrictionPromotionAuthority,
  buildConsecutiveAttentionBySymbolsSql,
  extractAnnouncedDate,
  extractRowAnnouncements,
  hasAttentionClauseOne,
  loadConsecutiveAttentionByAnnouncedDate,
  loadConsecutiveAttentionSymbols,
  loadL0DispositionPrecursorGate,
  loadTradingRestrictionBuckets,
  mergeAttentionAnnouncements,
  parseAttentionClauseNumbers,
  parseAttentionClauses,
  refreshOfficialRestrictionsForL0,
  refreshOfficialTradingRestrictions,
} from './tradingRestrictions'
import { tpexAttentionSnapshot, twseAttentionSnapshot } from './officialRestrictionSources'
import { evaluateL0RestrictionUniverseDrop, loadRestrictedScreenerSymbols } from './marketScreener'
import {
  DEFAULT_TRADING_CONFIG,
  DISPOSITION_PRECURSOR_CONFIG_DEFAULTS,
  buildChampionTradingConfig,
  computeConfigHash,
  resolveDispositionPrecursorConfig,
  validateTradingConfig,
} from './tradingConfig'
import {
  L0_DROP_PRIMARY_REASON_TAXONOMY,
  buildL0DropReasonConservation,
} from './screenerFunnelEvidence'
import { captureL4AccountContext } from './l4AccountContext'
import { withPaperExecutionScope } from './paperExecutionScope'
import { l4NativeFixture } from './l4NativeFixture.testSupport'

const OFFICIAL_FIXTURES = new URL('../../test-fixtures/official-restrictions/', import.meta.url)
const fixtureRaw = (name: string) => readFileSync(new URL(name, OFFICIAL_FIXTURES), 'utf8')

interface FixtureCsvRow {
  source: string
  symbol: string
  checked_date: string
  announced_date: string
  start_date: string
  end_date: string
  first_seen_tw: string
  clauses: string
}

function parseFixtureCsv(name = 'fixture_restrictions_20261203_1222.csv'): FixtureCsvRow[] {
  const raw = fixtureRaw(name).replace(/\r\n/g, '\n').trim()
  const lines = raw.split('\n')
  const headers = lines[0].split(',')
  return lines.slice(1).map((line) => {
    const cols = line.split(',')
    const row: Record<string, string> = {}
    headers.forEach((h, i) => {
      row[h] = cols[i] ?? ''
    })
    return row as unknown as FixtureCsvRow
  })
}

function titleFromClauses(symbol: string, clauses: string): string {
  if (!clauses) return `attention:${symbol}`
  const parts = clauses
    .split('|')
    .filter(Boolean)
    .map((c) => `(第${c}款)`)
    .join('')
  return `attention:${symbol}:${parts}`
}

function seedFixtureNoticeRows(db: DatabaseSync, rows: FixtureCsvRow[]): void {
  const insert = db.prepare(`
    INSERT OR REPLACE INTO canonical_trading_restrictions (
      symbol, restriction_type, market_segment, start_date, end_date,
      source, source_date, title, source_url, lineage_json, active
    ) VALUES (?, 'attention', ?, ?, ?, ?, ?, ?, '', ?, ?)
  `)
  db.exec('BEGIN')
  for (const r of rows) {
    if (!r.source.includes('notice')) continue
    const market = r.source === 'official.tpex_notice' ? 'OTC' : 'LISTED'
    const lineage = r.announced_date
      ? JSON.stringify({
          schema_version: 'canonical-trading-restrictions-v2',
          source: r.source,
          checked_trade_date: r.checked_date,
          announced_date: r.announced_date,
        })
      : JSON.stringify({
          schema_version: 'canonical-trading-restrictions-v2',
          source: r.source,
          checked_trade_date: r.checked_date,
        })
    // Historical days are active=0 except the latest checked_date, mirroring reconcileStatements.
    const active = r.checked_date === '2026-12-22' ? 1 : 0
    insert.run(
      r.symbol,
      market,
      r.start_date || r.checked_date,
      r.end_date || null,
      r.source,
      r.checked_date,
      titleFromClauses(r.symbol, r.clauses),
      lineage,
      active,
    )
  }
  db.exec('COMMIT')
}

test('Clause parsing & announced_date extraction handle truncation, 第十一款, and missing fields', () => {
  assert.deepEqual(parseAttentionClauses('attention:8932:漲幅達32%(第一款)週轉率達10%(第四款)'), ['一', '四'])
  assert.equal(hasAttentionClauseOne('attention:8932:漲幅達32%(第一款)'), true)
  assert.equal(hasAttentionClauseOne('attention:2313:最近六個營業日累積收盤價漲幅達31.08%﹝第一款﹞。'), true)
  assert.equal(hasAttentionClauseOne('attention:7856:價差達315元(第十一款)'), false, '第十一款 must not match 第一款')
  assert.equal(hasAttentionClauseOne('attention:3163:當日沖銷（第十三款）'), false)
  // Truncated 240-char title where 第一款 was cut off -> treated as NOT Clause 1.
  const truncated = `attention:9999:${'很長的說明文字'.repeat(40)}`.slice(0, 240)
  assert.equal(truncated.length, 240)
  assert.equal(hasAttentionClauseOne(truncated), false)
  assert.equal(hasAttentionClauseOne(null), false)
  assert.equal(extractAnnouncedDate('{"announced_date":"2026-12-17"}'), '2026-12-17')
  assert.equal(extractAnnouncedDate('{"announced_date":null}'), null)
  assert.equal(extractAnnouncedDate('{}'), null)
  assert.equal(extractAnnouncedDate('not-json'), null)
})

test('Criterion 1: 12/18 evening fixture replay blocks 8932 with disposition_precursor_block and does NOT block 8272', async () => {
  const f = l4NativeFixture()
  const csvRows = parseFixtureCsv()
  try {
    seedFixtureNoticeRows(f.sqls.market, csvRows)
    const gate = (await withPaperExecutionScope(f.ports, () => loadL0DispositionPrecursorGate(f.env, '2026-12-18', f.cfg))).result
    assert.equal(gate.skippedReason, null)
    const hit8932 = gate.blocked.get('8932')
    assert.ok(hit8932, '8932 must be blocked by disposition_precursor_block on 2026-12-18 evening')
    assert.deepEqual(hit8932.announcedDates, ['2026-12-16', '2026-12-17'])
    assert.equal(hit8932.market, 'OTC')
    assert.equal(hit8932.clause, '第一款')
    assert.equal(hit8932.requiredDays, 2)
    assert.equal(hit8932.consecutiveDays, 2)
    assert.equal(gate.blocked.has('8272'), false, '8272 is a known miss (10d 6x, not consecutive Clause 1) and must NOT be blocked')

    // Verify L0 drop-reason conservation accepts disposition_precursor_block.
    assert.ok(L0_DROP_PRIMARY_REASON_TAXONOMY.includes('disposition_precursor_block'))
    const report = buildL0DropReasonConservation({
      sourceUniverseSymbols: ['8932', '8272'],
      rows: [
        {
          symbol: '8932',
          stage: 'universe',
          decision: 'drop',
          reason_code: 'disposition_precursor_block',
          evidence: {
            announced_dates: hit8932.announcedDates,
            clause: hit8932.clause,
            market: hit8932.market,
            n: hit8932.requiredDays,
          },
        },
        {
          symbol: '8272',
          stage: 'universe',
          decision: 'pass',
          reason_code: 'l0_l05_capacity_passed',
        },
      ],
    })
    assert.equal(report.drop, 1)
    assert.equal(report.pass, 1)
    assert.deepEqual(report.primary_reason_counts, { disposition_precursor_block: 1 })
  } finally {
    f.close()
  }
})

test('Criterion 2: 12/08..12/22 fixture replay matches backtest.py EXACTLY (OTC TP=20 FP=6; Listed TP=4 FP=0)', async () => {
  const f = l4NativeFixture()
  const csvRows = parseFixtureCsv()
  const days = [
    ...new Set([
      ...csvRows.filter((r) => r.source.includes('notice')).map((r) => r.checked_date),
      '2026-12-03',
      '2026-12-23',
    ]),
  ].sort()

  try {
    seedFixtureNoticeRows(f.sqls.market, csvRows)

    const evalMarket = async (market: 'OTC' | 'LISTED', n: number) => {
      const mCode = market === 'OTC' ? 'tpex' : 'twse'
      const per = new Map<string, Array<[string, string]>>()
      for (const r of csvRows) {
        if (r.source === `official.${mCode}_punish` && r.start_date && r.end_date) {
          const list = per.get(r.symbol) ?? []
          list.push([r.start_date, r.end_date])
          per.set(r.symbol, list)
        }
      }
      let hit = 0
      let over = 0
      let active = 0
      let miss = 0
      const got = new Map<string, Set<string>>()

      for (let i = 0; i < days.length - 1; i += 1) {
        const d = days[i]
        if (d < '2026-12-08') continue
        const hitsMap = (await withPaperExecutionScope(f.ports, () => loadConsecutiveAttentionByAnnouncedDate(f.env, {
          tradeDate: d,
          market,
          clauseCondition: 'clause_1',
          minConsecutiveDays: n,
        }))).result
        const flagged = new Set(hitsMap.keys())
        got.set(d, flagged)
        const nx = days[i + 1]
        for (const s of flagged) {
          const intervals = per.get(s) ?? []
          if (intervals.some(([a]) => a === nx)) hit += 1
          else if (intervals.some(([a, b]) => a <= d && d <= b)) active += 1
          else over += 1
        }
        for (const [s, intervals] of per) {
          if (intervals.some(([a]) => a === nx) && !flagged.has(s)) miss += 1
        }
      }
      return { hit, over, active, miss, blocks8932On1218: got.get('2026-12-18')?.has('8932') ?? false }
    }

    const otc2 = await evalMarket('OTC', 2)
    assert.deepEqual(otc2, { hit: 20, over: 6, active: 35, miss: 3, blocks8932On1218: true })

    const listed3 = await evalMarket('LISTED', 3)
    assert.deepEqual(listed3, { hit: 4, over: 0, active: 8, miss: 0, blocks8932On1218: false })
  } finally {
    f.close()
  }
})

test('Criterion 3: same announced_date fetched across 2 source_date days counts as 1 day (both L0 and L4 counters); missing announced_date ignored', async () => {
  const f = l4NativeFixture()
  try {
    // 8932 fetched on 12/16 AND 12/17, but BOTH rows carry announced_date = 2026-12-16 -> MUST count as 1 day!
    // 1111 fetched on 12/16 AND 12/17 with missing announced_date -> MUST count as 0 days!
    // 2222 fetched on 12/16 (ann 12/16) and 12/17 (ann 12/17) -> MUST count as 2 days!
    const ins = f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions (
        symbol, restriction_type, market_segment, start_date, end_date,
        source, source_date, title, lineage_json, active
      ) VALUES (?, 'attention', 'OTC', ?, NULL, 'official.tpex_notice', ?, ?, ?, ?)
    `)
    ins.run('8932', '2026-12-16', '2026-12-16', 'attention:8932:(第一款)', JSON.stringify({ announced_date: '2026-12-16' }), 0)
    ins.run('8932', '2026-12-17', '2026-12-17', 'attention:8932:(第一款)', JSON.stringify({ announced_date: '2026-12-16' }), 1)
    ins.run('1111', '2026-12-16', '2026-12-16', 'attention:1111:(第一款)', '{}', 0)
    ins.run('1111', '2026-12-17', '2026-12-17', 'attention:1111:(第一款)', '{}', 1)
    ins.run('2222', '2026-12-16', '2026-12-16', 'attention:2222:(第一款)', JSON.stringify({ announced_date: '2026-12-16' }), 0)
    ins.run('2222', '2026-12-17', '2026-12-17', 'attention:2222:(第一款)', JSON.stringify({ announced_date: '2026-12-17' }), 1)

    const precursorHits = (await withPaperExecutionScope(f.ports, () => loadConsecutiveAttentionByAnnouncedDate(f.env, {
      tradeDate: '2026-12-17',
      market: 'OTC',
      clauseCondition: 'clause_1',
      minConsecutiveDays: 2,
    }))).result
    assert.equal(precursorHits.has('8932'), false, 'same announced_date across 2 source_date rows must count as 1 day, not 2')
    assert.equal(precursorHits.has('1111'), false, 'rows missing announced_date must not count')
    assert.equal(precursorHits.has('2222'), true, '2 distinct consecutive announced_date rows must match N=2')

    const rotationExcluded = (await withPaperExecutionScope(f.ports, () => loadConsecutiveAttentionSymbols(
      f.env, '2026-12-17', 2, ['8932', '1111', '2222'],
    ))).result
    assert.equal(rotationExcluded.has('8932'), false, 'loadConsecutiveAttentionSymbols must deduplicate by announced_date')
    assert.equal(rotationExcluded.has('1111'), false, 'loadConsecutiveAttentionSymbols must ignore missing announced_date')
    assert.equal(rotationExcluded.has('2222'), true, 'loadConsecutiveAttentionSymbols must still match real 2-day run')
  } finally {
    f.close()
  }
})

test('Criterion 4: held 8932 is NOT dropped at L0 AND is placed in L4 forbidden_buys; read failures skip precursor + log 1 alert while preserving hard disposition block', async () => {
  const f = l4NativeFixture()
  const csvRows = parseFixtureCsv()
  try {
    f.ports.nowMs = Date.parse('2026-12-18T22:25:00+08:00')
    seedFixtureNoticeRows(f.sqls.market, csvRows)
    // Seed 8932 as a held position + price row + stock row for captureL4AccountContext.
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(8932,'8932','智通*','OTC')")
    f.sqls.market.exec("INSERT INTO stock_prices(stock_id,date,close) VALUES(8932,'2026-12-18',45)")
    f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,'8932','智通*',1000,44,'2026-12-15',44)")
    // Seed a hard disposition block on 3691 to prove hard blocks stay intact on precursor failure.
    f.sqls.market.exec(`
      INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,lineage_json,active)
      VALUES('3691','disposition','OTC','2026-12-15','2026-12-25','official.tpex_punish','2026-12-15','{"announced_date":"2026-12-14"}',1)
    `)

    // 1. Held 8932: NOT dropped at L0, preserved in heldPreserved!
    const gateHeld = (await withPaperExecutionScope(f.ports, () => loadL0DispositionPrecursorGate(f.env, '2026-12-18', f.cfg))).result
    assert.equal(gateHeld.blocked.has('8932'), false, 'held 8932 must NOT be dropped at L0')
    assert.equal(gateHeld.heldPreserved.has('8932'), true, 'held 8932 must be preserved through L0')

    // 2. captureL4AccountContext puts held precursor 8932 into forbidden_buys (blocks add-on buys only).
    const accountCtx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-12-18'))).result
    assert.ok(accountCtx.forbidden_buys.includes('8932'), `forbidden_buys must include held precursor 8932, got ${JSON.stringify(accountCtx.forbidden_buys)}`)

    // 3. Held-positions read failure -> skips precursor block + writes 1 warning alert; hard disposition block unchanged.
    const origPaperPrepare = f.ports.databases.paper.prepare.bind(f.ports.databases.paper)
    const brokenPaperDb = {
      ...f.ports.databases.paper,
      prepare(sql: string) {
        if (sql.includes('FROM paper_positions')) {
          return {
            bind: () => ({
              all: async () => { throw new Error('simulated_paper_positions_outage') },
            }),
          }
        }
        return origPaperPrepare(sql)
      },
    } as any
    const heldFailPorts = {
      ...f.ports,
      databases: { ...f.ports.databases, paper: brokenPaperDb },
    }
    const gateHeldFail = (await withPaperExecutionScope(heldFailPorts, () => loadL0DispositionPrecursorGate(f.env, '2026-12-18', f.cfg))).result
    assert.equal(gateHeldFail.skippedReason, 'held_positions_read_failed')
    assert.equal(gateHeldFail.blocked.size, 0, 'held-positions read failure must not apply precursor block')
    const heldAlerts = f.sqls.paper.prepare(
      "SELECT reason, status FROM paper_execution_events WHERE reason='disposition_precursor_held_positions_read_failed'",
    ).all() as Array<{ reason: string; status: string }>
    assert.equal(heldAlerts.length, 1)
    assert.equal(heldAlerts[0].status, 'warning')
    const hardBucketsAfterHeldFail = (await withPaperExecutionScope(f.ports, () => loadTradingRestrictionBuckets(f.env, '2026-12-18', { refreshOfficialIfStale: false }))).result
    assert.equal(hardBucketsAfterHeldFail.hardBlockedSymbols.has('3691'), true, 'hard disposition block must remain intact')

    // 4. Attention-records read failure -> skips precursor block + writes 1 warning alert (both L0 and L4), hard disposition block unchanged.
    const origMarketPrepare = f.ports.databases.market.prepare.bind(f.ports.databases.market)
    const brokenMarketDb = {
      ...f.ports.databases.market,
      prepare(sql: string) {
        if (sql.includes('FROM canonical_trading_restrictions') && sql.includes('lineage_json')) {
          return {
            bind: () => ({
              all: async () => { throw new Error('simulated_attention_db_outage') },
            }),
          }
        }
        return origMarketPrepare(sql)
      },
    } as any
    const attFailPorts = {
      ...f.ports,
      databases: { ...f.ports.databases, market: brokenMarketDb },
    }
    const gateAttFail = (await withPaperExecutionScope(attFailPorts, () => loadL0DispositionPrecursorGate(f.env, '2026-12-18', f.cfg))).result
    assert.equal(gateAttFail.skippedReason, 'attention_read_failed')
    assert.equal(gateAttFail.blocked.size, 0)
    const attAlertsL0 = f.sqls.paper.prepare(
      "SELECT source, reason, status FROM paper_execution_events WHERE reason='disposition_precursor_attention_read_failed' AND source='market_screener_l0'",
    ).all() as Array<{ source: string; reason: string; status: string }>
    assert.equal(attAlertsL0.length, 1)
    assert.equal(attAlertsL0[0].status, 'warning')

    // Also verify captureL4AccountContext fails open with 1 alert on attention read failure.
    const accountCtxAttFail = (await withPaperExecutionScope(attFailPorts, () => captureL4AccountContext(f.env, '2026-12-18'))).result
    assert.equal(accountCtxAttFail.forbidden_buys.includes('8932'), false)
    const attAlertsL4 = f.sqls.paper.prepare(
      "SELECT source, reason, status FROM paper_execution_events WHERE reason='disposition_precursor_attention_read_failed' AND source='l4_account_context_v1'",
    ).all() as Array<{ source: string; reason: string; status: string }>
    assert.equal(attAlertsL4.length, 1)
    assert.equal(attAlertsL4[0].status, 'warning')
  } finally {
    f.close()
  }
})

test('Criterion 5 + F2 + S4: pre-L0 refresh fetches 4 sources when halts fresh, rescues stale halts, skips within 30m, 0 fetches on historical date, fails open with deduplicated alert', async () => {
  const f = l4NativeFixture()
  const today = '2026-12-03'
  const at = (clock: string, day = today) => Date.parse(`${day}T${clock}:00+08:00`)

  const OFFICIAL_6: Array<[RegExp, string]> = [
    [/announcement\/punish/, 'twse-punish-20261203.json'],
    [/announcement\/notice/, 'twse-notice-20261123-20261203.json'],
    [/afterTrading\/TWTAWU/, 'twse-twtawu-20251203-20261203.json'],
    [/tpex_disposal_information/, 'tpex-disposal-20261203.json'],
    [/tpex_trading_warning_information/, 'tpex-warning-20261203.json'],
    [/tpex_spendi_history/, 'tpex-spendi-history-20261203.json'],
  ]

  let fetchUrls: string[] = []
  let failAll = false
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input instanceof Request ? input.url : input)
    fetchUrls.push(url)
    if (failAll) return new Response('upstream unavailable', { status: 503 })
    const hit = OFFICIAL_6.find(([pattern]) => pattern.test(url))
    return hit ? new Response(fixtureRaw(hit[1]), { status: 200 }) : new Response('unexpected url', { status: 404 })
  }

  try {
    // 1. Historical date (runDate != twToday) under live_current -> 0 fetches!
    f.ports.nowMs = at('22:00', '2026-12-04')
    fetchUrls = []
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))
    assert.equal(fetchUrls.length, 0, 'past date must make 0 official fetches')

    // 2. Historical replay mode even on same calendar day -> 0 fetches, and promotion authority still fails closed!
    f.ports.nowMs = at('22:00', today)
    fetchUrls = []
    const histRes = (await withPaperExecutionScope(f.ports, () => refreshOfficialRestrictionsForL0(f.env, today, {
      evidenceMode: 'historical_replay',
      refreshTtlMinutes: 30,
    }))).result
    assert.equal(histRes.attempted, false)
    assert.equal(fetchUrls.length, 0, 'historical_replay must make 0 official fetches')
    const histBuckets = (await withPaperExecutionScope(f.ports, () => loadTradingRestrictionBuckets(f.env, today, {
      evidenceMode: 'historical_replay',
      refreshOfficialIfStale: false,
    }))).result
    assert.throws(
      () => assertTradingRestrictionPromotionAuthority(today, histBuckets.evidenceStatus),
      /trading_restriction_pit_authority_blocked/,
      'assertTradingRestrictionPromotionAuthority must stay fail-closed',
    )

    // 3. F2 halt fallback: 18:10 halts failed (>5m ago, not in source_dates for today) -> L0 fetches 4 + 2 = 6 sources!
    f.ports.nowMs = at('22:00', today)
    f.kvs.set('market:trading_restrictions:refresh_status', JSON.stringify({
      status: 'error',
      trade_date: today,
      checked_at: new Date(at('18:10', today)).toISOString(),
      source_dates: {
        'official.twse_punish': today,
        'official.twse_notice': today,
        'official.tpex_punish': today,
        'official.tpex_notice': today,
      },
      source_succeeded_at: {
        'official.twse_punish': new Date(at('18:10', today)).toISOString(),
        'official.twse_notice': new Date(at('18:10', today)).toISOString(),
        'official.tpex_punish': new Date(at('18:10', today)).toISOString(),
        'official.tpex_notice': new Date(at('18:10', today)).toISOString(),
      },
      source_failed_at: {
        'official.twse_halt': new Date(at('18:10', today)).toISOString(),
        'official.tpex_halt': new Date(at('18:10', today)).toISOString(),
      },
    }))
    fetchUrls = []
    const withStaleHalts = (await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))).result
    assert.equal(fetchUrls.length, 6, `stale halts must be rescued alongside 4 primary sources, got ${JSON.stringify(fetchUrls)}`)
    assert.ok(fetchUrls.some((u) => u.includes('TWTAWU')), 'must include stale twse_halt')
    assert.ok(fetchUrls.some((u) => u.includes('spendi_history')), 'must include stale tpex_halt')
    assert.ok(withStaleHalts.hardBlockedSymbols.has('3691'))

    // 4. When 1 halt is in 5m backoff and 1 is stale (>5m) -> fetches 4 + 1 = 5 sources.
    f.kvs.set('market:trading_restrictions:refresh_status', JSON.stringify({
      status: 'error',
      trade_date: today,
      checked_at: new Date(at('21:58', today)).toISOString(),
      source_dates: {
        'official.twse_punish': today,
        'official.twse_notice': today,
        'official.tpex_punish': today,
        'official.tpex_notice': today,
      },
      source_succeeded_at: {
        'official.twse_punish': new Date(at('18:10', today)).toISOString(),
        'official.twse_notice': new Date(at('18:10', today)).toISOString(),
        'official.tpex_punish': new Date(at('18:10', today)).toISOString(),
        'official.tpex_notice': new Date(at('18:10', today)).toISOString(),
      },
      source_failed_at: {
        'official.twse_halt': new Date(at('21:58', today)).toISOString(), // 2m ago -> in 5m backoff
        'official.tpex_halt': new Date(at('18:10', today)).toISOString(), // >5m ago -> eligible
      },
    }))
    fetchUrls = []
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))
    assert.equal(fetchUrls.length, 5, `must skip backoff twse_halt and fetch 4 primary + tpex_halt, got ${JSON.stringify(fetchUrls)}`)
    assert.ok(!fetchUrls.some((u) => u.includes('TWTAWU')), 'twse_halt in 5m backoff must be skipped')
    assert.ok(fetchUrls.some((u) => u.includes('spendi_history')), 'tpex_halt past backoff must be rescued')

    // 5. Normal evening after 18:10 succeeded for all 6 sources -> 22:00 fetches EXACTLY 4 sources (NOT halts)!
    f.kvs.set('market:trading_restrictions:refresh_status', JSON.stringify({
      status: 'success',
      trade_date: today,
      checked_at: new Date(at('18:10', today)).toISOString(),
      source_dates: {
        'official.twse_punish': today,
        'official.twse_notice': today,
        'official.tpex_punish': today,
        'official.tpex_notice': today,
        'official.twse_halt': today,
        'official.tpex_halt': today,
      },
      source_succeeded_at: {
        'official.twse_punish': new Date(at('18:10', today)).toISOString(),
        'official.twse_notice': new Date(at('18:10', today)).toISOString(),
        'official.tpex_punish': new Date(at('18:10', today)).toISOString(),
        'official.tpex_notice': new Date(at('18:10', today)).toISOString(),
        'official.twse_halt': new Date(at('18:10', today)).toISOString(),
        'official.tpex_halt': new Date(at('18:10', today)).toISOString(),
      },
    }))
    f.ports.nowMs = at('22:00', today)
    fetchUrls = []
    const first = (await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))).result
    assert.equal(fetchUrls.length, 4, `expected exactly 4 fetches when halts already fresh, got ${JSON.stringify(fetchUrls)}`)
    assert.equal(L0_PRE_REFRESH_SOURCES.length, 4)
    assert.ok(fetchUrls.every((u) => !u.includes('TWTAWU') && !u.includes('spendi_history')), 'must not refetch fresh halt feeds')
    assert.ok(first.hardBlockedSymbols.has('3691'), 'fresh TPEX disposition 3691 must be loaded')
    assert.ok(first.hardBlockedSymbols.has('3653'), 'fresh TWSE disposition 3653 must be loaded')

    // 6. Second call 10 minutes later (< 30m TTL) -> 0 fetches!
    f.ports.nowMs = at('22:10', today)
    fetchUrls = []
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))
    assert.equal(fetchUrls.length, 0, 'second call within 30m TTL must make 0 fetches')

    // 7. Call 31 minutes later (> 30m TTL) when upstream FAILS -> falls back to previous list + writes exactly 1 alert!
    f.ports.nowMs = at('22:31', today)
    fetchUrls = []
    failAll = true
    const afterFail = (await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))).result
    assert.equal(fetchUrls.length, 4, 'expired TTL should attempt all 4 sources')
    assert.ok(afterFail.hardBlockedSymbols.has('3691'), 'failed refresh must keep previous TPEX disposition list')
    assert.ok(afterFail.hardBlockedSymbols.has('3653'), 'failed refresh must keep previous TWSE disposition list')
    const failAlerts = f.sqls.paper.prepare(
      "SELECT reason, status FROM paper_execution_events WHERE reason='l0_pre_refresh_official_restrictions_failed'",
    ).all() as Array<{ reason: string; status: string }>
    assert.equal(failAlerts.length, 1, 'failed refresh across 4 sources must write exactly 1 alert event')
    assert.equal(failAlerts[0].status, 'warning')

    // 8. Retry 2 minutes later (< 5m failure backoff) -> 0 fetches & still only 1 alert!
    f.ports.nowMs = at('22:33', today)
    fetchUrls = []
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))
    assert.equal(fetchUrls.length, 0, 'within 5m failure backoff must make 0 fetches')
    assert.equal(
      f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='l0_pre_refresh_official_restrictions_failed'").get()!.n,
      1,
    )

    // 9. Suggestion 4 (newlyWarnedSources dedup): Retry 6m later (>5m backoff) while STILL failing -> refetches 4, STILL only 1 alert!
    f.ports.nowMs = at('22:31', today) + OFFICIAL_SOURCE_FAILURE_BACKOFF_MS + 60_000
    fetchUrls = []
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))
    assert.equal(fetchUrls.length, 4, 'must retry after 5m failure backoff expires')
    assert.equal(
      f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='l0_pre_refresh_official_restrictions_failed'").get()!.n,
      1,
      'repeated failure of already-warned sources on same session must NOT spam duplicate alerts',
    )

    // 10. Upstream recovers after next 5m backoff -> refetches 4 sources cleanly!
    f.ports.nowMs += OFFICIAL_SOURCE_FAILURE_BACKOFF_MS + 60_000
    fetchUrls = []
    failAll = false
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, today, 'live_current', f.cfg))
    assert.equal(fetchUrls.length, 4, 'must refetch after 5m failure backoff expires and upstream recovers')
  } finally {
    f.close()
  }
})

test('Criterion 6: missing KV dispositionPrecursor preserves DEFAULT_TRADING_CONFIG and paper grant fingerprint; resolver degrades per-field', async () => {
  assert.ok(!('dispositionPrecursor' in DEFAULT_TRADING_CONFIG.screener), 'DEFAULT_TRADING_CONFIG.screener must omit dispositionPrecursor')
  const merged = buildChampionTradingConfig({})
  assert.ok(!('dispositionPrecursor' in merged.screener), 'merged config without KV field must omit dispositionPrecursor')
  const baselineHash = await computeConfigHash(merged)
  assert.equal(
    await computeConfigHash(buildChampionTradingConfig({ screener: {} })),
    baselineHash,
    'paper grant config fingerprint must be unchanged when screener.dispositionPrecursor is absent',
  )

  assert.deepEqual(resolveDispositionPrecursorConfig(merged), {
    values: { enabled: true, otcConsecutiveDays: 2, listedConsecutiveDays: 3, refreshTtlMinutes: 30 },
    warnings: [],
  })

  const validCfg = buildChampionTradingConfig({
    position: { maxPositions: 5 },
    screener: {
      dispositionPrecursor: {
        enabled: false,
        otcConsecutiveDays: 3,
        listedConsecutiveDays: 4,
        refreshTtlMinutes: 45,
      },
    },
    exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
  })
  assert.deepEqual(validateTradingConfig(validCfg), [])
  assert.deepEqual(resolveDispositionPrecursorConfig(validCfg), {
    values: { enabled: false, otcConsecutiveDays: 3, listedConsecutiveDays: 4, refreshTtlMinutes: 45 },
    warnings: [],
  })

  const badCases = [
    {
      raw: 'bad',
      field: 'screener.dispositionPrecursor',
      expected: { enabled: true, otcConsecutiveDays: 2, listedConsecutiveDays: 3, refreshTtlMinutes: 30 },
    },
    {
      raw: { enabled: 'yes', otcConsecutiveDays: 4 },
      field: 'screener.dispositionPrecursor.enabled',
      expected: { enabled: true, otcConsecutiveDays: 4, listedConsecutiveDays: 3, refreshTtlMinutes: 30 },
    },
    {
      raw: { enabled: false, otcConsecutiveDays: 0, listedConsecutiveDays: 4 },
      field: 'screener.dispositionPrecursor.otcConsecutiveDays',
      expected: { enabled: false, otcConsecutiveDays: 2, listedConsecutiveDays: 4, refreshTtlMinutes: 30 },
    },
    {
      raw: { listedConsecutiveDays: 11, refreshTtlMinutes: 20 },
      field: 'screener.dispositionPrecursor.listedConsecutiveDays',
      expected: { enabled: true, otcConsecutiveDays: 2, listedConsecutiveDays: 3, refreshTtlMinutes: 20 },
    },
    {
      raw: { refreshTtlMinutes: 0, otcConsecutiveDays: 3 },
      field: 'screener.dispositionPrecursor.refreshTtlMinutes',
      expected: { enabled: true, otcConsecutiveDays: 3, listedConsecutiveDays: 3, refreshTtlMinutes: 30 },
    },
    {
      raw: { enabled: true, unknownField: 123 },
      field: 'screener.dispositionPrecursor.unknownField',
      expected: { enabled: true, otcConsecutiveDays: 2, listedConsecutiveDays: 3, refreshTtlMinutes: 30 },
    },
  ]
  for (const tc of badCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5 },
      screener: { dispositionPrecursor: tc.raw as any },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [], 'invalid dispositionPrecursor must never fail validateTradingConfig')
    const resolved = resolveDispositionPrecursorConfig(cfg)
    assert.deepEqual(resolved.values, tc.expected)
    assert.ok(resolved.warnings.some((w) => w.field === tc.field), JSON.stringify(resolved.warnings))
  }

  // Manifest parity check
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const fieldManifest = manifest.keys['trading:config'].fields['screener.dispositionPrecursor']
  assert.deepEqual(fieldManifest.default, DISPOSITION_PRECURSOR_CONFIG_DEFAULTS)
  assert.equal(fieldManifest.optional, true)
  assert.equal('value' in fieldManifest, false)
})

test('Criterion 7: EXPLAIN QUERY PLAN against prod market.sql and paper.sql schemas shows indexed SEARCH and 0 SCAN', () => {
  const marketDb = new DatabaseSync(':memory:')
  const paperDb = new DatabaseSync(':memory:')
  try {
    marketDb.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
    paperDb.exec(readFileSync('domain-schemas/paper.sql', 'utf8'))

    const marketChecks: Array<[string, string, unknown[]]> = [
      [
        'EXISTING_ATTENTION_SNAPSHOT_SQL',
        EXISTING_ATTENTION_SNAPSHOT_SQL,
        ['official.tpex_notice', '2026-12-18'],
      ],
      [
        'CONSECUTIVE_ATTENTION_BY_SOURCE_SQL',
        CONSECUTIVE_ATTENTION_BY_SOURCE_SQL,
        ['official.tpex_notice', '2026-12-16', '2026-12-18'],
      ],
      [
        'buildConsecutiveAttentionBySymbolsSql(OTC)',
        buildConsecutiveAttentionBySymbolsSql(2, 'OTC'),
        ['8932', '8272', '2026-12-16', '2026-12-18'],
      ],
      [
        'buildConsecutiveAttentionBySymbolsSql(LISTED)',
        buildConsecutiveAttentionBySymbolsSql(2, 'LISTED'),
        ['2330', '2317', '2026-12-16', '2026-12-18'],
      ],
      [
        'buildConsecutiveAttentionBySymbolsSql(ALL)',
        buildConsecutiveAttentionBySymbolsSql(2, 'ALL'),
        ['8932', '3293', '2026-12-16', '2026-12-18'],
      ],
    ]
    for (const [name, sql, params] of marketChecks) {
      const plan = (marketDb.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...(params as any[])) as Array<{ detail: string }>)
        .map((r) => r.detail)
        .join(' | ')
      assert.ok(plan.includes('SEARCH'), `${name} must use indexed SEARCH, got: ${plan}`)
      assert.ok(!/\bSCAN\b/.test(plan), `${name} must have 0 table SCAN, got: ${plan}`)
    }

    const paperPlan = (paperDb.prepare(`EXPLAIN QUERY PLAN ${HELD_PAPER_POSITIONS_SQL}`).all(1) as Array<{ detail: string }>)
      .map((r) => r.detail)
      .join(' | ')
    assert.ok(paperPlan.includes('SEARCH'), `HELD_PAPER_POSITIONS_SQL must use indexed SEARCH, got: ${paperPlan}`)
    assert.ok(!/\bSCAN\b/.test(paperPlan), `HELD_PAPER_POSITIONS_SQL must have 0 table SCAN, got: ${paperPlan}`)
  } finally {
    marketDb.close()
    paperDb.close()
  }
})

test('F1 (CR r1 mandatory): 12/18 22:24 evening refresh merges announcements instead of overwriting 12/17 -> 8932 stays blocked and first_seen_at preserved', async () => {
  const f = l4NativeFixture()
  const day = '2026-12-18'
  const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)

  try {
    // Seed 3 legacy-format rows (no announcements array yet):
    // 12/16 -> announced 12/16; 12/17 -> announced 12/16; 12/18 18:11 -> announced 12/17.
    const ins = f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions (
        symbol, restriction_type, market_segment, start_date, end_date,
        source, source_date, title, lineage_json, active, created_at
      ) VALUES (?, 'attention', 'OTC', ?, ?, 'official.tpex_notice', ?, ?, ?, ?, ?)
    `)
    ins.run('8932', '2026-12-16', '2026-12-16', '2026-12-16', 'attention:8932:(第一款)(第五款)', JSON.stringify({ announced_date: '2026-12-16' }), 0, '2026-12-16 10:10:48')
    ins.run('8932', '2026-12-17', '2026-12-17', '2026-12-17', 'attention:8932:(第一款)(第五款)', JSON.stringify({ announced_date: '2026-12-16' }), 0, '2026-12-17 10:11:10')
    ins.run('8932', '2026-12-18', null, '2026-12-18', 'attention:8932:(第一款)(第三款)(第四款)(第五款)', JSON.stringify({ announced_date: '2026-12-17' }), 1, '2026-12-18 10:11:10')

    // Mark halts already fresh at 18:10 so 22:24 fetches only the 4 primary sources.
    f.kvs.set('market:trading_restrictions:refresh_status', JSON.stringify({
      status: 'success',
      trade_date: day,
      checked_at: new Date(at('18:11')).toISOString(),
      source_dates: {
        'official.twse_punish': day,
        'official.twse_notice': day,
        'official.tpex_punish': day,
        'official.tpex_notice': day,
        'official.twse_halt': day,
        'official.tpex_halt': day,
      },
      source_succeeded_at: {
        'official.twse_punish': new Date(at('18:11')).toISOString(),
        'official.twse_notice': new Date(at('18:11')).toISOString(),
        'official.tpex_punish': new Date(at('18:11')).toISOString(),
        'official.tpex_notice': new Date(at('18:11')).toISOString(),
        'official.twse_halt': new Date(at('18:11')).toISOString(),
        'official.tpex_halt': new Date(at('18:11')).toISOString(),
      },
    }))

    // Mock 22:24 refresh where TPEX feed now returns ONLY the 12/18 announcement for 8932 (12/17 dropped from feed!).
    f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
      const url = String(input instanceof Request ? input.url : input)
      if (url.includes('tpex_trading_warning_information')) {
        return Response.json([
          {
            Date: '1151218',
            SecuritiesCompanyCode: '8932',
            CompanyName: '智通*',
            TradingInformation: '最近六個營業日(含當日)累積之最後成交價漲幅達35%(第一款)成交量放大(第三款)',
          },
        ])
      }
      if (url.includes('tpex_disposal_information')) return Response.json([])
      if (url.includes('announcement/notice')) {
        return Response.json({
          stat: 'OK',
          fields: ['證券代號', '證券名稱', '日期', '注意交易資訊'],
          data: [['2330', '台積電', '115.12.18', '週轉率(第四款)']],
        })
      }
      if (url.includes('announcement/punish')) {
        return Response.json({ stat: '很抱歉，沒有符合條件的資料!' })
      }
      return new Response('unexpected', { status: 404 })
    }

    // Run full loadRestrictedScreenerSymbols at 22:24, then loadL0DispositionPrecursorGate!
    f.ports.nowMs = at('22:24')
    await withPaperExecutionScope(f.ports, () => loadRestrictedScreenerSymbols(f.env, day, 'live_current', f.cfg))

    // Verify D1 row for source_date=2026-12-18 merged BOTH 2026-12-17 and 2026-12-18, preserving 18:11 first_seen_at!
    const stored = f.sqls.market.prepare(
      `SELECT lineage_json FROM canonical_trading_restrictions WHERE symbol='8932' AND source='official.tpex_notice' AND source_date='2026-12-18'`,
    ).get() as { lineage_json: string }
    const lineage = JSON.parse(stored.lineage_json) as {
      announced_date: string
      announcements: Array<{ date: string; clauses: number[]; first_seen_at: string }>
    }
    assert.equal(lineage.announced_date, '2026-12-18', 'top-level announced_date stays latest for backward compatibility')
    assert.deepEqual(lineage.announcements, [
      { date: '2026-12-17', clauses: [1, 3, 4, 5], first_seen_at: '2026-12-18T10:11:10.000Z' },
      { date: '2026-12-18', clauses: [1, 3], first_seen_at: new Date(at('22:24')).toISOString() },
    ])

    // Without merging 12/17, 8932 would only have {12/16, 12/18} (non-consecutive) and would NOT be blocked!
    const gate = (await withPaperExecutionScope(f.ports, () => loadL0DispositionPrecursorGate(f.env, day, f.cfg))).result
    const hit = gate.blocked.get('8932')
    assert.ok(hit, '8932 MUST remain blocked after 22:24 evening refresh updates source_date=12/18')
    assert.deepEqual(hit.announcedDates, ['2026-12-16', '2026-12-17', '2026-12-18'])
    assert.equal(hit.consecutiveDays, 3)

    // Subsequent refresh at 23:00 seeing 12/18 again MUST preserve earlier 22:24 first_seen_at!
    f.ports.nowMs = at('23:00')
    await withPaperExecutionScope(f.ports, () => refreshOfficialTradingRestrictions(f.env, day, { sources: ['official.tpex_notice'] }))
    const storedAfter = f.sqls.market.prepare(
      `SELECT lineage_json FROM canonical_trading_restrictions WHERE symbol='8932' AND source='official.tpex_notice' AND source_date='2026-12-18'`,
    ).get() as { lineage_json: string }
    const lineageAfter = JSON.parse(storedAfter.lineage_json) as {
      announcements: Array<{ date: string; clauses: number[]; first_seen_at: string }>
    }
    assert.equal(lineageAfter.announcements[0].first_seen_at, '2026-12-18T10:11:10.000Z')
    assert.equal(lineageAfter.announcements[1].first_seen_at, new Date(at('22:24')).toISOString())
  } finally {
    f.close()
  }
})

test('F1: previous night refresh failed -> next night refresh succeeds preserves consecutive days (TPEX & TWSE) and full-text clauses beyond 240 chars', async () => {
  const f = l4NativeFixture()
  const day = '2026-12-18'
  const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)

  try {
    // 12/17 refresh FAILED (zero rows for source_date=2026-12-17 in D1!).
    // On 12/18 evening, refresh succeeds:
    // - TPEX feed contains 8932 on both 12/17 and 12/18 (with >240-char detail where 第一款 appears past char 240!).
    // - TWSE 20-day window contains 2313 on 12/16, 12/17, 12/18 (with >240-char detail where 第一款 appears past char 240!).
    const longPrefix = '說明：' + '當日本益比偏高且單一投資人成交金額占比較高'.repeat(14) // > 250 chars
    assert.ok(longPrefix.length > 240)

    f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
      const url = String(input instanceof Request ? input.url : input)
      if (url.includes('tpex_trading_warning_information')) {
        return Response.json([
          { Date: '1151218', SecuritiesCompanyCode: '8932', CompanyName: '智通*', TradingInformation: `${longPrefix}(第一款)` },
          { Date: '1151217', SecuritiesCompanyCode: '8932', CompanyName: '智通*', TradingInformation: `${longPrefix}(第一款)` },
        ])
      }
      if (url.includes('announcement/notice')) {
        return Response.json({
          stat: 'OK',
          fields: ['證券代號', '證券名稱', '日期', '注意交易資訊'],
          data: [
            ['2313', '華通', '115.12.18', `${longPrefix}﹝第一款﹞。`],
            ['2313', '華通', '115.12.17', `${longPrefix}﹝第一款﹞。`],
            ['2313', '華通', '115.12.16', `${longPrefix}﹝第一款﹞。`],
          ],
        })
      }
      return new Response('unexpected', { status: 404 })
    }

    f.ports.nowMs = at('22:24')
    await withPaperExecutionScope(f.ports, () => refreshOfficialTradingRestrictions(f.env, day, {
      sources: ['official.tpex_notice', 'official.twse_notice'],
    }))

    // Verify stored title was truncated at 240 chars (does NOT contain 第一款), yet announcements has clauses: [1]!
    const row8932 = f.sqls.market.prepare(
      `SELECT title, lineage_json FROM canonical_trading_restrictions WHERE symbol='8932' AND source='official.tpex_notice' AND source_date='2026-12-18'`,
    ).get() as { title: string; lineage_json: string }
    assert.equal(row8932.title.length, 240)
    assert.equal(hasAttentionClauseOne(row8932.title), false, 'title itself was truncated before 第一款')
    const ann8932 = extractRowAnnouncements(row8932.lineage_json, row8932.title)
    assert.deepEqual(ann8932.map((a) => [a.date, a.clauses]), [
      ['2026-12-17', [1]],
      ['2026-12-18', [1]],
    ])

    // Both OTC 8932 (2d) and LISTED 2313 (3d) are blocked even though 12/17 refresh never wrote to D1 AND title truncated 第一款!
    const gate = (await withPaperExecutionScope(f.ports, () => loadL0DispositionPrecursorGate(f.env, day, f.cfg))).result
    assert.ok(gate.blocked.has('8932'), 'OTC 8932 consecutive 12/17-12/18 recovered from TPEX multi-date feed')
    assert.deepEqual(gate.blocked.get('8932')!.announcedDates, ['2026-12-17', '2026-12-18'])
    assert.ok(gate.blocked.has('2313'), 'LISTED 2313 consecutive 12/16-12/18 recovered from TWSE 20-day window')
    assert.deepEqual(gate.blocked.get('2313')!.announcedDates, ['2026-12-16', '2026-12-17', '2026-12-18'])

    // Verify real recorded exchange fixtures populate multi-date announcements accurately.
    const twseSnap = twseAttentionSnapshot(JSON.parse(fixtureRaw('twse-notice-20261123-20261203.json')), '2026-12-03')
    const row3653 = twseSnap.rows.find((r) => r.symbol === '3653')!
    assert.deepEqual(row3653.announcements, [
      { date: '2026-11-23', clauses: [1] },
      { date: '2026-11-27', clauses: [11] },
      { date: '2026-11-30', clauses: [1] },
      { date: '2026-12-01', clauses: [1] },
      { date: '2026-12-02', clauses: [1] },
    ])
    const tpexSnap = tpexAttentionSnapshot(JSON.parse(fixtureRaw('tpex-warning-20261203.json')), '2026-12-03')
    const row3441 = tpexSnap.rows.find((r) => r.symbol === '3441')!
    assert.deepEqual(row3441.announcements, [
      { date: '2026-12-01', clauses: [1, 2, 4, 6] },
      { date: '2026-12-02', clauses: [6] },
    ])
    // Direct unit check on parseAttentionClauseNumbers & mergeAttentionAnnouncements.
    assert.deepEqual(parseAttentionClauseNumbers('漲幅(第一款)價差(第十一款)當沖（第十三款）'), [1, 11, 13])
    assert.deepEqual(
      mergeAttentionAnnouncements(
        [{ date: '2026-12-17', clauses: [1], first_seen_at: '2026-12-18T10:11:10.000Z' }],
        [{ date: '2026-12-17', clauses: [4] }, { date: '2026-12-18', clauses: [1, 3] }],
        '2026-12-18T14:24:00.000Z',
      ),
      [
        { date: '2026-12-17', clauses: [1, 4], first_seen_at: '2026-12-18T10:11:10.000Z' },
        { date: '2026-12-18', clauses: [1, 3], first_seen_at: '2026-12-18T14:24:00.000Z' },
      ],
    )
  } finally {
    f.close()
  }
})

test('Suggestion 1 (SPEC §補充 #6): main-loop L0 single-symbol drop helper drops 8932 with disposition_precursor_block and preserves 8272 & held positions', async () => {
  const f = l4NativeFixture()
  const csvRows = parseFixtureCsv()
  try {
    seedFixtureNoticeRows(f.sqls.market, csvRows)
    const gate = (await withPaperExecutionScope(f.ports, () => loadL0DispositionPrecursorGate(f.env, '2026-12-18', f.cfg))).result
    const hardBlocked = new Set<string>(['3691'])

    // Non-held precursor 8932 -> dropped by main loop with disposition_precursor_block + full evidence.
    const drop8932 = evaluateL0RestrictionUniverseDrop('8932', hardBlocked, gate.blocked)
    assert.ok(drop8932, 'main-loop helper must drop 8932')
    assert.equal(drop8932.reasonCode, 'disposition_precursor_block')
    assert.deepEqual(drop8932.evidence, {
      announced_dates: ['2026-12-16', '2026-12-17'],
      clause: '第一款',
      market: 'OTC',
      n: 2,
      consecutive_days: 2,
      source: 'official.tpex_notice',
    })

    // Non-qualifying 8272 -> NOT dropped.
    assert.equal(evaluateL0RestrictionUniverseDrop('8272', hardBlocked, gate.blocked), null)

    // Hard disposition 3691 takes precedence over precursor block.
    const drop3691 = evaluateL0RestrictionUniverseDrop('3691', hardBlocked, gate.blocked)
    assert.equal(drop3691?.reasonCode, 'hard_trading_restriction_block')

    // Held 8932 -> NOT in gate.blocked -> NOT dropped by main loop.
    f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,'8932','智通*',1000,44,'2026-12-15',44)")
    const gateHeld = (await withPaperExecutionScope(f.ports, () => loadL0DispositionPrecursorGate(f.env, '2026-12-18', f.cfg))).result
    assert.equal(evaluateL0RestrictionUniverseDrop('8932', hardBlocked, gateHeld.blocked), null, 'held 8932 must pass main-loop restriction check')
  } finally {
    f.close()
  }
})
