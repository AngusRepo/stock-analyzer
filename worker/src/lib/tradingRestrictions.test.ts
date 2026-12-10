import { readFileSync } from 'node:fs'
import type { Bindings } from '../types'
import {
  LIVE_CANONICAL_RESTRICTION_ROWS_CTE,
  assertTradingRestrictionPromotionAuthority,
  finlabTradingRestrictionCutoff,
  loadTradingRestrictionBuckets,
} from './tradingRestrictions'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

assert(
  finlabTradingRestrictionCutoff('2026-05-19') === '2026-04-18',
  'FinLab trading restrictions should keep about one month, not 180 days',
)

const source = readFileSync('src/lib/tradingRestrictions.ts', 'utf8')
const twseApi = readFileSync('src/lib/twseApi.ts', 'utf8')
const marketScreener = readFileSync('src/lib/marketScreener.ts', 'utf8')
assert(
  source.includes("source != 'finlab.trading_attention' OR source_date >= ?") &&
    LIVE_CANONICAL_RESTRICTION_ROWS_CTE.includes("source = 'finlab.trading_attention'") &&
    LIVE_CANONICAL_RESTRICTION_ROWS_CTE.includes('source_date >= ?2'),
  'runtime restriction loader must ignore stale FinLab trading_attention rows even before D1 cleanup',
)
assert(
  source.includes('const canonicalFresh = Boolean(canonical.latestSourceDate && canonical.latestSourceDate >= tradeDate)') &&
    source.includes('options.refreshOfficialIfStale && stale && !canonicalFresh'),
  'official trading restriction refresh should be fallback-only when FinLab canonical restrictions are fresh',
)
assert(
  source.includes("normalizedType === 'attention'") &&
    source.includes("normalizedSource.includes('notice')) return false"),
  'attention stocks must stay soft risk evidence',
)
assert(
  source.includes("normalizedType === 'disposition'") &&
    source.includes("normalizedSource.includes('punish')") &&
    source.includes("normalizedSource.includes('disposition')) return true"),
  'disposition/punish stocks must be L0 hard blocks',
)
const officialSources = readFileSync('src/lib/officialRestrictionSources.ts', 'utf8')
assert(
  source.includes('fetchTpexDispositionSnapshot') &&
    source.includes('fetchTpexAttentionSnapshot') &&
    source.includes("'official.tpex_punish': 'market:tpex_punished_stocks'") &&
    source.includes("'official.tpex_notice': 'market:tpex_attention_stocks'"),
  'official trading restriction fallback must include TPEX attention/disposition, not only TWSE',
)
assert(
  officialSources.includes('tpex_trading_warning_information') &&
    officialSources.includes('tpex_disposal_information') &&
    officialSources.includes('SecuritiesCompanyCode') &&
    !twseApi.includes('fetchTpexRestrictionCodes'),
  'TPEX official restriction feeds must use official openapi datasets and parse SecuritiesCompanyCode in one owner module',
)
assert(
  source.includes('fetchTwseHaltSnapshot') && source.includes('fetchTpexHaltSnapshot'),
  '暫停交易 halts must be ingested by the same official refresh',
)
assert(
  source.includes('official_trading_restrictions_incomplete:') &&
    source.includes("status: 'error'") &&
    source.includes("status: 'success'"),
  'official restriction readiness must fail closed unless all sources complete',
)
assert(
  source.includes('function reconcileStatements') &&
    source.includes("end_date = date(?, '-1 day')") &&
    source.includes('await reconcileOfficialRestrictions') &&
    source.includes("if (result.status === 'rejected')") &&
    !source.includes('if (!symbols.length) return'),
  'a parsed empty official snapshot still closes prior attention rows, but a failed feed never reconciles',
)
assert(
  marketScreener.includes('evidenceMode: StrategyEvidenceMode') &&
    marketScreener.includes('evidenceMode,') &&
    marketScreener.includes('evidence_status: restricted.evidenceStatus') &&
    marketScreener.includes('assertTradingRestrictionPromotionAuthority(runDate, restricted.evidenceStatus)'),
  'market screener must pass the run evidence mode and fail closed before historical UNKNOWN_LEGACY evidence becomes formal output',
)


interface RestrictionMockOptions {
  failD1?: boolean
  kvValues?: Record<string, unknown>
  historicalRows?: boolean
  governanceRows?: Array<{ symbol: string; restriction_type: string; source: string }>
}

function restrictionMockEnv(options: RestrictionMockOptions = {}): {
  env: Bindings
  sql: string[]
  kvReads: string[]
} {
  const sql: string[] = []
  const kvReads: string[] = []
  const db = {
    prepare(statement: string) {
      sql.push(statement)
      return {
        bind(..._values: unknown[]) {
          return {
            async all() {
              if (options.failD1) throw new Error('d1 unavailable')
              if (options.governanceRows && statement.includes('stock_trading_restrictions') && statement.includes('restriction_type')) {
                return { results: options.governanceRows }
              }
              if (!options.historicalRows) return { results: [] }
              if (statement.includes('canonical_trading_restrictions') && statement.includes('MAX(source_date)')) {
                return {
                  results: [{
                    symbol: '6586',
                    source: 'official.twse_punish',
                    latest_source_date: '2026-05-12',
                  }],
                }
              }
              if (statement.includes('canonical_trading_restrictions')) {
                return {
                  results: [{
                    symbol: '6586',
                    restriction_type: 'disposition',
                    source: 'official.twse_punish',
                  }],
                }
              }
              if (statement.includes('stock_trading_restrictions') && statement.includes('restriction_type')) {
                return { results: [] }
              }
              if (statement.includes('stock_trading_restrictions')) {
                return { results: [{ symbol: '1234' }] }
              }
              return { results: [] }
            },
          }
        },
      }
    },
  }
  const kv = {
    async get(key: string, _type?: string) {
      kvReads.push(key)
      return options.kvValues?.[key] ?? null
    },
    async put() {},
  }
  return { env: { DB: db, KV: kv } as unknown as Bindings, sql, kvReads }
}

async function runBehaviorTests(): Promise<void> {
  const historical = restrictionMockEnv({ historicalRows: true })
  const historicalBuckets = await loadTradingRestrictionBuckets(historical.env, '2026-05-12', {
    evidenceMode: 'historical_replay',
    refreshOfficialIfStale: true,
  })
  assert(historical.kvReads.length === 0, 'historical replay must make zero current-KV reads')
  assert(
    historical.sql.every((statement) => !/\bactive\s*=\s*1\b/.test(statement) && !statement.includes('COALESCE(active')),
    'historical replay must not use the current active flag as historical truth',
  )
  assert(
    historical.sql.filter((statement) => statement.includes('canonical_trading_restrictions'))
      .every((statement) => statement.includes('date(source_date) <= date(?)')),
    'historical canonical diagnostics must reject rows whose effective source_date is after the replay date',
  )
  assert(
    historicalBuckets.hardBlockedSymbols.has('6586'),
    'an interval-valid historical disposition must remain a diagnostic hard hit even when its current active flag is stale/zero',
  )
  assert(historicalBuckets.riskEvidenceSymbols.has('1234'), 'historical governance interval rows must remain diagnostic evidence')
  assert(historicalBuckets.evidenceStatus.authority === 'UNKNOWN_LEGACY', 'legacy historical restriction authority must be explicit')
  assert(historicalBuckets.evidenceStatus.completeness === 'DATA_BLOCKED', 'legacy historical restriction evidence must be data-blocked')
  assert(!historicalBuckets.evidenceStatus.promotionEligible, 'UNKNOWN_LEGACY evidence must not be promotion eligible')
  let authorityBlock = ''
  try {
    assertTradingRestrictionPromotionAuthority('2026-05-12', historicalBuckets.evidenceStatus)
  } catch (error) {
    authorityBlock = String(error)
  }
  assert(
    authorityBlock.includes('trading_restriction_pit_authority_blocked') && authorityBlock.includes('UNKNOWN_LEGACY'),
    'formal historical screener run must fail closed on UNKNOWN_LEGACY restriction authority',
  )

  const live = restrictionMockEnv({
    failD1: true,
    kvValues: {
      'market:punished_stocks': ['1111'],
      'market:attention_stocks': ['2222', '009801', '00679B', '2887Z1', '07637U', '2026-10-08', 'https://example.test/2330', '1234567'],
      'market:tpex_punished_stocks': [{ symbol: '3333' }],
      'market:tpex_attention_stocks': [{ code: '4444' }],
      'market:delisting_risk': ['5555'],
      'market:trading_restrictions:checked_at': new Date().toISOString(),
    },
  })
  const liveBuckets = await loadTradingRestrictionBuckets(live.env, '2026-08-15', {
    evidenceMode: 'live_current',
  })
  for (const symbol of ['1111', '3333']) {
    assert(liveBuckets.hardBlockedSymbols.has(symbol), `live D1 failure must hard-block KV safety symbol ${symbol}`)
  }
  // C28-15 (A): market:delisting_risk has no writer; the dead reader is gone and the key is ignored.
  assert(!liveBuckets.hardBlockedSymbols.has('5555'), 'market:delisting_risk must not be read')
  assert(!liveBuckets.riskEvidenceSymbols.has('5555'), 'market:delisting_risk must not be read')
  assert(!('market:delisting_risk' in liveBuckets.hardSourceCounts), 'market:delisting_risk must not be a hard source')
  // The 'delisting' restriction type stays a hard block when a D1 governance row carries it.
  const delistedRow = restrictionMockEnv({
    governanceRows: [{ symbol: '7777', restriction_type: 'delisting', source: 'official.delisting' }],
    kvValues: { 'market:delisting_risk': ['5555'] },
  })
  const delistedBuckets = await loadTradingRestrictionBuckets(delistedRow.env, '2026-08-15', { evidenceMode: 'live_current' })
  assert(delistedBuckets.hardBlockedSymbols.has('7777'), 'a delisting D1 row must hard-block')
  assert(delistedBuckets.hardSourceCounts['official.delisting'] === 1, 'the delisting row is counted under its source')
  assert(!delistedBuckets.hardBlockedSymbols.has('5555') && !delistedRow.kvReads.includes('market:delisting_risk'),
    'market:delisting_risk is never read')
  for (const symbol of ['2222', '4444', '009801', '00679B', '2887Z1', '07637U']) {
    assert(liveBuckets.riskEvidenceSymbols.has(symbol), `live attention/notice ${symbol} must remain risk evidence`)
    assert(!liveBuckets.hardBlockedSymbols.has(symbol), `live attention/notice ${symbol} must remain soft`)
  }
  for (const symbol of ['2026', '2330', '9801', '1234567']) {
    assert(!liveBuckets.riskEvidenceSymbols.has(symbol), `explicit owner parser must not fabricate ${symbol}`)
  }
  assert(
    liveBuckets.evidenceStatus.completeness === 'DEGRADED_KV_FALLBACK' && !liveBuckets.evidenceStatus.promotionEligible,
    'live D1 failure must expose degraded safety fallback and remain ineligible as formal promotion evidence',
  )

  const liveSqlCheck = restrictionMockEnv()
  await loadTradingRestrictionBuckets(liveSqlCheck.env, '2026-08-15', {
    evidenceMode: 'live_current',
    refreshOfficialIfStale: false,
  })
  assert(
    liveSqlCheck.sql.length === 4 &&
      liveSqlCheck.sql.every((statement) => !statement.includes('COALESCE(active')) &&
      liveSqlCheck.sql.some((statement) => statement.includes('CROSS JOIN canonical_trading_restrictions r')),
    'live restriction loader must use skip-scan CROSS JOIN and active = 1 without COALESCE(active',
  )
}

runBehaviorTests().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
