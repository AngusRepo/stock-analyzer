import {
  filterS12KbarsToTradeDate,
  s12ResearchArtifactBars,
  loadOr15ResearchSessionBars,
  loadSwingMinuteBars,
  mergeS12CurrentSessionBars,
  normalizeS12KbarSessionTimeSkew,
  s12ResearchTerminalDataSourceReason,
  validateS12DailyPriceDomain,
  validatePreviousSessionSeedBars,
} from './s12RuntimeBars'
import type { IntradayRollingBar } from './intradayTechnicalSnapshot'
import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

{
  const canonical = [
    bar('2026-07-16T01:00:00.000Z'),
    bar('2026-07-16T01:01:00.000Z'),
    bar('2026-07-16T05:15:00.000Z'),
  ]
  const postRestartHub = [
    bar('2026-07-16T05:16:00.000Z'),
    bar('2026-07-16T05:17:00.000Z'),
  ]
  const currentEvent = [
    bar('2026-07-16T05:17:00.000Z'),
    bar('2026-07-16T05:18:00.000Z'),
  ]
  const merged = mergeS12CurrentSessionBars(canonical, postRestartHub, currentEvent)
  assert(merged.length === 6, 'canonical minute bars must bridge a Hub revision restart without duplicate buckets')
  assert(merged[0].startMs === canonical[0].startMs, 'restart continuity must preserve the market-open lineage')
  assert(merged[merged.length - 1].startMs === currentEvent[1].startMs, 'current incomplete event bar may extend the completed canonical lineage')
}

function bar(iso: string): IntradayRollingBar {
  return {
    startMs: Date.parse(iso),
    open: 100,
    high: 101,
    low: 99,
    close: 100,
    volume: 100,
  }
}

function twText(ms: number): string {
  return new Date(ms + 8 * 3600_000).toISOString().replace('T', ' ').slice(0, 16)
}

void (async () => {
  const cache = new Map<string, string>()
  const env = {
    S12_RESEARCH_KBARS_URL: 'https://research.example',
    PROXY_SERVICE_TOKEN: 'test-token',
    KV: {
      get: async (key: string) => cache.get(key) ?? null,
      put: async (key: string, value: string) => { cache.set(key, value) },
    },
  } as unknown as Parameters<typeof loadOr15ResearchSessionBars>[0]
  const originalFetch = globalThis.fetch
  // The cache entry carries the current minute; a wall clock crossing a minute between the two loads made this flaky.
  const originalNow = Date.now
  let requests = 0
  try {
    const pinnedNow = Date.parse('2026-10-01T09:05:30+08:00')
    Date.now = () => pinnedNow
    globalThis.fetch = async (input) => {
      requests += 1
      assert(String(input).includes('/kbars/1101?start=2026-10-01&end=2026-10-01'),
        'Paper A research fallback must request only the current trading day')
      return Response.json({ data: [
        { ts: '2026-10-01T09:01:00+08:00', open: 26, high: 26.2, low: 25.9, close: 26.1, volume: 120 },
        { ts: '2026-10-01T09:02:00+08:00', open: 26.1, high: 26.3, low: 26, close: 26.2, volume: 150 },
      ] })
    }
    // A cache row written before start labels (untagged, same minute) must be ignored, not served a minute late.
    cache.set('paper:or15-research-session:2026-10-01:1101', JSON.stringify({
      minute: Math.floor(pinnedNow / 60_000), bars: [{ ...bar('2026-10-01T01:01:00.000Z') }],
    }))
    const first = await loadOr15ResearchSessionBars(env, '1101', '2026-10-01')
    const cached = await loadOr15ResearchSessionBars(env, '1101', '2026-10-01')
    assert(requests === 1, 'a legacy untagged cache row must force a fresh research read')
    assert(first.length === 2 && first[0].startMs === Date.parse('2026-10-01T09:00:00+08:00')
      && first[1].startMs === Date.parse('2026-10-01T09:01:00+08:00'),
      'research end labels (09:01 = 09:00-09:01) must become Worker start labels exactly once')
    assert(cached.length === 2 && requests === 1,
      'same-minute Paper checks must reuse the quota-aware research cache')
    // The next minute refetches and overwrites the same key: one cache row per session and symbol.
    Date.now = () => pinnedNow + 60_000
    const nextMinute = await loadOr15ResearchSessionBars(env, '1101', '2026-10-01')
    assert(nextMinute.length === 2 && requests === 2, 'a new minute must read the research source again')
    assert(JSON.stringify([...cache.keys()]) === JSON.stringify(['paper:or15-research-session:2026-10-01:1101']),
      'the minute lives in the cached value, not in the key')

    // The 13:30 closing-auction bar (SDK end label 13:30) is the session's last start-labelled minute, 13:29.
    Date.now = () => Date.parse('2026-10-01T14:10:00+08:00')
    globalThis.fetch = async () => Response.json({ data: [
      { ts: '2026-10-01T13:25:00+08:00', open: 26.4, high: 26.5, low: 26.4, close: 26.5, volume: 30 },
      { ts: '2026-10-01T13:30:00+08:00', open: 26.6, high: 26.6, low: 26.6, close: 26.6, volume: 900 },
      { ts: '2026-10-01T13:31:00+08:00', open: 26.6, high: 26.6, low: 26.6, close: 26.6, volume: 1 },
    ] })
    const closeDay = await loadOr15ResearchSessionBars(env, '2330', '2026-10-01')
    assert(JSON.stringify(closeDay.map((row) => twText(row.startMs))) === JSON.stringify(['2026-10-01 13:24', '2026-10-01 13:29']),
      'the closing auction must survive as 13:29 and nothing after 13:30 may enter the session')
    assert(closeDay[closeDay.length - 1].close === 26.6, 'the last session close must be the 13:30 auction price')

    // Swing falls back to research when the streaming source is absent: the bars are already start-labelled,
    // so the swing reader must not shift them a second time.
    Date.now = () => Date.parse('2026-10-02T09:03:10+08:00')
    globalThis.fetch = async () => Response.json({ data: [
      { ts: '2026-10-02T09:01:00+08:00', open: 26, high: 26.2, low: 25.9, close: 26.1, volume: 120 },
      { ts: '2026-10-02T09:02:00+08:00', open: 26.1, high: 26.3, low: 26, close: 26.2, volume: 150 },
    ] })
    const swing = await loadSwingMinuteBars(env, '1101', '2026-10-02')
    assert(swing.source === 'research_start_label'
      && JSON.stringify(swing.bars.map((row) => twText(row.startMs))) === JSON.stringify(['2026-10-02 09:00', '2026-10-02 09:01']),
      'swing research bars must be converted exactly once (09:01 end label = 09:00 start)')

    // #729 T3: loadOr15ResearchSessionBars drops volume <= 0 bars on both fresh fetch and KV cache hit.
    const t3Now = Date.parse('2026-12-15T09:20:30+08:00')
    Date.now = () => t3Now
    const warns: string[] = []
    const originalWarn = console.warn
    console.warn = (...args: unknown[]) => { warns.push(args.map(String).join(' ')) }
    try {
      globalThis.fetch = async () => Response.json({ data: [
        { ts: '2026-12-15T09:01:00+08:00', open: 39.9, high: 39.9, low: 39.9, close: 39.9, volume: 0 },
        { ts: '2026-12-15T09:02:00+08:00', open: 39.9, high: 39.9, low: 39.9, close: 39.9, volume: -5 },
        { ts: '2026-12-15T09:03:00+08:00', open: 37.0, high: 38.25, low: 37.0, close: 38.25, volume: 632 },
      ] })
      const fresh = await loadOr15ResearchSessionBars(env, '8932', '2026-12-15')
      assert(JSON.stringify(fresh.map((r) => twText(r.startMs))) === JSON.stringify(['2026-12-15 09:02']),
        'fresh research bars must drop volume <= 0 rows')
      assert(warns.some((w) => w.includes('8932') && w.includes('2026-12-15') && w.includes('2') && w.includes('09:00')),
        'dropping zero-volume research bars must log symbol, date, count, and first HH:MM')

      // Legacy pre-deploy KV cache containing volume <= 0 bars must also be filtered on read.
      warns.length = 0
      cache.set('paper:or15-research-session:2026-12-15:8932', JSON.stringify({
        minute: Math.floor(t3Now / 60_000),
        label: 'start',
        bars: [
          { startMs: Date.parse('2026-12-15T09:00:00+08:00'), open: 39.9, high: 39.9, low: 39.9, close: 39.9, volume: 0 },
          { startMs: Date.parse('2026-12-15T09:02:00+08:00'), open: 37.0, high: 38.25, low: 37.0, close: 38.25, volume: 632 },
        ],
      }))
      let fetchedOnCacheHit = false
      globalThis.fetch = async () => { fetchedOnCacheHit = true; throw new Error('must_not_fetch') }
      const fromCache = await loadOr15ResearchSessionBars(env, '8932', '2026-12-15')
      assert(!fetchedOnCacheHit, 'same-minute cache hit should not re-fetch')
      assert(JSON.stringify(fromCache.map((r) => twText(r.startMs))) === JSON.stringify(['2026-12-15 09:02']),
        'cached research bars must also drop volume <= 0 rows')
      assert(warns.some((w) => w.includes('8932') && w.includes('2026-12-15') && w.includes('1') && w.includes('09:00')),
        'cached zero-volume drop must emit console.warn')

      // #875: dropUntradedLeadingResearchBars drops leading 0-vol, mismatched 0-vol, and invalid volume,
      // keeps intraday 0-vol flat bars matching previous kept close, and matches between fresh fetch and KV cache hit.
      const t875Now = Date.parse('2026-12-22T09:25:18+08:00')
      Date.now = () => t875Now
      const raw875Rows = [
        { ts: '2026-12-22T09:01:00+08:00', open: 200.0, high: 200.0, low: 200.0, close: 200.0, volume: 0 }, // leading 0-vol -> drop
        { ts: '2026-12-22T09:02:00+08:00', open: 201.0, high: 202.0, low: 201.0, close: 201.5, volume: 12 }, // first traded -> keep
        { ts: '2026-12-22T09:03:00+08:00', open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: 0 }, // flat at prev close -> keep
        { ts: '2026-12-22T09:04:00+08:00', open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: 0 }, // consecutive flat -> keep
        { ts: '2026-12-22T09:05:00+08:00', open: 202.0, high: 202.0, low: 202.0, close: 202.0, volume: 0 }, // price != prev close -> drop
        { ts: '2026-12-22T09:06:00+08:00', open: 201.5, high: 202.0, low: 201.5, close: 201.5, volume: 0 }, // non-flat OHLC -> drop
        { ts: '2026-12-22T09:07:00+08:00', open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: -3 }, // negative volume -> drop
        { ts: '2026-12-22T09:08:00+08:00', open: 201.5, high: 201.5, low: 201.5, close: 201.5, volume: 0 }, // flat at last kept close (201.5) -> keep
      ]
      warns.length = 0
      globalThis.fetch = async () => Response.json({ data: raw875Rows })
      const fresh875 = await loadOr15ResearchSessionBars(env, '2912', '2026-12-22')
      const expected875Minutes = ['2026-12-22 09:01', '2026-12-22 09:02', '2026-12-22 09:03', '2026-12-22 09:07']
      assert(JSON.stringify(fresh875.map((r) => twText(r.startMs))) === JSON.stringify(expected875Minutes),
        `fresh #875 filter mismatch: ${JSON.stringify(fresh875.map((r) => twText(r.startMs)))}`)
      assert(warns.some((w) => w.includes('2912') && w.includes('2026-12-22') && w.includes('4') && w.includes('09:00')),
        'dropped bars must emit warn with count and earliest HH:MM')

      // Cache hit right after fresh fetch must return identical bars without fetching.
      let fetched875Cache = false
      globalThis.fetch = async () => { fetched875Cache = true; throw new Error('must_not_fetch') }
      const cachedAfterFresh = await loadOr15ResearchSessionBars(env, '2912', '2026-12-22')
      assert(!fetched875Cache, 'same-minute cache hit must not fetch')
      assert(JSON.stringify(cachedAfterFresh) === JSON.stringify(fresh875),
        'KV cache hit must equal fresh fetch result')

      // Unfiltered/out-of-order pre-populated KV cache must also filter to the exact same result.
      cache.set('paper:or15-research-session:2026-12-22:2912', JSON.stringify({
        minute: Math.floor(t875Now / 60_000),
        label: 'start',
        bars: [...raw875Rows].reverse().map((r) => ({
          startMs: Date.parse(r.ts) - 60_000,
          open: r.open, high: r.high, low: r.low, close: r.close, volume: r.volume,
        })),
      }))
      const fromUnfilteredCache = await loadOr15ResearchSessionBars(env, '2912', '2026-12-22')
      assert(JSON.stringify(fromUnfilteredCache) === JSON.stringify(fresh875),
        'unfiltered/unsorted KV cache entry must filter identically to fresh fetch')

      // All-zero-volume session returns empty array.
      globalThis.fetch = async () => Response.json({ data: [
        { ts: '2026-12-22T09:01:00+08:00', open: 200, high: 200, low: 200, close: 200, volume: 0 },
        { ts: '2026-12-22T09:02:00+08:00', open: 200, high: 200, low: 200, close: 200, volume: 0 },
      ] })
      const allZero = await loadOr15ResearchSessionBars(env, '9999', '2026-12-22')
      assert(allZero.length === 0, 'all-zero-volume research bars must return empty array')
    } finally {
      console.warn = originalWarn
    }
  } finally {
    globalThis.fetch = originalFetch
    Date.now = originalNow
  }
})().catch((error) => { console.error(error); process.exitCode = 1 })

{
  const prior = [
    { ...bar('2026-09-29T01:00:00.000Z'), close: 178 },
    { ...bar('2026-09-29T05:29:00.000Z'), close: 180 },
  ]
  const current = bar('2026-09-30T01:00:00.000Z')
  const valid = validatePreviousSessionSeedBars([...prior, current], '2026-09-30', '2026-09-29', 180)
  assert(valid.error == null && valid.bars.length === 2, 'prior-session seed should use only the last confirmed prior date')
  const stale = validatePreviousSessionSeedBars(prior, '2026-09-30', '2026-09-28', 180)
  assert(stale.error === 'previous_session_date_mismatch', 'stale prior-session K bars must be rejected')
  const adjusted = validatePreviousSessionSeedBars(prior, '2026-09-30', '2026-09-29', 100)
  assert(adjusted.error === 'previous_session_price_domain_mismatch', 'adjusted K bars must not enter raw intraday S12')
}

{
  const source = readFileSync(new URL('./s12RuntimeBars.ts', import.meta.url), 'utf8')
  assert(source.includes('env.S12_RESEARCH_KBARS_URL'), 'historical S12 bars must use the isolated research service')
  assert(source.includes("provider: 'shioaji_research_service'"), 'research artifact must identify its canonical owner')
  assert(source.includes('writeEvidenceArtifact(env'), 'research bars must be cached as checksum-verified R2 evidence')
  assert(source.includes("const S12_RESEARCH_ARTIFACT_SCHEMA = 's12-research-minute-bars-v3'") && source.includes('AND schema_version = ?'),
    'end-labelled v2 research artifacts must never be read back as start-labelled bars')
  assert(source.includes("String(kbars.diagnostics.kbars_provider ?? '').startsWith('shioaji_streaming_tick_accumulator')"),
    'research bars (today after 15:30) must never be appended to intraday_minute_bars as streaming minutes')
  const routes = readFileSync(new URL('../routes/adminControlRoutes.ts', import.meta.url), 'utf8')
  assert(routes.includes("['s12_research_minute_bars', new Set(['s12-research-minute-bars-v2', 's12-research-minute-bars-v3'])]")
    && routes.includes("AND schema_version IN ('s12-research-minute-bars-v2','s12-research-minute-bars-v3')"),
    'the Worker write/read routes the controller node-runner uses must accept the v3 research artifact')
  assert((source.match(/\.map\(s12KbarRowToBar\)/g) ?? []).length === 1,
    'only the start-labelled proxy may parse rows without the research end-to-start conversion')
  assert(source.includes("business_date <= date(?, '+7 days')"), 'historical reconstruction must search only overlapping seven-day research artifacts')
  assert(source.includes('ORDER BY business_date ASC'), 'historical reconstruction must choose the nearest later artifact')
  assert(source.includes('document.business_date !== manifest.business_date'), 'cache validation must bind payload lineage to the selected manifest')
  assert(source.includes('kbars_point_in_time_reconstruction'), 'later overlapping artifacts must remain observable as counterfactual reconstruction')
  assert(source.includes('tradeDate !== twDateText(paperExecutionNow())'), 'research failure may fall back only for the current TW session')
  assert(source.includes('shioaji_streaming_tick_accumulator_same_session_fallback'), 'same-session fallback must remain observable')
  assert(source.includes('kbars_research_fallback_reason'), 'same-session research failure must preserve its root cause')
  assert(source.includes("[...requestedSessionDates].reverse()"), 'multi-session replay must load newest first so one R2 range artifact can serve older sessions')
  assert(!source.includes('const loadedSessions = await Promise.all'), 'multi-session replay must not burst five broker queries before cache publication')
  assert(source.includes('lifecycle_session_count: completeSessionDates.length'), 'replay maturity must count sessions with legal bars, not requested dates')
  assert(source.includes('start=${encodeURIComponent(tradeDate)}&end=${encodeURIComponent(tradeDate)}'), 'execution proxy may only receive current-session kbar requests')
  assert(!source.includes('s12KbarStartDate'), 'execution proxy must not receive historical date ranges')
  assert(source.includes('identifier_namespace_rank'), 'canonical daily context must rank identifier namespaces explicitly')
  assert(source.includes('const numericNamespaceCollision = namespaceIdentities.has(numericNamespace)') && source.includes('AND ? = 0'), 'internal-id fallback must reject collisions with real symbols')
  assert(!source.includes('CAST((SELECT id FROM stocks WHERE symbol = ? LIMIT 1) AS TEXT)'), 'ambiguous internal stock ids must not share the canonical symbol namespace')
  assert(source.includes('export async function loadS12ResearchUsageStatus'), 'quota recovery must expose a typed usage preflight')
  assert(source.includes('paperExecutionFetch(`${researchUrl}/usage`'), 'quota preflight must use the isolated research usage endpoint')
  assert(source.includes("status: remainingBytes > 0 ? 'ok' : 'exhausted'"), 'quota preflight must fail closed when bandwidth is exhausted')
}

{
  const terminal = s12ResearchTerminalDataSourceReason({
    kbars_error: null,
    kbars_research_fallback_reason: 's12_research_service_429:shioaji_research_bandwidth_exhausted',
  })
  assert(terminal?.includes('bandwidth_exhausted'), 'bandwidth exhaustion must open the per-run research circuit')
}

{
  const daily = [
    bar('2026-06-23T01:00:00.000Z'),
    bar('2026-06-24T01:00:00.000Z'),
    bar('2026-06-25T01:00:00.000Z'),
  ]
  const validated = validateS12DailyPriceDomain(daily, '2026-06-25', 100)
  assert(validated.bars.length === 3, 'same-symbol raw daily context should pass price-domain validation')
  assert(validated.rejectedReason == null, 'valid daily context should not carry a rejection reason')
}

{
  const contaminated = [
    { ...bar('2026-06-24T01:00:00.000Z'), open: 850, high: 880, low: 840, close: 870 },
    { ...bar('2026-06-25T01:00:00.000Z'), open: 860, high: 890, low: 850, close: 872 },
  ]
  const validated = validateS12DailyPriceDomain(contaminated, '2026-06-25', 49)
  assert(validated.bars.length === 0, 'adjusted-price context must not enter an unadjusted intraday price domain')
  assert(validated.rejectedReason === 'latest_daily_close_reference_mismatch', 'price-domain rejection should be observable')
}

{
  const discontinuous = [
    { ...bar('2026-06-23T01:00:00.000Z'), open: 200, high: 202, low: 198, close: 200 },
    bar('2026-06-24T01:00:00.000Z'),
    bar('2026-06-25T01:00:00.000Z'),
  ]
  const validated = validateS12DailyPriceDomain(discontinuous, '2026-06-25', 100)
  assert(validated.bars.length === 2, 'daily context before a price-domain boundary must be trimmed')
  assert(validated.rejectedReason === 'older_daily_price_domain_boundary_trimmed', 'trimmed history should remain observable')
}

{
  const skewed = [
    bar('2026-07-01T09:01:00.000Z'),
    bar('2026-07-01T09:16:00.000Z'),
    bar('2026-07-01T10:01:00.000Z'),
  ]
  const normalized = normalizeS12KbarSessionTimeSkew(skewed)
  assert(normalized.adjustment === 'proxy_utc_label_to_tw_local_minus_8h', 'S12 should repair proxy UTC-labelled TW-local kbar timestamps')
  assert(normalized.rawSessionCount === 0, 'skewed UTC-labelled TW-local kbars should have no raw TW-session bars')
  assert(normalized.shiftedSessionCount === 3, 'shifted UTC-labelled TW-local kbars should recover TW-session bars')
  assert(normalized.normalizedSessionCount === 3, 'normalized S12 kbars should expose recovered session count')
  assert(twText(normalized.bars[0].startMs) === '2026-07-01 09:01', 'repaired S12 kbar should land in TW market session')
}

{
  const correct = [
    bar('2026-07-01T01:01:00.000Z'),
    bar('2026-07-01T01:16:00.000Z'),
    bar('2026-07-01T02:01:00.000Z'),
  ]
  const normalized = normalizeS12KbarSessionTimeSkew(correct)
  assert(normalized.adjustment == null, 'S12 should not shift correctly timestamped UTC kbars')
  assert(normalized.rawSessionCount === 3, 'correct UTC kbars should already land in TW session')
  assert(twText(normalized.bars[0].startMs) === '2026-07-01 09:01', 'correct S12 kbar timestamp should stay unchanged')
}

{
  const mixedWindow = [
    bar('2026-06-30T01:01:00.000Z'),
    bar('2026-07-01T00:30:00.000Z'),
    bar('2026-07-01T01:01:00.000Z'),
    bar('2026-07-01T02:01:00.000Z'),
    bar('2026-07-01T13:30:00.000Z'),
    bar('2026-07-02T01:01:00.000Z'),
  ]
  const filtered = filterS12KbarsToTradeDate(mixedWindow, '2026-07-01')
  assert(filtered.bars.length === 2, 'S12 must keep only target-date TW cash-session kbars before aggregation')
  assert(filtered.outsideTradeDateCount === 2, 'S12 diagnostics should expose kbars filtered out by trade date')
  assert(filtered.outsideSessionCount === 2, 'S12 diagnostics should expose target-date after-hours kbars')
  assert(filtered.bars.every((item) => twText(item.startMs).startsWith('2026-07-01')), 'filtered S12 kbars should all be target TW date')
}

{
  const rows = [
    { ts: '2026-10-01T09:01:00+08:00', open: 26, high: 26, low: 26, close: 26, volume: 1 },
    { ts: '2026-10-01T13:30:00+08:00', open: 26.6, high: 26.6, low: 26.6, close: 26.6, volume: 900 },
    { ts: '2026-10-02T09:01:00+08:00', open: 27, high: 27, low: 27, close: 27, volume: 1 },
  ]
  const bars = s12ResearchArtifactBars(rows, '2330', '2026-10-01')
  assert(JSON.stringify(bars.map((row) => twText(row.startMs))) === JSON.stringify(['2026-10-01 09:00', '2026-10-01 13:29']),
    'the R2 research artifact must hold start labels, keep the 13:30 auction as 13:29 and stop at the trade date')
  let refused = ''
  try {
    s12ResearchArtifactBars([rows[0], { ...rows[1], ts: '2026-10-01T21:30:00+08:00' }], '2330', '2026-10-01')
  } catch (error) { refused = String(error) }
  assert(refused.includes('s12_research_legacy_close_label:2330:2026-10-01'),
    'a pre-fix research reply (auction at 21:30+08:00) must never be cached as a v3 artifact')
}
