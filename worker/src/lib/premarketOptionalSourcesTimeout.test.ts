import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { singlePlanContext, finalizeSinglePlan } from './premarketSinglePlan'
import { premarketWork } from './premarketEventWork'
import { runDailyNewsAnalysis, readCurrentNewsReport, buildPrompts, newsAnalystRunSummary } from './newsAnalyst'
import { NEWS_FEATURES } from './newsEvidence'
import {
  DEFAULT_TRADING_CONFIG,
  PREMARKET_CONFIG_DEFAULTS,
  isPastPremarketOptionalSourcesDeadline,
  resolvePremarketConfig,
  validateTradingConfig,
} from './tradingConfig'
import {
  formatPremarketMissingSourcesLabel,
  readPremarketMissingSourcesRecord,
  recordPremarketMissingSourcesAndAlert,
} from './premarketOptionalSources'
import { loadPremarketProgress, premarketReadinessDisplay } from './schedulerPremarketProgress'
import { schedulerSummaryZh } from './schedulerSummaryZh'

const TRADE_DATE = '2026-09-14'
const SIGNAL_DATE = '2026-09-11'
const BEFORE_DEADLINE = Date.parse('2026-09-14T07:59:00+08:00')
const AT_DEADLINE = Date.parse('2026-09-14T08:00:00+08:00')
const AFTER_DEADLINE = Date.parse('2026-09-14T08:05:00+08:00')

const VALID_US = (date: string, nowMs: number) => ({
  date,
  sox_close: 5000,
  gspc_close: 5500,
  vix_close: 18,
  fetched_at: new Date(nowMs - 600_000).toISOString(),
  source_times: {
    sox: new Date(nowMs - 3600_000).toISOString(),
    gspc: new Date(nowMs - 3600_000).toISOString(),
    vix: new Date(nowMs - 3600_000).toISOString(),
  },
})

const VALID_NIGHT = {
  date: '20260911',
  time: '045959',
  lastPrice: 22000,
  changePct: 0.45,
  changePoints: 100,
}

const VALID_HEADLINE = (nowMs: number) => ({
  id: 'news:1',
  title: 'Semiconductor demand remains steady',
  summary: 'Foundry orders stable into Q4',
  url: 'https://example.com/news-1',
  source: 'fixture',
  published_at: new Date(nowMs - 3600_000).toISOString(),
  observed_at: new Date(nowMs - 1800_000).toISOString(),
})

const VALID_LLM_OUTPUT = {
  bias: 'neutral',
  confidence: 0.65,
  key_factors: ['Foundry orders stable [news:1]'],
  sector_bias: { semiconductor: 0.25 },
  sector_evidence: { semiconductor: ['news:1'] },
  risk_factors: ['Demand volatility [news:1]'],
  summary: 'Fixture news analyst summary grounded in headlines.',
  assessments: [
    {
      evidence_ids: ['news:1'],
      features: Object.fromEntries(NEWS_FEATURES.map((k) => [k, null])),
      rationale: 'Headline reports steady semiconductor demand',
    },
  ],
}

function makeReadyNewsReport(date: string, nowMs: number, opts?: { omitNight?: boolean; omitUs?: boolean }) {
  const cutoff = new Date(nowMs - 600_000).toISOString()
  const missing: string[] = []
  if (opts?.omitUs) missing.push('us-leading')
  if (opts?.omitNight) missing.push('taifex-night')
  return {
    ...VALID_LLM_OUTPUT,
    date,
    source: 'fixture-llm',
    schema_version: 'news-evidence-v2' as const,
    status: 'ready' as const,
    cutoff,
    evidence: [VALID_HEADLINE(nowMs)],
    evidence_receipt: { key: `premarket-news/v2/${date}/abc.json`, sha256: 'a'.repeat(64) },
    macro_evidence: {
      us_signal: opts?.omitUs ? undefined : VALID_US(date, nowMs),
      taifex_night: opts?.omitNight ? undefined : VALID_NIGHT,
      ...(missing.length ? { missing_sources: missing.sort() } : {}),
    },
  }
}

function setupL3Sealed(f: ReturnType<typeof l4NativeFixture>, nowMs: number) {
  f.ports.nowMs = nowMs
  f.env.ML_CONTROLLER_URL = 'https://controller.test'
  f.env.ML_CONTROLLER_SECRET = 'fixture-secret'
  f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/webhook'
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.sqls.ops.prepare(
    "INSERT OR REPLACE INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES (?, 'pipeline_execution', 'sealed-run', 'running')",
  ).run(SIGNAL_DATE)
}

test('SPEC §G.2: deadline lives in trading:config (default 08:00), never hardcoded or polluting DEFAULT_TRADING_CONFIG', () => {
  assert.equal(Object.hasOwn(DEFAULT_TRADING_CONFIG, 'premarket'), false)
  assert.equal(PREMARKET_CONFIG_DEFAULTS.optionalSourcesDeadlineTw, '08:00')
  assert.equal(resolvePremarketConfig(null).optionalSourcesDeadlineTw, '08:00')
  assert.equal(resolvePremarketConfig({ premarket: { optionalSourcesDeadlineTw: '07:30' } }).optionalSourcesDeadlineTw, '07:30')

  // Before/at/after default 08:00
  assert.equal(isPastPremarketOptionalSourcesDeadline(TRADE_DATE, BEFORE_DEADLINE, null).past, false)
  assert.equal(isPastPremarketOptionalSourcesDeadline(TRADE_DATE, AT_DEADLINE, null).past, true)
  assert.equal(isPastPremarketOptionalSourcesDeadline(TRADE_DATE, AFTER_DEADLINE, null).past, true)

  // Custom KV deadline 07:30
  const customCfg = { premarket: { optionalSourcesDeadlineTw: '07:30' } }
  assert.equal(isPastPremarketOptionalSourcesDeadline(TRADE_DATE, Date.parse('2026-09-14T07:29:00+08:00'), customCfg).past, false)
  assert.equal(isPastPremarketOptionalSourcesDeadline(TRADE_DATE, Date.parse('2026-09-14T07:30:00+08:00'), customCfg).past, true)

  // Bounds validation [06:45, 08:15] (SA #4: lowered from 08:30 so L4 has runway before 08:45 cutoff)
  const validBase = {
    ...DEFAULT_TRADING_CONFIG,
    exit: { ...DEFAULT_TRADING_CONFIG.exit, swingHardStopPct: -0.1, swingMaxHoldSessions: 10 },
  }
  assert.deepEqual(validateTradingConfig({ ...validBase, premarket: { optionalSourcesDeadlineTw: '06:45' } }), [])
  assert.deepEqual(validateTradingConfig({ ...validBase, premarket: { optionalSourcesDeadlineTw: '08:15' } }), [])
  assert.ok(validateTradingConfig({ ...validBase, premarket: { optionalSourcesDeadlineTw: '06:44' } }).length > 0)
  assert.ok(validateTradingConfig({ ...validBase, premarket: { optionalSourcesDeadlineTw: '08:16' } }).length > 0)
  assert.ok(validateTradingConfig({ ...validBase, premarket: { optionalSourcesDeadlineTw: '08:30' } }).length > 0)
  assert.ok(validateTradingConfig({ ...validBase, premarket: { optionalSourcesDeadlineTw: 'not-a-time' } }).length > 0)
  assert.deepEqual(resolvePremarketConfig({ premarket: { optionalSourcesDeadlineTw: '08:16' } }), {
    optionalSourcesDeadlineTw: '08:00',
    deadlineMinutes: 480,
    fromKv: false,
  })
})

test('SPEC §G.1/G.2/G.3/G.4/G.7/G.9: wait before deadline, proceed & alert after deadline for each 1 missing and all 3 missing', async () => {
  const cases: Array<{
    name: string
    seed: (f: ReturnType<typeof l4NativeFixture>, nowMs: number) => void
    expectedMissing: string[]
    expectedLabel: string
  }> = [
    {
      name: 'missing us-leading only',
      seed: (f, nowMs) => {
        f.kvs.set(`market:news_analyst:${TRADE_DATE}`, JSON.stringify(makeReadyNewsReport(TRADE_DATE, nowMs, { omitUs: true })))
      },
      expectedMissing: ['us-leading'],
      expectedLabel: '資料缺：美股',
    },
    {
      name: 'missing taifex-night only',
      seed: (f, nowMs) => {
        f.kvs.set(`us:leading:${TRADE_DATE}`, JSON.stringify(VALID_US(TRADE_DATE, nowMs)))
        f.kvs.set(`market:news_analyst:${TRADE_DATE}`, JSON.stringify(makeReadyNewsReport(TRADE_DATE, nowMs, { omitNight: true })))
      },
      expectedMissing: ['taifex-night'],
      expectedLabel: '資料缺：夜盤',
    },
    {
      name: 'missing news-headlines only (standalone night available)',
      seed: (f, nowMs) => {
        f.kvs.set(`us:leading:${TRADE_DATE}`, JSON.stringify(VALID_US(TRADE_DATE, nowMs)))
      },
      expectedMissing: ['news-headlines'],
      expectedLabel: '資料缺：新聞',
    },
    {
      name: 'all 3 missing',
      seed: () => {},
      expectedMissing: ['news-headlines', 'taifex-night', 'us-leading'],
      expectedLabel: '資料缺：新聞、夜盤、美股',
    },
  ]

  for (const tc of cases) {
    // 1) Before deadline -> must wait (premarket_wait:context)
    {
      const f = l4NativeFixture()
      const origFetch = globalThis.fetch
      setupL3Sealed(f, BEFORE_DEADLINE)
      tc.seed(f, BEFORE_DEADLINE)
      const mockBeforeFetch = (async (url: any) => {
        if (String(url).includes('/premarket-state')) {
          return Response.json({ status: 'sealed', receipt: { run_id: 'sealed-run', run_date: SIGNAL_DATE, checksum: 'c'.repeat(64) } })
        }
        throw new Error(`unexpected fetch before deadline: ${String(url)}`)
      }) as typeof fetch
      globalThis.fetch = mockBeforeFetch
      f.ports.fetchFrozen = mockBeforeFetch
      try {
        await assert.rejects(
          () => withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE)),
          /premarket_wait:context/,
          `${tc.name} before deadline must wait`,
        )
      } finally {
        globalThis.fetch = origFetch
        f.close()
      }
    }

    // 2) After deadline -> must emit valid context, record missing_sources, send deduped Discord alert once/day/source
    {
      const f = l4NativeFixture()
      const origFetch = globalThis.fetch
      const discordMessages: string[] = []
      setupL3Sealed(f, AFTER_DEADLINE)
      tc.seed(f, AFTER_DEADLINE)
      const standaloneNightAvailable = tc.name.includes('standalone night available')
      const mockFetch = (async (url: any, init?: any) => {
        const u = String(url)
        if (u.includes('/premarket-state')) {
          return Response.json({ status: 'sealed', receipt: { run_id: 'sealed-run', run_date: SIGNAL_DATE, checksum: 'c'.repeat(64) } })
        }
        if (u.includes('discord.test')) {
          discordMessages.push(JSON.parse(String(init?.body ?? '{}')).content ?? '')
          return new Response('', { status: 204 })
        }
        if (u.includes('taifex') || u.includes('mis.taifex.com.tw')) {
          if (standaloneNightAvailable) {
            return Response.json({
              RtData: {
                QuoteList: [{
                  SymbolID: 'TXF202609-M',
                  CLastPrice: '22000',
                  CRefPrice: '21900',
                  CDate: VALID_NIGHT.date,
                  CTime: VALID_NIGHT.time,
                }],
              },
            })
          }
          return new Response('', { status: 503 })
        }
        throw new Error(`unexpected fetch: ${u}`)
      }) as typeof fetch
      globalThis.fetch = mockFetch
      f.ports.fetchFrozen = mockFetch
      try {
        const firstRun = await withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE))
        const { result } = firstRun
        assert.deepEqual(result.missing_sources, tc.expectedMissing, `${tc.name} missing_sources`)
        assert.deepEqual(result.morning_context.missing_sources, tc.expectedMissing)
        assert.equal(formatPremarketMissingSourcesLabel(result.missing_sources), tc.expectedLabel)

        const kvRec = await readPremarketMissingSourcesRecord(f.env.KV, TRADE_DATE)
        assert.ok(kvRec, `${tc.name} KV record must exist`)
        assert.deepEqual(kvRec.missing_sources, tc.expectedMissing)
        const totalSent = discordMessages.length + firstRun.notifications.length
        assert.equal(totalSent, tc.expectedMissing.length, `${tc.name} one Discord alert per missing source`)

        // Re-running before premarket_v3:context is written still deduplicates Discord alerts per day per source
        const retryRun = await withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE))
        assert.equal(retryRun.notifications.length, 0, `${tc.name} Discord alerts must dedup per day`)
        assert.equal(discordMessages.length + firstRun.notifications.length, tc.expectedMissing.length, `${tc.name} Discord alerts must dedup per day`)
      } finally {
        globalThis.fetch = origFetch
        f.close()
      }
    }
  }
})

test('SPEC §G.3: stale or malformed optional sources are strictly treated as absent (never substituted)', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  setupL3Sealed(f, AFTER_DEADLINE)
  // Stale US signal (older than 96h) + malformed news report with wrong date
  const staleIso = new Date(AFTER_DEADLINE - 120 * 3600_000).toISOString()
  f.kvs.set(`us:leading:${TRADE_DATE}`, JSON.stringify({
    date: TRADE_DATE,
    sox_close: 5000,
    gspc_close: 5500,
    vix_close: 18,
    source_times: { sox: staleIso, gspc: staleIso, vix: staleIso },
  }))
  f.kvs.set(`market:news_analyst:${TRADE_DATE}`, JSON.stringify({
    date: '2026-09-10',
    schema_version: 'news-evidence-v2',
    status: 'ready',
    evidence_receipt: { key: 'old', sha256: '0'.repeat(64) },
  }))
  const mockFetch = (async (url: any) => {
    const u = String(url)
    if (u.includes('/premarket-state')) {
      return Response.json({ status: 'sealed', receipt: { run_id: 'sealed-run', run_date: SIGNAL_DATE, checksum: 'c'.repeat(64) } })
    }
    if (u.includes('discord.test')) return new Response('', { status: 204 })
    if (u.includes('taifex')) {
      // Stale night quote from 2026-09-01 (>96h old)
      return Response.json({
        RtData: { QuoteList: [{ SymbolID: 'TXF202609-M', CLastPrice: '21000', CRefPrice: '21000', CDate: '20260901', CTime: '045959' }] },
      })
    }
    throw new Error(`unexpected fetch: ${u}`)
  }) as typeof fetch
  globalThis.fetch = mockFetch
  f.ports.fetchFrozen = mockFetch
  try {
    const { result } = await withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE))
    assert.equal(result.morning_context.us, null, 'stale US signal must become null, never substituted')
    assert.equal(result.morning_context.news, null, 'stale news report must become null, never substituted')
    assert.equal('taifex_night' in result.morning_context, false, 'stale night quote must not be substituted')
    assert.deepEqual(result.missing_sources, ['news-headlines', 'taifex-night', 'us-leading'])
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('SPEC §G.5: L3 unsealed, missing L3 stage, and controller unreachable STILL block even past 08:00 deadline', async () => {
  // 1) L3 stage missing
  {
    const f = l4NativeFixture()
    f.ports.nowMs = AFTER_DEADLINE
    f.env.ML_CONTROLLER_URL = 'https://controller.test'
    f.sqls.ops.exec("DELETE FROM pipeline_stage_runs WHERE stage='pipeline_execution'")
    try {
      await assert.rejects(
        () => withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE)),
        /premarket_wait:l3_source/,
      )
    } finally {
      f.close()
    }
  }
  // 2) L3 not sealed
  {
    const f = l4NativeFixture()
    const origFetch = globalThis.fetch
    setupL3Sealed(f, AFTER_DEADLINE)
    const pendingFetch = (async () => Response.json({ status: 'pending', receipt: null })) as typeof fetch
    globalThis.fetch = pendingFetch
    f.ports.fetchFrozen = pendingFetch
    try {
      await assert.rejects(
        () => withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE)),
        /premarket_wait:l3_seal/,
      )
    } finally {
      globalThis.fetch = origFetch
      f.close()
    }
  }
  // 3) Controller unreachable (503) & hard 403
  {
    const f = l4NativeFixture()
    const origFetch = globalThis.fetch
    setupL3Sealed(f, AFTER_DEADLINE)
    try {
      const fetch503 = (async () => new Response('', { status: 503 })) as typeof fetch
      globalThis.fetch = fetch503
      f.ports.fetchFrozen = fetch503
      await assert.rejects(
        () => withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE)),
        /premarket_wait:controller_unavailable:.*HTTP 503/,
      )
      const fetch403 = (async () => new Response('', { status: 403 })) as typeof fetch
      globalThis.fetch = fetch403
      f.ports.fetchFrozen = fetch403
      await assert.rejects(
        () => withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE)),
        /Controller .* HTTP 403/,
      )
    } finally {
      globalThis.fetch = origFetch
      f.close()
    }
  }
})

test('SPEC §G.6: late arrival after plan context emitted never regenerates a second plan or changes context_hash', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  setupL3Sealed(f, AFTER_DEADLINE)
  const mockFetch = (async (url: any) => {
    if (String(url).includes('/premarket-state')) {
      return Response.json({ status: 'sealed', receipt: { run_id: 'sealed-run', run_date: SIGNAL_DATE, checksum: 'c'.repeat(64) } })
    }
    if (String(url).includes('discord.test')) return new Response('', { status: 204 })
    return new Response('', { status: 503 })
  }) as typeof fetch
  globalThis.fetch = mockFetch
  f.ports.fetchFrozen = mockFetch
  try {
    // Emit degraded context at 08:05
    const first = (await withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE))).result
    assert.deepEqual(first.missing_sources, ['news-headlines', 'taifex-night', 'us-leading'])

    // Persist emitted premarket_v3:context row just like premarketEventChain does
    f.sqls.ops.prepare(
      `INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key)
       VALUES (?, 'premarket_v3:context', ?, 'success', ?)`,
    ).run(TRADE_DATE, `${TRADE_DATE}:premarket-v3`, JSON.stringify({ input: {}, output: first }))

    // Now at 08:15 all 3 sources arrive late!
    const lateMs = Date.parse('2026-09-14T08:15:00+08:00')
    f.ports.nowMs = lateMs
    f.kvs.set(`us:leading:${TRADE_DATE}`, JSON.stringify(VALID_US(TRADE_DATE, lateMs)))
    f.kvs.set(`market:news_analyst:${TRADE_DATE}`, JSON.stringify(makeReadyNewsReport(TRADE_DATE, lateMs)))

    // Re-invoking singlePlanContext returns the exact already-emitted context & context_hash (no regeneration!)
    const second = (await withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE))).result
    assert.equal(second.context_hash, first.context_hash)
    assert.deepEqual(second, first)
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('SPEC §G.8: newsAnalyst produces LLM report past deadline when US or night is missing and records warnings', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  setupL3Sealed(f, AFTER_DEADLINE)
  // Seed headline only; US missing from KV, TAIFEX returns 503
  const headline = VALID_HEADLINE(AFTER_DEADLINE)
  f.sqls.market.prepare(
    'INSERT INTO news(id,stock_id,title,summary,url,source,published_at,created_at) VALUES(1,1,?,?,?,?,?,?)',
  ).run(headline.title, headline.summary, headline.url, headline.source, headline.published_at, headline.observed_at)
  const mockFetch = (async (url: any, init?: any) => {
    const u = String(url)
    if (new URL(u).hostname.endsWith('.yahoo.com')) return new Response('<rss/>')
    if (u.includes('taifex')) return new Response('', { status: 503 })
    if (u === 'https://controller.test/news/analyze') {
      assert.ok(String(init?.body ?? '').includes('缺少盤前資料'), 'prompt must declare missing macro sources')
      return Response.json({
        source: 'cloudflare_workers_ai:@cf/mistralai/mistral-small-3.1-24b-instruct',
        text: JSON.stringify(VALID_LLM_OUTPUT),
      })
    }
    throw new Error(`unexpected fetch: ${u}`)
  }) as typeof fetch
  globalThis.fetch = mockFetch
  f.ports.fetchFrozen = mockFetch
  try {
    const { result: report } = await withPaperExecutionScope(f.ports, () => runDailyNewsAnalysis(f.env))
    assert.equal(report.status, 'ready')
    assert.deepEqual(report.macro_evidence?.missing_sources, ['taifex-night', 'us-leading'])
    assert.ok(Array.isArray(report.macro_evidence?.evidence_warnings))
    assert.ok((report.macro_evidence?.evidence_warnings as string[]).includes('us_leading_missing'))
    assert.ok((report.macro_evidence?.evidence_warnings as string[]).includes('taifex_night_missing'))
    assert.equal(report.macro_evidence?.us_signal, undefined)
    assert.equal(report.macro_evidence?.taifex_night, undefined)

    // Reader accepts declared-missing report
    const readBack = (await withPaperExecutionScope(f.ports, () => readCurrentNewsReport(f.env.KV, TRADE_DATE))).result
    assert.ok(readBack, 'readCurrentNewsReport must accept valid degraded report')

    // Reader rejects tampered report that declares missing_sources=['us-leading'] while stuffing stale us_signal
    const tampered = {
      ...report,
      macro_evidence: { ...report.macro_evidence, us_signal: { date: '2026-09-01', sox_close: 1 } },
    }
    f.kvs.set(`market:news_analyst:${TRADE_DATE}`, JSON.stringify(tampered))
    const readTampered = (await withPaperExecutionScope(f.ports, () => readCurrentNewsReport(f.env.KV, TRADE_DATE))).result
    assert.equal(readTampered, null, 'readCurrentNewsReport must reject stale us_signal when declared missing')

    // Summary formatter translates warnings cleanly without snake_case
    const summaryRaw = newsAnalystRunSummary(report)
    const zh = schedulerSummaryZh('news-analyst', summaryRaw)
    assert.ok(zh && zh.includes('資料缺：美股、夜盤'), `unexpected news-analyst zh summary: ${zh}`)
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('SPEC §G.9: when all 3 optional sources are present, singlePlanContext & buildPrompts match main byte-for-byte', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  setupL3Sealed(f, BEFORE_DEADLINE)
  const us = VALID_US(TRADE_DATE, BEFORE_DEADLINE)
  const news = makeReadyNewsReport(TRADE_DATE, BEFORE_DEADLINE)
  f.kvs.set(`us:leading:${TRADE_DATE}`, JSON.stringify(us))
  f.kvs.set(`market:news_analyst:${TRADE_DATE}`, JSON.stringify(news))
  const normalFetch = (async (url: any) => {
    if (String(url).includes('/premarket-state')) {
      return Response.json({ status: 'sealed', receipt: { run_id: 'sealed-run', run_date: SIGNAL_DATE, checksum: 'c'.repeat(64) } })
    }
    throw new Error(`unexpected fetch: ${String(url)}`)
  }) as typeof fetch
  globalThis.fetch = normalFetch
  f.ports.fetchFrozen = normalFetch
  try {
    const { result } = await withPaperExecutionScope(f.ports, () => singlePlanContext(f.env, TRADE_DATE, SIGNAL_DATE))
    assert.equal('missing_sources' in result, false, 'normal receipt must not add missing_sources key')
    assert.equal('missing_sources' in result.morning_context, false, 'normal morning_context must not add missing_sources key')
    assert.deepEqual(Object.keys(result.morning_context).sort(), ['checksum', 'cutoff', 'news', 'trade_date', 'us'])
    assert.equal(await readPremarketMissingSourcesRecord(f.env.KV, TRADE_DATE), null)

    const prompt = buildPrompts(TRADE_DATE, { cutoff: news.cutoff, evidence: news.evidence, us_signal: us, taifex_night: VALID_NIGHT })
    assert.equal(prompt.user.includes('缺少盤前資料'), false)
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('SPEC §G.7: schedulerPremarketProgress & schedulerSummaryZh display missing sources instead of normal', async () => {
  const f = l4NativeFixture()
  try {
    const l3Checksum = 'b'.repeat(64)
    const runId = `${TRADE_DATE}:premarket-v3`
    f.sqls.ops.prepare(
      `INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, updated_at)
       VALUES (?, 'premarket_v3:allocate', ?, 'success', ?, '2026-09-14 00:05:00')`,
    ).run(TRADE_DATE, runId, JSON.stringify({ input: { signal_date: SIGNAL_DATE, l3_receipt: { run_id: 'r1', checksum: l3Checksum } } }))
    f.sqls.ops.prepare(
      `INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, updated_at)
       VALUES (?, 'premarket_v3:publish:0', ?, 'success', ?, '2026-09-14 00:08:00')`,
    ).run(TRADE_DATE, runId, JSON.stringify({
      input: { signal_date: SIGNAL_DATE, l3_receipt: { run_id: 'r1', checksum: l3Checksum } },
      output: { ready: true, pending_status: 'ready', missing_sources: ['taifex-night'], symbols: ['2330'] },
    }))
    f.sqls.ops.prepare(
      `INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, cursor_key, updated_at)
       VALUES (?, 'premarket_v3:market-health', ?, 'success', '{}', '2026-09-14 00:31:00')`,
    ).run(TRADE_DATE, runId)

    const rows = await loadPremarketProgress(f.env.OPS_DB!, TRADE_DATE)
    const display = premarketReadinessDisplay('pre-market-warmup', TRADE_DATE, rows)
    assert.ok(display)
    assert.equal(display.summary, '盤前發布與健康檢查已完成（資料缺：夜盤）；pending=ready')
    assert.deepEqual((display as any).premarketMissingSources, ['taifex-night'])

    const zhPublished = schedulerSummaryZh('pre-market-warmup', display.summary)
    assert.equal(zhPublished, '盤前發布與健康檢查已完成（資料缺：夜盤）：交易計畫已就緒')

    const eventDrivenRaw = `status=success event_driven_ready market_health=success ${JSON.stringify({
      output: {
        signal_date: SIGNAL_DATE,
        pending_status: 'ready',
        symbols: ['2330'],
        missing_sources: ['taifex-night'],
        morning_context: { trade_date: TRADE_DATE },
      },
    })}`
    const zhEvent = schedulerSummaryZh('pre-market-warmup', eventDrivenRaw)
    assert.ok(zhEvent && zhEvent.includes('資料缺：夜盤'), `expected 資料缺：夜盤 in: ${zhEvent}`)
  } finally {
    f.close()
  }
})

test('SPEC §G: premarketWork context stage degrades optional source fetch failures past deadline while keeping L3 strict', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  setupL3Sealed(f, AFTER_DEADLINE)
  const mockFetch = (async (url: any) => {
    if (String(url).includes('/premarket-state')) {
      return Response.json({ status: 'sealed', receipt: { run_id: 'sealed-run', run_date: SIGNAL_DATE, checksum: 'c'.repeat(64) } })
    }
    if (String(url).includes('discord.test')) return new Response('', { status: 204 })
    return new Response('', { status: 503 })
  }) as typeof fetch
  globalThis.fetch = mockFetch
  f.ports.fetchFrozen = mockFetch
  try {
    const work = premarketWork(f.env, TRADE_DATE, {
      fetchAndStoreUSLeading: async () => { throw new Error('us_feed_timeout') },
      runDailyNewsAnalysis: async () => { throw new Error('premarket_wait:news-headlines') },
      getPrevTradingDay: async () => SIGNAL_DATE,
      readPremarketNoEntryDay: async () => null,
    })
    const { result } = await withPaperExecutionScope(f.ports, () => work('context', {}, async () => {}))
    assert.equal(result.next, 'setup')
    assert.deepEqual(result.receipt.missing_sources, ['news-headlines', 'taifex-night', 'us-leading'])
    assert.equal(typeof finalizeSinglePlan, 'function')
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})

test('CR必修 6: optional-source missing Discord alert does NOT burn dedup marker when webhook fails', async () => {
  const f = l4NativeFixture()
  const origFetch = globalThis.fetch
  const dedupKey = `alert:premarket_missing_source:${TRADE_DATE}:taifex-night`
  let webhookCalls = 0
  let ok = false
  globalThis.fetch = (async () => {
    webhookCalls++
    return ok ? new Response(null, { status: 204 }) : new Response('discord down', { status: 500 })
  }) as typeof fetch
  try {
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/optional-hook'
    const record = {
      date: TRADE_DATE,
      missing_sources: ['taifex-night' as const],
      deadline_tw: '08:00',
      cutoff: new Date(AFTER_DEADLINE).toISOString(),
      context_hash: 'h'.repeat(64),
    }

    // 1) Webhook HTTP 500 -> alerted is empty, dedup marker NOT burned
    const r1 = await recordPremarketMissingSourcesAndAlert(f.env, record)
    assert.deepEqual(r1.alerted, [])
    assert.equal(webhookCalls, 1)
    assert.equal(f.kvs.get(dedupKey), undefined, 'failed webhook must NOT burn optional-source dedup key')

    // 2) Webhook HTTP 204 -> delivers and writes dedup marker
    ok = true
    const r2 = await recordPremarketMissingSourcesAndAlert(f.env, record)
    assert.deepEqual(r2.alerted, ['taifex-night'])
    assert.equal(webhookCalls, 2)
    assert.equal(f.kvs.get(dedupKey), record.cutoff)

    // 3) Third call same day -> deduped
    const r3 = await recordPremarketMissingSourcesAndAlert(f.env, record)
    assert.deepEqual(r3.alerted, [])
    assert.equal(webhookCalls, 2, 'deduped after successful delivery')
  } finally {
    globalThis.fetch = origFetch
    f.close()
  }
})
