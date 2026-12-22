import assert from 'node:assert/strict'
import test from 'node:test'
import {
  ATR_PRIOR_WARMUP_KV_PREFIX,
  clearAtrPriorWarmupMemo,
  computeAtrPriorBlocks,
  extractMaxAtrPriorMinutes,
  loadAtrPriorWarmup,
} from './atrPriorWarmup'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { readDomainSchema } from './domainSchemaReplay.testSupport'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'

const PREV_SESSION = '2026-10-14'
const TRADE_DATE = '2026-10-15'
const MIN = 60_000

function endLabelTailRows(date: string, count: number, priceFn?: (index: number) => { o: number; h: number; l: number; c: number; v?: number }) {
  const firstEndMinute = 25 - (count - 1)
  return Array.from({ length: count }, (_, i) => {
    const px = priceFn ? priceFn(i) : { o: 100, h: 101, l: 100, c: 100, v: 10 }
    return {
      ts: `${date}T13:${String(firstEndMinute + i).padStart(2, '0')}:00+08:00`,
      open: px.o,
      high: px.h,
      low: px.l,
      close: px.c,
      volume: px.v ?? 10,
    }
  })
}

function seedCoreAndMarket(f: ReturnType<typeof l4NativeFixture>) {
  f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','tsmc','TWSE'),(2,'0050','bench','TWSE')")
  const dates: string[] = []
  for (let ms = Date.parse(`${PREV_SESSION}T00:00:00Z`); dates.length < 60; ms -= 86_400_000) {
    const day = new Date(ms).getUTCDay()
    if (day !== 0 && day !== 6) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  for (const d of dates) {
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(2,?,?)').run(d, d === dates.at(-1) ? 100 : 98)
  }
  f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,?,100,101,99,100,100,100000)')
    .run(PREV_SESSION)
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green')").run(PREV_SESSION)
  f.sqls.paper.exec(readDomainSchema('paper'))
}

test('#738 T4 (SPEC v1.2): k=3 (neededBlocks=2) with research tail < 2 blocks falls back to tick (blocks=2); both failing throws and keeps unknown+barError', async () => {
  clearAtrPriorWarmupMemo()
  const f = l4NativeFixture()
  try {
    seedCoreAndMarket(f)
    f.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'

    let researchCalls = 0
    let tickCalls = 0
    let tickMode: 'ok' | 'fail' = 'ok'
    f.ports.fetchFrozen = async (url) => {
      const s = String(url)
      if (s.includes('/kbars/2330')) {
        researchCalls += 1
        // Missing 13:18 minute (end label 13:19) -> only 1 contiguous tail block (13:19..13:24),
        // insufficient for k=3 (neededBlocks=2) -> must fall back to tick blocks=2.
        const rows = endLabelTailRows(PREV_SESSION, 21).filter((r) => !r.ts.includes('T13:19:00'))
        return Response.json({ data: rows })
      }
      if (s.includes('/atr-warmup/2330')) {
        tickCalls += 1
        assert.ok(s.includes('blocks=2'), `tick fallback must request blocks=2 for neededBlocks=2, got ${s}`)
        if (tickMode === 'fail') return new Response('broker down', { status: 503 })
        return Response.json({
          status: 'ok',
          source: 'shioaji_ticks_atr_warmup_v1',
          completed_only: true,
          blocks: 2,
          count: 11,
          data: endLabelTailRows(PREV_SESSION, 11, (i) => ({ o: 100, h: 102, l: 100, c: 100, v: i === 0 ? 5 : 0 })),
        })
      }
      throw new Error(`unexpected url: ${s}`)
    }

    const warmup = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 50, 2))).result
    assert.equal(researchCalls, 1)
    assert.equal(tickCalls, 1)
    assert.equal(warmup.source, 'shioaji_ticks')
    assert.equal(warmup.rawClose, 100)
    // Raw TR = 2.0 per block, scaled by reference/rawClose = 50/100 = 1.0
    assert.deepEqual(warmup.blocks, [{ tr: 1 }, { tr: 1 }])

    // Reference basis rescaling on cached/memoized entry does not hit upstream or D1 again.
    const rescaled = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100, 2))).result
    assert.equal(researchCalls, 1)
    assert.equal(tickCalls, 1)
    assert.deepEqual(rescaled.blocks, [{ tr: 2 }, { tr: 2 }])

    // Now test both research and tick failing on a fresh fixture -> throws so caller records barError and keeps unknown.
    const f2 = l4NativeFixture()
    try {
      seedCoreAndMarket(f2)
      f2.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
      f2.env.PROXY_SERVICE_TOKEN = 'test-token'
      tickMode = 'fail'
      f2.ports.fetchFrozen = f.ports.fetchFrozen
      await assert.rejects(
        withPaperExecutionScope(f2.ports, () => loadAtrPriorWarmup(f2.env, '2330', PREV_SESSION, 100, 2)),
        /atr_tick_warmup_http_503/,
      )
    } finally {
      f2.close()
    }
  } finally {
    f.close()
  }
})

async function seedPlanReady(f: ReturnType<typeof l4NativeFixture>, planId: string) {
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  const basePlan: any = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'private_research',
    account_id: 1,
    signal_date: PREV_SESSION,
    plan_id: planId,
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    l3_identity: { artifact_id: 'l3', cohort_id: 'c', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) },
    nav_at_decision: 1_000_000,
    account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2330': 0.1 },
    targets: { '2330': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.03 } },
    constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(planId, PREV_SESSION, basePlan.policy_identity, 'f'.repeat(64), JSON.stringify(basePlan))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(planId)
  const review = await sealDailyReview({
    plan: basePlan,
    tradeDate: TRADE_DATE,
    contextHash: 'd'.repeat(64),
    nowMs: Date.parse(`${TRADE_DATE}T08:00:00+08:00`),
    restrictions: [],
  })
  await persistDailyReview(f.env.PAPER_DB, basePlan, review, review.finalizedAtMs)
}

test('#738 T5 & KV bad-JSON recovery: legacy 6-row research response fails closed as unknown+barError+warmup.source', async () => {
  clearAtrPriorWarmupMemo()
  const f = l4NativeFixture()
  try {
    seedCoreAndMarket(f)
    const planId = '1'.repeat(64)
    await seedPlanReady(f, planId)
    f.env.SHIOAJI_PROXY_URL = 'https://proxy.invalid'
    f.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'

    // Corrupt KV v4 entry must be treated as miss (never crash with SyntaxError).
    f.kvs.set(`${ATR_PRIOR_WARMUP_KV_PREFIX}:${PREV_SESSION}:2330`, '{not-valid-json')

    const openMs = Date.parse(`${TRADE_DATE}T09:00:00+08:00`)
    f.ports.nowMs = openMs + 20 * MIN
    let serveLegacy6 = true
    f.ports.fetchFrozen = async (url) => {
      const s = String(url)
      if (s.includes('/kbars/0050')) {
        return Response.json({
          status: 'ok',
          source: 'streaming_tick_accumulator',
          completed_only: true,
          subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
          data: Array.from({ length: 20 }, (_, i) => ({
            ts: new Date(openMs + i * MIN).toISOString(),
            open: 100, high: 100, low: 100, close: 100, volume: 100,
          })),
        })
      }
      if (s.includes('proxy.invalid/kbars/2330')) {
        // Delayed open 5 min (first stream bar at 09:05, tick_continuity proof exact -> 09:00-09:04 proven trade-free, k=3)
        return Response.json({
          status: 'ok',
          source: 'streaming_tick_accumulator',
          completed_only: true,
          subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
          tick_continuity: {
            subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
            subscription_epoch: 1,
            subscription_generation: 'p1:1:1',
            session_epoch: 1,
            process_instance: 'p1',
            stream_live: true,
            last_tick_total_volume: 1500,
            last_tick_ts: `${TRADE_DATE}T09:19:50+08:00`,
            last_tick_epoch: 1,
            last_callback_at: `${TRADE_DATE}T09:20:05.000+08:00`,
            last_callback_epoch: 1,
            pending_volume: 0,
            pending_bars: 0,
            truncated_bars: 0,
            snapshot_at: `${TRADE_DATE}T09:20:05.000+08:00`,
            completed_before: `${TRADE_DATE}T09:20:00+08:00`,
            restored: null,
          },
          data: Array.from({ length: 15 }, (_, i) => {
            const c = i < 10 ? 100 : 102
            return {
              ts: new Date(openMs + (5 + i) * MIN).toISOString(),
              open: c, high: c, low: c, close: c, volume: 100, session_epoch: 1,
            }
          }),
        })
      }
      if (s.includes('research.invalid/kbars/2330')) {
        // Previous session research returns empty -> forces tick warmup fallback
        return Response.json({ data: [] })
      }
      if (s.includes('/atr-warmup/2330')) {
        if (serveLegacy6) {
          // Legacy research server ignores blocks=2 and returns only 6 rows!
          return Response.json({
            status: 'ok',
            source: 'shioaji_ticks_atr_warmup_v1',
            completed_only: true,
            count: 6,
            data: endLabelTailRows(PREV_SESSION, 6),
          })
        }
        assert.ok(s.includes('blocks=2'), `k=3 repair must request blocks=2, got ${s}`)
        return Response.json({
          status: 'ok',
          source: 'shioaji_ticks_atr_warmup_v1',
          completed_only: true,
          blocks: 2,
          count: 11,
          data: endLabelTailRows(PREV_SESSION, 11, () => ({ o: 100, h: 100, l: 100, c: 100, v: 5 })),
        })
      }
      throw new Error(`unexpected url: ${s}`)
    }

    const pending = {
      symbol: '2330',
      name: 'tsmc',
      watch_points: [`l4_plan:${planId}`],
    } as any
    const quote = {
      last: 102, open: 100, high: 102, low: 100, close: 102, volume: 1500, referencePrice: 100,
      quoteTime: `${TRADE_DATE}T09:20:00+08:00`, source: 'shioaji',
    } as any
    const receipt = (await withPaperExecutionScope(f.ports, async () => {
      const assessor = createSwingEntryAssessor(f.env, TRADE_DATE, 0.05, {
        entryDeadlineMs: Date.parse(`${TRADE_DATE}T13:20:00+08:00`),
        quoteMaxAgeMs: 90_000,
      })
      return assessor(pending, 102, quote)
    })).result

    assert.equal(receipt.assessment.action, 'defer')
    assert.equal(receipt.assessment.reason, 'swing_atr_warmup_missing')
    assert.equal(receipt.assessment.atrOnce?.status, 'unknown')
    assert.equal(receipt.assessment.atrOnce?.warmup?.source, 'none')
    assert.equal(receipt.assessment.atrOnce?.warmup?.priorBlocks, 0)
    assert.match(receipt.barError ?? '', /atr_warmup:.*atr_tick_warmup_unverified/)

    // Same-timestamp repair once research upgrades to blocks=4 (21 rows) -> transitions unknown -> passed!
    serveLegacy6 = false
    const repaired = (await withPaperExecutionScope(f.ports, async () => {
      const assessor = createSwingEntryAssessor(f.env, TRADE_DATE, 0.05, {
        entryDeadlineMs: Date.parse(`${TRADE_DATE}T13:20:00+08:00`),
        quoteMaxAgeMs: 90_000,
      })
      return assessor(pending, 102, quote)
    })).result
    assert.equal(repaired.barError, null)
    assert.equal(repaired.assessment.action, 'pass')
    assert.equal(repaired.assessment.atrOnce?.status, 'passed')
    assert.deepEqual(repaired.assessment.atrOnce?.warmup, {
      priorBlocks: 2,
      priorCloses: 0,
      deltaBase: 'first_block_open',
      source: 'shioaji_ticks',
    })
  } finally {
    f.close()
  }
})

test('#738 §4.3 read budget: 250 ticks at k=3 do <=1 D1 rawClose read, <=1 research read, and <=1 KV get (0 after memo)', async () => {
  clearAtrPriorWarmupMemo()
  const f = l4NativeFixture()
  try {
    seedCoreAndMarket(f)
    f.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'

    let d1Reads = 0
    let kvGets = 0
    let kvPuts = 0
    let researchReads = 0

    const origKvGet = f.env.KV.get.bind(f.env.KV)
    const origKvPut = f.env.KV.put.bind(f.env.KV)
    f.env.KV.get = (async (key: string, ...rest: any[]) => {
      if (key.startsWith(ATR_PRIOR_WARMUP_KV_PREFIX)) kvGets += 1
      return origKvGet(key as any, ...rest)
    }) as any
    f.env.KV.put = (async (key: string, ...rest: any[]) => {
      if (key.startsWith(ATR_PRIOR_WARMUP_KV_PREFIX)) kvPuts += 1
      return origKvPut(key as any, ...rest)
    }) as any

    const origMarketPrepare = f.env.MARKET_DB!.prepare.bind(f.env.MARKET_DB!)
    f.env.MARKET_DB!.prepare = ((sql: string) => {
      const stmt = origMarketPrepare(sql)
      const origBind = stmt.bind.bind(stmt)
      stmt.bind = ((...args: any[]) => {
        if (sql.includes('stock_prices')) d1Reads += 1
        return origBind(...args)
      }) as any
      return stmt
    }) as any

    f.ports.fetchFrozen = async (url) => {
      const s = String(url)
      if (s.includes('/kbars/2330')) {
        researchReads += 1
        return Response.json({ data: endLabelTailRows(PREV_SESSION, 21) })
      }
      throw new Error(`unexpected url: ${s}`)
    }

    // 250 ticks in the same isolate (memo active): D1 <= 1, research <= 1, KV get <= 1
    await withPaperExecutionScope(f.ports, async () => {
      for (let tick = 0; tick < 250; tick += 1) {
        const w = await loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100)
        assert.equal(w.blocks.length, 4)
        assert.equal(w.source, 'research_kbars')
      }
    })
    assert.equal(d1Reads, 1, 'D1 rawClose must be queried at most once across 250 ticks')
    assert.equal(researchReads, 1, 'research kbars must be fetched at most once across 250 ticks')
    assert.equal(kvGets, 1, 'KV get happens only on initial miss when per-isolate memo is warm')
    assert.equal(kvPuts, 1, 'KV v4 cache written once')

    // Cold-isolate path (simulate 10 fresh isolates sharing the same KV, no memo hit):
    // KV hit serves all 10 calls with 0 D1 reads and 0 research reads!
    const kvGetsBeforeCold = kvGets
    const kvBackedEnv = { ...f.env }
    for (let i = 0; i < 10; i += 1) {
      clearAtrPriorWarmupMemo()
      const w = await loadAtrPriorWarmup(kvBackedEnv, '2330', PREV_SESSION, 100)
      assert.equal(w.blocks.length, 4)
      assert.equal(w.rawClose, 100)
    }
    assert.equal(d1Reads, 1, 'KV v4 hit must not touch D1')
    assert.equal(researchReads, 1, 'KV v4 hit must not touch research')
    assert.equal(kvGets - kvGetsBeforeCold, 10, 'each cold isolate does exactly 1 KV get')
  } finally {
    clearAtrPriorWarmupMemo()
    f.close()
  }
})

test('computeAtrPriorBlocks rejects invalid OHLC and malformed inputs', () => {
  const end = Date.parse(`${PREV_SESSION}T13:25:00+08:00`)
  const good = Array.from({ length: 21 }, (_, i) => ({
    startMs: end - (21 - i) * MIN, open: 100, high: 101, low: 99, close: 100, volume: 10,
  }))
  assert.equal(computeAtrPriorBlocks(good, PREV_SESSION, 100, 100)?.length, 4)
  // high < low on one minute fails closed
  const bad = good.map((b, i) => (i === 5 ? { ...b, high: 98, low: 101 } : b))
  assert.equal(computeAtrPriorBlocks(bad, PREV_SESSION, 100, 100), undefined)
  // zero rawClose or zero reference fails closed
  assert.equal(computeAtrPriorBlocks(good, PREV_SESSION, 0, 100), undefined)
  assert.equal(computeAtrPriorBlocks(good, PREV_SESSION, 100, NaN), undefined)
})

test('#738 T7 (SPEC v1.2 F1): k=4 with prior 13:10 missing matches base on both tick 503 and legacy 6-row research', async () => {
  for (const mode of ['tick_503', 'legacy_6_row_research', 'research_empty_legacy_6_tick'] as const) {
    clearAtrPriorWarmupMemo()
    const f = l4NativeFixture()
    try {
      seedCoreAndMarket(f)
      const planId = '2'.repeat(64)
      await seedPlanReady(f, planId)
      f.env.SHIOAJI_PROXY_URL = 'https://proxy.invalid'
      f.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
      f.env.PROXY_SERVICE_TOKEN = 'test-token'

      const openMs = Date.parse(`${TRADE_DATE}T09:00:00+08:00`)
      f.ports.nowMs = openMs + 20 * MIN
      let tickCalls = 0
      f.ports.fetchFrozen = async (url) => {
        const s = String(url)
        if (s.includes('/kbars/0050')) {
          return Response.json({
            status: 'ok',
            source: 'streaming_tick_accumulator',
            completed_only: true,
            subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
            data: Array.from({ length: 20 }, (_, i) => ({
              ts: new Date(openMs + i * MIN).toISOString(),
              open: 100, high: 100, low: 100, close: 100, volume: 100,
            })),
          })
        }
        if (s.includes('proxy.invalid/kbars/2330')) {
          // Normal open (09:00..09:19 full 20 minutes -> k=4 blocks, neededBlocks=1).
          return Response.json({
            status: 'ok',
            source: 'streaming_tick_accumulator',
            completed_only: true,
            subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
            data: Array.from({ length: 20 }, (_, i) => {
              const c = i < 15 ? 100 : 102
              return {
                ts: new Date(openMs + i * MIN).toISOString(),
                open: c, high: c, low: c, close: c, volume: 100,
              }
            }),
          })
        }
        if (s.includes('research.invalid/kbars/2330')) {
          if (mode === 'research_empty_legacy_6_tick') {
            return Response.json({ data: [] })
          }
          // Prior-day 13:10 missing (end label 13:11 absent); tail 13:14..13:24 (2 blocks) intact.
          const rows = mode === 'legacy_6_row_research'
            ? endLabelTailRows(PREV_SESSION, 6, () => ({ o: 100, h: 100, l: 100, c: 100, v: 10 }))
            : endLabelTailRows(PREV_SESSION, 21, () => ({ o: 100, h: 100, l: 100, c: 100, v: 10 }))
              .filter((r) => !r.ts.includes('T13:11:00'))
          return Response.json({ data: rows })
        }
        if (s.includes('/atr-warmup/2330')) {
          tickCalls += 1
          if (mode === 'tick_503') return new Response('broker down', { status: 503 })
          return Response.json({
            status: 'ok',
            source: 'shioaji_ticks_atr_warmup_v1',
            completed_only: true,
            count: 6,
            data: endLabelTailRows(PREV_SESSION, 6, () => ({ o: 100, h: 100, l: 100, c: 100, v: 10 })),
          })
        }
        throw new Error(`unexpected url: ${s}`)
      }

      const pending = { symbol: '2330', name: 'tsmc', watch_points: [`l4_plan:${planId}`] } as any
      const quote = {
        last: 102, open: 100, high: 102, low: 100, close: 102, volume: 2000, referencePrice: 100,
        quoteTime: `${TRADE_DATE}T09:20:00+08:00`, source: 'shioaji',
      } as any
      const receipt = (await withPaperExecutionScope(f.ports, async () => {
        const assessor = createSwingEntryAssessor(f.env, TRADE_DATE, 0.05, {
          entryDeadlineMs: Date.parse(`${TRADE_DATE}T13:20:00+08:00`),
          quoteMaxAgeMs: 90_000,
        })
        return assessor(pending, 102, quote)
      })).result

      assert.equal(receipt.barError, null, `mode=${mode} must not record barError`)
      assert.equal(receipt.assessment.action, 'pass', `mode=${mode} must pass identically to base`)
      assert.equal(receipt.assessment.atrOnce?.status, 'passed', `mode=${mode} must not fail closed as swing_atr_warmup_missing`)
      assert.equal(receipt.assessment.atrOnce?.reason, 'swing_atr_first_passed')
      assert.deepEqual(receipt.assessment.atrOnce?.warmup, {
        priorBlocks: 1,
        priorCloses: 0,
        deltaBase: 'session_close3',
        source: mode === 'research_empty_legacy_6_tick' ? 'shioaji_ticks' : 'research_kbars',
      })
      if (mode !== 'research_empty_legacy_6_tick') {
        assert.equal(tickCalls, 0, `mode=${mode} must satisfy k=4 directly from research without calling tick`)
      } else {
        assert.equal(tickCalls, 1)
      }
    } finally {
      f.close()
    }
  }
})

test('#738 SPEC v1.2 cache upgrade: shorter cached tail serves k=4 and re-fetches/overwrites when k<4 needs more blocks', async () => {
  clearAtrPriorWarmupMemo()
  const f = l4NativeFixture()
  try {
    seedCoreAndMarket(f)
    f.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'

    let d1Reads = 0
    let researchCalls = 0
    let tickCalls = 0
    const origMarketPrepare = f.env.MARKET_DB!.prepare.bind(f.env.MARKET_DB!)
    f.env.MARKET_DB!.prepare = ((sql: string) => {
      const stmt = origMarketPrepare(sql)
      const origBind = stmt.bind.bind(stmt)
      stmt.bind = ((...args: any[]) => {
        if (sql.includes('stock_prices')) d1Reads += 1
        return origBind(...args)
      }) as any
      return stmt
    }) as any

    f.ports.fetchFrozen = async (url) => {
      const s = String(url)
      if (s.includes('/kbars/2330')) {
        researchCalls += 1
        // 13:10 missing -> 2 contiguous tail blocks (13:14..13:24, 11 minutes)
        const rows = endLabelTailRows(PREV_SESSION, 21, () => ({ o: 100, h: 101, l: 100, c: 100, v: 10 }))
          .filter((r) => !r.ts.includes('T13:11:00'))
        return Response.json({ data: rows })
      }
      if (s.includes('/atr-warmup/2330')) {
        tickCalls += 1
        const reqBlocks = Number(new URL(s).searchParams.get('blocks') ?? '1')
        const rowCount = 5 * reqBlocks + 1
        return Response.json({
          status: 'ok',
          source: 'shioaji_ticks_atr_warmup_v1',
          completed_only: true,
          blocks: reqBlocks,
          count: rowCount,
          data: endLabelTailRows(PREV_SESSION, rowCount, () => ({ o: 100, h: 102, l: 100, c: 100, v: 5 })),
        })
      }
      throw new Error(`unexpected url: ${s}`)
    }

    // Step 1: neededBlocks=1 (k=4) succeeds from research with 2 blocks and caches blockCount=2 in KV v4.
    const w1 = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100, 1))).result
    assert.equal(w1.source, 'research_kbars')
    assert.equal(w1.blocks.length, 2)
    assert.equal(researchCalls, 1)
    assert.equal(tickCalls, 0)
    assert.equal(d1Reads, 1)
    const cached1 = JSON.parse(f.kvs.get(`${ATR_PRIOR_WARMUP_KV_PREFIX}:${PREV_SESSION}:2330`)!)
    assert.equal(cached1.blockCount, 2)
    assert.equal(cached1.minutes.length, 11)

    // Step 2: neededBlocks=2 (k=3) hits the cached 2-block entry with 0 upstream calls.
    const w2 = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100, 2))).result
    assert.equal(w2.blocks.length, 2)
    assert.equal(researchCalls, 1)
    assert.equal(tickCalls, 0)

    // Step 3: neededBlocks=3 (k=2) finds cached blockCount=2 insufficient -> re-fetches, falls back to tick blocks=3,
    // overwrites KV v4 with blockCount=3, and reuses cached rawClose (no extra D1 read).
    const w3 = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100, 3))).result
    assert.equal(w3.source, 'shioaji_ticks')
    assert.equal(w3.blocks.length, 3)
    assert.equal(tickCalls, 1)
    assert.equal(d1Reads, 1, 'cache upgrade reuses verified rawClose without extra D1 read')
    const cached2 = JSON.parse(f.kvs.get(`${ATR_PRIOR_WARMUP_KV_PREFIX}:${PREV_SESSION}:2330`)!)
    assert.equal(cached2.blockCount, 3)
    assert.equal(cached2.minutes.length, 16)

    // Step 4: neededBlocks=4 (k=1) finds cached blockCount=3 insufficient -> upgrades to tick blocks=4,
    // overwrites KV v4 with blockCount=4, still reusing cached rawClose (0 extra D1 read).
    const w4 = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100, 4))).result
    assert.equal(w4.source, 'shioaji_ticks')
    assert.equal(w4.blocks.length, 4)
    assert.equal(tickCalls, 2)
    assert.equal(d1Reads, 1, 'second cache upgrade also reuses verified rawClose without extra D1 read')
    const cached3 = JSON.parse(f.kvs.get(`${ATR_PRIOR_WARMUP_KV_PREFIX}:${PREV_SESSION}:2330`)!)
    assert.equal(cached3.blockCount, 4)
    assert.equal(cached3.minutes.length, 21)

    // Step 5: subsequent neededBlocks=4 call hits the upgraded 4-block cache directly (0 extra upstream calls).
    const w5 = (await withPaperExecutionScope(f.ports, () => loadAtrPriorWarmup(f.env, '2330', PREV_SESSION, 100, 4))).result
    assert.equal(w5.blocks.length, 4)
    assert.equal(tickCalls, 2)
  } finally {
    f.close()
  }
})

test('#738 zero-volume tail minute: prior-day tail with 0-volume minutes produces contiguous TR blocks', () => {
  const end = Date.parse(`${PREV_SESSION}T13:25:00+08:00`)
  const bars = Array.from({ length: 21 }, (_, i) => ({
    startMs: end - (21 - i) * MIN,
    open: 100,
    high: i === 20 ? 102 : 100,
    low: 100,
    close: 100,
    volume: i === 18 || i === 19 ? 0 : 10, // 13:22 & 13:23 zero-volume minutes
  }))
  const extracted = extractMaxAtrPriorMinutes(bars, PREV_SESSION)
  assert.equal(extracted?.blockCount, 4)
  assert.equal(extracted?.minutes.length, 21)
  const blocks = computeAtrPriorBlocks(bars, PREV_SESSION, 100, 100)
  assert.deepEqual(blocks, [{ tr: 0 }, { tr: 0 }, { tr: 0 }, { tr: 2 }])
})

test('#738 CR r2 (thinly traded stock): k=4 sends blocks=1 (not blocks=4) on tick fallback so 13:05-seed-missing stock succeeds instead of 502', async () => {
  clearAtrPriorWarmupMemo()
  const f = l4NativeFixture()
  try {
    seedCoreAndMarket(f)
    const planId = '3'.repeat(64)
    await seedPlanReady(f, planId)
    f.env.SHIOAJI_PROXY_URL = 'https://proxy.invalid'
    f.env.S12_RESEARCH_KBARS_URL = 'https://research.invalid'
    f.env.PROXY_SERVICE_TOKEN = 'test-token'

    const openMs = Date.parse(`${TRADE_DATE}T09:00:00+08:00`)
    f.ports.nowMs = openMs + 20 * MIN
    const requestedTickUrls: string[] = []
    f.ports.fetchFrozen = async (url) => {
      const s = String(url)
      if (s.includes('/kbars/0050')) {
        return Response.json({
          status: 'ok',
          source: 'streaming_tick_accumulator',
          completed_only: true,
          subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
          data: Array.from({ length: 20 }, (_, i) => ({
            ts: new Date(openMs + i * MIN).toISOString(),
            open: 100, high: 100, low: 100, close: 100, volume: 100,
          })),
        })
      }
      if (s.includes('proxy.invalid/kbars/2330')) {
        // Normal open (09:00..09:19 -> k=4 blocks -> neededBlocks=1).
        return Response.json({
          status: 'ok',
          source: 'streaming_tick_accumulator',
          completed_only: true,
          subscribed_at: `${TRADE_DATE}T08:55:00.000+08:00`,
          data: Array.from({ length: 20 }, (_, i) => {
            const c = i < 15 ? 100 : 102
            return {
              ts: new Date(openMs + i * MIN).toISOString(),
              open: c, high: c, low: c, close: c, volume: 100,
            }
          }),
        })
      }
      if (s.includes('research.invalid/kbars/2330')) {
        // Thinly traded stock: research kbars missing tail -> forces tick warmup fallback.
        return Response.json({ data: [] })
      }
      if (s.includes('/atr-warmup/2330')) {
        requestedTickUrls.push(s)
        const reqBlocks = Number(new URL(s).searchParams.get('blocks') ?? '1')
        // No prior trade before 13:05 (only after 13:15): blocks > 1 fails with 502 seed_missing, blocks=1 succeeds!
        if (reqBlocks > 1) {
          return new Response('atr_warmup_seed_missing', { status: 502 })
        }
        return Response.json({
          status: 'ok',
          source: 'shioaji_ticks_atr_warmup_v1',
          completed_only: true,
          blocks: 1,
          count: 6,
          data: endLabelTailRows(PREV_SESSION, 6, () => ({ o: 100, h: 100, l: 100, c: 100, v: 5 })),
        })
      }
      throw new Error(`unexpected url: ${s}`)
    }

    const pending = { symbol: '2330', name: 'tsmc', watch_points: [`l4_plan:${planId}`] } as any
    const quote = {
      last: 102, open: 100, high: 102, low: 100, close: 102, volume: 2000, referencePrice: 100,
      quoteTime: `${TRADE_DATE}T09:20:00+08:00`, source: 'shioaji',
    } as any
    const receipt = (await withPaperExecutionScope(f.ports, async () => {
      const assessor = createSwingEntryAssessor(f.env, TRADE_DATE, 0.05, {
        entryDeadlineMs: Date.parse(`${TRADE_DATE}T13:20:00+08:00`),
        quoteMaxAgeMs: 90_000,
      })
      return assessor(pending, 102, quote)
    })).result

    assert.equal(requestedTickUrls.length, 1, 'must make exactly one tick warmup request')
    const effectiveBlocks = Number(new URL(requestedTickUrls[0]).searchParams.get('blocks') ?? '1')
    assert.equal(effectiveBlocks, 1, `k=4 must request blocks=1, got ${requestedTickUrls[0]}`)
    assert.ok(!requestedTickUrls[0].includes('blocks=4'), `k=4 must NOT request blocks=4, got ${requestedTickUrls[0]}`)
    assert.equal(receipt.barError, null)
    assert.equal(receipt.assessment.action, 'pass')
    assert.equal(receipt.assessment.atrOnce?.status, 'passed')
    assert.deepEqual(receipt.assessment.atrOnce?.warmup, {
      priorBlocks: 1,
      priorCloses: 0,
      deltaBase: 'session_close3',
      source: 'shioaji_ticks',
    })
  } finally {
    f.close()
  }
})
