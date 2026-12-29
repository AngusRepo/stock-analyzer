import { strict as assert } from 'node:assert'
import { runPreMarketWarmup } from './cronOrchestrator'
import { classifyCronSummary } from './schedulerRunLogger'

async function withMockedFetch(
  handler: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>,
  fn: () => Promise<void>,
) {
  const originalFetch = globalThis.fetch
  globalThis.fetch = handler as typeof fetch
  try {
    await fn()
  } finally {
    globalThis.fetch = originalFetch
  }
}

void (async () => {
  // 1. Setup phase wakes Cloud Run ml-controller via GET /health only — never /warmup or Modal.
  {
    const called: Array<{ url: string; method: string }> = []
    await withMockedFetch(async (input, init) => {
      const url = String(input)
      const method = String(init?.method ?? 'GET').toUpperCase()
      called.push({ url, method })
      assert(!url.includes('/warmup'), `setup must never call /warmup: ${url}`)
      assert(!url.toLowerCase().includes('modal'), `setup must never call Modal: ${url}`)
      if (url === 'https://controller.example/health') {
        assert.equal(method, 'GET')
        assert.equal(new Headers(init?.headers).get('X-Controller-Token'), 'secret')
        return new Response(JSON.stringify({
          status: 'ok',
          pipelineJobConfigured: true,
          verifyJobConfigured: true,
          callbackConfigured: true,
        }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      throw new Error(`unexpected fetch ${method} ${url}`)
    }, async () => {
      const summary = await runPreMarketWarmup({
        ML_CONTROLLER_URL: 'https://controller.example',
        ML_CONTROLLER_SECRET: 'secret',
      } as any, 'setup')

      assert.deepEqual(called, [{ url: 'https://controller.example/health', method: 'GET' }])
      assert.match(summary, /ML-Controller:ok health=ok pipelineJob=ok verifyJob=ok callback=ok/)
      assert(!summary.startsWith('ERROR:'), 'healthy controller /health must not trip control-plane drift')
      assert.equal(classifyCronSummary(summary), 'success')
    })
  }

  // 1b. The probe itself cold-starts the controller (min instances 0): its budget must cover the measured 62 s worst case.
  {
    const originalTimeout = AbortSignal.timeout
    const budgets: number[] = []
    AbortSignal.timeout = (ms: number) => { budgets.push(ms); return originalTimeout.call(AbortSignal, ms) }
    try {
      await withMockedFetch(async () => new Response(JSON.stringify({
        status: 'ok', pipelineJobConfigured: true, verifyJobConfigured: true, callbackConfigured: true,
      }), { status: 200, headers: { 'Content-Type': 'application/json' } }), async () => {
        await runPreMarketWarmup({ ML_CONTROLLER_URL: 'https://controller.example' } as any, 'setup')
      })
    } finally {
      AbortSignal.timeout = originalTimeout
    }
    assert.equal(budgets.length, 1)
    assert(budgets[0] >= 90_000 && budgets[0] <= 300_000, `controller /health budget must cover a cold start: ${budgets[0]}`)
  }

  // 2. HTTP 503 on GET /health must visibly report failure (never ML-Controller:ok / success).
  await withMockedFetch(async (input) => {
    const url = String(input)
    assert(!url.includes('/warmup'), `must never call /warmup: ${url}`)
    if (url === 'https://controller.example/health') {
      return new Response('unavailable', { status: 503 })
    }
    throw new Error(`unexpected fetch ${url}`)
  }, async () => {
    const summary = await runPreMarketWarmup({
      ML_CONTROLLER_URL: 'https://controller.example',
      ML_CONTROLLER_SECRET: 'secret',
    } as any, 'setup')

    assert.match(summary, /^ERROR: control-plane drift\b/)
    assert.match(summary, /ML-Controller:fail\(503\)/)
    assert(!summary.includes('ML-Controller:ok'), 'failed /health must never report ML-Controller:ok')
    assert.equal(classifyCronSummary(summary), 'error')
  })

  // 3. Timeout / network error on GET /health must visibly report error (never ML-Controller:ok / success).
  await withMockedFetch(async (input) => {
    const url = String(input)
    assert(!url.includes('/warmup'), `must never call /warmup: ${url}`)
    if (url === 'https://controller.example/health') {
      throw new Error('The operation was aborted due to timeout')
    }
    throw new Error(`unexpected fetch ${url}`)
  }, async () => {
    const summary = await runPreMarketWarmup({
      ML_CONTROLLER_URL: 'https://controller.example',
      ML_CONTROLLER_SECRET: 'secret',
    } as any, 'setup')

    assert.match(summary, /^ERROR: control-plane drift\b/)
    assert.match(summary, /ML-Controller:error\(The operation was aborted due to timeout\)/)
    assert(!summary.includes('ML-Controller:ok'), 'timed-out /health must never report ML-Controller:ok')
    assert.equal(classifyCronSummary(summary), 'error')
  })

  // 4. Non-ok health payload or missing job config must visibly report failure (never ML-Controller:ok).
  for (const [label, body, expectedPattern] of [
    ['non-ok status', { status: 'degraded', pipelineJobConfigured: true, verifyJobConfigured: true, callbackConfigured: true }, /ML-Controller:fail\(status=degraded\)/],
    ['missing config', { status: 'ok', pipelineJobConfigured: false, verifyJobConfigured: true, callbackConfigured: true }, /ML-Controller:fail\(config_missing pipelineJob=missing/],
  ] as const) {
    await withMockedFetch(async (input) => {
      const url = String(input)
      if (url === 'https://controller.example/health') {
        return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } })
      }
      throw new Error(`unexpected fetch ${url}`)
    }, async () => {
      const summary = await runPreMarketWarmup({
        ML_CONTROLLER_URL: 'https://controller.example',
      } as any, 'setup')

      assert.match(summary, /^ERROR: control-plane drift\b/, `${label} must report ERROR`)
      assert.match(summary, expectedPattern, `${label} must include concrete failure reason`)
      assert(!summary.includes('ML-Controller:ok'), `${label} must never report ML-Controller:ok`)
      assert.equal(classifyCronSummary(summary), 'error')
    })
  }

  // 5. Market phase skips ML-Controller probe completely.
  await withMockedFetch(async (input) => {
    throw new Error(`unexpected fetch in market phase without proxy: ${String(input)}`)
  }, async () => {
    const summary = await runPreMarketWarmup({
      ML_CONTROLLER_URL: 'https://controller.example',
    } as any, 'market')

    assert(!summary.includes('ML-Controller:'), 'market phase must skip ML-Controller probe')
    assert.equal(classifyCronSummary(summary), 'success')
  })
})()
