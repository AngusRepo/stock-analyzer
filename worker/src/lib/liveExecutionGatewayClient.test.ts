import assert from 'node:assert/strict'
import { resolveAuthoritativeBuyExecutionSnapshot, resolveAuthoritativeSellExecutionSnapshot } from './authoritativeExecutionSnapshot'
import { buildStockVisionOrderIntent } from './stockvisionOrderIntent'
import { EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT } from './tradingConfig'
import {
  buildLiveExecutionPacket,
  buildExecutionShadowPacket,
  canonicalExecutionPacketJson,
  fetchLiveExecutionIntentStatus,
  formatSignedExecutionQuoteMaxAgeMs,
  isRetryableExecutionShadowColdStartResult,
  signExecutionPacket,
  submitSignedLiveExecutionPacket,
  submitOrReconcileSignedLiveExecutionPacket,
  submitSignedExecutionShadowPacket,
  submitSignedExecutionShadowWithColdStartRetry,
} from './liveExecutionGatewayClient'


const intent = buildStockVisionOrderIntent({
  accountId: 1,
  tradeDate: '2026-07-13',
  pending: { symbol: '4953', confidence: 0.9, risk_pct: 0.01 },
  limitPrice: 143,
  currentPrice: 143,
  budget: 143_000,
  shares: 1000,
  quote: { bestBid: 142.5, bestAsk: 143, source: 'shioaji_hub', quoteAgeMs: 100 },
  adaptivePolicy: { maxEntryChasePct: 0.003 },
})

const DEFAULT_SOURCE_MAX_AGE_MS = { boardLot: 3_000, oddLot: 10_000 }
const snapshot = resolveAuthoritativeBuyExecutionSnapshot({
  limitPrice: 143,
  lotType: 'board_lot',
  sourceMaxAgeMs: DEFAULT_SOURCE_MAX_AGE_MS,
  observations: [{
    source: 'shioaji_hub',
    lotType: 'board_lot',
    bid: 142.5,
    ask: 143,
    bidVolume: 10,
    askVolume: 5,
    ageMs: 100,
  }],
})

const packet = buildLiveExecutionPacket({
  intent,
  idempotencyKey: 'live-client-4953-buy-20260713-001',
  approvalScope: 'pilot-scope',
  snapshots: { board_lot: snapshot },
  quoteMaxAgeMs: EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,
  brokerTruth: {
    status: 'ready',
    observed_at: '2026-07-13T01:01:00.000Z',
    exchange: 'TSE',
    reference_price: 143,
    limit_up: 157,
    limit_down: 129,
    available_cash: 1_000_000,
    position_shares: 0,
  },
  controls: {
    riskChecksPassed: true,
    killSwitchActive: false,
    marketSessionOpen: true,
    tradingDayConfirmed: true,
    marketPhase: 'continuous',
  },
  generatedAt: new Date('2026-07-13T01:01:00.000Z'),
  ttlMs: 3000,
})

async function main(): Promise<void> {
  assert.equal(packet.execution_snapshots.board_lot?.schema_version, 'authoritative_execution_snapshot_v2')
  assert.equal(packet.execution_snapshots.board_lot?.snapshot_id, snapshot.snapshotId)
  assert.deepEqual(packet.execution_quote_max_age_ms, {
    book: 1500,
    l5_board: 3000,
    l5_odd_lot: 600_000,
    odd_lot_connection_alive: 60_000,
    odd_lot_stale_board_price_max_ticks: 5,
  })
  assert.equal(packet.controls.kill_switch_active, false)
  assert.equal(canonicalExecutionPacketJson(packet), canonicalExecutionPacketJson(packet), 'canonical packet JSON must be deterministic')
  const signature = await signExecutionPacket(packet, 'test-secret')
  assert.match(signature, /^[a-f0-9]{64}$/)
  // Mutating signed quote limits must invalidate the HMAC signature.
  const mutatedQuoteMaxAgeSig = await signExecutionPacket({
    ...packet,
    execution_quote_max_age_ms: { ...packet.execution_quote_max_age_ms, book: 2000 },
  }, 'test-secret')
  assert.notEqual(mutatedQuoteMaxAgeSig, signature)
  assert.throws(() => buildLiveExecutionPacket({
    intent,
    idempotencyKey: 'live-client-kill-switch-block-001',
    approvalScope: 'pilot-scope',
    snapshots: { board_lot: snapshot },
    quoteMaxAgeMs: EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,
    brokerTruth: packet.broker_truth,
    controls: { riskChecksPassed: true, killSwitchActive: true, marketSessionOpen: true, tradingDayConfirmed: true, marketPhase: 'continuous' },
  }), /live_execution_kill_switch_active/)
  // Fail-closed on invalid execution_quote_max_age_ms bounds, cross-field ordering, or snapshot maxAgeMs mismatch.
  assert.throws(() => formatSignedExecutionQuoteMaxAgeMs({ ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, book: 499 }), /execution_quote_max_age_invalid/)
  assert.throws(() => formatSignedExecutionQuoteMaxAgeMs({ ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, book: 10_001, l5Board: 12_000 }), /execution_quote_max_age_invalid/)
  assert.throws(() => formatSignedExecutionQuoteMaxAgeMs({ ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, book: 4000, l5Board: 3000 }), /execution_quote_max_age_invalid/)
  assert.throws(() => formatSignedExecutionQuoteMaxAgeMs({ ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, book: 4000, l5Board: 5000, l5OddLot: 3000 }), /execution_quote_max_age_invalid/)
  assert.throws(() => buildLiveExecutionPacket({
    intent,
    idempotencyKey: 'live-client-max-age-mismatch-001',
    approvalScope: 'pilot-scope',
    snapshots: { board_lot: snapshot }, // snapshot.maxAgeMs === 1500
    quoteMaxAgeMs: { ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, book: 2000 },
    brokerTruth: packet.broker_truth,
    controls: { riskChecksPassed: true, killSwitchActive: false, marketSessionOpen: true, tradingDayConfirmed: true, marketPhase: 'continuous' },
  }), /execution_snapshot_max_age_mismatch:board_lot/)

  let called = false
  const disabled = await submitSignedLiveExecutionPacket({}, packet, async () => {
    called = true
    return new Response('{}')
  })
  assert.equal(disabled.reason, 'live_execution_client_disabled')
  assert.equal(called, false)

  const guardDisabled = await submitSignedLiveExecutionPacket({ LIVE_EXECUTION_CLIENT_ENABLED: '1' }, packet, async () => {
    called = true
    return new Response('{}')
  })
  assert.equal(guardDisabled.reason, 'live_execution_submit_guard_disabled')

  for (const admission of [{ scope: 'paper', approved: true }, {}]) {
    const blocked = await submitSignedLiveExecutionPacket({
      LIVE_EXECUTION_CLIENT_ENABLED: '1', LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1',
      KV: { get: async () => admission } as any,
    }, packet, async () => { throw new Error('Paper must never call broker') })
    assert.equal(blocked.reason, 'paper_strategy_cannot_submit_live')
  }
  for (const KV of [undefined, { get: async () => { throw new Error('unavailable') } }]) {
    const blocked = await submitSignedLiveExecutionPacket({
      LIVE_EXECUTION_CLIENT_ENABLED: '1', LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1', KV: KV as any,
    }, packet, async () => { throw new Error('Unknown scope must never call broker') })
    assert.equal(blocked.reason, 'live_execution_strategy_scope_unverified')
  }
  let capturedHeaders = new Headers()
  let capturedBody: any = null
  let capturedUrl = ''
  const submitted = await submitSignedLiveExecutionPacket({
    LIVE_EXECUTION_CLIENT_ENABLED: '1',
    LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1',
    KV: { get: async () => null } as any,
    ML_CONTROLLER_URL: 'https://controller.invalid/',
    ML_CONTROLLER_SECRET: 'controller-token',
    LIVE_EXECUTION_HMAC_SECRET: 'test-secret',
    LIVE_TRADING_APPROVAL_SCOPE: 'pilot-scope',
  }, packet, async (input, init) => {
    capturedUrl = String(input)
    capturedHeaders = new Headers(init?.headers)
    capturedBody = JSON.parse(String(init?.body))
    return new Response(JSON.stringify({ status: 'submitted', intent_id: 'intent-1' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  })
  assert.equal(capturedUrl, 'https://controller.invalid/finlab/execution/live-relay')
  assert.equal(capturedHeaders.get('X-Controller-Token'), 'controller-token')
  assert.equal(capturedHeaders.get('X-Execution-Signature'), signature)
  assert.equal(capturedBody.packet.idempotency_key, packet.idempotency_key)
  assert.equal(capturedBody.allow_live_submit, true)
  assert.equal(submitted.status, 'submitted')

  let reconciliationCalls = 0
  const reconciled = await submitOrReconcileSignedLiveExecutionPacket({
    LIVE_EXECUTION_CLIENT_ENABLED: '1',
    LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1',
    KV: { get: async () => null } as any,
    ML_CONTROLLER_URL: 'https://controller.invalid',
    ML_CONTROLLER_SECRET: 'controller-token',
    LIVE_EXECUTION_HMAC_SECRET: 'test-secret',
    LIVE_TRADING_APPROVAL_SCOPE: 'pilot-scope',
  }, packet, async (_input, init) => {
    reconciliationCalls += 1
    if (init?.method === 'POST') throw new DOMException('timeout', 'TimeoutError')
    return new Response(JSON.stringify({ status: 'ok', intent: { status: 'ACKNOWLEDGED' } }), {
      status: 200, headers: { 'Content-Type': 'application/json' },
    })
  })
  assert.equal(reconciled.status, 'reconciliation_required')
  assert.equal(reconciliationCalls, 2, 'unknown submit must reconcile once and never resubmit')

  let serverErrorCalls = 0
  const serverError = await submitOrReconcileSignedLiveExecutionPacket({
    LIVE_EXECUTION_CLIENT_ENABLED: '1', LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1',
    KV: { get: async () => null } as any,
    ML_CONTROLLER_URL: 'https://controller.invalid', ML_CONTROLLER_SECRET: 'controller-token',
    LIVE_EXECUTION_HMAC_SECRET: 'test-secret', LIVE_TRADING_APPROVAL_SCOPE: 'pilot-scope',
  }, packet, async (_input, init) => {
    serverErrorCalls += 1
    return init?.method === 'POST'
      ? new Response('{}', { status: 503 })
      : new Response(JSON.stringify({ status: 'ok', legs: [{ status: 'ACKNOWLEDGED' }] }), { status: 200 })
  })
  assert.equal(serverError.status, 'reconciliation_required')
  assert.equal(serverErrorCalls, 2)

  // CRITICAL INVARIANT (board#236): live submit NEVER retries on timeout, 503, or execution_packet_expired.
  for (const scenario of ['timeout', 'http_503', 'packet_expired'] as const) {
    let livePostCalls = 0
    const liveRes = await submitSignedLiveExecutionPacket({
      LIVE_EXECUTION_CLIENT_ENABLED: '1', LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1',
      KV: { get: async () => null } as any,
      ML_CONTROLLER_URL: 'https://controller.invalid', ML_CONTROLLER_SECRET: 'controller-token',
      LIVE_EXECUTION_HMAC_SECRET: 'test-secret', LIVE_TRADING_APPROVAL_SCOPE: 'pilot-scope',
    }, packet, async (_input, init) => {
      assert.equal(init?.method, 'POST')
      livePostCalls += 1
      if (scenario === 'timeout') throw new DOMException('cold start timeout', 'TimeoutError')
      if (scenario === 'http_503') return new Response('{}', { status: 503 })
      return new Response(JSON.stringify({
        status: 'blocked',
        reason: 'execution_packet_expired',
        blocked_reasons: ['execution_packet_expired'],
      }), { status: 200, headers: { 'Content-Type': 'application/json' } })
    })
    assert.equal(livePostCalls, 1, `live submit must NEVER retry on ${scenario}`)
    assert.equal(liveRes.status, scenario === 'packet_expired' ? 'blocked' : 'unknown')
  }

  let liveReconcilePosts = 0
  let liveReconcileGets = 0
  const reconciledExpired = await submitOrReconcileSignedLiveExecutionPacket({
    LIVE_EXECUTION_CLIENT_ENABLED: '1', LIVE_EXECUTION_SUBMIT_GUARD_ENABLED: '1',
    KV: { get: async () => null } as any,
    ML_CONTROLLER_URL: 'https://controller.invalid', ML_CONTROLLER_SECRET: 'controller-token',
    LIVE_EXECUTION_HMAC_SECRET: 'test-secret', LIVE_TRADING_APPROVAL_SCOPE: 'pilot-scope',
  }, packet, async (_input, init) => {
    if (init?.method === 'POST') {
      liveReconcilePosts += 1
      throw new DOMException('timeout', 'TimeoutError')
    }
    liveReconcileGets += 1
    return new Response(JSON.stringify({ status: 'ok', legs: [] }), { status: 200 })
  })
  assert.equal(reconciledExpired.status, 'reconciliation_required')
  assert.equal(liveReconcilePosts, 1, 'submitOrReconcileSignedLiveExecutionPacket must make at most 1 POST')
  assert.equal(liveReconcileGets, 1, 'submitOrReconcileSignedLiveExecutionPacket reconciles via read-only GET')

  const shadowPacket = buildExecutionShadowPacket({
    intent,
    idempotencyKey: 'shadow-client-4953-buy-20260713-001',
    shadowScope: 'paper-parity-v1',
    snapshots: { board_lot: snapshot },
    quoteMaxAgeMs: EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,
    marketReference: { referencePrice: 143, limitUp: 157, limitDown: 129 },
    controls: {
      riskChecksPassed: true,
      killSwitchActive: false,
      marketSessionOpen: true,
      tradingDayConfirmed: true,
      marketPhase: 'continuous',
    },
    generatedAt: new Date('2026-07-13T01:01:00.000Z'),
  })
  assert.deepEqual(shadowPacket.execution_quote_max_age_ms, {
    book: 1500,
    l5_board: 3000,
    l5_odd_lot: 600_000,
    odd_lot_connection_alive: 60_000,
    odd_lot_stale_board_price_max_ticks: 5,
  })
  assert.throws(() => buildExecutionShadowPacket({
    intent,
    idempotencyKey: 'shadow-client-4953-mismatch-001',
    shadowScope: 'paper-parity-v1',
    snapshots: { board_lot: snapshot },
    quoteMaxAgeMs: { ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT, book: 2500 },
    marketReference: { referencePrice: 143, limitUp: 157, limitDown: 129 },
    controls: {
      riskChecksPassed: true,
      killSwitchActive: false,
      marketSessionOpen: true,
      tradingDayConfirmed: true,
      marketPhase: 'continuous',
    },
  }), /execution_snapshot_max_age_mismatch:board_lot/)

  let shadowUrl = ''
  let shadowHeaders = new Headers()
  let shadowBody: any = null
  const shadowResult = await submitSignedExecutionShadowPacket({
    LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '1',
    LIVE_EXECUTION_SHADOW_SCOPE: 'paper-parity-v1',
    LIVE_EXECUTION_HMAC_SECRET: 'test-secret',
    ML_CONTROLLER_URL: 'https://controller.invalid/',
    ML_CONTROLLER_SECRET: 'controller-token',
  }, shadowPacket, async (input, init) => {
    shadowUrl = String(input)
    shadowHeaders = new Headers(init?.headers)
    shadowBody = JSON.parse(String(init?.body))
    return new Response(JSON.stringify({ status: 'partial', reason: 'broker_truth_shadow_disabled' }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  })
  assert.equal(shadowUrl, 'https://controller.invalid/finlab/execution/shadow-relay')
  assert.equal(shadowHeaders.get('X-Controller-Token'), 'controller-token')
  assert.match(String(shadowHeaders.get('X-Execution-Signature')), /^[a-f0-9]{64}$/)
  assert.deepEqual(shadowBody.packet.execution_quote_max_age_ms, shadowPacket.execution_quote_max_age_ms)
  assert.equal(shadowResult.status, 'partial')
  assert.equal(shadowResult.can_submit_real_order, false)

  // Shadow cold-start retry classification matrix
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'unknown', reason: 'execution_shadow_response_unknown' }), true)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'unknown', reason: 'execution_gateway_shadow_response_unknown' }), true)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'error', reason: 'execution_shadow_relay_http_503' }), true)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'error', reason: 'execution_gateway_shadow_http_504' }), true)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'blocked', reason: 'execution_packet_expired', blocked_reasons: ['execution_packet_expired'] }), true)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'blocked', reason: 'execution_packet_stale_or_future' }), true)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'blocked', reason: 'execution_packet_expired', blocked_reasons: ['execution_packet_expired', 'max_single_order_value_exceeded'] }), false)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'blocked', reason: 'authoritative_hub_source_time_stale:odd_lot' }), false)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'blocked', reason: 'execution_shadow_client_disabled' }), false)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'error', reason: 'execution_shadow_relay_http_400' }), false)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'partial', reason: 'broker_truth_shadow_disabled' }), false)
  assert.equal(isRetryableExecutionShadowColdStartResult({ status: 'pass', reason: 'execution_shadow_validated' }), false)

  const shadowEnv = {
    LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '1',
    LIVE_EXECUTION_SHADOW_SCOPE: 'paper-parity-v1',
    LIVE_EXECUTION_HMAC_SECRET: 'test-secret',
    ML_CONTROLLER_URL: 'https://controller.invalid',
    ML_CONTROLLER_SECRET: 'controller-token',
  }

  // Shadow cold-start timeout -> rebuilds fresh packet (newer timestamps + new signature) and retries ONCE -> partial
  for (const coldStartMode of ['worker_timeout', 'relay_unknown', 'http_503', 'packet_expired'] as const) {
    let clockMs = Date.parse('2026-07-13T01:01:00.000Z')
    const seenPackets: any[] = []
    const seenSigs: string[] = []
    const retried = await submitSignedExecutionShadowWithColdStartRetry(
      shadowEnv,
      () => buildExecutionShadowPacket({
        intent,
        idempotencyKey: 'shadow-client-4953-coldstart-001',
        shadowScope: 'paper-parity-v1',
        snapshots: { board_lot: snapshot },
        quoteMaxAgeMs: EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,
        marketReference: { referencePrice: 143, limitUp: 157, limitDown: 129 },
        controls: { riskChecksPassed: true, killSwitchActive: false, marketSessionOpen: true, tradingDayConfirmed: true, marketPhase: 'continuous' },
        generatedAt: new Date(clockMs),
      }),
      async (_input, init) => {
        seenPackets.push(JSON.parse(String(init?.body)).packet)
        seenSigs.push(String(new Headers(init?.headers).get('X-Execution-Signature')))
        if (seenPackets.length === 1) {
          clockMs += 4_200 // cold start elapsed 4.2s (> 3s packet TTL)
          if (coldStartMode === 'worker_timeout') throw new DOMException('timeout', 'TimeoutError')
          if (coldStartMode === 'http_503') return new Response('{}', { status: 503 })
          if (coldStartMode === 'relay_unknown') {
            return new Response(JSON.stringify({ status: 'unknown', reason: 'execution_gateway_shadow_response_unknown', error_type: 'ReadTimeout' }), { status: 200 })
          }
          return new Response(JSON.stringify({ status: 'blocked', reason: 'execution_packet_expired', blocked_reasons: ['execution_packet_expired'] }), { status: 200 })
        }
        return new Response(JSON.stringify({ status: 'partial', reason: 'broker_truth_shadow_disabled' }), { status: 200 })
      },
    )
    assert.equal(seenPackets.length, 2, `shadow must retry once on ${coldStartMode}`)
    assert.equal(retried.status, 'partial')
    assert.equal(retried.shadow_attempts, 2)
    assert.equal(retried.shadow_cold_start_retry, true)
    assert.equal(retried.can_submit_real_order, false)
    assert.equal(retried.live_submit_enabled, false)
    assert.notEqual(seenPackets[0].generated_at, seenPackets[1].generated_at, 'retry packet must have fresh generated_at')
    assert.notEqual(seenPackets[0].expires_at, seenPackets[1].expires_at, 'retry packet must have fresh expires_at')
    assert.notEqual(seenSigs[0], seenSigs[1], 'retry packet must have fresh HMAC signature')
    assert.equal(seenSigs[1], await signExecutionPacket(seenPackets[1], 'test-secret'))
  }

  // Double unknown caps strictly at 2 attempts (never loops)
  let doubleUnknownCalls = 0
  const doubleUnknown = await submitSignedExecutionShadowWithColdStartRetry(
    shadowEnv,
    () => shadowPacket,
    async () => {
      doubleUnknownCalls += 1
      throw new DOMException('still cold', 'TimeoutError')
    },
  )
  assert.equal(doubleUnknownCalls, 2)
  assert.equal(doubleUnknown.status, 'unknown')
  assert.equal(doubleUnknown.shadow_attempts, 2)
  assert.equal(doubleUnknown.shadow_cold_start_retry, true)

  // Non-retryable business block must NOT retry
  let nonRetryableCalls = 0
  const nonRetryable = await submitSignedExecutionShadowWithColdStartRetry(
    shadowEnv,
    () => shadowPacket,
    async () => {
      nonRetryableCalls += 1
      return new Response(JSON.stringify({
        status: 'blocked',
        reason: 'authoritative_hub_source_time_stale:odd_lot',
        blocked_reasons: ['authoritative_hub_source_time_stale:odd_lot'],
      }), { status: 200 })
    },
  )
  assert.equal(nonRetryableCalls, 1)
  assert.equal(nonRetryable.shadow_attempts, 1)
  assert.equal(nonRetryable.shadow_cold_start_retry, false)

  let shadowCalled = false
  const shadowDisabled = await submitSignedExecutionShadowPacket({}, shadowPacket, async () => {
    shadowCalled = true
    return new Response('{}')
  })
  assert.equal(shadowDisabled.reason, 'execution_shadow_client_disabled')
  assert.equal(shadowCalled, false)

  const sellSnapshot = resolveAuthoritativeSellExecutionSnapshot({
    limitPrice: 142,
    lotType: 'board_lot',
    sourceMaxAgeMs: DEFAULT_SOURCE_MAX_AGE_MS,
    observations: [{ source: 'shioaji_hub', lotType: 'board_lot', bid: 142.5, ask: 143, ageMs: 100 }],
  })
  assert.equal(sellSnapshot.status, 'ready')
  const blockedSellSnapshot = resolveAuthoritativeSellExecutionSnapshot({
    limitPrice: 143,
    lotType: 'board_lot',
    sourceMaxAgeMs: DEFAULT_SOURCE_MAX_AGE_MS,
    observations: [{ source: 'shioaji_hub', lotType: 'board_lot', bid: 142.5, ask: 143, ageMs: 100 }],
  })
  assert.equal(blockedSellSnapshot.status, 'blocked')
  assert.match(blockedSellSnapshot.reason, /authoritative_bid_below_limit/)

  const lifecycle = await fetchLiveExecutionIntentStatus({
    ML_CONTROLLER_URL: 'https://controller.invalid',
    ML_CONTROLLER_SECRET: 'controller-token',
  }, packet.idempotency_key, async (input, init) => {
    assert.match(String(input), /\/finlab\/execution\/live-intents\/live-client-4953-buy-20260713-001$/)
    assert.equal(new Headers(init?.headers).get('X-Controller-Token'), 'controller-token')
    return new Response(JSON.stringify({ status: 'ok', legs: [{ status: 'ACKNOWLEDGED' }] }), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    })
  })
  assert.equal(lifecycle.status, 'ok')

  console.log('liveExecutionGatewayClient tests passed')
}

main().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
