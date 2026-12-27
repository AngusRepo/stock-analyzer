import React from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  EXECUTION_SUBMISSION_STATE_QUERY_KEY,
  EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS,
  ExecutionPaperReturn,
  ExecutionPaperReturnBody,
  STOP_CONFIRMED_NOTICE,
  STOP_UNCONFIRMED_NOTICE,
  TRIAL_AUTH_CHANGED_NOTICE,
  TRIAL_BROKER_UNREADABLE_NOTICE,
  hasTrialAuthorizationChanged,
  nextNoticeAfterStateReload,
  reconcileTrialConfirmationOnPoll,
  type ExecutionSubmissionState,
  type TrialConfirmationSnapshot,
} from './ExecutionPaperReturn'

const STALE_PAUSED: ExecutionSubmissionState = {
  status: 'live_submission_paused',
  reason: 'paused',
  durable_pause: true,
  receipt: { action: 'pause', sha256: 'a'.repeat(64) },
}

function hasDisabledAttr(buttonTag: string): boolean {
  const withoutClass = buttonTag.replace(/\sclass="[^"]*"/g, '')
  return /\sdisabled(?:\s|=|>)/.test(withoutClass)
}

function findButtonByTestId(node: React.ReactNode, testId: string): React.ReactElement<Record<string, unknown>> | null {
  if (node == null || typeof node !== 'object') return null
  if (Array.isArray(node)) {
    for (const child of node) {
      const found = findButtonByTestId(child, testId)
      if (found) return found
    }
    return null
  }
  if (!React.isValidElement(node)) return null
  const props = node.props as Record<string, unknown>
  if (props['data-testid'] === testId) {
    return node as React.ReactElement<Record<string, unknown>>
  }
  return findButtonByTestId(props.children as React.ReactNode, testId)
}

test('F1: stop button remains clickable even when UI displays stale 已停止, and clicking triggers stop', () => {
  const qc = new QueryClient({
    defaultOptions: {
      queries: { retry: false, retryOnMount: false, refetchOnMount: false },
    },
  })
  const staleFetchedAt = Date.parse('2026-12-25T01:05:12.000Z') // 09:05:12 TW
  qc.setQueryData(EXECUTION_SUBMISSION_STATE_QUERY_KEY, STALE_PAUSED, { updatedAt: staleFetchedAt })

  const html = renderToStaticMarkup(
    <QueryClientProvider client={qc}>
      <ExecutionPaperReturn />
    </QueryClientProvider>,
  )
  assert.ok(html.includes('Live 委託控制：已停止'), 'must render 已停止 from cached durable pause')
  assert.ok(html.includes('最後讀取：'), 'must display last-fetched timestamp label')
  assert.ok(html.includes('09:05:12 TW'), 'must format last-fetched timestamp in TW time')

  // Extract stop button tag and confirm it is NOT disabled despite stale 已停止 state.
  const buttonMatch = html.match(/<button[^>]*data-testid="execution-stop-button"[^>]*>/)
  assert.ok(buttonMatch, 'stop button must be rendered')
  assert.equal(hasDisabledAttr(buttonMatch[0]), false, 'stop button must NOT be disabled when status shows stale 已停止')

  // Verify clicking the stop button while showing stale 已停止 actually fires onStop.
  let stopCalls = 0
  const tree = ExecutionPaperReturnBody({
    data: STALE_PAUSED,
    isError: false,
    dataUpdatedAt: staleFetchedAt,
    isSubmitting: false,
    notice: '',
    onStop: () => { stopCalls += 1 },
    onRefresh: () => {},
  })
  const stopButton = findButtonByTestId(tree, 'execution-stop-button')
  assert.ok(stopButton, 'stop button element must exist')
  assert.equal(stopButton.props.disabled, false, 'stop button disabled prop must be false when not submitting')
  ;(stopButton.props.onClick as () => void)()
  assert.equal(stopCalls, 1, 'clicking stop button on stale 已停止 must invoke stop handler')
})

test('F1: stop button is disabled ONLY while submitting', () => {
  const html = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={STALE_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2026-12-25T01:05:12.000Z')}
      isSubmitting={true}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  const buttonMatch = html.match(/<button[^>]*data-testid="execution-stop-button"[^>]*>/)
  assert.ok(buttonMatch && hasDisabledAttr(buttonMatch[0]), 'stop button must be disabled while submitting')
  assert.ok(html.includes('正在停止…'), 'must show submitting text while pending')
})

test('Card #963 W4: surfaces drawdown buy-pause reason code inline when buy_paused is true', () => {
  const html = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={{
        status: 'live_submission_open',
        durable_pause: false,
        drawdown_pause: {
          enabled: true,
          buy_paused: true,
          reason: 'live_pause_daily_loss_breached',
          latest_business_date: '2026-12-15',
        },
      }}
      isError={false}
      dataUpdatedAt={Date.parse('2026-12-25T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(html.includes('data-testid="execution-drawdown-pause-status"'), 'must show drawdown buy-pause line')
  assert.ok(html.includes('text-fail'), 'must use approved fail color token (F7)')
  assert.ok(!html.includes('text-rose-'), 'must NOT use forbidden raw rose palette class (F7)')
  assert.ok(html.includes('live_pause_daily_loss_breached'), 'must show exact reason code')
  assert.ok(html.includes('賣單與停損照常'), 'must clarify sells and stop-losses remain active')
})

test('Card #963 CR r1/r2: surfaces 讀不到 when live is active and hides it when live mode is disabled', () => {
  const htmlLiveActive = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={{
        status: 'live_submission_open',
        durable_pause: false,
        drawdown_pause: {
          status: 'unavailable',
          enabled: false,
          buy_paused: false,
          reason: 'live_ledger_status_timeout',
          live_active: true,
        },
      }}
      isError={false}
      dataUpdatedAt={Date.parse('2026-12-25T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(htmlLiveActive.includes('data-testid="execution-drawdown-pause-unreadable"'), 'must render unreadable state line when live is active')
  assert.ok(htmlLiveActive.includes('實盤回撤停買：讀不到'), 'must display 讀不到 instead of 沒有停買')
  assert.ok(htmlLiveActive.includes('live_ledger_status_timeout'), 'must show exact unreadable reason code')

  // CR r2 #5: when live mode is disabled (paper + no active trial), hide the alarming 讀不到 badge.
  const htmlPaperDisabled = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={{
        status: 'live_submission_paused',
        durable_pause: true,
        trial_authorization: {
          trial_enabled: false,
          valid: false,
          missing_fields: [],
          reason: 'live_trial_disabled',
          summary: null,
        },
        drawdown_pause: {
          status: 'unavailable',
          enabled: false,
          buy_paused: false,
          reason: 'live_config_unavailable',
          live_active: false,
        },
      }}
      isError={false}
      dataUpdatedAt={Date.parse('2026-12-25T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(!htmlPaperDisabled.includes('execution-drawdown-pause-unreadable'), 'must hide 讀不到 when live mode is disabled')
  assert.ok(!htmlPaperDisabled.includes('實盤回撤停買：讀不到'), 'must not display alarming 讀不到 text when paper/disabled')
})

test('F1: read failure NEVER displays 已停止 even when cache still holds stale paused data', () => {
  const htmlWithStaleCache = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={STALE_PAUSED}
      isError={true}
      dataUpdatedAt={Date.parse('2026-12-25T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(!htmlWithStaleCache.includes('已停止'), 'read failure must NEVER display 已停止')
  assert.ok(htmlWithStaleCache.includes('讀取失敗'), 'read failure must clearly indicate read failure')
  const buttonMatch = htmlWithStaleCache.match(/<button[^>]*data-testid="execution-stop-button"[^>]*>/)
  assert.ok(buttonMatch && !hasDisabledAttr(buttonMatch[0]), 'stop button must stay clickable on read failure')

  const htmlWithoutData = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={undefined}
      isError={true}
      dataUpdatedAt={0}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(!htmlWithoutData.includes('已停止'), 'initial read failure must NEVER display 已停止')
  assert.ok(htmlWithoutData.includes('最後讀取：尚未讀取'), 'must indicate not yet fetched when dataUpdatedAt is 0')
})

test('F1: query options enforce 15-30s polling and refetchOnWindowFocus=true', () => {
  assert.ok(
    EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS.refetchInterval >= 15_000
    && EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS.refetchInterval <= 30_000,
    `refetchInterval must be within 15-30s, got ${EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS.refetchInterval}`,
  )
  assert.equal(EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS.refetchOnWindowFocus, true)
})

test('CR r2: stop-confirmed banner never conflicts with 實盤送單中 or read failure', () => {
  const openState: ExecutionSubmissionState = {
    status: 'live_submission_open',
    reason: null,
    durable_pause: false,
    receipt: { action: 'resume', sha256: 'b'.repeat(64) },
  }
  const htmlOpen = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={openState}
      isError={false}
      dataUpdatedAt={Date.parse('2026-12-26T01:05:12.000Z')}
      isSubmitting={false}
      notice={STOP_CONFIRMED_NOTICE}
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(htmlOpen.includes('Live 委託控制：實盤送單中'))
  assert.ok(!htmlOpen.includes('已停止新 Live 買單與賣單'), 'must not display stop-confirmed banner while 實盤送單中')

  const htmlPaused = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={STALE_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2026-12-26T01:05:12.000Z')}
      isSubmitting={false}
      notice={STOP_CONFIRMED_NOTICE}
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  assert.ok(htmlPaused.includes('已停止新 Live 買單與賣單'), 'still displays stop-confirmed banner when durably paused')
})

test('CR r3: state reload clears STOP_CONFIRMED_NOTICE but preserves stop-failure notice across 20s polls', () => {
  assert.equal(nextNoticeAfterStateReload(STOP_CONFIRMED_NOTICE), '')
  assert.equal(nextNoticeAfterStateReload(STOP_UNCONFIRMED_NOTICE), STOP_UNCONFIRMED_NOTICE)
  assert.equal(nextNoticeAfterStateReload(''), '')
})

const VALID_TRIAL_PAUSED: ExecutionSubmissionState = {
  ...STALE_PAUSED,
  trial_authorization: {
    trial_enabled: true,
    valid: true,
    missing_fields: [],
    reason: null,
    confirmation_code: 'trial-confirm-' + 'a'.repeat(24),
    summary: {
      start_date: '2027-01-15',
      end_date: '2027-01-22',
      max_single_order_twd: 20000,
      max_cumulative_buy_twd: 50000,
      max_concurrent_symbols: 2,
    },
  },
}

const INVALID_TRIAL_PAUSED: ExecutionSubmissionState = {
  ...STALE_PAUSED,
  trial_authorization: {
    trial_enabled: false,
    valid: false,
    missing_fields: ['LIVE_TRIAL_ENABLED', 'LIVE_TRIAL_AUTHORIZATION_JSON'],
    reason: 'live_trial_disabled',
    summary: null,
  },
}

test('W4: start-trial button is disabled with clear missing fields when authorization is invalid; stop button stays clickable', () => {
  const html = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={INVALID_TRIAL_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  const startBtn = html.match(/<button[^>]*data-testid="execution-start-trial-button"[^>]*>/)
  assert.ok(startBtn && hasDisabledAttr(startBtn[0]), 'start-trial button must be disabled when authorization invalid')
  assert.ok(html.includes('LIVE_TRIAL_ENABLED'), 'must show missing LIVE_TRIAL_ENABLED')
  assert.ok(html.includes('LIVE_TRIAL_AUTHORIZATION_JSON'), 'must show missing LIVE_TRIAL_AUTHORIZATION_JSON')

  const stopBtn = html.match(/<button[^>]*data-testid="execution-stop-button"[^>]*>/)
  assert.ok(stopBtn && !hasDisabledAttr(stopBtn[0]), 'stop button must remain clickable')
})

test('W4: clicking start-trial requests confirmation (does NOT submit directly); 2nd confirm panel shows all 4 caps & triggers resume-trial; stop stays clickable', () => {
  let requestCalls = 0
  let confirmCalls = 0
  let cancelCalls = 0
  let stopCalls = 0

  // Step 1: initial valid state -> Start Trial enabled, confirmation panel hidden
  const step1Tree = ExecutionPaperReturnBody({
    data: VALID_TRIAL_PAUSED,
    isError: false,
    dataUpdatedAt: Date.parse('2027-01-15T01:05:12.000Z'),
    isSubmitting: false,
    notice: '',
    onStop: () => { stopCalls += 1 },
    onRefresh: () => {},
    confirmingTrial: false,
    onRequestStartTrial: () => { requestCalls += 1 },
    onConfirmStartTrial: () => { confirmCalls += 1 },
    onCancelStartTrial: () => { cancelCalls += 1 },
  })
  const startButton = findButtonByTestId(step1Tree, 'execution-start-trial-button')
  assert.ok(startButton && startButton.props.disabled === false, 'start-trial button must be enabled with valid auth')
  ;(startButton.props.onClick as () => void)()
  assert.equal(requestCalls, 1, 'first click only opens confirmation panel')
  assert.equal(confirmCalls, 0, 'first click must NOT call resume-trial directly')

  // Step 2: confirmation panel visible with all 4 required authorization fields
  const step2Html = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={VALID_TRIAL_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
      confirmingTrial={true}
      isStartingTrial={false}
    />,
  )
  assert.ok(step2Html.includes('2027-01-15 ~ 2027-01-22'), 'must display start/end dates')
  assert.ok(step2Html.includes('20,000'), 'must display single-order cap')
  assert.ok(step2Html.includes('50,000'), 'must display cumulative buy cap')
  assert.ok(step2Html.includes('2 檔'), 'must display max concurrent symbols')

  // Clicking confirm fires onConfirmStartTrial; stop button remains clickable even while starting trial!
  const step2Tree = ExecutionPaperReturnBody({
    data: VALID_TRIAL_PAUSED,
    isError: false,
    dataUpdatedAt: Date.parse('2027-01-15T01:05:12.000Z'),
    isSubmitting: false,
    notice: '',
    onStop: () => { stopCalls += 1 },
    onRefresh: () => {},
    confirmingTrial: true,
    isStartingTrial: false,
    onConfirmStartTrial: () => { confirmCalls += 1 },
    onCancelStartTrial: () => { cancelCalls += 1 },
  })
  const confirmButton = findButtonByTestId(step2Tree, 'execution-trial-confirm-button')
  assert.ok(confirmButton, 'confirm button must exist')
  ;(confirmButton.props.onClick as () => void)()
  assert.equal(confirmCalls, 1, 'second confirmation must invoke resume-trial handler')

  const cancelButton = findButtonByTestId(step2Tree, 'execution-trial-cancel-button')
  assert.ok(cancelButton, 'cancel button must exist')
  ;(cancelButton.props.onClick as () => void)()
  assert.equal(cancelCalls, 1, 'cancel button must close confirmation panel')

  // Stop button ALWAYS clickable even while isStartingTrial=true!
  const startingTree = ExecutionPaperReturnBody({
    data: VALID_TRIAL_PAUSED,
    isError: false,
    dataUpdatedAt: Date.parse('2027-01-15T01:05:12.000Z'),
    isSubmitting: false,
    notice: '',
    onStop: () => { stopCalls += 1 },
    onRefresh: () => {},
    confirmingTrial: true,
    isStartingTrial: true,
  })
  const stopBtn = findButtonByTestId(startingTree, 'execution-stop-button')
  assert.ok(stopBtn && stopBtn.props.disabled === false, 'stop button must stay clickable while starting trial')
  ;(stopBtn.props.onClick as () => void)()
  assert.equal(stopCalls, 1)
})

test('F5: start-trial button stays disabled when confirmation_code is missing', () => {
  const missingCodeState: ExecutionSubmissionState = {
    ...VALID_TRIAL_PAUSED,
    trial_authorization: {
      ...VALID_TRIAL_PAUSED.trial_authorization!,
      confirmation_code: null,
    },
  }
  const html = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={missingCodeState}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  const startBtn = html.match(/<button[^>]*data-testid="execution-start-trial-button"[^>]*>/)
  assert.ok(startBtn && hasDisabledAttr(startBtn[0]), 'start-trial button must be disabled when confirmation_code is missing')
})

test('SA #2: start-trial button is disabled with clear explanation when broker holdings > 0 or unreadable on first start', () => {
  const holdingsBlockedState: ExecutionSubmissionState = {
    ...STALE_PAUSED,
    trial_authorization: {
      trial_enabled: true,
      valid: false,
      missing_fields: ['首次試單前券商既有持股必須為 0 檔（目前 1 檔）'],
      reason: 'first_trial_start_requires_zero_broker_holdings',
      confirmation_code: null,
      summary: null,
      broker_readiness: {
        ok: false,
        mode: 'first_start',
        reason: 'first_trial_start_requires_zero_broker_holdings',
        holdings_count: 1,
        aligned: false,
      },
    },
  }
  const htmlHeld = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={holdingsBlockedState}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  const startBtnHeld = htmlHeld.match(/<button[^>]*data-testid="execution-start-trial-button"[^>]*>/)
  assert.ok(startBtnHeld && hasDisabledAttr(startBtnHeld[0]), 'start-trial button must be disabled when holdings > 0')
  assert.ok(htmlHeld.includes('券商既有持股必須為 0 檔'), 'must render clear holdings==0 explanation')

  // Defense-in-depth: even if valid:true were passed alongside broker_readiness.ok:false -> still disabled!
  const defenseInDepth: ExecutionSubmissionState = {
    ...VALID_TRIAL_PAUSED,
    trial_authorization: {
      ...VALID_TRIAL_PAUSED.trial_authorization!,
      broker_readiness: {
        ok: false,
        mode: 'first_start',
        reason: 'broker_holdings_unreadable',
        holdings_count: null,
      },
    },
  }
  const htmlUnread = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={defenseInDepth}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
    />,
  )
  const startBtnUnread = htmlUnread.match(/<button[^>]*data-testid="execution-start-trial-button"[^>]*>/)
  assert.ok(startBtnUnread && hasDisabledAttr(startBtnUnread[0]), 'start-trial button must be disabled when broker unreadable')
  assert.ok(htmlUnread.includes('券商讀不到'), 'must render clear broker-unreadable explanation (券商讀不到)')
})

test('SA #4: open confirmation modal showing 20,000 closes immediately with warning when 20s poll returns 200,000', () => {
  // Snapshot captured when Wei opened the confirmation modal showing NT$ 20,000
  const openSnapshot: TrialConfirmationSnapshot = {
    confirmation_code: VALID_TRIAL_PAUSED.trial_authorization!.confirmation_code!,
    summary: { ...VALID_TRIAL_PAUSED.trial_authorization!.summary! },
  }

  // Verify initial modal shows 20,000
  const initialHtml = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={VALID_TRIAL_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
      confirmingTrial={true}
      confirmSnapshot={openSnapshot}
    />,
  )
  assert.ok(initialHtml.includes('execution-trial-confirm-panel'), 'modal must be open initially')
  assert.ok(initialHtml.includes('20,000'), 'modal must display 20,000')
  assert.equal(hasTrialAuthorizationChanged(openSnapshot, VALID_TRIAL_PAUSED), false)

  // Background 20s poll returns DIFFERENT authorization with NT$ 200,000 & new confirmation_code!
  const polledChangedState: ExecutionSubmissionState = {
    ...VALID_TRIAL_PAUSED,
    trial_authorization: {
      ...VALID_TRIAL_PAUSED.trial_authorization!,
      confirmation_code: 'trial-confirm-' + 'b'.repeat(24),
      summary: {
        ...VALID_TRIAL_PAUSED.trial_authorization!.summary!,
        max_single_order_twd: 200000,
      },
    },
  }

  // 1. State transition helper closes modal & emits explicit re-review warning notice
  assert.equal(hasTrialAuthorizationChanged(openSnapshot, polledChangedState), true)
  const reconciled = reconcileTrialConfirmationOnPoll(openSnapshot, polledChangedState, false)
  assert.equal(reconciled.snapshot, null, 'modal snapshot must be cleared immediately on auth change')
  assert.equal(reconciled.notice, TRIAL_AUTH_CHANGED_NOTICE, 'must emit explicit re-review warning notice')

  // 2. Rendering with drifted poll data NEVER silently swaps 20,000 -> 200,000 inside open modal!
  const driftedHtml = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={polledChangedState}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:32.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
      confirmingTrial={true}
      confirmSnapshot={openSnapshot}
    />,
  )
  assert.ok(!driftedHtml.includes('execution-trial-confirm-panel'), 'modal MUST close immediately when polled auth changes')
  assert.ok(!driftedHtml.includes('200,000'), 'MUST NEVER silently display swapped 200,000 inside open modal')
  assert.ok(driftedHtml.includes(TRIAL_AUTH_CHANGED_NOTICE), 'MUST display re-review warning notice')

  // 3. Even if confirmation_code somehow stayed same while limit changed 20,000 -> 200,000, still closes!
  const sameCodeLimitChanged: ExecutionSubmissionState = {
    ...VALID_TRIAL_PAUSED,
    trial_authorization: {
      ...VALID_TRIAL_PAUSED.trial_authorization!,
      summary: {
        ...VALID_TRIAL_PAUSED.trial_authorization!.summary!,
        max_single_order_twd: 200000,
      },
    },
  }
  assert.equal(hasTrialAuthorizationChanged(openSnapshot, sameCodeLimitChanged), true)
  // 4. Notice is preserved across subsequent polls (not wiped by nextNoticeAfterStateReload)
  assert.equal(nextNoticeAfterStateReload(TRIAL_AUTH_CHANGED_NOTICE), TRIAL_AUTH_CHANGED_NOTICE)
})

test('CR r3 F2: poll error/timeout NEVER closes modal blaming 授權內容已變更; broker failure shows 券商讀不到 & disables confirm', () => {
  const openSnapshot: TrialConfirmationSnapshot = {
    confirmation_code: VALID_TRIAL_PAUSED.trial_authorization!.confirmation_code!,
    summary: { ...VALID_TRIAL_PAUSED.trial_authorization!.summary! },
  }

  // Poll timeout/error (isError=true) keeps modal open and NEVER emits TRIAL_AUTH_CHANGED_NOTICE!
  const onPollErr = reconcileTrialConfirmationOnPoll(openSnapshot, VALID_TRIAL_PAUSED, true)
  assert.deepEqual(onPollErr.snapshot, openSnapshot, 'poll error MUST NOT auto-close confirmation modal')
  assert.equal(onPollErr.notice, null, 'poll error MUST NOT claim 授權內容已變更')

  // On-demand broker check failure displays 券商讀不到 + retry button and disables 確認開始試單
  const htmlBrokerErr = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={VALID_TRIAL_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
      confirmingTrial={true}
      confirmSnapshot={openSnapshot}
      brokerCheckState={{
        status: 'error',
        ok: false,
        reason: 'broker_holdings_unreadable',
        message: TRIAL_BROKER_UNREADABLE_NOTICE,
      }}
      onRetryBrokerCheck={() => {}}
    />,
  )
  assert.ok(htmlBrokerErr.includes('execution-trial-confirm-panel'), 'modal stays open on broker check failure')
  assert.ok(htmlBrokerErr.includes('券商讀不到'), 'must display 券商讀不到')
  assert.ok(!htmlBrokerErr.includes(TRIAL_AUTH_CHANGED_NOTICE), 'must NEVER falsely claim 授權內容已變更')
  assert.ok(htmlBrokerErr.includes('重新檢查券商'), 'must show broker retry button')
  const confirmBtnErr = htmlBrokerErr.match(/<button[^>]*data-testid="execution-trial-confirm-button"[^>]*>/)
  assert.ok(confirmBtnErr && hasDisabledAttr(confirmBtnErr[0]), 'confirm button must be disabled when broker check failed')

  // On-demand broker alignment mismatch cites tools/live/live_position_align.py
  const htmlAlignErr = renderToStaticMarkup(
    <ExecutionPaperReturnBody
      data={VALID_TRIAL_PAUSED}
      isError={false}
      dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
      isSubmitting={false}
      notice=""
      onStop={() => {}}
      onRefresh={() => {}}
      confirmingTrial={true}
      confirmSnapshot={openSnapshot}
      brokerCheckState={{
        status: 'blocked',
        ok: false,
        reason: 'broker_ledger_alignment_required_before_resume',
        alignment_tool: 'tools/live/live_position_align.py',
      }}
      onRetryBrokerCheck={() => {}}
    />,
  )
  assert.ok(htmlAlignErr.includes('tools/live/live_position_align.py'), 'mismatch guidance must cite alignment tool')
})

test('PR #914 r5 F1/F2 sync: status label reflects conflict, not_started_sell_only, and degraded_sell_only', () => {
  const cases: Array<[ExecutionSubmissionState, string]> = [
    [
      { status: 'live_submission_paused', reason: 'live_trial_conflicts_with_formal_mode', durable_pause: false },
      '試單與正式模式衝突',
    ],
    [
      { status: 'live_submission_open', authorization_kind: 'trial', trial_phase: 'not_started_sell_only', reason: 'trial_authorization_not_started' },
      '未到開始日：買停、賣照送',
    ],
    [
      { status: 'live_submission_open', authorization_kind: 'trial', trial_phase: 'degraded_sell_only', reason: 'live_trial_disabled' },
      '降級只賣：試單開關關閉',
    ],
    [
      { status: 'live_submission_open', authorization_kind: 'trial', trial_phase: 'degraded_sell_only', reason: 'trial_authorization_changed_since_resume' },
      '降級只賣：授權已變更尚未重開',
    ],
  ]
  for (const [st, expectedText] of cases) {
    const html = renderToStaticMarkup(
      <ExecutionPaperReturnBody
        data={st}
        isError={false}
        dataUpdatedAt={Date.parse('2027-01-15T01:05:12.000Z')}
        isSubmitting={false}
        notice=""
        onStop={() => {}}
        onRefresh={() => {}}
      />,
    )
    assert.ok(html.includes(expectedText), `expected status label to contain "${expectedText}", got: ${html}`)
  }
})
