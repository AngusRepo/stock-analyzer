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
  nextNoticeAfterStateReload,
  type ExecutionSubmissionState,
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
