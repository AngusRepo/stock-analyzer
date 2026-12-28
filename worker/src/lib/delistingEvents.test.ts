import assert from 'node:assert/strict'
import test from 'node:test'
import {
  classifyDelistingAnnouncement,
  DELISTING_FORCED_EXIT_REASON,
  fetchFinLabDelistingAnnouncements,
  notifyDelistingEventOnce,
  notifyDelistingSourceFailureOnce,
  shouldTriggerDelistingAutoSell,
} from './delistingEvents'
import { withPaperExecutionScope } from './paperExecutionScope'

function createMemoryEnv() {
  const kvStore = new Map<string, string>()
  const opsLogs: Array<{ sql: string; args: unknown[] }> = []
  const env: any = {
    DISCORD_WEBHOOK_URL: 'https://discord.invalid/webhook',
    KV: {
      get: async (key: string) => kvStore.get(key) ?? null,
      put: async (key: string, value: string) => { kvStore.set(key, value) },
    },
    DB: {
      prepare: (sql: string) => ({
        bind: (...args: unknown[]) => ({
          run: async () => { opsLogs.push({ sql, args }); return { success: true, meta: { changes: 1 } } },
        }),
      }),
    },
  }
  return { env, kvStore, opsLogs }
}

test('B.1/B.2 TS classifier confirms true delistings and excludes transfers, renames, ticker changes, and omnibus noise', () => {
  const confirmed = classifyDelistingAnnouncement({
    symbol: '2314',
    market: 'sii',
    announcementDate: '2026-11-10',
    terminationDate: '2026-12-21',
    subject: '台揚科技股份有限公司（公司代號：2314）上市有價證券終止上市日期。',
  })
  assert.equal(confirmed.classification, 'confirmed_delisting')
  assert.equal(confirmed.market, 'LISTED')

  const confirmedTruncatedOtc = classifyDelistingAnnouncement({
    symbol: '8183',
    market: 'otc',
    announcementDate: '2026-09-03',
    terminationDate: '2026-10-01',
    subject: '公告台灣精星科技股份有限公司上櫃之有價證券(股票代號：8183，以下簡稱精星公司)自115年9月23日起停止櫃檯買賣，並自115年10月1日...',
  })
  assert.equal(confirmedTruncatedOtc.classification, 'confirmed_delisting')
  assert.equal(confirmedTruncatedOtc.market, 'OTC')

  const otcTransfer = classifyDelistingAnnouncement({
    symbol: '6488',
    market: 'otc',
    announcementDate: '2026-11-01',
    terminationDate: '2026-12-01',
    subject: '公告某公司（股票代號：6488）因上櫃轉上市，自115年12月1日起終止櫃檯買賣。',
  })
  assert.equal(otcTransfer.classification, 'excluded_transfer')

  const otcTransferViaMap = classifyDelistingAnnouncement(
    {
      symbol: '6488',
      market: 'otc',
      announcementDate: '2026-11-10',
      terminationDate: '2026-12-01',
      subject: '公告環球晶圓（股票代號：6488）自115年12月1日起終止櫃檯買賣。',
    },
    new Map([['6488', ['2026-12-01']]]),
  )
  assert.equal(otcTransferViaMap.classification, 'excluded_transfer')

  const twseToOtc = classifyDelistingAnnouncement({
    symbol: '3001',
    market: 'sii',
    announcementDate: '2026-11-01',
    terminationDate: '2026-12-01',
    subject: '公告某公司（公司代號：3001）因上市轉上櫃，自115年11月1日起終止上市。',
  })
  assert.equal(twseToOtc.classification, 'excluded_transfer')

  const holdingCoSwap = classifyDelistingAnnouncement({
    symbol: '5371',
    market: 'otc',
    announcementDate: '2026-08-28',
    terminationDate: '2026-09-03',
    subject: '公告中光電投資控股股份有限公司(證券代號：3718)普通股股票於115年9月3日開始在證券商營業處所買賣並自同日起得為融資融券交易，暨中強光電股份有限公司(證券代號：5371)有價證券自同日起終止在證券商營業處所買賣。',
  })
  assert.equal(holdingCoSwap.classification, 'excluded_rename_or_ticker_change')

  const rename = classifyDelistingAnnouncement({
    symbol: '2330',
    market: 'sii',
    announcementDate: '2026-08-01',
    terminationDate: '2026-09-01',
    subject: '公告某公司（公司代號：2330）更名換發新股票上市買賣，舊股票終止上市。',
  })
  assert.equal(rename.classification, 'excluded_rename_or_ticker_change')

  const omnibus = '聖馬丁國際控股有限公司參與發行之臺灣存託憑證（證券代號：910482）併案繼續列為變更交易方法有價證券、恒大健康產業集團有限公司參與發行之臺灣存託憑證（證券代號：910708）併案繼續列為變更交易方法有價證券並自108年6月10日終止上市、暨神州數碼控股有限公司參與發行之臺灣存託憑證(證券代號：910861)恢復普通交易方法事宜。'
  assert.equal(
    classifyDelistingAnnouncement({
      symbol: '910482', market: 'sii', announcementDate: '2019-05-02', terminationDate: '2019-06-10', subject: omnibus,
    }).classification,
    'ambiguous_notify_only',
  )
  assert.equal(
    classifyDelistingAnnouncement({
      symbol: '910708', market: 'sii', announcementDate: '2019-05-02', terminationDate: '2019-06-10', subject: omnibus,
    }).classification,
    'confirmed_delisting',
  )
})

test('B.4 shouldTriggerDelistingAutoSell only triggers strictly after announcementDate', () => {
  assert.equal(DELISTING_FORCED_EXIT_REASON, 'delisting_forced_exit')
  assert.equal(shouldTriggerDelistingAutoSell({ announcementDate: '2026-11-10' }, '2026-11-09'), false)
  assert.equal(shouldTriggerDelistingAutoSell({ announcementDate: '2026-11-10' }, '2026-11-10'), false)
  assert.equal(shouldTriggerDelistingAutoSell({ announcementDate: '2026-11-10' }, '2026-11-11'), true)
  assert.equal(shouldTriggerDelistingAutoSell({ announcementDate: '2026-11-10' }, '2026-12-21'), true)
  assert.equal(shouldTriggerDelistingAutoSell(null, '2026-11-11'), false)
})

test('B.1/B.6 fetchFinLabDelistingAnnouncements fails closed on HTTP error or invalid schema', async () => {
  await assert.rejects(
    fetchFinLabDelistingAnnouncements({
      controllerUrl: 'https://controller.invalid',
      fetcher: async () => new Response('upstream error', { status: 502 }),
    }),
    /delisting_source_http_502/,
  )
  await assert.rejects(
    fetchFinLabDelistingAnnouncements({
      controllerUrl: 'https://controller.invalid',
      fetcher: async () => new Response('{"bad":true}', { status: 200 }),
    }),
    /delisting_source_invalid_schema/,
  )
})

test('B.5/B.6 notifications dedup per (symbol, event_type, twDate) and per source-failure day', async () => {
  const { env } = createMemoryEnv()
  const { notifications } = await withPaperExecutionScope({
    accountId: 1,
    nowMs: Date.parse('2026-11-11T09:01:00+08:00'),
    environment: env,
    databases: { ops: env.DB, paper: env.DB, market: env.DB, core: env.DB, execution: env.DB },
    fetchFrozen: async () => new Response('ok', { status: 200 }),
  } as any, async () => {
    const r1 = await notifyDelistingEventOnce(env, {
      symbol: '2314', eventType: 'unsellable', tradeDate: '2026-11-11', message: '2314 跌停鎖死賣不掉',
    })
    const r2 = await notifyDelistingEventOnce(env, {
      symbol: '2314', eventType: 'unsellable', tradeDate: '2026-11-11', message: '2314 跌停鎖死賣不掉',
    })
    const r3 = await notifyDelistingEventOnce(env, {
      symbol: '2314', eventType: 'sold', tradeDate: '2026-11-11', message: '2314 已自動賣出',
    })
    const r4 = await notifyDelistingEventOnce(env, {
      symbol: '2314', eventType: 'unsellable', tradeDate: '2026-11-12', message: '2314 次日仍賣不掉',
    })
    assert.deepEqual([r1.sent, r1.deduped], [true, false])
    assert.deepEqual([r2.sent, r2.deduped], [false, true])
    assert.deepEqual([r3.sent, r3.deduped], [true, false])
    assert.deepEqual([r4.sent, r4.deduped], [true, false])

    const s1 = await notifyDelistingSourceFailureOnce(env, '2026-11-11', 'http_502')
    const s2 = await notifyDelistingSourceFailureOnce(env, '2026-11-11', 'http_502')
    assert.deepEqual([s1.sent, s1.deduped], [true, false])
    assert.deepEqual([s2.sent, s2.deduped], [false, true])
  })
  assert.equal(notifications.length, 4)
})
