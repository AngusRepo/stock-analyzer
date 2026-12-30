import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  classifyDelistingAnnouncement,
  DELISTING_FORCED_EXIT_REASON,
  DELISTING_REVOKE_AMBIGUOUS_REASON,
  fetchFinLabDelistingAnnouncements,
  formatDelistingAnnouncedMessage,
  isPastDelistingTerminationDate,
  isTemporaryDelistingBuyBlockCandidate,
  notifyDelistingConfigMalformedOnce,
  notifyDelistingEventOnce,
  notifyDelistingSourceFailureOnce,
  resolvePlannedDelistingSellDate,
  shouldTriggerDelistingAutoSell,
} from './delistingEvents'
import {
  buildChampionTradingConfig,
  DEFAULT_TRADING_CONFIG,
  DELISTING_AUTO_SELL_CONFIG_DEFAULTS,
  invalidateConfigCache,
  isDelistingAutoSellEnabled,
  readDelistingAutoSellConfig,
  resolveDelistingAutoSellConfig,
} from './tradingConfig'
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

test('CR F2 TS: OTC notices that mention a TWSE listing in unknown words are notify-only', () => {
  for (const subject of [
    '公告某公司（股票代號：9999）股票將於臺灣證券交易所上市買賣，自115年12月1日起終止櫃檯買賣。',
    '公告某公司（股票代號：9999）因申請股票上市，自115年12月1日起終止上櫃。',
    '公告某公司（股票代號：9999）因改在集中交易市場買賣，自115年12月1日起終止櫃檯買賣。',
  ]) {
    const row = classifyDelistingAnnouncement({ symbol: '9999', market: 'otc', announcementDate: '2026-11-10', terminationDate: '2026-12-01', subject })
    assert.equal(row.classification, 'ambiguous_notify_only', subject)
  }
})

test('CR F8: a failed delivery is retried instead of being marked as sent', async () => {
  const { env, kvStore } = createMemoryEnv()
  let status = 500
  const send = () => notifyDelistingEventOnce({ ...env }, { symbol: '2314', eventType: 'sold', tradeDate: '2026-11-11', message: 'sold' })
  const original = globalThis.fetch
  globalThis.fetch = (async () => new Response('', { status })) as typeof fetch
  try {
    assert.equal((await send()).sent, false)
    assert.equal(kvStore.size, 0)
    status = 200
    assert.equal((await send()).sent, true)
    assert.equal((await send()).deduped, true)
  } finally { globalThis.fetch = original }
})

test('SA #1: delistingAutoSell.enabled is omitted from DEFAULT_TRADING_CONFIG, defaults to true, and documented in KV manifest', () => {
  assert.equal('delistingAutoSell' in DEFAULT_TRADING_CONFIG, false, 'DEFAULT_TRADING_CONFIG must omit delistingAutoSell to preserve Paper grant identity')
  assert.equal(DELISTING_AUTO_SELL_CONFIG_DEFAULTS.enabled, true)

  const mergedAbsent = buildChampionTradingConfig({})
  assert.equal('delistingAutoSell' in mergedAbsent, false, 'merged config must omit delistingAutoSell when absent in KV')
  assert.equal(isDelistingAutoSellEnabled(mergedAbsent), true)

  const mergedFalse = buildChampionTradingConfig({ delistingAutoSell: { enabled: false } })
  assert.deepEqual(mergedFalse.delistingAutoSell, { enabled: false })
  assert.equal(isDelistingAutoSellEnabled(mergedFalse), false)

  const mergedTrue = buildChampionTradingConfig({ delistingAutoSell: { enabled: true } })
  assert.deepEqual(mergedTrue.delistingAutoSell, { enabled: true })
  assert.equal(isDelistingAutoSellEnabled(mergedTrue), true)

  const malformed = resolveDelistingAutoSellConfig({ enabled: 'false' })
  assert.equal(malformed.values.enabled, false, 'SA #2: malformed toggle must pause auto-sell')
  assert.equal(malformed.source, 'malformed')
  assert.equal(malformed.malformed, true)
  assert.ok(malformed.malformedReason?.includes('boolean'))
  assert.ok(malformed.warnings.some((w) => w.field === 'delistingAutoSell.enabled'))

  const manifest = JSON.parse(readFileSync('../config/kv/manifest.json', 'utf8'))
  const entry = manifest.keys['trading:config'].fields['delistingAutoSell.enabled']
  assert.ok(entry, 'delistingAutoSell.enabled must be documented in config/kv/manifest.json')
  assert.equal(entry.optional, true)
  assert.equal(entry.default, true)
  assert.equal(entry.optuna, false)
})

test('SA #2 (r2): malformed toggle pauses auto-sell and alerts (dedup-after-send); missing field or unreadable config defaults to auto-sell', async () => {
  // 1. Every malformed shape pauses auto-sell and survives buildChampionTradingConfig
  for (const bad of [{ enabled: 'false' }, { enabled: 'true' }, { enabled: 0 }, { enabled: 1 }, { enabled: null }, 'false', false, null, []]) {
    const res = resolveDelistingAutoSellConfig(bad)
    assert.equal(res.values.enabled, false, `malformed ${JSON.stringify(bad)} must disable auto-sell`)
    assert.equal(res.malformed, true)
    assert.equal(res.source, 'malformed')
    assert.ok(res.malformedReason)
    const merged = buildChampionTradingConfig({ delistingAutoSell: bad } as any)
    assert.equal(isDelistingAutoSellEnabled(merged), false)
    assert.equal(resolveDelistingAutoSellConfig(merged.delistingAutoSell).malformed, true)
  }

  // 2. Absent field / empty object defaults to enabled=true without malformed flag
  for (const absent of [undefined, {}]) {
    const res = resolveDelistingAutoSellConfig(absent)
    assert.equal(res.values.enabled, true)
    assert.equal(res.malformed, false)
    assert.equal(res.source, 'default')
    const merged = buildChampionTradingConfig(absent === undefined ? {} : { delistingAutoSell: absent })
    assert.equal('delistingAutoSell' in merged, false)
    assert.equal(isDelistingAutoSellEnabled(merged), true)
  }

  // 3. Unreadable whole trading:config defaults to auto-sell (buys stop, sells proceed)
  const throwingKv: any = { get: async () => { throw new Error('KV timeout') } }
  const missingKv: any = { get: async () => null }
  invalidateConfigCache()
  for (const kv of [throwingKv, missingKv]) {
    const res = await readDelistingAutoSellConfig(kv)
    assert.equal(res.values.enabled, true)
    assert.equal(res.malformed, false)
    assert.equal(res.source, 'default')
  }

  // 4. Same-day malformed alert uses dedup-after-send
  const { env, kvStore } = createMemoryEnv()
  let status = 500
  const send = () => notifyDelistingConfigMalformedOnce({ ...env }, '2026-11-11', 'delistingAutoSell.enabled must be boolean (got string)')
  const original = globalThis.fetch
  globalThis.fetch = (async () => new Response('', { status })) as typeof fetch
  try {
    assert.equal((await send()).sent, false)
    assert.equal(kvStore.size, 0, 'failed delivery must not consume dedup key')
    status = 200
    assert.equal((await send()).sent, true)
    assert.equal(kvStore.size, 1)
    assert.equal((await send()).deduped, true)
  } finally {
    globalThis.fetch = original
    invalidateConfigCache()
  }
})

test('SA #3 (r2): planned sell date skips weekends/holidays and announced message always includes subject and planned sell date', async () => {
  const holidays = new Map<string, string>([['holiday:2026-11-16', '1']])
  const kv: any = { get: async (k: string) => holidays.get(k) ?? null }

  // Tue evening -> Wed
  assert.equal(
    await resolvePlannedDelistingSellDate(kv, { announcementDate: '2026-11-10', terminationDate: '2026-12-21', currentTradeDate: '2026-11-10' }),
    '2026-11-11',
  )
  // Fri evening with Mon holiday -> Tue
  assert.equal(
    await resolvePlannedDelistingSellDate(kv, { announcementDate: '2026-11-13', terminationDate: '2026-12-21', currentTradeDate: '2026-11-13' }),
    '2026-11-17',
  )
  // Premarket on sell day -> today
  assert.equal(
    await resolvePlannedDelistingSellDate(kv, {
      announcementDate: '2026-11-10',
      terminationDate: '2026-12-21',
      currentTradeDate: '2026-11-11',
      nowMs: Date.parse('2026-11-11T08:15:00+08:00'),
    }),
    '2026-11-11',
  )
  // CR r3: a chain that finishes after midnight still carries the prior trade date -> next trading day, not a past day
  assert.equal(
    await resolvePlannedDelistingSellDate(kv, {
      announcementDate: '2026-11-09',
      terminationDate: '2026-12-21',
      currentTradeDate: '2026-11-10',
      nowMs: Date.parse('2026-11-11T00:30:00+08:00'),
    }),
    '2026-11-11',
  )
  // Already past termination -> null
  assert.equal(
    await resolvePlannedDelistingSellDate(kv, {
      announcementDate: '2026-10-01', terminationDate: '2026-11-10', currentTradeDate: '2026-11-10',
      nowMs: Date.parse('2026-11-10T18:15:00+08:00'),
    }),
    null,
  )

  const msgEnabled = formatDelistingAnnouncedMessage({
    symbol: '2314', name: '台揚', announcementDate: '2026-11-10', terminationDate: '2026-12-21',
    subject: '公告台揚（公司代號：2314）終止上市日期。', plannedSellDate: '2026-11-11', autoSellEnabled: true,
  })
  assert.match(msgEnabled, /預計賣出日 2026-11-11/)
  assert.match(msgEnabled, /主旨：公告台揚（公司代號：2314）終止上市日期。/)
  assert.match(msgEnabled, /全數自動賣出/)

  const msgMalformed = formatDelistingAnnouncedMessage({
    symbol: '2314', name: '台揚', announcementDate: '2026-11-10', terminationDate: '2026-12-21',
    subject: '公告台揚（公司代號：2314）終止上市日期。', plannedSellDate: '2026-11-11', autoSellEnabled: false, configMalformed: true,
  })
  assert.match(msgMalformed, /自動賣開關格式異常/)
  assert.match(msgMalformed, /預計賣出日 暫停/)
  assert.doesNotMatch(msgMalformed, /全數自動賣出/)
})

test('SA #2/#3 helpers: termination cutoff stops auto-sell and undecided OTC notices qualify for temporary buy-block', () => {
  const rec = { announcementDate: '2026-11-10', terminationDate: '2026-12-21' }
  assert.equal(shouldTriggerDelistingAutoSell(rec, '2026-11-10'), false)
  assert.equal(shouldTriggerDelistingAutoSell(rec, '2026-11-11'), true)
  assert.equal(shouldTriggerDelistingAutoSell(rec, '2026-12-21'), true)
  assert.equal(shouldTriggerDelistingAutoSell(rec, '2026-12-22'), false)
  assert.equal(isPastDelistingTerminationDate(rec, '2026-12-21'), false)
  assert.equal(isPastDelistingTerminationDate(rec, '2026-12-22'), true)

  const otcPending = classifyDelistingAnnouncement({
    symbol: '6488', market: 'otc', announcementDate: '2026-11-10', terminationDate: '2026-12-21',
    subject: '公告環球晶圓（股票代號：6488）自115年12月21日起終止櫃檯買賣。',
    classification: 'ambiguous_notify_only', classification_reason: 'otc_transfer_registry_unavailable',
  })
  assert.equal(isTemporaryDelistingBuyBlockCandidate(otcPending), true)

  const listedOmnibus = classifyDelistingAnnouncement({
    symbol: '910482', market: 'sii', announcementDate: '2026-11-10', terminationDate: '2026-12-10',
    subject: '聖馬丁（證券代號：910482）併案繼續列為變更交易方法有價證券、恒大（證券代號：910708）並自115年12月10日終止上市。',
  })
  assert.equal(isTemporaryDelistingBuyBlockCandidate(listedOmnibus), false)
})

test('SA 12/29 (2-case rule): delisting+revoke classification marks all revoke-word co-occurrences ambiguous (keep buy-block, pause auto-sell, never auto-unblock)', () => {
  // Exact shared sentence list mirrored verbatim in ml-controller/tests/test_finlab_delisting_source.py.
  const cases: readonly (readonly [string, 'confirmed_delisting' | 'ambiguous_notify_only', string])[] = [
    // Case 2: delisting wording without any revoke word -> confirmed_delisting
    ['某公司（公司代號：9999）經停止買賣，終止上市有價證券。', 'confirmed_delisting', 'confirmed_delisting_subject'],
    ['某某（公司代號：9999）終止上市暨停止公開發行日期。', 'confirmed_delisting', 'confirmed_delisting_subject'],
    ['某某（公司代號：9999）上櫃有價證券終止櫃檯買賣暨停止公開發行日期。', 'confirmed_delisting', 'confirmed_delisting_subject'],
    // Case 1: delisting wording + any revoke word -> subject_delisting_revoke_ambiguous (r3 / former Stage 2)
    ['某公司（公司代號：9999）撤銷原公告終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某公司（公司代號：9999）暫緩終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告撤銷某某股份有限公司（公司代號：9999）普通股終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['撤銷本公司115年11月1日公告之某某（公司代號：9999）終止上市案。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）終止上市乙案，業經撤銷。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    // Former Rule 4 allowlist sentences (deleted per SA 12/29) -> Case 1
    ['某公司（公司代號：9999）撤銷公開發行並終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）撤銷公開發行並終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）經主管機關撤銷公司登記，終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）終止上市暨公開發行一併撤銷。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    // CR r4 5 sentences -> Case 1
    ['取消融資融券交易暨終止上市', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['經法院撤銷重整裁定終止上市', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市案，經股東臨時會決議取消。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）撤銷股東會決議之終止上市案。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市案，因重整裁定確定而撤銷。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    // self-996-fix.patch 9 sentences -> ALL Case 1 under SA 12/29 2-case rule
    ['公告某某（公司代號：9999）取消融資融券交易暨終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某甲（公司代號：8888）撤銷變更交易方法、某某（公司代號：9999）終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市、某甲（公司代號：8888）處置措施取消。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）經法院撤銷重整裁定終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市，原訂股東臨時會取消。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）撤回終止上市申請。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）申請終止上市案，業經撤回。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市處分撤銷確定。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）廢止終止上市公告。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    // CR r5 reviewer adversarial sentences -> ALL Case 1
    ['公告取消融資融券交易之某某（公司代號：9999）普通股終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告經法院撤銷重整裁定之某某（公司代號：9999）普通股終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告取消現金增資某某（公司代號：9999）普通股終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告不予暫緩終止上市，某某（公司代號：9999）自115年12月21日起終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）申請撤銷終止上市處分，業經駁回，仍自115年12月21日起終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）不得撤回終止上市申請。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告撤銷某甲（公司代號：8888）終止上市，某某（公司代號：9999）終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）原核准終止上市暨公開發行一併撤銷，繼續上市買賣。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['某某（公司代號：9999）撤銷公開發行並終止上市案，業經股東會否決。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市公告取消後重行審核。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    // Isolated 1-per-word mutation coverage for all 12 revoke words
    ['公告某某（公司代號：9999）終止上市並撤銷相關登記。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市案因故撤回部分文件。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）經廢止營業許可並終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市，同步取消信用交易資格。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市作業暫緩辦理。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市處分經法院裁定停止執行。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）股票註銷並終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）原終止上市通知作廢。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）免予終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）不予終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市日期延後。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）終止上市申請經主管機關駁回。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    // Whitespace & fullwidth-space stripping inside revoke words
    ['公告某某（公司代號：9999）撤 銷原公告終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）撤\u3000銷原公告終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）停 止\u3000執 行終止上市處分。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
    ['公告某某（公司代號：9999）不\u3000予終止上市。', 'ambiguous_notify_only', DELISTING_REVOKE_AMBIGUOUS_REASON],
  ]

  for (const [subject, expectedClass, expectedReason] of cases) {
    for (const market of ['sii', 'otc'] as const) {
      const row = classifyDelistingAnnouncement({
        symbol: '9999',
        market,
        announcementDate: '2026-11-10',
        terminationDate: '2026-12-21',
        subject,
      })
      assert.equal(row.classification, expectedClass, `${market}: ${subject}`)
      assert.equal(row.classificationReason, expectedReason, `${market}: ${subject}`)
      if (expectedReason === DELISTING_REVOKE_AMBIGUOUS_REASON) {
        assert.equal(isTemporaryDelistingBuyBlockCandidate(row), true, `Case 1 must buy-block on ${market}: ${subject}`)
      }
    }
  }
})

test('SA 12/29: notifyDelistingEventOnce error log omits stock ticker symbol', async (t) => {
  const warnings: string[] = []
  t.mock.method(console, 'warn', (...args: unknown[]) => {
    warnings.push(args.map((a) => String(a)).join(' '))
  })
  const throwingEnv: any = {
    KV: { get: async () => { throw new Error('kv_boom') } },
    DB: {},
  }
  const res = await notifyDelistingEventOnce(throwingEnv, {
    symbol: '9999',
    eventType: 'announced',
    tradeDate: '2026-11-10',
    message: 'test',
  })
  assert.deepEqual(res, { sent: false, deduped: false })
  assert.equal(warnings.length, 1)
  assert.equal(warnings[0].includes('9999'), false, `error log must not contain ticker symbol: ${warnings[0]}`)
})

test('CR r6 必修 1: revoke wording wins over missing/invalid terminationDate, rename wording, and transfer wording (keeping OTC registry & omnibus exceptions)', () => {
  const revokeCases: Array<{
    name: string
    subject: string
    terminationDate: string | null
    expectedTerm: string | null
  }> = [
    {
      name: 'normal terminationDate',
      subject: '公告撤銷台揚（公司代號：2314）終止上市。',
      terminationDate: '2026-12-21',
      expectedTerm: '2026-12-21',
    },
    {
      name: 'missing terminationDate',
      subject: '公告撤銷台揚（公司代號：2314）終止上市。',
      terminationDate: null,
      expectedTerm: null,
    },
    {
      name: 'terminationDate earlier than announcementDate',
      subject: '公告撤銷台揚（公司代號：2314）終止上市。',
      terminationDate: '2026-11-08',
      expectedTerm: null,
    },
    {
      name: 'revoke + rename wording',
      subject: '公告撤銷台揚（公司代號：2314）更名暨終止上市。',
      terminationDate: '2026-12-21',
      expectedTerm: '2026-12-21',
    },
    {
      name: 'revoke + transfer wording',
      subject: '公告撤銷台揚（公司代號：2314）上市轉上櫃及終止上市案。',
      terminationDate: '2026-12-21',
      expectedTerm: '2026-12-21',
    },
  ]

  for (const tc of revokeCases) {
    for (const market of ['sii', 'otc'] as const) {
      const res = classifyDelistingAnnouncement({
        symbol: '2314',
        market,
        announcementDate: '2026-11-10',
        terminationDate: tc.terminationDate,
        subject: tc.subject,
      })
      assert.equal(res.classification, 'ambiguous_notify_only', `${tc.name} (${market})`)
      assert.equal(res.classificationReason, DELISTING_REVOKE_AMBIGUOUS_REASON, `${tc.name} (${market})`)
      assert.equal(res.terminationDate, tc.expectedTerm, `${tc.name} (${market}) terminationDate`)
      assert.equal(isTemporaryDelistingBuyBlockCandidate(res), true, `${tc.name} (${market}) must buy-block`)
    }
  }

  // Exception 1: confirmed OTC -> TWSE transfer registry still wins
  const otcTransfer = classifyDelistingAnnouncement(
    {
      symbol: '6488',
      market: 'otc',
      announcementDate: '2026-11-10',
      terminationDate: '2026-12-21',
      subject: '公告撤銷環球晶圓（股票代號：6488）原終止櫃檯買賣作業。',
    },
    new Map([['6488', ['2026-12-21']]]),
  )
  assert.equal(otcTransfer.classification, 'excluded_transfer')
  assert.equal(otcTransfer.classificationReason, 'otc_to_twse_transfer_registry')

  // Exception 2: omnibus notice where another symbol is delisting/revoked
  const omnibus = classifyDelistingAnnouncement({
    symbol: '2314',
    market: 'sii',
    announcementDate: '2026-11-10',
    terminationDate: '2026-12-21',
    subject: '公告甲公司（公司代號：2314）變更交易方法；另撤銷乙公司（公司代號：5678）終止上市。',
  })
  assert.equal(omnibus.classification, 'ambiguous_notify_only')
  assert.equal(omnibus.classificationReason, 'omnibus_notice_symbol_clause_not_delisting')
})
