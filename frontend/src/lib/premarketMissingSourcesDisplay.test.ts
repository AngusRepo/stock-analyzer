import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

test('Card #1018 SPEC §G.7: MarketHomePage and BotDashboard surface degraded premarket missing-source badges', () => {
  const home = readFileSync(new URL('../pages/MarketHomePage.tsx', import.meta.url), 'utf8')
  const bot = readFileSync(new URL('../pages/BotDashboard.tsx', import.meta.url), 'utf8')

  assert.match(
    home,
    /risk\?\.premarketStatus\?\.restrictions_halt_label[\s\S]{0,120}<StatusBadge tone="warn">\{risk\.premarketStatus\.restrictions_halt_label\}<\/StatusBadge>/,
    'MarketHomePage must render a warn StatusBadge when premarketStatus.restrictions_halt_label is present',
  )
  assert.match(
    home,
    /risk\?\.premarketStatus\?\.label[\s\S]{0,120}<StatusBadge tone="warn">盤前\{risk\.premarketStatus\.label\}<\/StatusBadge>/,
    'MarketHomePage must render a warn StatusBadge when premarketStatus.label is present',
  )
  assert.match(
    bot,
    /meta\?\.premarket_restrictions_halt_label[\s\S]{0,120}<StatusText tone="warn">\{meta\.premarket_restrictions_halt_label\}<\/StatusText>/,
    'BotDashboard PendingBuyStateBadges must render a warn StatusText when premarket_restrictions_halt_label is present',
  )
  assert.match(
    bot,
    /meta\?\.premarket_missing_label[\s\S]{0,120}<StatusText tone="warn">\{meta\.premarket_missing_label\}<\/StatusText>/,
    'BotDashboard PendingBuyStateBadges must render a warn StatusText when premarket_missing_label is present',
  )
})
