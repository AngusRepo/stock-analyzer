import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

const root = process.cwd()
const read = (...parts: string[]) => fs.readFileSync(path.join(root, ...parts), 'utf8')

test('HC-F2 eliminates recharts, framer-motion, and dead packages from frontend dependencies', () => {
  const pkg = JSON.parse(read('package.json')) as { dependencies?: Record<string, string> }
  const deps = pkg.dependencies ?? {}
  for (const dead of [
    'recharts',
    'framer-motion',
    '@radix-ui/react-context-menu',
    '@types/google.maps',
    'next-themes',
    'zod',
    'react-router-dom',
  ]) {
    assert.equal(deps[dead], undefined, `dead dependency must stay removed: ${dead}`)
  }
  const candlestick = read('src', 'components', 'CandlestickChart.tsx')
  assert.ok(candlestick.includes("from 'lightweight-charts'"), 'CandlestickChart must use lightweight-charts')
  assert.ok(!candlestick.includes("from 'recharts'"), 'CandlestickChart must not import recharts')
})

test('HC-F2 removes unused stockvision-cats PNGs while keeping active BotDashboard cat PNGs', () => {
  for (const keep of ['02_red_market_royal_cat.png', '03_ai_signal_skewer_stall.png']) {
    assert.ok(fs.existsSync(path.join(root, 'public', 'stockvision-cats', keep)), `active cat PNG must remain: ${keep}`)
  }
  for (const dead of [
    '01_bull_market_train.png',
    '04_small_green_observe_first.png',
    '05_stockvision_alert_first_seen.png',
    '06_stockvision_monitoring_normal.png',
  ]) {
    assert.ok(!fs.existsSync(path.join(root, 'public', 'stockvision-cats', dead)), `unused cat PNG must stay removed: ${dead}`)
  }
})

test('HC-F2 defines finalized 3rd-gen flat terminal tokens and removes blanket .sv-stockintelli-page !important overrides', () => {
  const css = read('src', 'index.css')
  assert.match(css, /--bg-0:\s*#090a0d;/i)
  assert.match(css, /--bg-1:\s*#111319;/i)
  assert.match(css, /--bg-2:\s*#161922;/i)
  assert.match(css, /--bg-3:\s*#1d212d;/i)
  assert.match(css, /--up:\s*#ff5a5f;/i)
  assert.match(css, /--down:\s*#22c55e;/i)
  // Wei 12/09 AQ 重選狀態色（B）
  assert.match(css, /--ok:\s*#14e0c0;/i)
  assert.match(css, /--ok-soft:\s*rgba\(20,\s*224,\s*192,\s*0\.20\);/i)
  assert.match(css, /--ok-border:\s*rgba\(20,\s*224,\s*192,\s*0\.50\);/i)
  assert.match(css, /--primary:\s*#3b82f6;/i)
  assert.match(css, /--warn:\s*#ffa51f;/i)
  assert.match(css, /--warn-soft:\s*rgba\(255,\s*165,\s*31,\s*0\.20\);/i)
  assert.match(css, /--warn-border:\s*rgba\(255,\s*165,\s*31,\s*0\.50\);/i)
  assert.match(css, /--fail:\s*#f0509a;/i)
  assert.match(css, /--fail-soft:\s*rgba\(240,\s*80,\s*154,\s*0\.20\);/i)
  assert.match(css, /--fail-border:\s*rgba\(240,\s*80,\s*154,\s*0\.50\);/i)
  assert.ok(!css.includes('.sv-stockintelli-page *,'), 'blanket .sv-stockintelli-page * font override must stay removed')
  assert.ok(!css.includes('.sv-stockintelli-page .bg-card,'), 'blanket .sv-stockintelli-page surface !important override must stay removed')
  assert.ok(!css.includes('.sv-stockintelli-page [class*="rounded-3xl"]'), 'blanket .sv-stockintelli-page border-radius !important override must stay removed')
  assert.ok(!css.includes('.sv-stockintelli-page tbody tr {'), 'legacy floating pill table row override must stay removed')
  assert.match(css, /\.sv-num\s*\{[^}]*font-variant-numeric:\s*tabular-nums;/, '.sv-num must enforce monospace tabular-nums')
})

test('HC-F2 avoids GET Content-Type header, uses wouter Link for in-app links, and stops after-hours BotDashboard polling', () => {
  const apiClient = read('src', 'lib', 'apiClient.ts')
  assert.ok(
    apiClient.includes("body !== undefined ? { 'Content-Type': 'application/json' } : {}"),
    'apiRequest must omit Content-Type on bodyless GET requests',
  )

  const bot = read('src', 'pages', 'BotDashboard.tsx')
  assert.ok(!bot.includes('<a href="/scheduler"'), 'BotDashboard must not use raw <a href="/scheduler">')
  assert.ok(!bot.includes('排程紀錄在'), 'BotDashboard removes the redundant /scheduler footer note (Card #948)')
  assert.ok(bot.includes('mins >= 9 * 60 && mins <= 13 * 60 + 35'), 'isTWMarketOpen must cover 09:00-13:35 TW')
  assert.ok(!bot.includes('refetchInterval: 60000') && !bot.includes('refetchInterval: isTWMarketOpen()'), 'BotDashboard queries must use dynamic refetchInterval functions and stop when market is closed')

  const decisionArch = read('src', 'components', 'workstation', 'DecisionArchitecture.tsx')
  assert.ok(decisionArch.includes('<Link key={item.href} href={item.href}'), 'DecisionArchitecture must use wouter Link')
  assert.ok(!decisionArch.includes('<a key={item.href}'), 'DecisionArchitecture must not use raw <a href>')
})
