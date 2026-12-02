import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

// 2026-12-02 Wei 核准：交易室 KPI 列「報價」旁加 加權／櫃買／台指期 三格。
// 三種 view 都要有；漲紅跌綠走 sr-up／sr-down；過期 90 秒淡化標「舊」；新樣式字級只用 rem（不寫死 px、不用 inline fontSize）。
const root = path.resolve(process.cwd(), 'src')
const read = (...parts: string[]) => fs.readFileSync(path.join(root, ...parts), 'utf8')
const simroom = read('components', 'simroom', 'SimRoom.tsx')
const css = read('components', 'simroom', 'simroom.css')
const dashboard = read('pages', 'BotDashboard.tsx')

const strips = simroom.slice(simroom.indexOf('const kpiStrip ='), simroom.indexOf('let table: ReactNode'))
assert.equal((strips.match(/\{marketKpis\}/g) ?? []).length, 3, 'premarket, intraday and postmarket strips all render the market tickers')
assert.match(strips, /報價 <b>\{formatQuoteAge\(quoteAgeSec\)\}<\/b>[\s\S]{0,200}\n\s*\{marketKpis\}/, 'intraday tickers sit right after the 報價 cell')

const component = simroom.slice(simroom.indexOf('function MarketTickers'), simroom.indexOf('/** 價格梯'))
assert.ok(component.includes("'sr-up'") && component.includes("'sr-down'"), 'tickers use the site up/down classes')
assert.ok(component.includes('priceArrow(cell.change)'), 'tickers pair color with ▲／▼')
assert.ok(component.includes('cell.stale') && component.includes('舊'), 'stale tickers are marked 舊')
assert.ok(component.includes("'—'") && component.includes('title={cell.title}'), 'missing data shows — with an explanatory title')
assert.doesNotMatch(component, /fontSize|style=\{\{/, 'no inline font size or inline style in the ticker cells')

const mktRules = css.split('\n').filter((line) => line.includes('.sr-kpi.mkt'))
assert.ok(mktRules.length >= 2, 'ticker CSS rules exist')
for (const line of mktRules) assert.doesNotMatch(line, /font-size:\s*[\d.]+px/, `ticker font size must be rem: ${line}`)

assert.match(dashboard, /market=\{liveQuotes\?\.market \?\? null\}/, 'BotDashboard passes the display-quotes market (null when absent)')
assert.match(dashboard, /nowMs=\{displayNow\}/, 'staleness uses the same clock as the row quotes')
console.log('simroomMarketTickerContract: OK')
