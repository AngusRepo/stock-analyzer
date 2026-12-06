import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { nextFillPageSize, pageKeepingFirstRow, tradeHistoryMinFillHeight } from './tradeHistoryFill'

const rows = (count: number, height: number) => Array.from({ length: count }, () => height)
const fill = (args: { pageSize: number; rowHeights: number[]; availableHeight: number; chromeHeight?: number; growBlockedAt?: number | null }) =>
  nextFillPageSize({ chromeHeight: 0, growBlockedAt: null, ...args })

// 10 列 × 40px＝400px，可用 800px：空出 10 列，加到 20。
assert.deepEqual(fill({ pageSize: 10, rowHeights: rows(10, 40), availableHeight: 800 }), { pageSize: 20, shrank: false })
// 放不下：多 100px，從尾巴減 3 列（120px）才夠。
assert.deepEqual(fill({ pageSize: 20, rowHeights: rows(20, 45), availableHeight: 800 }), { pageSize: 17, shrank: true })
// 表格框線也算：列剛好 800，加 10px 框線就要減一列。
assert.deepEqual(fill({ pageSize: 20, rowHeights: rows(20, 40), chromeHeight: 10, availableHeight: 800 }), { pageSize: 19, shrank: true })
// 不低於 10。
assert.deepEqual(fill({ pageSize: 12, rowHeights: rows(12, 75), availableHeight: 300 }), { pageSize: 10, shrank: true })
// 空間不到一列不動；空出一列就加一列。
assert.deepEqual(fill({ pageSize: 15, rowHeights: rows(15, 40), availableHeight: 635 }), { pageSize: 15, shrank: false })
assert.deepEqual(fill({ pageSize: 15, rowHeights: rows(15, 40), availableHeight: 645 }), { pageSize: 16, shrank: false })
// 最後一頁筆數不足時不加。
assert.deepEqual(fill({ pageSize: 20, rowHeights: rows(4, 40), availableHeight: 800 }), { pageSize: 20, shrank: false })
// 上限 50。
assert.deepEqual(fill({ pageSize: 10, rowHeights: rows(10, 10), availableHeight: 5000 }), { pageSize: 50, shrank: false })
assert.deepEqual(fill({ pageSize: 10, rowHeights: [], availableHeight: 800 }), { pageSize: 10, shrank: false })
// 減過列的高度不再加；高度變了才重新加。
assert.deepEqual(fill({ pageSize: 11, rowHeights: rows(11, 38), availableHeight: 500, growBlockedAt: 500 }), { pageSize: 11, shrank: false })
assert.equal(fill({ pageSize: 11, rowHeights: rows(11, 38), availableHeight: 700, growBlockedAt: 500 }).pageSize > 11, true)

// 前 10 筆矮（30px）、後面高（原因換行，120px），可用 500px：
// 舊寫法會在 11↔13 之間一直跳；現在要在幾步內停下，而且放得下。
{
  const heights = [...rows(10, 30), ...rows(40, 120)]
  let pageSize = 10
  let blocked: number | null = null
  const seen: number[] = []
  for (let step = 0; step < 20; step += 1) {
    const shown = heights.slice(0, pageSize)
    const result = fill({ pageSize, rowHeights: shown, availableHeight: 500, growBlockedAt: blocked })
    if (result.shrank) blocked = 500
    seen.push(result.pageSize)
    if (result.pageSize === pageSize) break
    pageSize = result.pageSize
  }
  assert.ok(seen.length < 6, `page size settles quickly: ${seen.join('→')}`)
  const settled = heights.slice(0, pageSize).reduce((sum, height) => sum + height, 0)
  assert.ok(settled <= 500, `settled rows fit: ${pageSize} rows = ${settled}px`)
}

// 最小高度回饋：box 高度＝max(右欄給的高度, 最小高度)，最小高度又由畫出的列決定。
// 12/01 審查：用全部列平均時，前 10 列矮、後面高（原因換 4 行）會 10↔11 無限迴圈（37 組）。
assert.equal(tradeHistoryMinFillHeight({ rowHeights: [...rows(10, 40), 200], headHeight: 28, chromeHeight: 19 }), 447, 'only the first 10 rows count')
assert.equal(tradeHistoryMinFillHeight({ rowHeights: [], headHeight: 28, chromeHeight: 19 }), undefined)
{
  const settle = (heights: number[], column: number) => {
    let pageSize = 10, blocked: number | null = null, minFill: number | undefined
    for (let pass = 0; pass < 40; pass += 1) {
      const shown = heights.slice(0, pageSize)
      const available = Math.max(column, minFill ?? 0)
      const wanted = tradeHistoryMinFillHeight({ rowHeights: shown, headHeight: 0, chromeHeight: 0 })
      const result = nextFillPageSize({ pageSize, rowHeights: shown, chromeHeight: 0, availableHeight: available, growBlockedAt: blocked })
      if (result.shrank) blocked = available
      const minChanged = wanted !== minFill
      minFill = wanted
      if (result.pageSize === pageSize && !minChanged) return pageSize
      pageSize = result.pageSize
    }
    return null
  }
  const loops: string[] = []
  for (const tall of [64.5, 85.5, 93.5, 110.5, 127.5]) {
    for (let shortCount = 0; shortCount <= 20; shortCount += 1) {
      for (let column = 420; column <= 900; column += 5) {
        const heights = [...rows(shortCount, 42.5), ...rows(50 - shortCount, tall)]
        if (settle(heights, column) == null) loops.push(`tall=${tall} short=${shortCount} column=${column}`)
      }
    }
  }
  assert.deepEqual(loops.slice(0, 5), [], `page size must settle with the min-height feedback (${loops.length} loops)`)
}

assert.equal(pageKeepingFirstRow(1, 10, 23), 1)
assert.equal(pageKeepingFirstRow(3, 10, 23), 1, 'first row 21 is on page 1 at 23 per page')
assert.equal(pageKeepingFirstRow(5, 10, 20), 3, 'first row 41 is on page 3 at 20 per page')

const page = fs.readFileSync(path.resolve(process.cwd(), 'src/pages/BotDashboard.tsx'), 'utf8')
assert.match(page, /<BotSection title="成交明細"[^>]*className="flex flex-col xl:grow"/, 'trade history fills the left column on desktop')
assert.match(page, /nextFillPageSize\(/, 'trade history page size follows the space it has')
assert.match(page, /growBlockedAt:/, 'trade history remembers where it last shrank')
assert.match(page, /tradeHistoryMinFillHeight\(\{ rowHeights/, 'min height comes from the shared helper')
assert.match(page, /growBlockedAt\.current = null; setPage\(currentPage \+ 1\)/, 'paging by hand lets a page of short rows grow again')
assert.match(page, /disabled=\{isPlaceholderData \|\| currentPage <= 1\}/, 'pager waits for the new page before moving again')
// 12/6：市場燈號併進「風險」區塊；風險與進場卡控放右欄最上方（績效比較之上），左欄只剩帳戶→回撤→持倉→成交明細。
const at = (s: string) => { const i = page.indexOf(s); assert.ok(i >= 0, `${s} is on the page`); return i }
const left = ['title="帳戶"', 'title="回撤與預期"', 'title="持倉"', 'title="成交明細"'].map(at)
assert.deepEqual([...left].sort((a, b) => a - b), left, 'left column: account, drawdown, holdings, then trade history')
const right = ['title="風險"', '<MarketRiskLine />', '<PortfolioRiskPanel />', 'title="進場卡控"', 'title="績效比較"', '<TrajectorySection />'].map(at)
assert.deepEqual([...right].sort((a, b) => a - b), right, 'right column: risk (market light, then portfolio limits), entry gate, performance chart, trajectory')
assert.ok(at('title="成交明細"') < at('title="風險"'), 'risk and entry gate open the right column, after the left column ends')
assert.ok(!page.includes('title="市場風險與進場卡控"'), 'the old right-column risk section is gone')

const trajectory = fs.readFileSync(path.resolve(process.cwd(), 'src/components/PitFactorTrajectoryPanel.tsx'), 'utf8')
assert(!/<section className="[^"]*\bh-full\b/.test(trajectory), 'trajectory panel must not stretch to the full column height (blank block + second scrollbar on the trading room)')
console.log('trade history fill contract passed')
