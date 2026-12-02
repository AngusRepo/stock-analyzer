import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

// 2026-12-01 Wei：全站小字跟交易室同比例。根字級 18px（12/1 由 17px 調大），小字一律用 rem（text-xs＝13.5px、text-[0.8125rem]），
// 不得再用固定 9–12px（會比其他字小一號）。「字體大小不要寫死小字」。
const root = path.resolve(process.cwd(), 'src')
const offenders: string[] = []
const walk = (dir: string) => {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name)
    if (entry.isDirectory()) walk(full)
    else if (/\.(tsx?|css)$/.test(entry.name) && !/\.test\.tsx?$/.test(entry.name)) {
      const source = fs.readFileSync(full, 'utf8')
      // index.css 的可讀字級 scope 選擇器（.text-\[10px\]、[class~="text-[11px]"]）是覆寫規則，不是用法。
      const usage = entry.name.endsWith('.css') ? '' : source
      const hits = usage.match(/text-\[(?:9|9\.5|10|10\.5|11|11\.5|12)px\]/g)
      if (hits) offenders.push(`${path.relative(root, full)} (${hits.length})`)
    }
  }
}
walk(root)
assert.deepEqual(offenders, [], `small fixed-px text found: ${offenders.join(', ')}`)

// index.css：根字級 18px；其他 font-size 一律 rem，跟著根字級縮放（thead、堆疊表格欄名原本寫死 11px／10px）。
const css = fs.readFileSync(path.join(root, 'index.css'), 'utf8')
assert.match(css, /html \{\s*font-size: 18px;/, 'root font size is 18px')
const pxFontSizes = [...css.matchAll(/font-size:\s*[\d.]+px/g)].map((match) => match[0])
assert.deepEqual(pxFontSizes, ['font-size: 18px'], `only the root may set a px font size: ${pxFontSizes.join(', ')}`)
assert.match(css, /\.sv-stockintelli-page thead \{[^}]*font-size: 0\.75rem;/, 'table heads scale with the root (0.75rem floor)')
assert.match(css, /\[data-label\]::before \{[^}]*font-size: 0\.75rem;/, 'stacked-table labels scale with the root (0.75rem floor)')
console.log('readableTypeScaleContract: OK')
