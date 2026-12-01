import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'

// 2026-12-01 Wei：全站小字跟交易室同比例。根字級 17px，小字一律用 rem（text-xs＝12.75px、text-[0.8125rem]），
// 不得再用固定 9–12px（會比其他字小一號，在 17px 根字級下顯得「小不拉幾」）。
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
console.log('readableTypeScaleContract: OK')
