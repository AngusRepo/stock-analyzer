import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'

// 2026-11-28 FE-FOLLOWUPS-REMAINING：全站不准折疊、內捲軸、截字、只放在 title 的資訊。
const src = (rel: string) => fs.readFileSync(path.resolve(process.cwd(), 'src', rel), 'utf8')

test('retired dead NAV research recharts panels stay removed', () => {
  for (const rel of ['components/NavTradingRoom.tsx', 'components/StrategyCandidateComparison.tsx']) {
    assert(!fs.existsSync(path.resolve(process.cwd(), 'src', rel)), `${rel} retired dead recharts component stays removed`)
  }
})

test('identifiers avoid bare 12-char truncation or hover-only titles; long L4 hashes use copyable ShortHashCopy', () => {
  // 2026-12-01: L4DistributionPanel was deleted; the flow page shows the plan identity in full.
  const pipeline = src('pages/PipelinePage.tsx')
  assert(!/slice\(0, ?12\)/.test(pipeline))
  // 2026-12-06 Wei 精簡 #5（HC-F3c）：64 字元長 SHA／plan_id 改採前8…後5縮寫＋一鍵複製（保留完整值於 title/aria-label/clipboard）。
  assert(
    pipeline.includes('<ShortHashCopy value={plan.plan_id} prefix="L4 計畫" />') &&
      pipeline.includes('<ShortHashCopy value={plan.model_checksum} prefix="模型版本" />'),
  )
  assert(pipeline.includes('`批次 ${latestAttempt.run_id}`'))
  assert(!/className="[^"]*\btruncate\b/.test(pipeline), 'flow page must not cut text short')
  assert(!fs.existsSync(path.resolve(process.cwd(), 'src', 'components/StrategyAbLive.tsx')), 'retired dead recharts StrategyAbLive.tsx stays removed')
  const candidate = src('components/CandidateVersionPanel.tsx')
  assert(!candidate.includes('slice(0, 12)'))
  assert(candidate.includes('模型檢查碼 ${String(candidate.checksum)}'))
  const research = src('components/ResearchValidationWorkbench.tsx')
  assert(!research.includes('title={`${t.source.pointer}'))
  assert(research.includes('來源 {t.source.pointer}'))
})

test('SimRoom allocation and header explanations are visible text', () => {
  const room = src('components/simroom/SimRoom.tsx')
  const css = src('components/simroom/simroom.css')
  assert(room.includes('className="alloclegend"'))
  assert(!/<th[^>]*title=/.test(room), 'table header explanations go in .sr-note, not title')
  assert.equal(room.match(/className="sr-note"/g)?.length, 2)
  assert(!/\.allocbar div \{[^}]*white-space: nowrap/.test(css), 'allocation segments must not clip labels')
})

test('SimRoom detail sits under a full-width table; holdings share one column grid', () => {
  const room = src('components/simroom/SimRoom.tsx')
  const css = src('components/simroom/simroom.css')
  // 12/2 Wei：右側明細與下方進場條件長條重複 → 併成表格下方一張明細卡，表格全寬（11/30「右側太長、左側一片空白」也一併解掉）。
  assert(!room.includes('sr-side') && !css.includes('sr-side'), 'no right-hand detail column')
  assert(/\.sr-main \{[^}]*grid-template-columns: minmax\(0, 1fr\);/.test(css), 'table and detail card stack in one column')
  assert(room.includes('className="sr-panel sr-detail') && room.includes('<ConditionGroups row={row} />'), 'conditions live inside the detail card')
  assert(room.includes('const dup = detailDuplicates(row)'), 'a price already written in the conditions is not repeated in the value grid')
  assert(!/\(\?<[!=]/.test(room), 'no regex lookbehind (Safari < 16.4 throws SyntaxError and the whole room fails to render)')
  // 表格自然寬約 1100px：依容器寬先讓關卡換行、再改每檔一塊，不藏欄、不橫捲。
  assert(/\.sr-tbl \{ container-type: inline-size; \}/.test(css) && css.includes('@container (width < 860px)'))
  for (const line of css.split('\n').filter((l) => /\.(sr-detail|dt-|vals|v\b|conds|vgroup)/.test(l))) {
    assert(!/font-size:\s*[\d.]+px/.test(line), `detail card text scales with the root: ${line}`)
  }
  const bot = src('pages/BotDashboard.tsx')
  const positions = bot.slice(bot.indexOf('function PositionsTable('), bot.indexOf('/** 本頁區塊外框'))
  assert.equal(positions.match(/\$\{POSITION_COLS\}/g)?.length, 3, 'column header, each holding and the totals row share one grid')
  assert(!/text-\[[\d.]+px\]/.test(positions), 'holding text sizes scale with the root')
  assert(!positions.includes('overflow-x-auto'), 'holdings never scroll sideways')
})

test('OBS GA candidate policy uses Chinese parameter labels', () => {
  const obs = src('pages/ObservabilityPage.tsx')
  assert(!obs.includes('bull trend='))
  assert(obs.includes('多頭時趨勢追蹤權重'))
  assert(obs.includes('學到的參數：'))
})
