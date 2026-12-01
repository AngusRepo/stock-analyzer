import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const home = readFileSync('src/pages/MarketHomePage.tsx', 'utf8')
const flow = readFileSync('src/components/PitFactorTrajectoryPanel.tsx', 'utf8')

test('signed-out home page sends no /recommendations request and shows one sign-in row', () => {
  const page = home.slice(home.indexOf('export default function MarketHomePage()'))
  assert.equal((page.match(/enabled: isAuthenticated,/g) ?? []).length, 2, 'both home prefetches wait for a login')
  assert.ok(page.includes('<HomeSignInRow onLogin={login} />'))
  // The panels that query /recommendations/* mount only for a signed-in user.
  const signedOut = page.indexOf('<HomeSignInRow')
  assert.ok(signedOut > 0 && signedOut < page.indexOf('<RecommendationPanel />') && signedOut < page.indexOf('<GroupFactorTrajectoryPanel />'))
  assert.ok(home.includes('選股推薦名單與產業資金動向需要登入後查看。'))
  assert.ok(flow.includes("queryKey: ['recommendations', 'factor-flow-map', 'groups'"), 'the flow panel still owns its own query; it only mounts signed in')
})
