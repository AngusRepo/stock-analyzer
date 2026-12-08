import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const useAuthSource = readFileSync(new URL('../_core/hooks/useAuth.ts', import.meta.url), 'utf8')
const appSource = readFileSync(new URL('../App.tsx', import.meta.url), 'utf8')

test('AuthProvider holds token in React state subscribed to AUTH_TOKEN_EVENT and drives enabled from state', () => {
  assert.match(useAuthSource, /\bcreateContext\b/, 'useAuth.ts must create an AuthContext')
  assert.match(useAuthSource, /\buseState<string \| null>\(\(\) => getToken\(\)\)/, 'AuthProvider must hold token in React state')
  assert.match(useAuthSource, /window\.addEventListener\(AUTH_TOKEN_EVENT,/, 'AuthProvider must subscribe to AUTH_TOKEN_EVENT')
  assert.match(useAuthSource, /enabled:\s*!!token \|\| localBypass/, '/auth/me query must depend on state token, not getToken()')
  assert.doesNotMatch(useAuthSource, /enabled:\s*!!getToken\(\)/, '/auth/me query must not read module getToken() directly in enabled')
})

test('readCachedAuthMe(token) is memoized by token inside AuthProvider', () => {
  assert.match(useAuthSource, /useMemo\(\(\) => readCachedAuthMe\(token\),\s*\[token\]\)/, 'session cache must only be read when token changes')
})

test('OAuth code exchange lives only in AuthProvider and useAuth throws outside provider', () => {
  const providerStart = useAuthSource.indexOf('export function AuthProvider')
  const hookStart = useAuthSource.indexOf('export function useAuth')
  assert.ok(providerStart >= 0 && hookStart > providerStart, 'AuthProvider and useAuth must both be exported')
  const providerBody = useAuthSource.slice(providerStart, hookStart)
  const hookBody = useAuthSource.slice(hookStart)

  assert.equal((providerBody.match(/authApi\.exchange\(/g) ?? []).length, 1, 'OAuth code exchange must run in exactly one effect inside AuthProvider')
  assert.doesNotMatch(hookBody, /authApi\.exchange\(/, 'useAuth() itself must not contain OAuth exchange logic')
  assert.match(hookBody, /useContext\(AuthContext\)/, 'useAuth() must read from AuthContext')
  assert.match(hookBody, /throw new Error\('useAuth must be used inside <AuthProvider>'\)/, 'useAuth() must throw outside <AuthProvider>')
})

test('logout onSettled navigates home with replace before clearing token and caches', () => {
  const onSettledMatch = useAuthSource.match(/onSettled:\s*\(\)\s*=>\s*\{([\s\S]*?)\n\s*\},/)
  assert.ok(onSettledMatch, 'logoutMutation must define onSettled')
  const onSettledBody = onSettledMatch[1]
  const navigatePos = onSettledBody.indexOf("navigate('/', { replace: true })")
  const clearTokenPos = onSettledBody.indexOf('clearToken()')
  assert.ok(navigatePos >= 0, 'logout onSettled must navigate to / with replace: true')
  assert.ok(clearTokenPos >= 0, 'logout onSettled must call clearToken()')
  assert.ok(navigatePos < clearTokenPos, 'navigate(\'/\', { replace: true }) must run before clearToken()')
})

test('App.tsx wraps <Switch> inside <AuthProvider>', () => {
  const openProvider = appSource.indexOf('<AuthProvider>')
  const closeProvider = appSource.indexOf('</AuthProvider>')
  const openSwitch = appSource.indexOf('<Switch>')
  const closeSwitch = appSource.indexOf('</Switch>')
  const usesCreateElement = /createElement\(AuthProvider\b/.test(appSource)

  assert.ok(
    usesCreateElement || (openProvider >= 0 && closeProvider > openProvider && openSwitch > openProvider && closeSwitch < closeProvider),
    'App.tsx must wrap <Switch> inside <AuthProvider>',
  )
})
