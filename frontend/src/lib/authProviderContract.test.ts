import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { MutationObserver, QueryClient } from '@tanstack/react-query'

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

test('logout navigates home in onMutate before POST /auth/logout and clears token/caches in onSettled', () => {
  const logoutMatch = useAuthSource.match(/const logoutMutation = useMutation\(\{([\s\S]*?)\n\s*\}\)/)
  assert.ok(logoutMatch, 'AuthProvider must define logoutMutation')
  const logoutBlock = logoutMatch[1]

  const onMutateMatch = logoutBlock.match(/onMutate:\s*\(\)\s*=>\s*\{([\s\S]*?)\n\s*\},/)
  assert.ok(onMutateMatch, 'logoutMutation must define onMutate')
  const onMutateBody = onMutateMatch[1]
  assert.ok(onMutateBody.includes("navigate('/', { replace: true })"), 'logout onMutate must navigate to / with replace: true')
  assert.ok(!onMutateBody.includes('clearToken()'), 'logout onMutate must not clear token before leaving protected routes')

  const onSettledMatch = logoutBlock.match(/onSettled:\s*\(\)\s*=>\s*\{([\s\S]*?)\n\s*\},/)
  assert.ok(onSettledMatch, 'logoutMutation must define onSettled')
  const onSettledBody = onSettledMatch[1]
  assert.ok(!onSettledBody.includes("navigate('/', { replace: true })"), 'navigate must live in onMutate, not onSettled')
  assert.ok(onSettledBody.includes('clearCachedAuthMe()'), 'logout onSettled must call clearCachedAuthMe()')
  assert.ok(onSettledBody.includes('clearToken()'), 'logout onSettled must call clearToken()')
  assert.ok(onSettledBody.includes("qc.setQueryData(['auth', 'me'], null)"), 'logout onSettled must clear auth/me query data')
  assert.ok(onSettledBody.includes('qc.clear()'), 'logout onSettled must clear QueryClient cache')
})

test('onMutate runs navigation before a 401 logout rejection clears token (expired-JWT boundary)', async () => {
  const events: string[] = []
  const qc = new QueryClient()
  const observer = new MutationObserver<void, Error, void>(qc, {
    mutationFn: async () => {
      events.push('api:logout-401-clearToken')
      throw new Error('401 Unauthorized')
    },
    onMutate: () => {
      events.push('onMutate:navigate:/')
    },
    onSettled: () => {
      events.push('onSettled:clearCacheAndToken')
    },
  })

  await assert.rejects(() => observer.mutate(undefined), /401 Unauthorized/)
  assert.deepEqual(events, [
    'onMutate:navigate:/',
    'api:logout-401-clearToken',
    'onSettled:clearCacheAndToken',
  ])
  qc.clear()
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
