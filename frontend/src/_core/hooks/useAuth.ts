import { useQuery, useMutation, useQueryClient, type QueryObserverResult } from '@tanstack/react-query'
import { useLocation } from 'wouter'
import { authApi } from '@/lib/authApi'
import { AUTH_TOKEN_EVENT, setToken, clearToken, getToken } from '@/lib/apiClient'
import { createContext, createElement, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { clearCachedAuthMe, readCachedAuthMe, writeCachedAuthMe } from '@/lib/authMeCache'

export type AuthValue = {
  user: any
  loading: boolean
  isAuthenticated: boolean
  error: Error | null
  login: () => void
  logout: () => void
  refresh: () => Promise<QueryObserverResult<any, Error>>
}

const AuthContext = createContext<AuthValue | null>(null)

export function AuthProvider({ children }: { children: ReactNode }) {
  const qc = useQueryClient()
  const [, navigate] = useLocation()
  const localBypass = typeof window !== 'undefined' && ['localhost', '127.0.0.1', '::1'].includes(window.location.hostname)
  const [token, setTokenState] = useState<string | null>(() => getToken())

  // If auth code arrives in URL (after Google OAuth redirect), exchange for JWT
  useEffect(() => {
    const hash = new URLSearchParams(window.location.hash.slice(1))
    const code = hash.get('code')
    if (code) {
      // 移除 hash，避免重複 exchange
      window.history.replaceState({}, '', window.location.pathname)
      authApi.exchange(code).then(({ token: exchangedToken }) => {
        setToken(exchangedToken)
        qc.invalidateQueries({ queryKey: ['auth', 'me'] })
      }).catch(() => {
        console.warn('[Auth] Code exchange failed')
      })
    }
  }, [qc])

  useEffect(() => {
    const onTokenChange = (event: Event) => {
      const authenticated = (event as CustomEvent<{ authenticated?: boolean }>).detail?.authenticated === true
      setTokenState(getToken())
      if (authenticated) {
        qc.invalidateQueries({ queryKey: ['auth', 'me'] })
        return
      }
      clearCachedAuthMe()
      qc.setQueryData(['auth', 'me'], null)
      qc.removeQueries({ queryKey: ['auth', 'me'] })
    }

    window.addEventListener(AUTH_TOKEN_EVENT, onTokenChange)
    return () => window.removeEventListener(AUTH_TOKEN_EVENT, onTokenChange)
  }, [qc])

  // Seeded from the last answer for this token (survives full page loads); see authMeCache.
  const cachedMe = useMemo(() => readCachedAuthMe(token), [token])
  const meQuery = useQuery({
    queryKey: ['auth', 'me'],
    queryFn: async () => {
      const requestToken = getToken()
      try {
        const user = await authApi.me()
        writeCachedAuthMe(requestToken, user)
        return user
      } catch (error) {
        clearCachedAuthMe()
        throw error
      }
    },
    enabled: !!token || localBypass,
    retry: false,
    staleTime: 5 * 60 * 1000,
    initialData: cachedMe?.user,
    initialDataUpdatedAt: cachedMe?.updatedAt,
  })

  const logoutMutation = useMutation({
    mutationFn: () => authApi.logout(),
    onMutate: () => {
      navigate('/', { replace: true })
    },
    onSettled: () => {
      clearCachedAuthMe()
      clearToken()
      qc.setQueryData(['auth', 'me'], null)
      qc.clear()
    },
  })

  const login = useCallback(() => { window.location.href = authApi.loginUrl() }, [])
  const logout = useCallback(() => { logoutMutation.mutate() }, [logoutMutation.mutate])
  const refresh = useCallback(() => meQuery.refetch(), [meQuery.refetch])

  const hasSession = !!token || localBypass
  const user = meQuery.data ?? null
  const loading = hasSession && meQuery.isLoading
  const isAuthenticated = hasSession && !!meQuery.data
  const error = meQuery.error

  const value = useMemo<AuthValue>(() => ({
    user,
    loading,
    isAuthenticated,
    error,
    login,
    logout,
    refresh,
  }), [user, loading, isAuthenticated, error, login, logout, refresh])

  return createElement(AuthContext.Provider, { value }, children)
}

export function useAuth(): AuthValue {
  const value = useContext(AuthContext)
  if (!value) throw new Error('useAuth must be used inside <AuthProvider>')
  return value
}
