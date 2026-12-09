import type { QueryClient, QueryKey } from '@tanstack/react-query'
import {
  dataQualityApi,
  deployGateApi,
  marketApi,
  observabilityApi,
  paperApi,
  recommendationsApi,
  schedulerApi,
  systemApi,
} from '@/lib/api'
import { splitRecommendationLanes } from '@/lib/recommendationLanes'
export { defaultQueryOptions } from '@/lib/queryDefaults'

export const queryTtl = {
  realtime: 30_000,
  intraday: 60_000,
  dashboard: 5 * 60_000,
  dailyDecision: 30 * 60_000,
  reference: 60 * 60_000,
} as const

export function twToday(): string {
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

export const recommendationDailyKey = (date = twToday()) =>
  ['recommendations', 'daily', date, 'card-view-v2'] as const

export function selectRecommendationLanes<T extends Record<string, any>>(payload: any) {
  return {
    payload,
    ...splitRecommendationLanes<T>(payload),
  }
}

type PrefetchSpec = {
  queryKey: QueryKey
  queryFn: () => Promise<unknown>
  staleTime?: number
}

function prefetchMany(queryClient: QueryClient, specs: PrefetchSpec[]) {
  for (const spec of specs) {
    void queryClient.prefetchQuery({
      queryKey: spec.queryKey,
      queryFn: spec.queryFn,
      staleTime: spec.staleTime,
    })
  }
}

export function prefetchWorkstationRoute(
  queryClient: QueryClient,
  href: string,
  opts: { isAuthenticated?: boolean; isAdmin?: boolean } = {},
) {
  const date = twToday()

  if (href === '/' || href.startsWith('/stock/')) {
    const specs: PrefetchSpec[] = [
      { queryKey: ['market', 'indices'], queryFn: marketApi.indices, staleTime: queryTtl.dashboard },
    ]
    if (opts.isAuthenticated) {
      specs.push({ queryKey: recommendationDailyKey(date), queryFn: () => recommendationsApi.daily(undefined, { view: 'card' }), staleTime: queryTtl.dailyDecision })
    }
    prefetchMany(queryClient, specs)
    return
  }

  if (href === '/bot' && opts.isAuthenticated) {
    prefetchMany(queryClient, [
      { queryKey: ['paper', 'account'], queryFn: paperApi.account, staleTime: queryTtl.intraday },
      { queryKey: ['paper', 'pending-buys'], queryFn: paperApi.pendingBuys, staleTime: queryTtl.dashboard },
      { queryKey: recommendationDailyKey(date), queryFn: () => recommendationsApi.daily(undefined, { view: 'card' }), staleTime: queryTtl.dailyDecision },
    ])
    return
  }

  if (href === '/obs' && opts.isAdmin) {
    prefetchMany(queryClient, [
      { queryKey: ['obs', 'scheduler'], queryFn: schedulerApi.status, staleTime: queryTtl.realtime },
      { queryKey: ['obs', 'data-quality'], queryFn: () => dataQualityApi.status(undefined, { reuseRecent: true }), staleTime: queryTtl.realtime },
      { queryKey: ['obs', 'deploy-gate'], queryFn: () => deployGateApi.predeploy({ reuseRecent: true }), staleTime: queryTtl.realtime },
      { queryKey: ['obs', 'events'], queryFn: () => observabilityApi.events({ reuseRecent: true }), staleTime: queryTtl.realtime },
      { queryKey: ['obs', 'system'], queryFn: systemApi.status, staleTime: queryTtl.realtime },
    ])
  }
}
