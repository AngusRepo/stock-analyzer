const routeModules = {
  marketHome: () => import('@/pages/MarketHomePage'),
  unauthorized: () => import('@/pages/Unauthorized'),
  bot: () => import('@/pages/BotDashboard'),
  pipeline: () => import('@/pages/PipelinePage'),
  scheduler: () => import('@/pages/SchedulerPage'),
  modelPool: () => import('@/pages/ModelPoolPage'),
  notFound: () => import('@/pages/NotFound'),
  dataQuality: () => import('@/pages/DataQualityPage'),
  observability: () => import('@/pages/ObservabilityPage'),
  todo: () => import('@/pages/TodoBoardPage'),
} as const

export const loadMarketHomePage = routeModules.marketHome
export const loadUnauthorized = routeModules.unauthorized
export const loadBotDashboard = routeModules.bot
export const loadPipelinePage = routeModules.pipeline
export const loadSchedulerPage = routeModules.scheduler
export const loadModelPoolPage = routeModules.modelPool
export const loadNotFound = routeModules.notFound
export const loadDataQualityPage = routeModules.dataQuality
export const loadObservabilityPage = routeModules.observability
export const loadTodoBoardPage = routeModules.todo

function loaderForHref(href: string): (() => Promise<unknown>) | undefined {
  if (href === '/' || href.startsWith('/stock/') || href.startsWith('/report/')) return routeModules.marketHome
  if (href === '/unauthorized') return routeModules.unauthorized
  if (href === '/bot') return routeModules.bot
  // /strategy-lab 已併入 /pipeline（轉址），預載同一個模組。
  if (href === '/pipeline' || href === '/strategy-lab') return routeModules.pipeline
  if (href === '/scheduler') return routeModules.scheduler
  if (href === '/model-pool') return routeModules.modelPool
  if (href === '/data-quality') return routeModules.dataQuality
  if (href === '/obs') return routeModules.observability
  if (href === '/todo') return routeModules.todo
  return undefined
}

export function preloadRouteModule(href: string) {
  const loader = loaderForHref(href)
  if (loader) void loader().catch(() => undefined)
}
