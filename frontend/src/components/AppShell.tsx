import { useEffect, useState, type ReactNode } from 'react'
import { useLocation } from 'wouter'
import { useQueryClient } from '@tanstack/react-query'
import {
  Activity,
  Bot,
  Boxes,
  ChevronRight,
  GitBranch,
  LayoutDashboard,
  LogIn,
  LogOut,
  Menu,
  type LucideIcon,
} from 'lucide-react'
import { Sheet, SheetContent } from '@/components/ui/sheet'
import { isPrimaryAdminUser } from '@/lib/adminAccess'
import { useAuth } from '@/_core/hooks/useAuth'
import { prefetchWorkstationRoute } from '@/lib/queryPolicy'
import { preloadRouteModule } from '@/lib/routeModules'
import { isMaintenanceWriteFreezeActive, WRITE_FREEZE_EVENT } from '@/lib/writeFreezeState'

type NavItem = {
  label: string
  icon: LucideIcon
  href: string
  adminOnly?: boolean
}

const NAV_ITEMS: NavItem[] = [
  { label: '首頁', icon: LayoutDashboard, href: '/' },
  { label: '模擬交易室', icon: Bot, href: '/bot', adminOnly: true },
  { label: 'OBS', icon: Activity, href: '/obs', adminOnly: true },
  { label: '流程與策略', icon: GitBranch, href: '/pipeline', adminOnly: true },
  { label: '模型池', icon: Boxes, href: '/model-pool', adminOnly: true },
]

function isActivePath(itemHref: string, currentPath: string) {
  if (itemHref === '/') return currentPath === '/'
  return currentPath === itemHref || currentPath.startsWith(`${itemHref}/`)
}

function visibleNavItems(isAdmin: boolean) {
  return NAV_ITEMS.filter((item) => !item.adminOnly || isAdmin)
}

function BrandButton({ onClick }: { onClick: () => void }) {
  return (
    <button type="button" onClick={onClick} className="flex min-w-0 items-center gap-2.5 pr-2">
      <span className="relative grid h-8 w-8 place-items-center rounded-[10px]">
        <span className="absolute inset-1 rounded-[8px] bg-blue-500/20 blur-[6px]" />
        <span className="relative h-3.5 w-3.5 rounded-[4px] border-2 border-blue-300 bg-[#090a0d] shadow-[inset_4px_0_0_rgba(255,255,255,0.86)]" />
      </span>
      <span className="hidden font-sans text-lg font-semibold text-slate-100 sm:inline">
        Stock<span className="text-blue-400">Vision</span>
      </span>
    </button>
  )
}

function MobileNav({
  currentPath,
  onNavigate,
}: {
  currentPath: string
  onNavigate: (href: string) => void
}) {
  const { user } = useAuth()
  const items = visibleNavItems(isPrimaryAdminUser(user))

  return (
    <nav className="flex h-full flex-col bg-[#0d0e13] text-slate-100">
      <div className="border-b border-white/[0.08] px-4 py-4">
        <div className="flex items-center gap-3">
          <div className="grid h-9 w-9 place-items-center rounded-[12px] border border-blue-400/30 bg-blue-500/10">
            <span className="h-3.5 w-3.5 rounded-[4px] border-2 border-blue-300 bg-[#090a0d] shadow-[inset_4px_0_0_rgba(255,255,255,0.85)]" />
          </div>
          <div>
            <p className="font-sans text-sm font-bold">StockVision</p>
            <p className="text-xs text-muted-foreground">market intelligence</p>
          </div>
        </div>
      </div>
      <div className="space-y-1 p-3">
        {items.map((item) => {
          const Icon = item.icon
          const active = isActivePath(item.href, currentPath)
          return (
            <button
              key={item.href}
              type="button"
              onClick={() => onNavigate(item.href)}
              className={`grid w-full grid-cols-[22px_1fr_14px] items-center gap-2 rounded-[16px] border px-3 py-3 text-left text-sm font-semibold transition ${
                active
                  ? 'border-blue-400/35 bg-blue-500/12 text-white shadow-[inset_3px_0_0_#2f6bff]'
                  : 'border-transparent text-slate-400 hover:border-white/[0.08] hover:bg-white/[0.055] hover:text-slate-100'
              }`}
            >
              <Icon className={`h-4 w-4 ${active ? 'text-blue-300' : 'text-muted-foreground'}`} />
              <span>{item.label}</span>
              <ChevronRight className="h-3.5 w-3.5 text-muted-foreground" />
            </button>
          )
        })}
      </div>
    </nav>
  )
}

function AuthButton() {
  const { user, isAuthenticated, login, logout } = useAuth()

  return (
    <button
      type="button"
      onClick={isAuthenticated ? logout : login}
      className="inline-flex h-8 items-center justify-center gap-1.5 rounded-md border border-[var(--border-subtle)] bg-[#161922] px-2.5 text-xs font-medium text-slate-200 transition-colors hover:border-[var(--border-strong)] hover:bg-[#1d212d] hover:text-white"
      title={isAuthenticated ? '登出' : '登入'}
    >
      {isAuthenticated && user?.avatar ? (
        <img src={user.avatar} alt={user?.name ?? 'user'} className="h-4 w-4 rounded-full" />
      ) : isAuthenticated ? (
        <LogOut className="h-3.5 w-3.5" />
      ) : (
        <LogIn className="h-3.5 w-3.5" />
      )}
      <span>{isAuthenticated ? '登出' : '登入'}</span>
    </button>
  )
}

export default function AppShell({ children }: { children: ReactNode }) {
  const [location, setLocation] = useLocation()
  const [mobileOpen, setMobileOpen] = useState(false)
  const [maintenanceWriteFreeze, setMaintenanceWriteFreeze] = useState(() => isMaintenanceWriteFreezeActive())
  const { user, isAuthenticated } = useAuth()
  const queryClient = useQueryClient()
  const isAdmin = isPrimaryAdminUser(user)
  const items = visibleNavItems(isAdmin)

  useEffect(() => {
    const onWriteFreeze = (event: Event) => {
      const active = Boolean((event as CustomEvent<{ active?: boolean }>).detail?.active)
      setMaintenanceWriteFreeze(active)
    }
    window.addEventListener(WRITE_FREEZE_EVENT, onWriteFreeze)
    return () => window.removeEventListener(WRITE_FREEZE_EVENT, onWriteFreeze)
  }, [])

  const prefetchRoute = (href: string) => {
    preloadRouteModule(href)
    prefetchWorkstationRoute(queryClient, href, { isAuthenticated, isAdmin })
  }

  const navigate = (href: string) => {
    prefetchRoute(href)
    setLocation(href)
    setMobileOpen(false)
  }

  return (
    <div className="sv-safe-shell min-h-screen overflow-x-clip bg-[#090a0d] text-slate-100">
      <header className="sv-app-header fixed inset-x-0 top-0 z-50 border-b border-[var(--border-subtle)] bg-[#0d1017]">
        <div className="sv-app-header-inner flex w-full max-w-none items-center gap-3 px-4 md:px-6 2xl:px-8">
          <button
            type="button"
            className="grid h-8 w-8 place-items-center rounded-md border border-[var(--border-subtle)] bg-[#161922] text-slate-300 lg:hidden"
            onClick={() => setMobileOpen(true)}
            aria-label="開啟導覽"
          >
            <Menu className="h-4 w-4" />
          </button>

          <BrandButton onClick={() => navigate('/')} />

          <nav className="mx-auto hidden items-center gap-1 lg:flex">
            {items.map((item) => {
              const active = isActivePath(item.href, location)
              return (
                <button
                  key={item.href}
                  type="button"
                  onMouseEnter={() => prefetchRoute(item.href)}
                  onFocus={() => prefetchRoute(item.href)}
                  onClick={() => navigate(item.href)}
                  aria-current={active ? 'page' : undefined}
                  className={`rounded-md border px-3 py-1.5 text-xs font-semibold transition-colors ${
                    active
                      ? 'border-[var(--border-strong)] bg-[#161922] text-foreground'
                      : 'border-transparent text-muted-foreground hover:bg-[#161922]/60 hover:text-foreground'
                  }`}
                >
                  {item.label}
                </button>
              )
            })}
          </nav>

          <div className="ml-auto">
            <AuthButton />
          </div>
        </div>
      </header>

      <Sheet open={mobileOpen} onOpenChange={setMobileOpen}>
        <SheetContent side="left" className="w-[min(86vw,280px)] border-white/[0.08] p-0">
          <MobileNav currentPath={location} onNavigate={navigate} />
        </SheetContent>
      </Sheet>

      <main className="sv-app-main sv-stockintelli-page min-h-screen">
        {maintenanceWriteFreeze ? (
          <div
            role="status"
            aria-live="polite"
            className="border-b border-amber-400/35 bg-amber-500/12 px-4 py-2 text-center text-xs font-medium text-amber-200 md:px-6"
          >
            維護中：系統目前為唯讀狀態，部分頁面顯示先前資料，寫入與更新暫停。
          </div>
        ) : null}
        {children}
      </main>
    </div>
  )
}
