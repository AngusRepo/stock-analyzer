import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const retiredReportPath = path.join(root, 'src', 'pages', 'StockReportPage.tsx')
const retiredDashboardPath = path.join(root, 'src', 'pages', 'Dashboard.tsx')
const retiredAiReportPath = path.join(root, 'src', 'components', 'StockAIReport.tsx')
const drawerPath = path.join(root, 'src', 'components', 'StockQuickDrawer.tsx')
const appPath = path.join(root, 'src', 'App.tsx')
const chartPath = path.join(root, 'src', 'components', 'charts', 'DashboardV4LightweightChart.tsx')
const packageLockPath = path.join(root, 'package-lock.json')

// 2026-12-06 Wei 精簡 #7（HC-F3d）：/stock/:id 與 /report/:symbol 下線改導回 /，改由跨頁 StockQuickDrawer 提供快覽。
assert(!fs.existsSync(retiredReportPath), 'Retired StockReportPage.tsx must stay removed')
assert(!fs.existsSync(retiredDashboardPath), 'Retired Dashboard.tsx (/stock/:id) must stay removed')
assert(!fs.existsSync(retiredAiReportPath), 'Retired StockAIReport.tsx must stay removed')
assert(fs.existsSync(drawerPath), 'StockQuickDrawer replacement component must exist')
assert(fs.existsSync(chartPath), 'DashboardV4LightweightChart component stays available')

const app = fs.readFileSync(appPath, 'utf8')
const reportRoute = app.slice(app.indexOf('<Route path="/report/:symbol">'), app.indexOf('</Route>', app.indexOf('<Route path="/report/:symbol">')))
const stockRoute = app.slice(app.indexOf('<Route path="/stock/:id">'), app.indexOf('</Route>', app.indexOf('<Route path="/stock/:id">')))
assert(reportRoute.includes('<Redirect to="/" replace />'), '/report/:symbol must redirect to / instead of 404')
assert(stockRoute.includes('<Redirect to="/" replace />'), '/stock/:id must redirect to / instead of 404')

const drawer = fs.readFileSync(drawerPath, 'utf8')
assert(drawer.includes("lazy(() => import('@/components/CandlestickChart'))"), 'StockQuickDrawer must lazy-load CandlestickChart')
assert(drawer.includes("event.key === 'Escape'"), 'StockQuickDrawer must close on Escape')

const packageLock = JSON.parse(fs.readFileSync(packageLockPath, 'utf8')) as {
  packages?: Record<string, { license?: string; version?: string }>
}
assert(packageLock.packages?.['node_modules/lightweight-charts']?.version === '5.2.0', 'Stock charts should use the accepted lightweight-charts 5.2.0 dependency')
assert(packageLock.packages?.['node_modules/lightweight-charts']?.license === 'Apache-2.0', 'Stock charts should use the accepted Apache-2.0 chart dependency')
