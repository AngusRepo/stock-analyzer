import * as fs from 'node:fs'
import * as path from 'node:path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = process.cwd()
const chartComponentPath = path.join(root, 'src', 'components', 'charts', 'DashboardV4LightweightChart.tsx')
const stockQuickDrawerPath = path.join(root, 'src', 'components', 'StockQuickDrawer.tsx')
const appPath = path.join(root, 'src', 'App.tsx')
const marketHomePagePath = path.join(root, 'src', 'pages', 'MarketHomePage.tsx')
const viteConfigPath = path.join(root, 'vite.config.ts')

assert(fs.existsSync(chartComponentPath), 'DashboardV4LightweightChart component should exist')

const component = fs.readFileSync(chartComponentPath, 'utf8')
assert(component.includes("from 'lightweight-charts'"), 'DashboardV4LightweightChart should import lightweight-charts')
assert(component.includes('createChart'), 'DashboardV4LightweightChart should create a Lightweight chart')
assert(component.includes('createSeriesMarkers'), 'DashboardV4LightweightChart should render model signal markers')
assert(component.includes('CandlestickSeries'), 'DashboardV4LightweightChart should render OHLC candles')
assert(component.includes('HistogramSeries'), 'DashboardV4LightweightChart should render volume or flow histograms')
assert(component.includes('buildDashboardV4ChartViewModel'), 'DashboardV4LightweightChart should consume the shared view model')

// 2026-12-06 Wei 精簡 #7（HC-F3d）：/stock/:id 與 /report/:symbol 已下線改導回 /，改由 StockQuickDrawer 提供跨頁快覽。
const app = fs.readFileSync(appPath, 'utf8')
assert(app.includes('<Route path="/stock/:id">') && app.includes('<Route path="/report/:symbol">'), 'Retired /stock/:id and /report/:symbol routes should redirect cleanly')
assert(!fs.existsSync(path.join(root, 'src', 'pages', 'StockReportPage.tsx')), 'Retired StockReportPage.tsx should stay removed')
const quickDrawer = fs.readFileSync(stockQuickDrawerPath, 'utf8')
assert(quickDrawer.includes("lazy(() => import('@/components/CandlestickChart'))"), 'StockQuickDrawer should lazy-load CandlestickChart')

const marketHomePage = fs.readFileSync(marketHomePagePath, 'utf8')
assert(marketHomePage.includes('const RecommendationCardClean = lazy(loadRecommendationCardClean)'), 'Home recommendation cards must remain lazy so Lightweight Charts stays outside initial navigation')
assert(marketHomePage.includes('<Suspense fallback='), 'Home recommendation cards must expose a stable loading fallback')

const viteConfig = fs.readFileSync(viteConfigPath, 'utf8')
assert(!viteConfig.includes("'vendor-charts': ['recharts', 'lightweight-charts']"), 'Vite must not force both chart libraries into one shared chunk')
