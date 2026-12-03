import { useQuery } from '@tanstack/react-query'
import { paperApi, type PortfolioRiskResponse } from '@/lib/api'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon, StatusText } from '@/components/ui/status'
import { formatDateShort, formatNumber } from '@/lib/format'
import { bulletView, missingSettingsText, type BandKind, type BulletView } from '@/lib/portfolioRiskView'

// 底色只用灰階深淺：上限內最淡、超過上限較深；沒有上限設定就整條同一色、不畫刻度。
// 不用 bg-muted*：AppShell 的 .sv-stockintelli-page 會把 [class*="bg-muted"] 蓋成卡片底色。
const BAND_CLASS: Record<BandKind, string> = {
  safe: 'bg-foreground/[0.08]',
  warn: 'bg-foreground/[0.16]',
  danger: 'bg-foreground/[0.24]',
  plain: 'bg-foreground/[0.08]',
}
// 數值條：留意以上才用暖色，其餘中性灰。
const VALUE_COLOR = (v: BulletView) => v.statusTone === 'fail' ? 'var(--fail)' : v.statusTone === 'warn' ? 'var(--warn)' : 'var(--muted-foreground)'

const LEVEL_LABEL: Record<string, string> = { green: '綠燈', yellow: '黃燈', orange: '橘燈', red: '紅燈', black: '黑燈' }

/** 組合風險：曝險、最大產業、加權 β、最高 ρ、最大持股占均量，五條 bullet。上限只讀現有 KV。 */
export function PortfolioRiskPanel() {
  const { data, isLoading, isError, refetch } = useQuery({
    queryKey: ['paper', 'portfolio-risk'],
    queryFn: paperApi.portfolioRisk,
    staleTime: 5 * 60_000,
  })
  if (isLoading) return <DataState kind="loading" title="組合風險載入中" minHeight={200} />
  if (isError || !data) return <DataState kind="error" title="組合風險讀取失敗" hint="持倉或收盤價讀不到" onRetry={() => { void refetch() }} />
  return <RiskBody risk={data} />
}

function RiskBody({ risk }: { risk: PortfolioRiskResponse }) {
  const views = risk.metrics.map((m) => bulletView(m, risk))
  const missing = missingSettingsText(risk)
  const level = risk.market_risk_level ? LEVEL_LABEL[risk.market_risk_level] ?? risk.market_risk_level : null
  return (
    <div className="px-4 py-2.5">
      <p className="sv-num mb-2 text-xs text-muted-foreground">
        {formatDateShort(risk.as_of)} 收盤價 · NAV ${formatNumber(risk.nav, 0)}{level ? ` · 市場風險 ${level}` : ''}
      </p>
      <div className="grid grid-cols-1 gap-x-6 gap-y-3 md:grid-cols-2">
        {views.map((v) => <BulletRow key={v.key} view={v} />)}
      </div>
      {missing && (
        <p className="mt-3 flex items-start gap-1.5 text-xs text-muted-foreground">
          <StatusIcon tone="na" size={10} /><span>{missing}</span>
        </p>
      )}
    </div>
  )
}

function BulletRow({ view: v }: { view: BulletView }) {
  return (
    <div className="min-w-0">
      <div className="flex flex-wrap items-baseline justify-between gap-x-2">
        <span className="text-[0.8125rem] font-medium text-foreground">{v.label}</span>
        <StatusText tone={v.statusTone} className="text-xs">{v.statusLabel}</StatusText>
      </div>
      <div className="flex flex-wrap items-baseline gap-x-2">
        <span className={`sv-num text-base font-semibold ${v.warm ? (v.statusTone === 'fail' ? 'text-fail' : 'text-warn') : 'text-foreground'}`}>{v.valueText}</span>
        <span className="text-xs text-muted-foreground">{v.limitText}</span>
      </div>
      <div className="relative my-1.5 h-3.5" role="img" aria-label={`${v.label} ${v.valueText}${v.limitText ? `，${v.limitText}` : `，${v.statusLabel}`}`}>
        {v.bands.map((b) => (
          <div key={`${b.kind}-${b.from}`} className={`absolute inset-y-0 ${BAND_CLASS[b.kind]}`}
            style={{ left: `${b.from * 100}%`, width: `${Math.max(0, b.to - b.from) * 100}%` }} />
        ))}
        {v.valuePos != null && (
          <div className="absolute left-0 top-1/2 h-1.5 -translate-y-1/2 rounded-r" style={{ width: `${Math.max(v.valuePos * 100, 0.6)}%`, backgroundColor: VALUE_COLOR(v) }} />
        )}
        {v.limitPos != null && (
          <div className="absolute -inset-y-0.5 w-0.5 -translate-x-1/2 bg-foreground" style={{ left: `${v.limitPos * 100}%` }} />
        )}
      </div>
      <p className="sv-num text-xs text-muted-foreground">{v.detail}</p>
    </div>
  )
}
