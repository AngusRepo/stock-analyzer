import { useQuery } from '@tanstack/react-query'
import { Shield, ShieldAlert, ShieldCheck } from 'lucide-react'
import { marketApi, paperApi, type PortfolioRiskResponse } from '@/lib/api'
import { Badge } from '@/components/ui/badge'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon, StatusText } from '@/components/ui/status'
import { marketRiskShield, tradingMarketRisk } from '@/lib/marketRiskLevel'
import { bulletView, marketRiskHeaderView, missingSettingsText, navHeaderText, type BandKind, type BulletView } from '@/lib/portfolioRiskView'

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

/** 組合風險：標題列保留市場風險燈號與分數（marketApi.riskRuntime），下方單欄呈現五條 bullet。上限只讀現有 KV。 */
export function PortfolioRiskPanel() {
  const { data: risk, isLoading: riskLoading, isError: riskError, refetch: refetchRisk } = useQuery({
    queryKey: ['market', 'risk', 'runtime'],
    queryFn: marketApi.riskRuntime,
    staleTime: 5 * 60_000,
  })
  const { data, isLoading, isError, refetch } = useQuery({
    queryKey: ['paper', 'portfolio-risk'],
    queryFn: paperApi.portfolioRisk,
    staleTime: 5 * 60_000,
  })

  // The level Paper buys/halts use (GET /market/risk/runtime runtimeRisk); the UI applies no score cuts.
  const trading = tradingMarketRisk(risk)
  const ShieldIcon = { alert: ShieldAlert, check: ShieldCheck, neutral: Shield }[marketRiskShield(trading)]
  const mrHeader = marketRiskHeaderView(risk, { isError: riskError, isLoading: riskLoading })

  return (
    <div className="min-w-0 divide-y divide-border">
      {/* 市場風險標題列：燈號＋分數，讀取失敗 fail-closed 顯示「讀取失敗」與重試。 */}
      <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-1 px-4 py-2.5">
        <div className="flex min-w-0 items-center gap-2">
          <ShieldIcon className={`h-4 w-4 shrink-0 ${mrHeader.state === 'error' ? 'text-fail' : mrHeader.state === 'loading' ? 'text-muted-foreground' : trading.style.color}`} />
          <span className="text-sm text-foreground/80">市場風險</span>
        </div>
        {mrHeader.state === 'error' ? (
          <span className="inline-flex flex-wrap items-center gap-2 text-xs text-fail">
            <StatusIcon tone="fail" /> 讀取失敗
            <button type="button" className="rounded border border-border px-2 py-0.5 text-muted-foreground hover:text-foreground" onClick={() => { void refetchRisk() }}>重試</button>
          </span>
        ) : mrHeader.state === 'loading' ? (
          <span className="text-xs text-muted-foreground">載入中</span>
        ) : (
          <div className="flex flex-wrap items-center justify-end gap-x-1.5 gap-y-1 text-right" aria-label={mrHeader.summaryText}>
            <Badge className={`text-xs ${trading.style.bg} ${trading.style.color} ${trading.style.border}`}>
              {mrHeader.lightLabel ?? trading.label}
            </Badge>
            {mrHeader.scoreText != null && (
              <>
                <span className="text-xs text-muted-foreground">·</span>
                <span className={`sv-num text-xs font-semibold ${trading.style.color}`}>{mrHeader.scoreText}</span>
              </>
            )}
            {mrHeader.lightLabel != null && trading.status === 'blocked' && (
              <span className="text-xs text-fail">· {trading.label}</span>
            )}
            {mrHeader.staleError && (
              <span className="inline-flex items-center gap-1.5 text-xs text-warn">
                <span>· 更新失敗</span>
                <button type="button" className="rounded border border-border px-1.5 py-0.5 text-muted-foreground hover:text-foreground" onClick={() => { void refetchRisk() }}>重試</button>
              </span>
            )}
          </div>
        )}
      </div>

      {isLoading ? (
        <DataState kind="loading" title="組合風險載入中" minHeight={200} />
      ) : isError || !data ? (
        <DataState kind="error" title="組合風險讀取失敗" hint="持倉或收盤價讀不到" onRetry={() => { void refetch() }} />
      ) : (
        <RiskBody risk={data} />
      )}
    </div>
  )
}

function RiskBody({ risk }: { risk: PortfolioRiskResponse }) {
  const views = risk.metrics.map((m) => bulletView(m, risk))
  const missing = missingSettingsText(risk)
  const header = navHeaderText(risk)
  return (
    <div className="min-w-0 px-4 py-2.5">
      <p className="sv-num mb-2.5 flex flex-wrap items-center gap-x-1.5 gap-y-0.5 break-words text-xs text-muted-foreground">
        <span className="break-words">{header.text}</span>
        {header.warm && header.staleLabel && (
          <StatusText tone="warn" className="text-xs" title={header.staleNote ?? undefined}>
            {header.staleLabel}
          </StatusText>
        )}
      </p>
      {/* 首頁右欄（4/12）單欄排列五條橫條；375px 手機寬度不溢出、不截斷。 */}
      <div className="grid grid-cols-1 gap-y-3">
        {views.map((v) => <BulletRow key={v.key} view={v} />)}
      </div>
      {missing && (
        <p className="mt-3 flex items-start gap-1.5 break-words text-xs text-muted-foreground">
          <StatusIcon tone="na" size={10} /><span className="min-w-0 break-words">{missing}</span>
        </p>
      )}
    </div>
  )
}

function BulletRow({ view: v }: { view: BulletView }) {
  return (
    <div className="min-w-0">
      <div className="flex flex-wrap items-baseline justify-between gap-x-2 gap-y-0.5">
        <span className="break-words text-[0.8125rem] font-medium text-foreground">{v.label}</span>
        <StatusText tone={v.statusTone} className="text-xs">{v.statusLabel}</StatusText>
      </div>
      <div className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5">
        <span className={`sv-num text-base font-semibold ${v.warm ? (v.statusTone === 'fail' ? 'text-fail' : 'text-warn') : 'text-foreground'}`}>{v.valueText}</span>
        <span className="break-words text-xs text-muted-foreground">{v.limitText}</span>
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
      <p className="sv-num break-words text-xs text-muted-foreground">{v.detail}</p>
    </div>
  )
}
