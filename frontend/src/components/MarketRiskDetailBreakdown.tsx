import { Landmark } from 'lucide-react'
import { StatusBadge } from '@/components/ui/status'
import { priceArrow } from '@/lib/colorTokens'
import { formatNumber, formatTwdCompact } from '@/lib/format'
import { humanSource } from '@/lib/humanLabels'

// up/down: signed lots and amounts (Taiwan convention, net long red). cyan/amber/violet: participant identity only.
type Tone = 'cyan' | 'up' | 'down' | 'amber' | 'violet' | 'slate'

type FuturesInstitutionalRow = {
  id?: string
  label?: string
  category?: string
  netTradeLots?: number | null
  netOiLots?: number | null
  previousNetOiLots?: number | null
  netOiDeltaLots?: number | null
  netTradeAmountK?: number | null
  netOiAmountK?: number | null
  previousDate?: string | null
}

const NBSP = '\u00a0'

const TONE_TEXT: Record<Tone, string> = {
  cyan: 'text-cyan-200',
  up: 'text-up',
  down: 'text-down',
  amber: 'text-amber-300',
  violet: 'text-violet-300',
  slate: 'text-slate-300',
}

const TONE_BAR: Record<Tone, string> = {
  cyan: 'bg-cyan-400',
  up: 'bg-up',
  down: 'bg-down',
  amber: 'bg-amber-300',
  violet: 'bg-violet-400',
  slate: 'bg-slate-500',
}

const PARTICIPANT_TONE: Record<string, Tone> = {
  自營商: 'amber',
  投信: 'cyan',
  外資: 'violet',
  合計: 'slate',
}

function asNumber(value: unknown): number | null {
  if (value == null || value === '') return null
  const parsed = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function clamp(value: number, min = 0, max = 100) {
  return Math.max(min, Math.min(max, value))
}

function signedLotsCompact(value: number | null) {
  if (value == null) return '—'
  return `${priceArrow(value)}${priceArrow(value) ? '' : ''}${value > 0 ? '+' : ''}${formatNumber(value, 0)}`
}

function signedAmount(value: number | null) {
  if (value == null) return '—'
  return `${priceArrow(value)}${value > 0 ? '+' : ''}${formatTwdCompact(value)}`
}

function signedLots(value: number | null) {
  if (value == null) return '—'
  return `${priceArrow(value)}${priceArrow(value) ? ' ' : ''}${value > 0 ? '+' : ''}${formatNumber(value, 0)}${NBSP}口`
}

function realOrPreview<T>(value: T | null | undefined, preview: T): { value: T; preview: boolean } {
  return value == null ? { value: preview, preview: true } : { value, preview: false }
}

// Net positions follow the index tiles' Taiwan convention: net long red, net short green.
function participantTone(value: number | null | undefined): Tone {
  const n = asNumber(value)
  if (n == null || n === 0) return 'slate'
  return n > 0 ? 'up' : 'down'
}

function participantLabel(row: FuturesInstitutionalRow) {
  const label = String(row.label ?? row.id ?? '').trim()
  if (label.includes('外資')) return '外資'
  if (label.includes('投信')) return '投信'
  if (label.includes('自營')) return '自營商'
  if (label.includes('合計') || row.id === 'total') return '合計'
  return label || '法人'
}

function participantIdentityTone(row: FuturesInstitutionalRow): Tone {
  return PARTICIPANT_TONE[participantLabel(row)] ?? 'slate'
}

function futuresBreakdownRows(regime: any, fallback: {
  labels: string[]
}): FuturesInstitutionalRow[] {
  const rows = Array.isArray(regime?.futuresInstitutionalBreakdown)
    ? regime.futuresInstitutionalBreakdown
    : []
  const normalized = rows
    .map((row: any) => ({
      id: String(row?.id ?? '').trim(),
      label: String(row?.label ?? row?.category ?? '').trim(),
      category: String(row?.category ?? '').trim(),
      netTradeLots: asNumber(row?.netTradeLots),
      netOiLots: asNumber(row?.netOiLots),
      previousNetOiLots: asNumber(row?.previousNetOiLots),
      netOiDeltaLots: asNumber(row?.netOiDeltaLots),
      netTradeAmountK: asNumber(row?.netTradeAmountK),
      netOiAmountK: asNumber(row?.netOiAmountK),
      previousDate: row?.previousDate == null ? null : String(row.previousDate).slice(0, 10),
    }))
    .filter((row) => row.label)
  if (normalized.length) return normalized
  return fallback.labels.map((label) => ({
    id: label,
    label,
    category: 'pending',
    netTradeLots: null,
    netOiLots: null,
    previousNetOiLots: null,
    netOiDeltaLots: null,
    netOiAmountK: null,
    previousDate: null,
  }))
}

function majorInstitutionRows(rows: FuturesInstitutionalRow[]) {
  const order = ['自營商', '投信', '外資']
  const selected = order
    .map((label) => rows.find((row) => participantLabel(row) === label))
    .filter((row): row is FuturesInstitutionalRow => Boolean(row))
  return selected.length ? selected : rows
}

function FuturesOpenInterestBar({ rows }: { rows: FuturesInstitutionalRow[] }) {
  const segments = rows.map((row) => {
    const signed = asNumber(row.netOiLots)
    const value = Math.abs(signed ?? 0)
    return {
      label: participantLabel(row),
      signed,
      value,
      tone: participantIdentityTone(row),
    }
  })
  const maxAbs = Math.max(1, ...segments.map((segment) => segment.value))
  const hasAnyOi = segments.some((segment) => segment.signed != null)

  return (
    <div>
      <div className="mb-1.5 flex items-center justify-between gap-2 text-xs font-semibold text-muted-foreground" title="三大法人台指期貨淨未平倉口數雙向圖條（左偏空、右偏多）">
        <span>未平倉分布</span>
        <span className="sv-num font-normal">
          <span className="text-down">← 偏空</span>
          <span className="mx-1.5 text-[var(--text-3)]">|</span>
          <span className="text-up">偏多 →</span>
        </span>
      </div>
      <svg
        viewBox="0 0 360 66"
        className="block h-[66px] w-full rounded-md border border-[var(--border-subtle)] bg-[var(--bg-0)]"
        role="img"
        aria-label="三大法人期貨雙向未平倉圖條"
      >
        <line x1="180" y1="6" x2="180" y2="60" stroke="rgba(255,255,255,0.22)" strokeDasharray="2 2" />
        {segments.map((segment, idx) => {
          const y = 11 + idx * 18
          const signed = segment.signed ?? 0
          const barW = hasAnyOi && signed !== 0 ? Math.max(6, Math.round((Math.abs(signed) / maxAbs) * 96)) : 0
          const x = signed >= 0 ? 180 : 180 - barW
          const fill = signed > 0 ? 'var(--up)' : signed < 0 ? 'var(--down)' : 'var(--text-3)'
          const labelX = signed >= 0 ? 174 : 186
          const labelAnchor = signed >= 0 ? 'end' : 'start'
          const valueText = segment.signed == null ? '—' : `${signed > 0 ? '+' : ''}${formatNumber(signed, 0)} 口`
          const valueX = signed >= 0 ? Math.min(354, 180 + barW + 5) : Math.max(6, 180 - barW - 5)
          const valueAnchor = signed >= 0 ? 'start' : 'end'
          return (
            <g key={segment.label}>
              <text x={labelX} y={y + 8} textAnchor={labelAnchor} fill="var(--text-2)" fontSize="10">
                {segment.label}
              </text>
              {barW > 0 && (
                <rect x={x} y={y} width={barW} height="10" rx="2" fill={fill} fillOpacity="0.88" />
              )}
              <text x={valueX} y={y + 8} textAnchor={valueAnchor} fill={fill} fontSize="9.5" fontFamily="var(--font-mono)">
                {valueText}
              </text>
            </g>
          )
        })}
      </svg>
    </div>
  )
}

function FuturesMetricCell({
  label,
  value,
  tone,
  intensity,
}: {
  label: string
  value: string
  tone: Tone
  intensity: number
}) {
  return (
    <div className="min-w-0">
      <div className="text-xs font-semibold text-muted-foreground sm:hidden">{label}</div>
      <div className={`mt-1 whitespace-nowrap text-xs font-bold leading-tight tabular-nums sm:mt-0 ${TONE_TEXT[tone]}`}>{value}</div>
      <div className="mt-1.5 h-1 overflow-hidden rounded-full bg-white/[0.07]">
        <div className={`h-full rounded-full ${TONE_BAR[tone]}`} style={{ width: `${clamp(intensity, 6)}%` }} />
      </div>
    </div>
  )
}

function FuturesInstitutionRow({ row }: { row: FuturesInstitutionalRow }) {
  const label = participantLabel(row)
  const identityTone = participantIdentityTone(row)
  const netOi = asNumber(row.netOiLots)
  const netOiDelta = asNumber(row.netOiDeltaLots)
  const netTrade = asNumber(row.netTradeLots)
  const netAmountK = asNumber(row.netOiAmountK)
  const dominant = netOi ?? netTrade ?? netAmountK
  return (
    <div className="grid min-w-0 gap-2 border-b border-white/[0.06] px-1 py-2.5 last:border-b-0 sm:grid-cols-[minmax(54px,0.58fr)_repeat(3,minmax(0,1fr))_minmax(0,1.15fr)] sm:items-center" data-net-direction={participantTone(dominant)}>
      <div className="flex min-w-0 items-center gap-1.5">
        <span className={`h-2 w-2 shrink-0 rounded-full ${TONE_BAR[identityTone]}`} />
        <div className="whitespace-nowrap text-xs font-bold text-slate-100">{label}</div>
      </div>
      <FuturesMetricCell
        label="未平倉(口)"
        value={signedLotsCompact(netOi)}
        tone={participantTone(netOi)}
        intensity={Math.abs(netOi ?? 0) / 800}
      />
      <FuturesMetricCell
        label="未平倉差(口)"
        value={signedLotsCompact(netOiDelta)}
        tone={participantTone(netOiDelta)}
        intensity={Math.abs(netOiDelta ?? 0) / 80}
      />
      <FuturesMetricCell
        label="交易淨口(口)"
        value={signedLotsCompact(netTrade)}
        tone={participantTone(netTrade)}
        intensity={Math.abs(netTrade ?? 0) / 220}
      />
      <FuturesMetricCell
        label="未平倉淨額"
        value={signedAmount(netAmountK == null ? null : netAmountK * 1000)}
        tone={participantTone(netAmountK)}
        intensity={Math.abs(netAmountK ?? 0) / 120_000}
      />
    </div>
  )
}

function buildFuturesView(risk: any) {
  const dataDepth = risk?.marketRiskDetail ?? risk?.finlabDataDepth ?? {}
  const regime = dataDepth.regime ?? {}

  const futuresNetOi = realOrPreview(asNumber(regime.futuresInstNetOiLots), null)
  const futuresNetTrade = realOrPreview(asNumber(regime.futuresInstNetTradeLots), null)
  const futuresNetAmount = realOrPreview(asNumber(regime.futuresInstNetOiAmountK), null)
  const rows = majorInstitutionRows(futuresBreakdownRows(regime, {
    labels: ['自營商', '投信', '外資'],
  }))

  const hasRowData = rows.some((row) =>
    asNumber(row.netOiLots) != null ||
    asNumber(row.netOiDeltaLots) != null ||
    asNumber(row.netTradeLots) != null ||
    asNumber(row.netOiAmountK) != null,
  )
  const totalNetOi = hasRowData ? rows.reduce((sum, row) => sum + (asNumber(row.netOiLots) ?? 0), 0) : null
  const totalNetOiDelta = hasRowData ? rows.reduce((sum, row) => sum + (asNumber(row.netOiDeltaLots) ?? 0), 0) : null
  const totalNetTrade = hasRowData ? rows.reduce((sum, row) => sum + (asNumber(row.netTradeLots) ?? 0), 0) : null
  const totalNetAmountK = hasRowData ? rows.reduce((sum, row) => sum + (asNumber(row.netOiAmountK) ?? 0), 0) : null
  const preview = futuresNetOi.preview || futuresNetTrade.preview || futuresNetAmount.preview

  return {
    rows,
    source: regime.source ?? 'canonical_regime_context_daily',
    status: totalNetOi == null ? '待接資料' : totalNetOi >= 0 ? '偏多' : '避險',
    tone: participantTone(totalNetOi),
    preview,
    totalNetOi,
    totalNetOiDelta,
    totalNetTrade,
    totalNetAmountK,
  }
}

// The data date sits once in the market overview title; the raw source key only reaches the tooltip.
export function MarketRiskDetailBreakdown({ risk, isLoading = false }: { risk: any; isLoading?: boolean }) {
  if (isLoading && !risk) {
    return (
      <section className="min-w-0" aria-label="期貨三大法人載入中">
        <div className="h-4 w-28 animate-pulse rounded bg-white/[0.06]" />
        <div className="mt-3 h-[66px] w-full animate-pulse rounded-md bg-white/[0.04]" />
        <div className="mt-3 space-y-2">
          {[1, 2, 3].map((row) => <div key={row} className="h-7 animate-pulse rounded bg-white/[0.04]" />)}
        </div>
      </section>
    )
  }
  const view = buildFuturesView(risk)

  return (
    <section className="min-w-0">
      <div>
        <div className="flex items-center justify-between gap-3">
          <div className="flex min-w-0 items-center gap-2" title="三大法人台指期貨拆解；未平倉看隔日風險，交易淨口看當日方向。">
            <Landmark className="h-4 w-4 shrink-0 text-muted-foreground" />
            <h2 className="truncate text-sm font-bold text-slate-100">期貨三大法人</h2>
          </div>
          <div className="flex shrink-0 items-center gap-2">
            {view.preview && <StatusBadge tone="warn" title="部分欄位尚未入庫">資料不全</StatusBadge>}
            <span className="text-xs text-muted-foreground" title="資料來源">{humanSource(view.source, '期交所')}</span>
          </div>
        </div>

        <div className="mt-3">
          <FuturesOpenInterestBar rows={view.rows} />
        </div>

        <div className="mt-3 hidden grid-cols-[minmax(54px,0.58fr)_repeat(3,minmax(0,1fr))_minmax(0,1.15fr)] gap-2 px-1 text-xs font-semibold text-muted-foreground sm:grid">
          <span>法人</span>
          <span>未平倉(口)</span>
          <span>未平倉差(口)</span>
          <span>交易淨口(口)</span>
          <span>未平倉淨額</span>
        </div>

        <div className="mt-1 grid min-w-0">
          {view.rows.map((row) => (
            <FuturesInstitutionRow key={`${participantLabel(row)}-${row.id ?? row.category ?? 'row'}`} row={row} />
          ))}
        </div>
      </div>
    </section>
  )
}
