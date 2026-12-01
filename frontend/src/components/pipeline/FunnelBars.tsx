import { StatusIcon } from '@/components/ui/status'
import { funnelBarWidthPct, funnelKeepText, type ConvergenceSegment } from '@/lib/pipelineConvergence'

// Wei 核准的「A 逐層橫條」（mock flow-strategy.html）：一層一列，條長＝留下檔數（平方根刻度，相對第一段）。
// 用後端語意命名：L1「僅觀察」、L3 evidence_only、訊號層 HOLD 都不是淘汰；只有 L0 過濾是硬性刷掉。
export const DROP_VERB: Record<string, string> = {
  'l0-pass': '刷掉',
  l1: '未入選 ML（仍觀察）',
  l2: '未入列',
  'l3-evaluated': '未評估',
  'l3-pass': '證據未合格（不淘汰）',
  signal: '非 BUY（HOLD 不是淘汰）',
  l4: '未配置',
  pending: '未進待買',
}

const LAST_COLOR = '#c8f03c'
const fmt = (n: number) => n.toLocaleString('en-US')


function Reasons({ segment }: { segment: ConvergenceSegment }) {
  if (segment.reasons == null) return <span>原因分布：未知（後端未提供完整分布）</span>
  if (!segment.reasons.length) return <span>—</span>
  const top = segment.reasons.slice(0, 3)
  const rest = segment.reasons.slice(3)
  return (
    <span>
      {top.map((r, k) => (
        <span key={r.code}>
          {k > 0 && <span className="mx-1.5 text-[#5b6272]">·</span>}
          {r.label} <b className="sv-num font-normal text-[#d7deea]">{fmt(r.count)}</b>
        </span>
      ))}
      {rest.length > 0 && <><span className="mx-1.5 text-[#5b6272]">·</span>另 {rest.length} 類 <b className="sv-num font-normal text-[#d7deea]">{fmt(rest.reduce((sum, r) => sum + r.count, 0))}</b> 檔</>}
    </span>
  )
}

export default function FunnelBars({ segments }: { segments: ConvergenceSegment[] }) {
  if (!segments.length) return null
  const max = segments[0].count
  // md 以上：層名｜條｜留 %｜減少｜主要原因 一列；手機：第一行層名＋條＋留 %，第二行減少＋原因。
  const cols = 'grid-cols-[6.5rem_minmax(0,1fr)_2.75rem] md:grid-cols-[8.5rem_minmax(0,1fr)_3rem_11rem_minmax(0,1.2fr)]'
  return (
    <div className="px-3 pb-1 pt-1" role="list" aria-label={`母體收斂：${segments.map((s) => `${s.names.join('・')} ${fmt(s.count)} 檔`).join('，')}`}>
      <div className={`hidden ${cols} items-center gap-x-3 py-1 text-xs text-[#7f8da3] md:grid`} aria-hidden="true">
        <span>層</span><span>留下檔數（平方根刻度）</span><span className="text-right">留</span><span>減少</span><span>主要原因</span>
      </div>
      {segments.map((s, i) => {
        const prev = i ? segments[i - 1] : null
        const last = i === segments.length - 1
        const width = funnelBarWidthPct(s.count, max)
        const inside = width > 60
        const name = s.names.join('・')
        return (
          <div key={s.key} role="listitem" className={`grid ${cols} items-center gap-x-3 gap-y-0.5 border-t border-white/[0.06] py-1.5 text-xs md:min-h-[32px] md:py-1`}>
            <span className={`min-w-0 break-words text-[0.8125rem] ${last ? 'font-semibold' : 'text-[#d7deea]'}`} style={last ? { color: LAST_COLOR } : undefined}>{name}</span>
            <span className="relative block h-3 min-w-0 rounded-[3px] bg-white/[0.06]" title={`${name}：${fmt(s.count)} 檔`}>
              <i className="absolute inset-y-0 left-0 rounded-[3px]" style={{ width: `${width}%`, background: last ? LAST_COLOR : 'var(--ok)', opacity: last ? 1 : 0.85 }} />
              <b className={`sv-num absolute top-1/2 -translate-y-1/2 whitespace-nowrap text-[0.8125rem] font-semibold leading-none ${inside ? 'text-white' : ''}`}
                style={inside ? { right: `calc(${100 - width}% + 6px)` } : { left: `calc(${width}% + 6px)`, color: last ? LAST_COLOR : '#f5f7fb' }}>
                {fmt(s.count)}
              </b>
            </span>
            <span className="sv-num text-right text-[#9aa4b7]">{funnelKeepText(s, prev)}</span>
            <span className="col-span-3 min-w-0 text-[#9aa4b7] md:col-span-1">
              {!prev ? <span className="text-[#7f8da3]">起點</span> : <>
                {DROP_VERB[s.key] ?? '減少'} <b className={`sv-num text-[0.8125rem] font-semibold ${s.key === 'l0-pass' ? 'text-fail' : 'text-slate-100'}`}>{s.drop == null ? '—' : fmt(s.drop)}</b>
              </>}
            </span>
            <span className="col-span-3 min-w-0 break-words leading-5 text-[#7f8da3] md:col-span-1">
              {s.gap && s.gapNote && <span className="mr-2 inline-flex items-start gap-1 text-warn"><StatusIcon tone="warn" size={9} />{s.gapNote}</span>}
              {prev ? <Reasons segment={s} /> : <span>本批次選股母體</span>}
            </span>
          </div>
        )
      })}
    </div>
  )
}
