import { StatusIcon } from '@/components/ui/status'
import { TW_COLORS } from '@/lib/colorTokens'
import { formatDateShort } from '@/lib/format'
import {
  evExcludedText,
  evAxisPct,
  evCalibrationAxis,
  evGroupLabel,
  evSignedPct,
  evTickText,
  evVerdictTone,
  type EvCalibrationPacket,
} from '@/lib/evCalibrationView'
import { computeEvSvgRowCoords } from '@/lib/pipelineWorkbenchView'

// Wei 12/03 選的「17 dot plot」：每組一列，○＝預測（Ê 平均）、●＝5 日後實際平均，0＝同日候選池平均。
// 顏色只用既有 token：預測 neutral、實際 --ok；不靠顏色也能分（空心／實心）。
const PREDICTED = TW_COLORS.neutral
const ACTUAL = 'var(--ok)'
const COLS = 'grid-cols-[6rem_minmax(0,1fr)] md:grid-cols-[7rem_minmax(0,1fr)_11rem]'
const SVG_W = 360
const SVG_H = 22
const SVG_PAD_X = 8

function Marker({ kind }: { kind: 'predicted' | 'actual' }) {
  return kind === 'predicted'
    ? <i aria-hidden="true" className="inline-block h-[0.625rem] w-[0.625rem] rounded-full border-2 bg-[#111319] align-[-0.0625rem]" style={{ borderColor: PREDICTED }} />
    : <i aria-hidden="true" className="inline-block h-[0.625rem] w-[0.625rem] rounded-full align-[-0.0625rem]" style={{ background: ACTUAL }} />
}

export default function EvCalibrationDotPlot({ packet }: { packet: EvCalibrationPacket }) {
  const groups = [...packet.groups].sort((a, b) => b.group - a.group)
  const axis = evCalibrationAxis(packet.groups)
  const zeroTick = Math.max(0, axis.ticks.indexOf(0))
  const pending = packet.window.pending_signal_dates
  const tickXs = axis.ticks.map((t) => ({
    t,
    x: SVG_PAD_X + (evAxisPct(t, axis) / 100) * (SVG_W - SVG_PAD_X * 2),
  }))
  return (
    <div className="text-xs">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-0.5 px-3 pt-2 text-[#9aa4b7]">
        <span className="inline-flex items-center gap-1"><Marker kind="predicted" />預測 Ê</span>
        <span className="inline-flex items-center gap-1"><Marker kind="actual" />實際</span>
        <span className="inline-flex items-center gap-1"><i aria-hidden="true" className="inline-block h-[0.1875rem] w-[1rem] rounded-full" style={{ background: ACTUAL, opacity: 0.45 }} />實際 90% 區間</span>
        <span className="inline-flex items-center gap-1"><i aria-hidden="true" className="inline-block h-[0.75rem] w-[0.0625rem] bg-white/40" />0＝同日池平均</span>
      </div>

      <div className="px-3 pb-1 pt-1" role="list" aria-label={`五日 EV 校準：${groups.map((g) => `${evGroupLabel(g.group)} 預測 ${evSignedPct(g.predicted_mean)}、實際 ${evSignedPct(g.actual_mean)}`).join('；')}`}>
        {groups.map((g) => {
          const coords = computeEvSvgRowCoords(g, axis, SVG_W, SVG_PAD_X)
          const midY = SVG_H / 2
          return (
            <div key={g.group} role="listitem" className={`grid ${COLS} items-center gap-x-3 gap-y-0.5 border-t border-white/[0.06] py-1.5`}>
              <span className="min-w-0 break-words text-[0.8125rem] text-[#d7deea]">{evGroupLabel(g.group)}</span>
              <span className="block min-w-0">
                <svg
                  viewBox={`0 0 ${SVG_W} ${SVG_H}`}
                  className="block h-[1.375rem] w-full"
                  role="img"
                  aria-label={`${evGroupLabel(g.group)} 預測 ${evSignedPct(g.predicted_mean)} 實際 ${evSignedPct(g.actual_mean)}`}
                >
                  {tickXs.map(({ t, x }) => (
                    <line key={t} x1={x} x2={x} y1={1} y2={SVG_H - 1} stroke="rgba(255,255,255,0.06)" strokeWidth={1} />
                  ))}
                  <line x1={coords.zeroX} x2={coords.zeroX} y1={0} y2={SVG_H} stroke="rgba(255,255,255,0.38)" strokeWidth={1.2} />
                  {coords.ciStartX != null && coords.ciEndX != null && (
                    <line
                      x1={coords.ciStartX}
                      x2={coords.ciEndX}
                      y1={midY}
                      y2={midY}
                      stroke={ACTUAL}
                      strokeOpacity={0.45}
                      strokeWidth={4}
                      strokeLinecap="round"
                    />
                  )}
                  <line
                    x1={Math.min(coords.predictedX, coords.actualX)}
                    x2={Math.max(coords.predictedX, coords.actualX)}
                    y1={midY}
                    y2={midY}
                    stroke="rgba(255,255,255,0.28)"
                    strokeWidth={1.2}
                  />
                  <circle cx={coords.predictedX} cy={midY} r={4.5} fill="#111319" stroke={PREDICTED} strokeWidth={2} />
                  <circle cx={coords.actualX} cy={midY} r={4.5} fill={ACTUAL} />
                </svg>
              </span>
              <span className="col-span-2 min-w-0 leading-5 text-[#9aa4b7] md:col-span-1">
                預測 <b className="sv-num font-semibold text-[#d7deea]">{evSignedPct(g.predicted_mean)}</b> → 實際 <b className="sv-num font-semibold text-slate-100">{evSignedPct(g.actual_mean)}</b>
              </span>
            </div>
          )
        })}
        <div className={`grid ${COLS} gap-x-3`} aria-hidden="true">
          <span />
          <span className="relative block h-[1rem] min-w-0 text-[0.6875rem] text-[#7f8da3]">
            {axis.ticks.map((t, i) => (
              // 窄螢幕只標與 0 同奇偶的刻度（格線仍全畫），字不重疊。
              <span key={t} className={`sv-num absolute top-0 whitespace-nowrap ${(i - zeroTick) % 2 ? 'hidden md:inline' : ''} ${i === 0 ? '' : i === axis.ticks.length - 1 ? '-translate-x-full' : '-translate-x-1/2'}`} style={{ left: `${evAxisPct(t, axis)}%` }}>{evTickText(t)}</span>
            ))}
          </span>
        </div>
      </div>

      <div className="space-y-0.5 border-t border-white/[0.06] px-3 py-1.5 leading-5">
        <p className="flex items-start gap-1.5 text-[0.8125rem] text-[#d7deea]"><span className="pt-[0.1875rem]"><StatusIcon tone={evVerdictTone(packet.verdict)} size={11} /></span><span className="min-w-0 break-words">{packet.conclusion}</span></p>
        {!packet.sufficient && packet.insufficient_reasons.length > 0 && (
          <p className="flex items-start gap-1 text-[#9aa4b7]"><StatusIcon tone="na" size={9} /><span className="min-w-0 break-words">樣本不足，不下結論：{packet.insufficient_reasons.join('；')}（門檻：總 n ≥ 100、每組 n ≥ 10）</span></p>
        )}
      </div>

      {/* 完整定義（口徑、分組、區間算法、Ê 同值）留在 API packet.definition／tie_note，畫面只放兩行。 */}
      <div className="space-y-0.5 border-t border-white/[0.06] px-3 py-1.5 leading-5 text-[#7f8da3] [overflow-wrap:anywhere]">
        <p>每天依 Ê 分 5 組；實際＝訊號後第 1 天開盤到第 5 天收盤，扣同日池平均。</p>
        {(packet.window.excluded.length > 0 || pending.length > 0) && (
          <p>{[
            packet.window.excluded.length ? `整天不計：${packet.window.excluded.map((e) => `${formatDateShort(e.signal_date)} ${evExcludedText(e)}`).join('、')}` : '',
            pending.length ? `成熟中：${pending.map((d) => formatDateShort(d)).join('、')}（訊號後第 5 個交易日收盤，約 22:30 計入）` : '',
          ].filter(Boolean).join('；')}。</p>
        )}
      </div>
    </div>
  )
}
