import { useEffect, useRef, useState } from 'react'
import { ribbonHeight, type ConvergenceSegment } from '@/lib/pipelineConvergence'

// Wei 核准的 v3「彩色階梯帶」（mock pipeline.html）：lime → cyan → blue → violet → pink。
const RIBBON_COLORS = ['#c8f03c', '#5eead4', '#22d3ee', '#38bdf8', '#60a5fa', '#818cf8', '#a78bfa', '#f0abfc']
const CENTER = 168
const MAX_BAND = 210
const TRANSITION = 56

function colorAt(index: number, total: number): string {
  if (total <= 1) return RIBBON_COLORS[0]
  return RIBBON_COLORS[Math.round((index * (RIBBON_COLORS.length - 1)) / (total - 1))]
}

const fmt = (n: number) => n.toLocaleString('en-US')

// CJK 字與箭頭約 1 個字寬、其餘約 0.62；用來估 pill 寬度。
function textWidth(text: string, fontSize: number): number {
  let w = 0
  for (const ch of text) w += /[←-⇿　-鿿＀-￯]/.test(ch) ? fontSize : fontSize * 0.62
  return w
}

function Pill({ x: cx, y, text, fg, bg, fontSize = 12, maxX }: { x: number; y: number; text: string; fg: string; bg: string; fontSize?: number; maxX?: number }) {
  const w = textWidth(text, fontSize) + 18
  // 最後一段的 pill 靠右緣：整顆留在圖內，不被 svg 邊界切掉。
  const x = maxX == null ? cx : Math.min(Math.max(cx, w / 2), maxX - w / 2)
  const h = Math.round(fontSize + 10)
  return (
    <g>
      <rect x={x - w / 2} y={y - h / 2} width={w} height={h} rx={h / 2} fill={bg} />
      <text x={x} y={y + fontSize * 0.35} textAnchor="middle" fontSize={fontSize} fontWeight={600} fill={fg}>{text}</text>
    </g>
  )
}

/** 以 container 實際寬度繪製（ResizeObserver），字級固定，不隨 viewBox 縮放變形。 */
function useContainerWidth<T extends HTMLElement>(fallback = 1200) {
  const ref = useRef<T | null>(null)
  const [width, setWidth] = useState(fallback)
  useEffect(() => {
    const el = ref.current
    if (!el) return
    const update = () => setWidth(Math.max(320, Math.round(el.getBoundingClientRect().width)))
    update()
    if (typeof ResizeObserver === 'undefined') return
    const observer = new ResizeObserver(update)
    observer.observe(el)
    return () => observer.disconnect()
  }, [])
  return { ref, width }
}

export default function ConvergenceRibbon({ segments }: { segments: ConvergenceSegment[] }) {
  const { ref, width } = useContainerWidth<HTMLDivElement>()
  const n = segments.length
  if (!n) return null
  const segW = width / n
  const t = Math.min(TRANSITION, segW * 0.4)
  const max = segments[0].count
  const heights = segments.map((s) => ribbonHeight(s.count, max, MAX_BAND))
  const narrow = segW < 110
  const nameSize = narrow ? 10.5 : 13.5
  const lineStep = narrow ? 14 : 17
  // 合併段的名稱：放得下就一行「・」相連，否則逐行。
  const nameLines = segments.map((s) => {
    const joined = s.names.join('・')
    return textWidth(joined, nameSize) <= segW - 8 ? [joined] : s.names
  })
  const labelTop = CENTER + MAX_BAND / 2 + 38
  const height = labelTop + Math.max(...nameLines.map((lines) => lines.length)) * lineStep + 16

  // 第 i 段：左緣是上一段高度，以 S 曲線過渡到本段高度；pad 用來畫外圍光暈。
  const path = (i: number, pad: number) => {
    const x0 = i * segW
    const x1 = x0 + segW
    const hi = heights[i] + pad * 2
    const hp = (i ? heights[i - 1] : heights[0]) + pad * 2
    const top = `M${x0},${CENTER - hp / 2} C${x0 + t / 2},${CENTER - hp / 2} ${x0 + t / 2},${CENTER - hi / 2} ${x0 + t},${CENTER - hi / 2} L${x1 + 1},${CENTER - hi / 2}`
    const bottom = `L${x1 + 1},${CENTER + hi / 2} L${x0 + t},${CENTER + hi / 2} C${x0 + t / 2},${CENTER + hi / 2} ${x0 + t / 2},${CENTER + hp / 2} ${x0},${CENTER + hp / 2} Z`
    return `${top} ${bottom}`
  }

  return (
    <div ref={ref} className="w-full min-w-0">
      <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} className="block rounded-md bg-[#07080b]" role="img"
        aria-label={`母體收斂：${segments.map((s) => `${s.names.join('・')} ${fmt(s.count)} 檔`).join('，')}`}>
        <defs>
          {segments.map((s, i) => (
            <linearGradient key={s.key} id={`ribbon-g-${i}`} x1="0" x2="0" y1="0" y2="1">
              <stop offset="0" stopColor={colorAt(i, n)} stopOpacity={0.95} />
              <stop offset="0.5" stopColor={colorAt(i, n)} />
              <stop offset="1" stopColor={colorAt(i, n)} stopOpacity={0.8} />
            </linearGradient>
          ))}
        </defs>
        {/* 兩層暗色光暈 */}
        {segments.map((s, i) => (
          <g key={`halo-${s.key}`}>
            <path d={path(i, 22)} fill={colorAt(i, n)} fillOpacity={0.1} />
            <path d={path(i, 11)} fill={colorAt(i, n)} fillOpacity={0.2} />
          </g>
        ))}
        {segments.map((s, i) => (
          <path key={`band-${s.key}`} d={path(i, 0)} fill={`url(#ribbon-g-${i})`}>
            <title>{`${s.names.join('・')}：${fmt(s.count)} 檔`}</title>
          </path>
        ))}
        {/* 黑色台階線（母體換掉＝橘色虛線）＋上方粉紅「−n」 */}
        {segments.map((s, i) => {
          if (!i) return null
          const x = i * segW
          const hp = heights[i - 1]
          return (
            <g key={`step-${s.key}`}>
              <line x1={x} x2={x} y1={CENTER - hp / 2 - 30} y2={CENTER + hp / 2 + 8}
                stroke={s.gap ? '#f5a524' : '#07080b'} strokeWidth={2} strokeDasharray={s.gap ? '4 3' : undefined} />
              {/* 母體換掉的台階不是接續上一段，改標「重選 母體→留下」，避免 4→4 卻寫 −590 */}
              {s.gap
                ? <Pill x={x} y={CENTER - hp / 2 - 40} text={s.input == null ? '重選' : `重選 ${fmt(s.input)}→${fmt(s.count)}`} fg="#ffe2b0" bg="#3a2a10" fontSize={narrow ? 10.5 : 13} maxX={width} />
                : s.drop != null && <Pill x={x} y={CENTER - hp / 2 - 40} text={`−${fmt(s.drop)}`} fg="#ffd1ea" bg="#3a1830" fontSize={narrow ? 10.5 : 13} maxX={width} />}
            </g>
          )
        })}
        {/* 段中黑底數字、段下名稱＋留 % */}
        {segments.map((s, i) => {
          const xm = i * segW + (i ? t : 0) / 2 + segW / 2
          const prev = i ? segments[i - 1] : null
          const keepBase = s.gap ? s.input : prev?.count
          const keep = !prev ? '起點' : keepBase ? `留 ${Math.round((s.count / keepBase) * 100)}%` : '—'
          return (
            <g key={`label-${s.key}`}>
              <Pill x={xm} y={CENTER} text={fmt(s.count)} fg="#fff" bg="#000" fontSize={narrow ? 11 : 15} maxX={width} />
              {nameLines[i].map((name, k) => (
                <text key={name} x={i * segW + segW / 2} y={labelTop + k * lineStep} textAnchor="middle" fontSize={nameSize} fill="#cfd6e3">{name}</text>
              ))}
              <text x={i * segW + segW / 2} y={labelTop + nameLines[i].length * lineStep + 2} textAnchor="middle" fontSize={narrow ? 10.5 : 12} fill="#7a8394">
                {keep}{s.gap && prev ? '（自身母體）' : ''}
              </text>
            </g>
          )
        })}
      </svg>
    </div>
  )
}
