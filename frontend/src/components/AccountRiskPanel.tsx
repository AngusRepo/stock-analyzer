import { useCallback, useEffect, useRef, useState, type KeyboardEvent, type MouseEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import type { AccountRiskLayerStatus, AccountRiskStateResponse } from '@/lib/api'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon } from '@/components/ui/status'
import { formatTwDateTimeShort, formatTwTime } from '@/lib/twTime'
import type { StatusTone } from '@/lib/colorTokens'

const READ_FAIL_LABEL = '讀取失敗（停新買）'

function fmtNum(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return '—'
  return Math.round(n).toLocaleString('en-US')
}

function fmtPctValue(fraction: number | null | undefined, digits = 2): string {
  if (fraction == null || !Number.isFinite(fraction)) return '—'
  return `${(fraction * 100).toFixed(digits)}%`
}

function fmtPctCompact(fraction: number | null | undefined): string {
  if (fraction == null || !Number.isFinite(fraction)) return '—'
  const pct = fraction * 100
  const text = Number.isInteger(Number(pct.toFixed(1))) ? pct.toFixed(0) : pct.toFixed(1)
  return `${text}%`
}

function fmtSignedCurrency(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—'
  const prefix = value >= 0 ? '+$' : '-$'
  return `${prefix}${fmtNum(Math.abs(value))}`
}

function fmtCompactCurrency(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—'
  const sign = value < 0 ? '-' : ''
  const abs = Math.abs(value)
  if (abs >= 1000) {
    const k = abs / 1000
    const kText = Number.isInteger(Number(k.toFixed(1))) ? k.toFixed(0) : k.toFixed(1)
    return `${sign}$${kText}k`
  }
  return `${sign}$${fmtNum(abs)}`
}

function fmtSignedPctFraction(value: number | null | undefined, digits = 2): string {
  if (value == null || !Number.isFinite(value)) return '—'
  const pct = value * 100
  return `${pct >= 0 ? '+' : ''}${pct.toFixed(digits)}%`
}

function fmtScale(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—'
  return `×${value.toFixed(2)}`
}

function statusFillColor(status: AccountRiskLayerStatus): string {
  if (status === 'fail') return 'var(--fail)'
  if (status === 'warn') return 'var(--warn)'
  return 'var(--muted-foreground)'
}

function statusTextClass(status: AccountRiskLayerStatus): string {
  if (status === 'ok') return 'text-ok'
  if (status === 'warn') return 'text-warn'
  if (status === 'fail') return 'text-fail'
  return 'text-muted-foreground'
}

function valueTextClass(status: AccountRiskLayerStatus): string {
  if (status === 'warn') return 'text-warn'
  if (status === 'fail') return 'text-fail'
  if (status === 'na') return 'text-muted-foreground'
  return 'text-foreground'
}

function pillClass(status: AccountRiskLayerStatus): string {
  if (status === 'ok') return 'border-[var(--ok-border)] bg-[var(--ok-soft)] text-ok'
  if (status === 'warn') return 'border-[var(--warn-border)] bg-[var(--warn-soft)] text-warn'
  if (status === 'fail') return 'border-[var(--fail-border)] bg-[var(--fail-soft)] text-fail'
  return 'border-slate-500/30 bg-slate-500/10 text-muted-foreground'
}

function cellBgClass(status: AccountRiskLayerStatus): string {
  if (status === 'warn') return 'bg-[rgba(255,165,31,0.035)]'
  if (status === 'fail') return 'bg-[rgba(240,80,154,0.055)]'
  return ''
}

function canUseFinePointerHover(): boolean {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return false
  return window.matchMedia('(hover: hover) and (pointer: fine)').matches
}

interface TooltipState {
  id: string
  text: string
  pinned: boolean
  rect: { left: number; top: number; bottom: number; width: number }
}

function resolveOverallStatus(data: AccountRiskStateResponse): AccountRiskLayerStatus {
  const { overall, p1, p5, p8, p9 } = data
  const hasNaLayer = [p1, p5, p8, p9].some((layer) => layer.status === 'na' || layer.trigger_kind === 'na')
  if (overall.status === 'ok' && hasNaLayer) return 'na'
  return overall.status
}

function buildNaLayersSummary(data: AccountRiskStateResponse): string {
  const { p1, p5, p8, p9 } = data
  const layers = [
    { id: 'P1', status: p1.status, triggerKind: p1.trigger_kind, reasonCode: p1.reason_code },
    { id: 'P5', status: p5.status, triggerKind: p5.trigger_kind, reasonCode: p5.reason_code },
    { id: 'P8', status: p8.status, triggerKind: p8.trigger_kind, reasonCode: p8.reason_code },
    { id: 'P9', status: p9.status, triggerKind: p9.trigger_kind, reasonCode: p9.reason_code },
  ]
  const naLayers = layers.filter((l) => l.status === 'na' || l.triggerKind === 'na')
  const staleIds = naLayers.filter((l) => l.reasonCode.endsWith('_nav_stale')).map((l) => l.id)
  const missingIds = naLayers.filter((l) => !l.reasonCode.endsWith('_nav_stale')).map((l) => l.id)
  const parts: string[] = []
  if (missingIds.length > 0) parts.push(`${missingIds.join('／')} 無資料`)
  if (staleIds.length > 0) parts.push(`${staleIds.join('／')} 估值過期`)
  return parts.join(' · ')
}

function overallBadgeLabel(data: AccountRiskStateResponse): string {
  const { overall, p1, p5, p8, p9, cooldowns_state, stop_day_freeze } = data
  const failClosedLayers = [
    p1.trigger_kind === 'fail_closed' ? 'P1' : null,
    p5.trigger_kind === 'fail_closed' ? 'P5' : null,
    p8.trigger_kind === 'fail_closed' ? 'P8' : null,
    p9.trigger_kind === 'fail_closed' ? 'P9' : null,
  ].filter(Boolean) as string[]
  const breachHaltLayers = [
    p1.trigger_kind === 'breach' ? 'P1' : null,
    p8.trigger_kind === 'breach' ? 'P8' : null,
    p9.trigger_kind === 'breach' ? 'P9' : null,
  ].filter(Boolean) as string[]

  if (overall.new_buy_halt) {
    if (breachHaltLayers.length === 0 && failClosedLayers.length > 0) {
      return `${READ_FAIL_LABEL} · ${failClosedLayers.join(' / ')}`
    }
    return `停新買 · ${overall.halt_layers.join(' / ')}`
  }
  if (cooldowns_state.status === 'error' || stop_day_freeze.status === 'error') {
    return '讀取失敗 · 冷卻／凍結異常'
  }
  const naSummary = buildNaLayersSummary(data)
  if (overall.status === 'warn') {
    const base = `縮倉中 · P1／P5 ${fmtScale(overall.account_exposure_scale)}`
    return naSummary ? `${base} · ${naSummary}` : base
  }
  const effectiveStatus = resolveOverallStatus(data)
  if (effectiveStatus === 'na') {
    const okIds = [
      p1.status === 'ok' ? 'P1' : null,
      p5.status === 'ok' ? 'P5' : null,
      p8.status === 'ok' ? 'P8' : null,
      p9.status === 'ok' ? 'P9' : null,
    ].filter(Boolean) as string[]
    const parts: string[] = []
    if (okIds.length > 0) parts.push(`${okIds.join('／')} 正常`)
    if (naSummary) parts.push(naSummary)
    return parts.join(' · ') || '部分風控無資料'
  }
  return '帳戶層正常'
}

export function buildAccountRiskTooltips(data: AccountRiskStateResponse) {
  const { overall, p1, p5, p8, p9, cooldowns_state, stop_day_freeze } = data
  const cutoffDesc = data.cutoff_mode === 'intraday_before_open'
    ? '盤中 P1／P5 依 accountRiskCutoff 截斷於今日 09:00 開盤前（P1 看截至昨收快照）。'
    : '非盤中時段（盤後／休市）：P1／P5 讀至最新快照與成交。'

  const naSummary = buildNaLayersSummary(data)
  const overallTip = [
    '來源：GET /api/paper/account-risk-state（唯讀，60s 記憶體快取，UI 零重算）',
    overall.new_buy_halt
      ? `停新買（new_buy_halt=true）：${overall.halt_reasons.join(' | ') || overall.halt_layers.join(' / ')}`
      : naSummary
        ? `部分層缺資料或估值過期（${naSummary}）；交易端即時狀態可能與此處最後快照不同。`
        : '帳戶層（P1／P5／P8／P9）未觸發停新買。',
    `P1／P5 倍數：MIN(P1, P5) = ${fmtScale(overall.account_exposure_scale)}（另有 P6、市場風險共同決定實際總曝險 E；讀取失敗層不改動倍數）。`,
    overall.p9_target_exposure_pct != null
      ? `P9 鎖存覆寫：目標曝險降為 ${overall.p9_target_exposure_pct}% 並要求減碼（de_risk_existing_positions=true）。`
      : '註：S1 總開關、P3 市場風險、P6、P7 屬市場／系統層，另見「市場風險與進場卡控」。',
    cutoffDesc,
  ].join('\n')

  const scaleTip = [
    'P1／P5 倍數 = MIN(P1, P5)，資料來自 Worker 唯讀 API（60s 記憶體快取）。',
    '實際總曝險 E 取 P1、P5、P6 三層最小值（riskChain.ts EXPOSURE_SCALE_LAYERS），再乘上市場風險目標曝險。',
    'P1 停新買時停在 mddMultFloor 下限，不為 0；任一層讀取失敗時 fail-closed 停新買但不改動倍數；僅 P9 鎖存壓至目標曝險 0%。',
  ].join('\n')

  const p1Tip = p1.trigger_kind === 'fail_closed'
    ? [
      'P1 30 日滾動回撤（p1Mdd.ts）',
      `狀態：${READ_FAIL_LABEL}（不改動 P1／P5 倍數）`,
      `錯誤：${p1.read_error ?? 'unknown'}`,
      `門檻來源：${p1.threshold_source ?? '—'} · 狀態碼：${p1.reason_code}`,
    ].join('\n')
    : [
      `P1 30 日滾動回撤（p1Mdd.ts，${data.cutoff_mode === 'intraday_before_open' ? '盤中截至昨收快照' : '截至最新快照'}）`,
      `快照基準日：${p1.nav_date ?? '—'}`,
      `目前回撤：${fmtPctValue(p1.drawdown)}（30 日高點 $${fmtNum(p1.peak_nav_30d)} → 基準 $${fmtNum(p1.current_nav)}）`,
      `起縮門檻：${fmtPctCompact(p1.scale_start)}（trading:config.circuit.drawdownScaleStart）`,
      `停新買上限：${fmtPctCompact(p1.halt_threshold)}（${p1.threshold_source ?? 'trading:risk_config.portfolio.drawdownHalt'}）`,
      `曝險倍數：${fmtScale(p1.exposure_scale)}${p1.new_buy_halt && p1.mdd_mult_floor != null ? `（停新買下限 mddMultFloor=${fmtScale(p1.mdd_mult_floor)}）` : ''} · 狀態碼：${p1.reason_code}`,
    ].join('\n')

  const p5Tip = p5.trigger_kind === 'fail_closed'
    ? [
      'P5 lossGuard 停損筆數縮倉（p5Losses.ts）',
      `狀態：${READ_FAIL_LABEL}（不改動 P1／P5 倍數）`,
      `錯誤：${p5.read_error ?? 'unknown'}`,
      `狀態碼：${p5.reason_code}`,
    ].join('\n')
    : [
      'P5 lossGuard 停損筆數縮倉（p5Losses.ts，正常觸發為縮倉、不停買）',
      `通道：${p5.channel ?? '—'} · 近 ${p5.lookback_sessions ?? '—'} 交易日已平倉停損虧損 ${p5.losses ?? '—'}/${p5.total ?? '—'} 筆（門檻 ≥${p5.min_closed_trades ?? '—'} 筆，上限取最近 ${p5.max_closed_trades ?? '—'} 筆）`,
      p5.triggered
        ? `最新停損距今：age=${p5.age_sessions ?? '—'} 交易日 / 釋放窗 ${p5.release_after_sessions ?? '—'} 交易日 → 剩 ${p5.remaining_release_sessions ?? '—'} 交易日自動釋放`
        : `釋放窗：${p5.release_after_sessions ?? '—'} 交易日 · 策略縮倉倍數：${fmtScale(p5.policy_scale)}`,
      `目前倍數：${fmtScale(p5.exposure_scale)} · 狀態碼：${p5.reason_code}`,
    ].join('\n')

  const p8UpdatedAt = p8.updated_at ?? p9.updated_at
  const p8Tip = p8.trigger_kind === 'fail_closed'
    ? [
      'P8 單日虧損停新買（p8DailyPnl.ts，不鎖存、不改曝險）',
      `狀態：${READ_FAIL_LABEL}`,
      `錯誤：${p8.read_error ?? 'unknown'}`,
      `狀態碼：${p8.reason_code}`,
    ].join('\n')
    : p8.reason_code === 'p8_nav_stale'
      ? [
        'P8 單日虧損停新買（p8DailyPnl.ts，不鎖存、不改曝險）',
        `狀態：盤中估值過期（最後更新 ${formatTwTime(p8UpdatedAt)} TW，已逾 5 分鐘未更新；僅影響顯示，交易端仍以即時報價為準）。`,
        `最後紀錄損益：${fmtSignedCurrency(p8.pnl)}（${fmtSignedPctFraction(p8.pnl_pct, 2)}），基準 ${p8.previous_session ?? '—'} 收盤 $${fmtNum(p8.previous_nav)}`,
        `設定門檻（OR 觸發）：≤ ${fmtCompactCurrency(p8.limit_abs)} 或 ≤ ${fmtSignedPctFraction(p8.limit_pct, 2)}`,
        `狀態碼：${p8.reason_code}`,
      ].join('\n')
      : p8.trigger_kind === 'na'
        ? [
          'P8 單日虧損停新買（p8DailyPnl.ts，不鎖存、不改曝險）',
          data.cutoff_mode === 'intraday_before_open'
            ? '盤中尚無當日 P9 估值列，待首次盤中估值寫入後開始計算。'
            : '今日收盤快照尚未寫入，待收盤快照完成後計算。',
          `設定門檻（OR 觸發）：≤ ${fmtCompactCurrency(p8.limit_abs)} 或 ≤ ${fmtSignedPctFraction(p8.limit_pct, 2)}`,
          `狀態碼：${p8.reason_code}`,
        ].join('\n')
        : [
          'P8 單日虧損停新買（p8DailyPnl.ts，不鎖存、每輪重算、不影響總曝險）',
          `今日損益：${fmtSignedCurrency(p8.pnl)}（${fmtSignedPctFraction(p8.pnl_pct, 2)}），基準 ${p8.previous_session ?? '—'} 收盤 $${fmtNum(p8.previous_nav)}`,
          `估值來源：${p8.basis === 'p9_last_nav' ? `P9 當日 last_nav${p8UpdatedAt ? `（${formatTwTime(p8UpdatedAt)} TW）` : ''}` : '當日收盤快照'}（$${fmtNum(p8.current_nav)}）`,
          `雙門檻（OR 觸發）：≤ ${fmtCompactCurrency(p8.limit_abs)}（hit_abs=${String(p8.hit_abs)}）或 ≤ ${fmtSignedPctFraction(p8.limit_pct, 2)}（hit_pct=${String(p8.hit_pct)}）`,
          p8.new_buy_halt
            ? '動作：目前停止新買，每輪重算（虧損縮回門檻內即恢復；只有 P9 為當日鎖存）'
            : `狀態碼：${p8.reason_code}`,
        ].join('\n')

  const p9Tip = p9.trigger_kind === 'fail_closed'
    ? [
      'P9 盤中回撤停買（paper_intraday_nav_risk_v1 唯讀 SELECT）',
      p9.latched
        ? `狀態：鎖存 LATCHED ＋ ${READ_FAIL_LABEL}（維持目標曝險 0% 並要求減碼）`
        : `狀態：${READ_FAIL_LABEL}（不要求減碼、不改動倍數）`,
      `錯誤：${p9.read_error ?? 'unknown'}`,
      `狀態碼：${p9.reason_code}`,
    ].join('\n')
    : p9.reason_code === 'p9_nav_stale'
      ? [
        'P9 盤中回撤停買（paper_intraday_nav_risk_v1 唯讀 SELECT）',
        `狀態：盤中估值過期（最後更新 ${formatTwTime(p9.updated_at)} TW，已逾 5 分鐘未更新；僅影響顯示）。`,
        `最後紀錄峰值→現值回撤：${fmtPctValue(p9.drawdown, 2)}（峰值 $${fmtNum(p9.peak_nav)} → $${fmtNum(p9.last_nav)}）`,
        `鎖存停買門檻：${fmtPctValue(p9.halt_threshold, 2)}（trading:risk_config.portfolio.intradayDrawdownHalt）`,
        `狀態碼：${p9.reason_code}`,
      ].join('\n')
      : p9.trigger_kind === 'na'
        ? [
          'P9 盤中回撤停買（paper_intraday_nav_risk_v1 唯讀 SELECT）',
          '尚無當日盤中峰值紀錄（盤前或尚未執行首次盤中估值）。',
          `鎖存停買門檻：${fmtPctValue(p9.halt_threshold, 2)}（trading:risk_config.portfolio.intradayDrawdownHalt）`,
          `狀態碼：${p9.reason_code}`,
        ].join('\n')
        : [
          'P9 盤中回撤停買（paper_intraday_nav_risk_v1 唯讀 SELECT）',
          `當日峰值→現值回撤：${fmtPctValue(p9.drawdown, 2)}（峰值 $${fmtNum(p9.peak_nav)} → $${fmtNum(p9.last_nav)}）`,
          `鎖存停買門檻：${fmtPctValue(p9.halt_threshold, 2)}（trading:risk_config.portfolio.intradayDrawdownHalt）`,
          p9.latched
            ? 'OR-Latch 鎖存：本日即使反彈仍維持停買，目標曝險降為 0% 並要求減碼（de_risk_existing_positions=true），下個交易日重置。'
            : `當日鎖存（latched）：否 · 最後更新：${formatTwTime(p9.updated_at)} TW`,
          `狀態碼：${p9.reason_code}`,
        ].join('\n')

  const cooldownErrorTip = [
    'KV 出場冷卻清單讀取失敗（不靜默當成無冷卻，且本次結果不寫入快取）',
    `錯誤：${cooldowns_state.error ?? 'unknown'}`,
  ].join('\n')

  const freezeTip = stop_day_freeze.status === 'error'
    ? [
      `KV key：paper:stop_day_freeze:${data.trade_date}`,
      `讀取失敗：${stop_day_freeze.error ?? 'unknown'}`,
    ].join('\n')
    : [
      `KV key：paper:stop_day_freeze:${data.trade_date}`,
      `由 ${stop_day_freeze.trigger_symbol ?? '—'} (${stop_day_freeze.category ?? '—'}) 於 ${formatTwDateTimeShort(stop_day_freeze.set_at)} TW 觸發`,
      '效果：1) 本日暫停出場後自動補位（re-rank）；2) 當天重跑盤前選股時也會清空待買單（pendingBuyOrchestrator.ts，reason: stop_day_freeze）。',
    ].join('\n')

  return { overallTip, scaleTip, p1Tip, p5Tip, p8Tip, p9Tip, cooldownErrorTip, freezeTip }
}

function cooldownItemTip(item: AccountRiskStateResponse['cooldowns_state']['items'][number]): string {
  const ttlText = item.days != null
    ? `設定天數 ${item.days} × 1.5 個日曆天 ＝ TTL ${(item.days * 1.5).toFixed(1)} 天`
    : '依 KV expiration 判定'
  return [
    `KV key：paper:cooldown:${item.symbol}（postExit.ts）`,
    `出場類別：${item.category}（${ttlText}）`,
    `設定時間：${formatTwDateTimeShort(item.set_at)} TW`,
    `KV 到期時間：${formatTwDateTimeShort(item.expires_at)} TW（直讀 KV expiration，到期前禁止 L4 回買）`,
  ].join('\n')
}

function p1StatusLabel(p1: AccountRiskStateResponse['p1']): string {
  if (p1.trigger_kind === 'fail_closed') return READ_FAIL_LABEL
  if (p1.trigger_kind === 'na') return '待快照'
  if (p1.trigger_kind === 'breach') return `停新買 · 曝險 ${fmtScale(p1.exposure_scale)}`
  if (p1.trigger_kind === 'scale') return `動態縮倉 ${fmtScale(p1.exposure_scale)}`
  return '正常'
}

function p5StatusLabel(p5: AccountRiskStateResponse['p5']): string {
  if (p5.trigger_kind === 'fail_closed') return READ_FAIL_LABEL
  if (p5.triggered) return `縮倉 ${fmtScale(p5.exposure_scale)}`
  return '正常'
}

function p8StatusLabel(p8: AccountRiskStateResponse['p8'], fallbackUpdatedAt: string | null): string {
  if (p8.trigger_kind === 'fail_closed') return READ_FAIL_LABEL
  if (p8.reason_code === 'p8_nav_stale') return `估值過期（最後 ${formatTwTime(p8.updated_at ?? fallbackUpdatedAt)}）`
  if (p8.trigger_kind === 'na') return '待估值'
  if (p8.new_buy_halt) return '停新買 HALT'
  return '未觸發'
}

function p9StatusLabel(p9: AccountRiskStateResponse['p9']): string {
  if (p9.trigger_kind === 'fail_closed') return READ_FAIL_LABEL
  if (p9.reason_code === 'p9_nav_stale') return `估值過期（最後 ${formatTwTime(p9.updated_at)}）`
  if (p9.trigger_kind === 'na') return '待估值'
  if (p9.latched) return '鎖存 LATCHED'
  return '未觸發'
}

function p1ExpectedDate(data: AccountRiskStateResponse): string | null {
  return data.p1.expected_nav_date ?? (data.cutoff_mode === 'intraday_before_open' ? data.p8.previous_session : data.trade_date)
}

function p1CutoffLabel(data: AccountRiskStateResponse): string {
  const expected = p1ExpectedDate(data)
  if (data.p1.nav_date && expected && data.p1.nav_date !== expected) {
    return `截至 ${data.p1.nav_date.slice(5)}`
  }
  return data.cutoff_mode === 'intraday_before_open' ? '截至昨收' : '截至收盤'
}

export function AccountRiskPanelBody({ data }: { data: AccountRiskStateResponse }) {
  const { overall, p1, p5, p8, p9, cooldowns_state: cooldownsState, stop_day_freeze: stopDayFreeze } = data
  const rootRef = useRef<HTMLElement | null>(null)
  const [tooltip, setTooltip] = useState<TooltipState | null>(null)
  const tips = buildAccountRiskTooltips(data)

  const handleInteract = useCallback((id: string, text: string, el: HTMLElement) => {
    setTooltip((prev) => {
      if (prev && prev.id === id && prev.pinned) return null
      const r = el.getBoundingClientRect()
      return {
        id,
        text,
        pinned: true,
        rect: { left: r.left, top: r.top, bottom: r.bottom, width: r.width },
      }
    })
  }, [])

  const interactiveProps = (id: string, text: string) => ({
    role: 'button' as const,
    tabIndex: 0,
    'data-risk-tip-id': id,
    'aria-expanded': tooltip?.id === id,
    onMouseEnter: (e: MouseEvent<HTMLElement>) => {
      if (!canUseFinePointerHover()) return
      setTooltip((prev) => (prev?.pinned ? prev : {
        id,
        text,
        pinned: false,
        rect: (() => {
          const r = e.currentTarget.getBoundingClientRect()
          return { left: r.left, top: r.top, bottom: r.bottom, width: r.width }
        })(),
      }))
    },
    onMouseLeave: () => {
      if (!canUseFinePointerHover()) return
      setTooltip((prev) => (prev && !prev.pinned && prev.id === id ? null : prev))
    },
    onClick: (e: MouseEvent<HTMLElement>) => {
      e.stopPropagation()
      handleInteract(id, text, e.currentTarget)
    },
    onKeyDown: (e: KeyboardEvent<HTMLElement>) => {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault()
        e.stopPropagation()
        handleInteract(id, text, e.currentTarget)
      }
    },
  })

  useEffect(() => {
    if (!tooltip) return
    const onDocClick = (e: Event) => {
      const target = e.target as HTMLElement | null
      if (target?.closest?.('[data-testid="account-risk-tooltip"]')) return
      if (target?.closest?.('[data-risk-tip-id]')) return
      setTooltip(null)
    }
    const onKey = (e: globalThis.KeyboardEvent) => {
      if (e.key === 'Escape') setTooltip(null)
    }
    document.addEventListener('click', onDocClick)
    document.addEventListener('keydown', onKey)
    return () => {
      document.removeEventListener('click', onDocClick)
      document.removeEventListener('keydown', onKey)
    }
  }, [tooltip])

  // Dynamic P1 gauge math (zero hardcoded thresholds)
  const p1Halt = p1.halt_threshold
  const p1Start = p1.scale_start
  const p1AxisMax = p1Halt != null && p1Halt > 0 ? p1Halt * (4 / 3) : null
  const p1StartPos = p1AxisMax != null && p1Start != null ? Math.min(100, Math.max(0, (p1Start / p1AxisMax) * 100)) : null
  const p1HaltPos = p1AxisMax != null && p1Halt != null ? Math.min(100, Math.max(0, (p1Halt / p1AxisMax) * 100)) : null
  const p1ValPos = p1AxisMax != null && p1.drawdown != null ? Math.min(100, Math.max(0, (p1.drawdown / p1AxisMax) * 100)) : null

  // Dynamic P5 visual counts (zero hardcoded thresholds)
  const p5MaxSlots = p5.max_closed_trades != null && p5.max_closed_trades > 0 ? p5.max_closed_trades : 0
  const p5MinTrig = p5.min_closed_trades != null && p5.min_closed_trades > 0 ? p5.min_closed_trades : 0
  const p5ReleaseSlots = p5.release_after_sessions != null && p5.release_after_sessions > 0 ? p5.release_after_sessions : 0

  // Dynamic P8 dual-track math (F3: zero synthetic amber threshold)
  const p8LimitPctAbs = p8.limit_pct != null ? Math.abs(p8.limit_pct) : null
  const p8LimitAbsVal = p8.limit_abs != null ? Math.abs(p8.limit_abs) : null
  const p8LossPct = p8.pnl_pct != null ? Math.max(0, -p8.pnl_pct) : 0
  const p8LossAbs = p8.pnl != null ? Math.max(0, -p8.pnl) : 0
  const p8PctPos = p8LimitPctAbs != null && p8LimitPctAbs > 0 ? Math.min(100, (p8LossPct / (p8LimitPctAbs * (4 / 3))) * 100) : 0
  const p8AbsPos = p8LimitAbsVal != null && p8LimitAbsVal > 0 ? Math.min(100, (p8LossAbs / (p8LimitAbsVal * (4 / 3))) * 100) : 0
  const p8PctColor = p8.hit_pct ? 'var(--fail)' : 'var(--muted-foreground)'
  const p8AbsColor = p8.hit_abs ? 'var(--fail)' : 'var(--muted-foreground)'

  // Dynamic P9 gauge math (F3: zero synthetic amber threshold)
  const p9Halt = p9.halt_threshold
  const p9AxisMax = p9Halt != null && p9Halt > 0 ? p9Halt * (4 / 3) : null
  const p9HaltPos = p9AxisMax != null && p9Halt != null ? (p9Halt / p9AxisMax) * 100 : null
  const p9ValPos = p9AxisMax != null && p9.drawdown != null ? Math.min(100, Math.max(0, (p9.drawdown / p9AxisMax) * 100)) : null

  const isP8Stale = p8.reason_code === 'p8_nav_stale'
  const isP9Stale = p9.reason_code === 'p9_nav_stale'
  const p8UpdatedAt = p8.updated_at ?? p9.updated_at
  const p8ShowNumbers = p8.trigger_kind !== 'fail_closed' && (p8.trigger_kind !== 'na' || isP8Stale)
  const p9ShowNumbers = p9.trigger_kind !== 'fail_closed' && (p9.trigger_kind !== 'na' || isP9Stale)
  const effectiveOverallStatus = resolveOverallStatus(data)
  const expectedP1Date = p1ExpectedDate(data)
  const p1NavIsLagging = Boolean(p1.nav_date && expectedP1Date && p1.nav_date !== expectedP1Date)
  const scaleWarn = overall.account_exposure_scale < 1
  const asOfTw = `${formatTwDateTimeShort(data.as_of)} TW`

  const tooltipStyle = (() => {
    if (!tooltip) return undefined
    const vw = typeof window !== 'undefined' ? window.innerWidth : 1440
    const vh = typeof window !== 'undefined' ? window.innerHeight : 900
    const maxW = Math.min(360, vw - 16)
    const desiredLeft = tooltip.rect.left + Math.min(tooltip.rect.width * 0.15, 24)
    const left = Math.max(8, Math.min(desiredLeft, vw - maxW - 8))
    const preferBelow = tooltip.rect.bottom + 180 <= vh
    if (preferBelow) {
      return { left, top: Math.min(vh - 48, tooltip.rect.bottom + 6), maxWidth: maxW }
    }
    return { left, bottom: Math.max(8, vh - tooltip.rect.top + 6), maxWidth: maxW }
  })()

  return (
    <section
      ref={rootRef}
      aria-label="帳戶風控防線"
      data-testid="account-risk-panel"
      className="min-w-0 overflow-hidden rounded-[10px] border border-[var(--border-subtle)] bg-[var(--bg-1)]"
    >
      {/* Header Bar */}
      <header className="flex flex-wrap items-center justify-between gap-x-2.5 gap-y-1 border-b border-[var(--border-subtle)] px-3.5 py-1.5">
        <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
          <h2 className="text-[0.8125rem] font-semibold text-foreground">帳戶風控防線</h2>
          <span className="text-xs text-muted-foreground">
            P1 回撤 · P5 lossGuard · P8 單日 · P9 盤中 · 出場冷卻
          </span>
          <span
            {...interactiveProps('overall', tips.overallTip)}
            data-testid="account-risk-overall-badge"
            className={`inline-flex cursor-pointer items-center gap-1 rounded-full border px-2 py-px text-xs font-semibold leading-snug whitespace-nowrap ${pillClass(effectiveOverallStatus)}`}
          >
            <StatusIcon tone={effectiveOverallStatus} size={10} />
            {overallBadgeLabel(data)}
          </span>
        </div>

        <div
          {...interactiveProps('scale', tips.scaleTip)}
          className="sv-num flex cursor-pointer flex-wrap items-center gap-x-1.5 gap-y-0.5 text-xs text-muted-foreground"
        >
          <span>
            P1／P5 倍數{' '}
            <strong className={scaleWarn ? 'font-semibold text-warn' : 'font-semibold text-foreground'}>
              {fmtScale(overall.account_exposure_scale)}
            </strong>
          </span>
          <span className="rounded border border-[var(--border-subtle)] bg-[var(--bg-2)] px-1.5 text-[0.6875rem] text-muted-foreground">
            另有 P6、市場風險
          </span>
          {overall.p9_target_exposure_pct != null && (
            <>
              <span>·</span>
              <span className="font-semibold text-fail">P9 目標曝險 {overall.p9_target_exposure_pct}%</span>
            </>
          )}
          <span>·</span>
          <span>{asOfTw}</span>
        </div>
      </header>

      {/* 4-Column Horizontal Gauge Strip (Plan A: 4 cols xl+, 2 cols sm-lg incl. 1024px, 1 col mobile) */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4">
        {/* P1: 30d Rolling MDD */}
        <div
          {...interactiveProps('p1', tips.p1Tip)}
          data-testid="risk-cell-p1"
          className={`relative cursor-pointer border-b border-[var(--border-subtle)] px-3.5 py-2 transition-colors hover:bg-white/[0.02] sm:border-r xl:border-b-0 ${cellBgClass(p1.status)}`}
        >
          <div className="flex items-center justify-between gap-1.5">
            <span className="inline-flex items-center gap-1 text-xs font-semibold text-foreground">
              <span className="sv-num rounded border border-border bg-[var(--bg-3)] px-1 text-[0.6875rem] font-bold text-muted-foreground">P1</span>
              30 日回撤
              <span className="rounded bg-white/[0.06] px-1 text-[0.6875rem] font-medium text-muted-foreground">
                {p1CutoffLabel(data)}
              </span>
            </span>
            <span className={`inline-flex items-center gap-1 whitespace-nowrap text-xs font-semibold ${statusTextClass(p1.status)}`}>
              <StatusIcon tone={p1.status as StatusTone} size={9} />
              {p1StatusLabel(p1)}
            </span>
          </div>

          <div className="mt-0.5 flex flex-wrap items-baseline gap-1.5">
            {p1.trigger_kind === 'fail_closed' ? (
              <span className="text-sm font-bold leading-tight text-fail">{READ_FAIL_LABEL}</span>
            ) : p1.trigger_kind === 'na' ? (
              <span className="sv-num text-sm font-semibold leading-tight text-muted-foreground">快照不足</span>
            ) : (
              <span className={`sv-num text-base font-bold leading-tight ${valueTextClass(p1.status)}`}>
                -{fmtPctValue(p1.drawdown, 2)}
              </span>
            )}
            {p1Halt != null && (
              <span className="sv-num text-xs text-muted-foreground">停買上限 -{fmtPctCompact(p1Halt)}</span>
            )}
          </div>

          <div className="relative my-1 h-3 overflow-visible rounded-[2px]">
            <div className="absolute inset-0 flex overflow-hidden rounded-[2px]">
              {p1StartPos != null && p1HaltPos != null ? (
                <>
                  <div className="bg-foreground/[0.075]" style={{ width: `${p1StartPos}%` }} />
                  <div className="bg-foreground/[0.155]" style={{ width: `${Math.max(0, p1HaltPos - p1StartPos)}%` }} />
                  <div className="bg-foreground/[0.245]" style={{ width: `${Math.max(0, 100 - p1HaltPos)}%` }} />
                </>
              ) : (
                <div className="w-full bg-foreground/[0.075]" />
              )}
            </div>
            {p1ValPos != null && p1.trigger_kind !== 'fail_closed' && (
              <div
                className="absolute left-0 top-1/2 h-1.5 -translate-y-1/2 rounded-r-[2px]"
                style={{ width: `${Math.max(1.2, p1ValPos)}%`, backgroundColor: statusFillColor(p1.status) }}
              />
            )}
            {p1StartPos != null && (
              <div
                className="absolute -inset-y-0.5 z-[2] -translate-x-1/2 border-l border-dashed border-foreground/75"
                style={{ left: `${p1StartPos}%` }}
              />
            )}
            {p1HaltPos != null && (
              <div
                className="absolute -inset-y-0.5 z-[2] w-0.5 -translate-x-1/2 rounded-[1px] bg-foreground"
                style={{ left: `${p1HaltPos}%` }}
              />
            )}
          </div>

          <div className="sv-num relative h-3.5 text-[0.6875rem] leading-none text-muted-foreground">
            <span className="absolute left-0 top-0 whitespace-nowrap">0%</span>
            {p1StartPos != null && p1Start != null && (
              <span className="absolute top-0 -translate-x-1/2 whitespace-nowrap" style={{ left: `${p1StartPos}%` }}>
                起縮 {fmtPctCompact(p1Start)}
              </span>
            )}
            {p1HaltPos != null && p1Halt != null && (
              <span className="absolute top-0 -translate-x-1/2 whitespace-nowrap" style={{ left: `${p1HaltPos}%` }}>
                停買 {fmtPctCompact(p1Halt)}
              </span>
            )}
            {p1AxisMax != null && (
              <span className="absolute right-0 top-0 whitespace-nowrap">{fmtPctCompact(p1AxisMax)}</span>
            )}
          </div>

          <div className="sv-num mt-0.5 flex items-center justify-between gap-1.5 text-[0.6875rem] text-muted-foreground">
            <span>
              {p1.trigger_kind === 'fail_closed'
                ? '停新買 · 倍數不變'
                : p1.new_buy_halt
                  ? `停新買 · 曝險下限 ${fmtScale(p1.exposure_scale)}`
                  : `曝險倍數 ${fmtScale(p1.exposure_scale)}`}
            </span>
            <span>
              {p1.nav_date && p1.current_nav != null
                ? `${p1NavIsLagging ? '快照' : data.cutoff_mode === 'intraday_before_open' ? '昨收' : '收盤'} ${p1.nav_date.slice(5)} $${fmtNum(p1.current_nav)}`
                : '—'}
            </span>
          </div>
        </div>

        {/* P5: lossGuard */}
        <div
          {...interactiveProps('p5', tips.p5Tip)}
          data-testid="risk-cell-p5"
          className={`relative cursor-pointer border-b border-[var(--border-subtle)] px-3.5 py-2 transition-colors hover:bg-white/[0.02] xl:border-b-0 xl:border-r ${cellBgClass(p5.status)}`}
        >
          <div className="flex items-center justify-between gap-1.5">
            <span className="inline-flex items-center gap-1 text-xs font-semibold text-foreground">
              <span className="sv-num rounded border border-border bg-[var(--bg-3)] px-1 text-[0.6875rem] font-bold text-muted-foreground">P5</span>
              lossGuard 縮倉
            </span>
            <span className={`inline-flex items-center gap-1 whitespace-nowrap text-xs font-semibold ${statusTextClass(p5.status)}`}>
              <StatusIcon tone={p5.status as StatusTone} size={9} />
              {p5StatusLabel(p5)}
            </span>
          </div>

          <div className="mt-0.5 flex flex-wrap items-baseline gap-1.5">
            {p5.trigger_kind === 'fail_closed' ? (
              <span className="text-sm font-bold leading-tight text-fail">{READ_FAIL_LABEL}</span>
            ) : (
              <span className={`sv-num text-base font-bold leading-tight ${valueTextClass(p5.status)}`}>
                {fmtScale(p5.exposure_scale)}
              </span>
            )}
            {p5.trigger_kind !== 'fail_closed' && (
              <span className="sv-num text-xs text-muted-foreground">
                {p5.triggered
                  ? `釋放剩 ${p5.remaining_release_sessions ?? '—'} 交易日`
                  : `停損 ${p5.losses ?? 0}/${p5.total ?? 0}（≥${p5.min_closed_trades ?? '—'} 縮至 ${fmtScale(p5.policy_scale)}）`}
              </span>
            )}
          </div>

          <div className="my-1 flex flex-col gap-1">
            <div className="flex items-center justify-between gap-1.5">
              <div className="inline-flex items-center gap-[3px]">
                {p5MaxSlots > 0 ? Array.from({ length: p5MaxSlots }, (_, i) => {
                  const losses = p5.losses ?? 0
                  const total = p5.total ?? 0
                  const isLoss = p5.trigger_kind !== 'fail_closed' && i < losses
                  const isPass = p5.trigger_kind !== 'fail_closed' && !isLoss && i < total
                  const isThresh = i === p5MinTrig - 1
                  return (
                    <span
                      key={i}
                      className={`h-2.5 w-3 rounded-[2px] border ${
                        isLoss
                          ? 'border-[rgba(255,165,31,0.7)] bg-warn'
                          : isPass
                            ? 'border-white/[0.06] bg-[rgba(169,178,195,0.32)]'
                            : 'border-white/[0.06] bg-[var(--na)]'
                      } ${isThresh ? 'shadow-[inset_-1px_0_0_rgba(243,245,248,0.65)]' : ''}`}
                    />
                  )
                }) : (
                  <span className="h-2.5 w-16 rounded-[2px] bg-[var(--na)]" />
                )}
              </div>
              <span className="sv-num text-[0.6875rem] text-muted-foreground">
                {p5.trigger_kind === 'fail_closed' ? '停新買 · 倍數不變' : `虧損停損 ${p5.losses ?? 0}/${p5.total ?? 0}`}
              </span>
            </div>

            <div
              className="grid h-[7px] gap-0.5"
              style={{ gridTemplateColumns: `repeat(${Math.max(1, p5ReleaseSlots)}, minmax(0, 1fr))` }}
            >
              {p5ReleaseSlots > 0 ? Array.from({ length: p5ReleaseSlots }, (_, i) => {
                let cls = 'bg-foreground/[0.075]'
                if (p5.trigger_kind === 'fail_closed') {
                  cls = 'bg-[var(--fail-soft)]'
                } else if (!p5.triggered) {
                  cls = 'bg-[rgba(20,224,192,0.22)]'
                } else if (i < (p5.age_sessions ?? 0)) {
                  cls = 'bg-[rgba(255,165,31,0.38)]'
                } else {
                  cls = 'bg-warn'
                }
                return <span key={i} className={`rounded-[1.5px] ${cls}`} />
              }) : (
                <span className="rounded-[1.5px] bg-foreground/[0.075]" />
              )}
            </div>
          </div>

          <div className="sv-num mt-0.5 flex items-center justify-between gap-1.5 text-[0.6875rem] text-muted-foreground">
            <span>
              {p5.trigger_kind === 'fail_closed'
                ? '讀取失敗（fail-closed）'
                : p5.triggered
                  ? `已過 ${p5.age_sessions ?? '—'}/${p5.release_after_sessions ?? '—'} 交易日`
                  : `觀察窗 ${p5.lookback_sessions ?? '—'} 日 · 不停買`}
            </span>
            <span>channel: {p5.channel ?? '—'}</span>
          </div>
        </div>

        {/* P8: Daily P&L Dual-Limit Halt */}
        <div
          {...interactiveProps('p8', tips.p8Tip)}
          data-testid="risk-cell-p8"
          className={`relative cursor-pointer border-b border-[var(--border-subtle)] px-3.5 py-2 transition-colors hover:bg-white/[0.02] sm:border-b-0 sm:border-r ${cellBgClass(p8.status)}`}
        >
          <div className="flex items-center justify-between gap-1.5">
            <span className="inline-flex items-center gap-1 text-xs font-semibold text-foreground">
              <span className="sv-num rounded border border-border bg-[var(--bg-3)] px-1 text-[0.6875rem] font-bold text-muted-foreground">P8</span>
              單日虧損停新買
            </span>
            <span className={`inline-flex items-center gap-1 whitespace-nowrap text-xs font-semibold ${statusTextClass(p8.status)}`}>
              <StatusIcon tone={p8.status as StatusTone} size={9} />
              {p8StatusLabel(p8, p9.updated_at)}
            </span>
          </div>

          <div className="mt-0.5 flex flex-wrap items-baseline gap-1.5">
            {p8.trigger_kind === 'fail_closed' ? (
              <span className="text-sm font-bold leading-tight text-fail">{READ_FAIL_LABEL}</span>
            ) : p8.trigger_kind === 'na' && (!isP8Stale || p8.pnl == null) ? (
              <span className="sv-num text-sm font-semibold leading-tight text-muted-foreground">待估值</span>
            ) : (
              <>
                <span className={`sv-num text-base font-bold leading-tight ${valueTextClass(p8.status)}`}>
                  {fmtSignedCurrency(p8.pnl)}
                </span>
                <span className="sv-num text-xs text-muted-foreground">
                  {fmtSignedPctFraction(p8.pnl_pct, 2)}
                </span>
              </>
            )}
          </div>

          <div className="my-1 flex flex-col gap-1">
            {/* Pct track (NO synthetic amber zone) */}
            <div className="grid grid-cols-[2rem_minmax(2.5rem,1fr)_minmax(7rem,auto)] items-center gap-1.5">
              <span className="sv-num text-[0.6875rem] text-muted-foreground">比例</span>
              <div className="relative h-2 overflow-visible rounded-[2px] bg-foreground/[0.075]">
                <div className="absolute inset-y-0 right-0 w-[25%] rounded-r-[2px] bg-foreground/[0.245]" />
                {p8ShowNumbers && p8LossPct > 0 && (
                  <div
                    className="absolute left-0 top-1/2 h-1 -translate-y-1/2 rounded-r-[2px]"
                    style={{ width: `${Math.max(2, p8PctPos)}%`, backgroundColor: isP8Stale ? 'var(--muted-foreground)' : p8PctColor }}
                  />
                )}
                <div className="absolute -inset-y-0.5 left-[75%] w-[1.5px] -translate-x-1/2 bg-foreground" />
              </div>
              <span className="sv-num whitespace-nowrap text-right text-[0.6875rem] text-muted-foreground">
                {!p8ShowNumbers || p8.pnl_pct == null || !Number.isFinite(p8.pnl_pct)
                  ? '—'
                  : p8.pnl_pct < 0
                    ? `${(p8.pnl_pct * 100).toFixed(2)}%`
                    : '0.00%'} / {p8.limit_pct != null && Number.isFinite(p8.limit_pct) ? `-${fmtPctCompact(Math.abs(p8.limit_pct))}` : '—'}
              </span>
            </div>

            {/* Abs TWD track (NO synthetic amber zone) */}
            <div className="grid grid-cols-[2rem_minmax(2.5rem,1fr)_minmax(7rem,auto)] items-center gap-1.5">
              <span className="sv-num text-[0.6875rem] text-muted-foreground">金額</span>
              <div className="relative h-2 overflow-visible rounded-[2px] bg-foreground/[0.075]">
                <div className="absolute inset-y-0 right-0 w-[25%] rounded-r-[2px] bg-foreground/[0.245]" />
                {p8ShowNumbers && p8LossAbs > 0 && (
                  <div
                    className="absolute left-0 top-1/2 h-1 -translate-y-1/2 rounded-r-[2px]"
                    style={{ width: `${Math.max(2, p8AbsPos)}%`, backgroundColor: isP8Stale ? 'var(--muted-foreground)' : p8AbsColor }}
                  />
                )}
                <div className="absolute -inset-y-0.5 left-[75%] w-[1.5px] -translate-x-1/2 bg-foreground" />
              </div>
              <span className="sv-num whitespace-nowrap text-right text-[0.6875rem] text-muted-foreground">
                {!p8ShowNumbers || p8.pnl == null || !Number.isFinite(p8.pnl)
                  ? '—'
                  : p8.pnl < 0
                    ? fmtCompactCurrency(p8.pnl)
                    : '$0'} / {fmtCompactCurrency(p8.limit_abs)}
              </span>
            </div>
          </div>

          <div className="sv-num mt-0.5 flex items-center justify-between gap-1.5 text-[0.6875rem] text-muted-foreground">
            <span>{p8.trigger_kind === 'fail_closed' ? '停新買 · 倍數不變' : isP8Stale ? '盤中估值逾 5 分鐘未更新' : '每輪重算 · 不改曝險'}</span>
            <span>
              {p8.previous_session
                ? `昨收 ${p8.previous_session.slice(5)}${p8.basis === 'p9_last_nav' && p8UpdatedAt ? ` · ${formatTwTime(p8UpdatedAt)} TW` : ''}`
                : p8.trigger_kind === 'fail_closed'
                  ? '—'
                  : '待當日估值'}
            </span>
          </div>
        </div>

        {/* P9: Intraday Peak-to-Trough Drawdown */}
        <div
          {...interactiveProps('p9', tips.p9Tip)}
          data-testid="risk-cell-p9"
          className={`relative cursor-pointer px-3.5 py-2 transition-colors hover:bg-white/[0.02] ${cellBgClass(p9.status)}`}
        >
          <div className="flex items-center justify-between gap-1.5">
            <span className="inline-flex items-center gap-1 text-xs font-semibold text-foreground">
              <span className="sv-num rounded border border-border bg-[var(--bg-3)] px-1 text-[0.6875rem] font-bold text-muted-foreground">P9</span>
              盤中回撤停買
            </span>
            {p9.latched ? (
              <span className="inline-flex items-center gap-1 rounded border border-[var(--fail-border)] bg-[var(--fail-soft)] px-1.5 text-[0.6875rem] font-bold text-fail">
                鎖存 LATCHED
              </span>
            ) : (
              <span className={`inline-flex items-center gap-1 whitespace-nowrap text-xs font-semibold ${statusTextClass(p9.status)}`}>
                <StatusIcon tone={p9.status as StatusTone} size={9} />
                {p9StatusLabel(p9)}
              </span>
            )}
          </div>

          <div className="mt-0.5 flex flex-wrap items-baseline gap-1.5">
            {p9.trigger_kind === 'fail_closed' ? (
              <span className="text-sm font-bold leading-tight text-fail">{READ_FAIL_LABEL}</span>
            ) : p9.trigger_kind === 'na' && (!isP9Stale || p9.drawdown == null) ? (
              <span className="sv-num text-sm font-semibold leading-tight text-muted-foreground">待盤中估值</span>
            ) : (
              <span className={`sv-num text-base font-bold leading-tight ${valueTextClass(p9.status)}`}>
                -{fmtPctValue(p9.drawdown, 2)}
              </span>
            )}
            {p9Halt != null && (
              <span className="sv-num text-xs text-muted-foreground">鎖存門檻 -{fmtPctCompact(p9Halt)}</span>
            )}
          </div>

          <div className="relative my-1 h-3 overflow-visible rounded-[2px]">
            <div className="absolute inset-0 flex overflow-hidden rounded-[2px]">
              <div className="bg-foreground/[0.075]" style={{ width: `${p9HaltPos ?? 75}%` }} />
              <div className="bg-foreground/[0.245]" style={{ width: `${100 - (p9HaltPos ?? 75)}%` }} />
            </div>
            {p9ValPos != null && p9ShowNumbers && (
              <div
                className="absolute left-0 top-1/2 h-1.5 -translate-y-1/2 rounded-r-[2px]"
                style={{ width: `${Math.max(1.2, p9ValPos)}%`, backgroundColor: statusFillColor(p9.status) }}
              />
            )}
            {p9HaltPos != null && (
              <div
                className="absolute -inset-y-0.5 z-[2] w-0.5 -translate-x-1/2 rounded-[1px] bg-foreground"
                style={{ left: `${p9HaltPos}%` }}
              />
            )}
          </div>

          <div className="sv-num relative h-3.5 text-[0.6875rem] leading-none text-muted-foreground">
            <span className="absolute left-0 top-0 whitespace-nowrap">0%</span>
            {p9HaltPos != null && p9Halt != null && (
              <span className="absolute top-0 -translate-x-1/2 whitespace-nowrap" style={{ left: `${p9HaltPos}%` }}>
                鎖存 {fmtPctCompact(p9Halt)}
              </span>
            )}
            {p9AxisMax != null && (
              <span className="absolute right-0 top-0 whitespace-nowrap">{fmtPctCompact(p9AxisMax)}</span>
            )}
          </div>

          <div className="sv-num mt-0.5 flex items-center justify-between gap-1.5 text-[0.6875rem] text-muted-foreground">
            <span>
              {p9.de_risk_existing_positions
                ? '目標曝險 0% · 要求減碼'
                : p9.trigger_kind === 'fail_closed'
                  ? '停新買 · 不減碼'
                  : p9.peak_nav != null
                    ? `峰值 $${fmtNum(p9.peak_nav)}`
                    : '尚未建立當日峰值'}
            </span>
            <span>{p9.updated_at ? `${formatTwTime(p9.updated_at)} TW` : '—'}</span>
          </div>
        </div>
      </div>

      {/* Bottom Cooldown Strip + Stop-Day Freeze (always visible, zero collapse) */}
      <div
        data-testid="risk-cooldown-bar"
        className="flex flex-wrap items-center gap-x-2 gap-y-1 border-t border-[var(--border-subtle)] bg-[rgba(22,25,34,0.55)] px-3.5 py-1.5 text-xs"
      >
        <span className="inline-flex items-center gap-1.5 font-semibold text-muted-foreground">
          出場冷卻
          <span className="sv-num rounded-full bg-[var(--bg-3)] px-1.5 text-[0.6875rem] text-muted-foreground">
            {cooldownsState.status === 'error' ? '!' : cooldownsState.items.length}
          </span>
        </span>

        {cooldownsState.status === 'error' ? (
          <span
            {...interactiveProps('cooldown-error', tips.cooldownErrorTip)}
            data-testid="cooldown-read-error"
            className="inline-flex cursor-pointer items-center gap-1 rounded border border-[var(--fail-border)] bg-[var(--fail-soft)] px-2 py-px text-xs font-semibold text-fail"
          >
            <StatusIcon tone="fail" size={9} />
            冷卻清單讀取失敗（不視為無冷卻）
          </span>
        ) : cooldownsState.items.length === 0 ? (
          <span className="text-xs text-muted-foreground">目前無冷卻標的（L4 可自由選股）</span>
        ) : (
          cooldownsState.items.map((item) => (
            <span
              key={item.symbol}
              {...interactiveProps(`cooldown-${item.symbol}`, cooldownItemTip(item))}
              className="inline-flex cursor-pointer items-center gap-1.5 rounded-full border border-border bg-[var(--bg-2)] px-2 py-px text-xs text-foreground transition-colors hover:border-[var(--border-strong)] hover:bg-[var(--bg-3)]"
            >
              <strong className="sv-num font-semibold">{item.symbol}</strong>
              <span className="text-muted-foreground">{item.name}</span>
              <span className={`text-[0.6875rem] font-semibold ${item.category === 'HardStop' ? 'text-fail' : 'text-warn'}`}>
                {item.category}
              </span>
              {item.expires_date_tw && (
                <span className="sv-num text-[0.6875rem] text-muted-foreground">至 {item.expires_date_tw}</span>
              )}
            </span>
          ))
        )}

        {stopDayFreeze.status === 'error' ? (
          <span
            {...interactiveProps('stop-day-freeze', tips.freezeTip)}
            data-testid="stop-day-freeze-error"
            className="inline-flex cursor-pointer items-center gap-1 rounded border border-[var(--fail-border)] bg-[var(--fail-soft)] px-2 py-px text-[0.6875rem] font-semibold text-fail sm:ml-auto"
          >
            <StatusIcon tone="fail" size={9} />
            停損凍結狀態讀取失敗
          </span>
        ) : stopDayFreeze.active ? (
          <span
            {...interactiveProps('stop-day-freeze', tips.freezeTip)}
            data-testid="stop-day-freeze-chip"
            className="inline-flex cursor-pointer items-center gap-1 rounded border border-[var(--fail-border)] bg-[var(--fail-soft)] px-2 py-px text-[0.6875rem] font-semibold text-fail sm:ml-auto"
          >
            <StatusIcon tone="fail" size={9} />
            停損當日凍結{stopDayFreeze.trigger_symbol ? ` · ${stopDayFreeze.trigger_symbol}` : ''}
          </span>
        ) : null}
      </div>

      {/* Interactive Tooltip Popover (hover on desktop fine pointer, tap/click toggle on mobile & desktop) */}
      {tooltip && tooltipStyle && (
        <div
          role="tooltip"
          data-testid="account-risk-tooltip"
          data-tip-for={tooltip.id}
          style={{
            position: 'fixed',
            left: tooltipStyle.left,
            ...(tooltipStyle.top != null ? { top: tooltipStyle.top } : {}),
            ...(tooltipStyle.bottom != null ? { bottom: tooltipStyle.bottom } : {}),
            maxWidth: tooltipStyle.maxWidth,
            zIndex: 60,
          }}
          className="rounded-md border border-[var(--border-strong)] bg-[rgba(12,14,20,0.97)] px-2.5 py-2 text-xs leading-relaxed text-foreground shadow-[0_8px_24px_rgba(0,0,0,0.6)] whitespace-pre-line"
        >
          <div className="flex items-start justify-between gap-2">
            <span>{tooltip.text}</span>
            {tooltip.pinned && (
              <button
                type="button"
                aria-label="關閉說明"
                onClick={(e) => {
                  e.stopPropagation()
                  setTooltip(null)
                }}
                className="shrink-0 rounded px-1 text-xs text-muted-foreground hover:bg-white/10 hover:text-foreground"
              >
                ✕
              </button>
            )}
          </div>
        </div>
      )}
    </section>
  )
}

function isTWMarketOpen(nowMs = Date.now()): boolean {
  const tw = new Date(nowMs + 8 * 3600_000)
  if ([0, 6].includes(tw.getUTCDay())) return false
  const mins = tw.getUTCHours() * 60 + tw.getUTCMinutes()
  return mins >= 9 * 60 && mins <= 13 * 60 + 35
}

export function AccountRiskPanel() {
  const { data, isLoading, isError, refetch } = useQuery({
    queryKey: ['paper', 'account-risk-state'],
    queryFn: async () => {
      const { paperApi } = await import('@/lib/api')
      return paperApi.accountRiskState()
    },
    staleTime: 60_000,
    refetchInterval: () => (isTWMarketOpen() ? 60_000 : false),
    refetchIntervalInBackground: false,
  })

  if (isLoading) {
    return (
      <section className="min-w-0 rounded-[10px] border border-[var(--border-subtle)] bg-[var(--bg-1)]">
        <DataState kind="loading" title="帳戶風控防線載入中" minHeight={140} />
      </section>
    )
  }

  if (isError || !data) {
    return (
      <section className="min-w-0 rounded-[10px] border border-[var(--border-subtle)] bg-[var(--bg-1)]">
        <DataState
          kind="error"
          title="帳戶風控讀取失敗，狀態不明"
          hint="無法取得 GET /api/paper/account-risk-state"
          onRetry={() => { void refetch() }}
        />
      </section>
    )
  }

  return <AccountRiskPanelBody data={data} />
}
