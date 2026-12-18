import type { IntradayRollingBar } from './intradayTechnicalSnapshot'

export interface S12KbarRow {
  ts?: string | null
  time?: string | null
  datetime?: string | null
  open?: number | string | null
  high?: number | string | null
  low?: number | string | null
  close?: number | string | null
  volume?: number | string | null
}

function finiteNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

export function parseTwKbarTimeMs(value: unknown): number | null {
  if (!value) return null
  const text = String(value).trim()
  if (/^\d{10,19}$/.test(text)) {
    const raw = Number(text)
    if (!Number.isFinite(raw)) return null
    if (text.length >= 18) return Math.floor(raw / 1_000_000)
    if (text.length >= 15) return Math.floor(raw / 1_000)
    if (text.length >= 13) return Math.floor(raw)
    return Math.floor(raw * 1000)
  }
  const direct = /(?:Z|[+-]\d{2}:?\d{2})$/.test(text) ? Date.parse(text) : Number.NaN
  if (Number.isFinite(direct)) return direct
  const match = text.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?/)
  if (!match) {
    const parsed = Date.parse(text)
    return Number.isFinite(parsed) ? parsed : null
  }
  const [, y, mo, d, h, mi, s] = match
  return Date.UTC(Number(y), Number(mo) - 1, Number(d), Number(h) - 8, Number(mi), Number(s ?? 0))
}

export function s12KbarRowToBar(row: S12KbarRow): IntradayRollingBar | null {
  const startMs = parseTwKbarTimeMs(row.ts ?? row.time ?? row.datetime)
  const open = finiteNumber(row.open)
  const high = finiteNumber(row.high)
  const low = finiteNumber(row.low)
  const close = finiteNumber(row.close)
  if (startMs == null || open == null || high == null || low == null || close == null) return null
  return {
    startMs,
    open,
    high: Math.max(high, open, close),
    low: Math.min(low, open, close),
    close,
    volume: Math.max(0, finiteNumber(row.volume) ?? 0),
  }
}

// shioaji-research (SDK api.kbars / tick warmup) labels a minute by its END: 09:01 is 09:00-09:01 and the
// 13:30 closing auction is 13:29-13:30. Every Worker reader and isTwSessionTime use START labels, so the
// research boundary converts exactly once here; the proxy streaming bars are start-labelled already.
export function s12ResearchKbarRowToBar(row: S12KbarRow): IntradayRollingBar | null {
  const bar = s12KbarRowToBar(row)
  return bar ? { ...bar, startMs: bar.startMs - 60_000 } : null
}
