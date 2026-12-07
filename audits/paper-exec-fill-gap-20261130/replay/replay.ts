/**
 * PAPER-EXEC-FILL-GAP E6: read-only replay of the swing entry rule on historical Shioaji 1-minute kbars.
 *
 * It imports the Worker's own second-breakout code (assessSecondBreakout / authorizeSecondBreakout /
 * recoverSecondBreakout), so the replayed rule is the deployed one, and compares three execution policies on the
 * same signals:
 *   P0 window30  : deployed before E1 - a passed signal may submit for 30 minutes.
 *   P1 deadline  : E1 - a passed signal may submit until the L4 entry deadline (default 13:20).
 *   P2 fallback  : P1 for a signal before --fallback-at; a candidate with no signal by then buys with a limit at maxBuyPrice
 *                  until the deadline (decided at --fallback-at, no look-ahead; it may buy a name whose signal never passes).
 * Each policy fills at the first minute whose open passes the recovery checks (chase, limit-up, window); P2's
 * fallback fills at min(open, maxBuyPrice) on the first minute whose low reaches maxBuyPrice.
 * Book availability (spread, depth, odd-lot) is NOT modelled: the result is the rule's reach, not the book's; a bar
 * open stands in for the ask and a touch for a fill (both optimistic). The reference is the raw previous close, not
 * the exchange reference price, so ex-dividend days have a shifted limit-up.
 * Returns are close-to-close proxies (T, T+1, T+3, T+5 sessions), gross and net of a round-trip cost; the deployed
 * swing exits are not replayed.
 *
 * Network: only GET-equivalent reads (POST /kbars/batch is a read) against S12_RESEARCH_KBARS_URL with
 * PROXY_SERVICE_TOKEN from the environment; the token is never printed. Raw responses are cached under --cache,
 * so a rerun with --offline makes no request. Nothing is written to D1, KV or R2.
 */
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs'
import { join } from 'node:path'
import { assessSecondBreakout, authorizeSecondBreakout, recoverSecondBreakout, recoveryDeadline } from '../../../worker/src/lib/paperSecondBreakout'
import { previousAtrTR } from '../../../worker/src/lib/paperAtrOnce'
import { s12KbarRowToBar } from '../../../worker/src/lib/s12RuntimeBars'
import { normalizeTwLimitPrice } from '../../../worker/src/lib/twMarketRules'
import { resolveTwEquityPriceBand } from '../../../worker/src/lib/twEquityMarketContract'
import type { SwingEntryInput } from '../../../worker/src/lib/paperSwingPolicy'

type Bar = { startMs: number; open: number; high: number; low: number; close: number; volume: number }
type Row = { ts: string; open: number; high: number; low: number; close: number; volume?: number }
const MIN = 60_000, BENCH = '0050'
const arg = (name: string, fallback?: string) => {
  const i = process.argv.indexOf(`--${name}`)
  return i > 0 ? process.argv[i + 1] : fallback
}
const candidatesPath = arg('candidates')!, cacheDir = arg('cache')!, outDir = arg('out')!
const offline = process.argv.includes('--offline')
const chasePct = Number(arg('chase-pct', '0.018'))           // trading:config.position.strongBreakoutMaxEntryChasePct
const deadlineHHMM = arg('deadline', '13:20')                 // trading:config.position.l4EntryContinuationDeadline
const fallbackHHMM = arg('fallback-at', '13:00')
const costPct = Number(arg('cost-pct', '0.585'))              // buy+sell 0.1425% fee each + 0.3% tax, in %
if (!candidatesPath || !cacheDir || !outDir) throw new Error('usage: --candidates <csv> --cache <dir> --out <dir> [--offline]')
mkdirSync(cacheDir, { recursive: true }); mkdirSync(outDir, { recursive: true })

const tw = (date: string, hhmm: string) => Date.parse(`${date}T${hhmm}:00+08:00`)
const twDate = (ms: number) => new Date(ms + 8 * 3600_000).toISOString().slice(0, 10)
const addDays = (date: string, n: number) => new Date(Date.parse(date + 'T00:00:00Z') + n * 86400_000).toISOString().slice(0, 10)

const candidates = readFileSync(candidatesPath, 'utf8').trim().split('\n').slice(1).map(line => {
  const [trade_date, symbol, weight] = line.split(',')
  return { tradeDate: trade_date, symbol, weight: Number(weight) }
})

async function fetchDay(tradeDate: string, symbols: string[]): Promise<Record<string, Row[]>> {
  const file = join(cacheDir, `${tradeDate}.json`)
  if (existsSync(file)) {
    const cached = JSON.parse(readFileSync(file, 'utf8')) as Record<string, Row[]>
    if (symbols.every(s => s in cached)) return cached
  }
  if (offline) throw new Error(`offline: no cache for ${tradeDate}`)
  const url = String(process.env.S12_RESEARCH_KBARS_URL ?? '').replace(/\/+$/, '')
  const token = String(process.env.PROXY_SERVICE_TOKEN ?? '').trim()
  if (!url || !token) throw new Error('S12_RESEARCH_KBARS_URL and PROXY_SERVICE_TOKEN must be set (or use --offline)')
  // One 14-day window: the previous session (ATR warmup, reference close) through about five sessions after T.
  const body = { symbols, start: addDays(tradeDate, -5), end: addDays(tradeDate, 9), limit: 5000 }
  const response = await fetch(`${url}/kbars/batch`, {
    method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(body), signal: AbortSignal.timeout(180_000),
  })
  if (!response.ok) throw new Error(`kbars_batch_http_${response.status} ${tradeDate}`)
  const payload = await response.json() as { results?: { symbol: string; status: string; data: Row[]; detail?: string }[] }
  const out: Record<string, Row[]> = {}
  for (const r of payload.results ?? []) {
    if (r.status !== 'ok') throw new Error(`kbars_batch_symbol_error ${tradeDate} ${r.symbol}: ${r.detail ?? ''}`)
    out[r.symbol] = r.data
  }
  writeFileSync(file, JSON.stringify(out))
  return out
}

/** Research kbars carry closing timestamps; the swing code reads start labels (loadSwingMinuteBars). */
function sessionBars(rows: Row[], date: string): Bar[] {
  return rows.map(r => s12KbarRowToBar(r as any)).filter((b): b is Bar => b != null)
    .map(b => ({ ...b, startMs: b.startMs - MIN }))
    .filter(b => twDate(b.startMs) === date && b.startMs >= tw(date, '09:00') && b.startMs < tw(date, '13:30'))
    .sort((a, b) => a.startMs - b.startMs)
}
const sessions = (rows: Row[]) => [...new Set(rows.map(r => s12KbarRowToBar(r as any)).filter(Boolean).map(b => twDate(b!.startMs - MIN)))].sort()
const dayClose = (rows: Row[], date: string) => sessionBars(rows, date).at(-1)?.close ?? NaN

type Fill = { minute: string; price: number } | null
function forward(rows: Row[], benchRows: Row[], tradeDate: string, fill: Fill) {
  if (!fill) return {}
  const days = sessions(rows).filter(d => d >= tradeDate), bench = sessions(benchRows).filter(d => d >= tradeDate)
  const benchEntry = sessionBars(benchRows, tradeDate).find(b => b.startMs >= tw(tradeDate, fill.minute))?.open ?? NaN
  const out: Record<string, number | null> = {}
  for (const [label, n] of [['t0', 0], ['t1', 1], ['t3', 3], ['t5', 5]] as const) {
    const day = days[n], bday = bench[n]
    const gross = day ? (dayClose(rows, day) / fill.price - 1) * 100 : NaN
    const benchRet = bday ? (dayClose(benchRows, bday) / benchEntry - 1) * 100 : NaN
    out[`ret_${label}_gross_pct`] = Number.isFinite(gross) ? +gross.toFixed(3) : null
    out[`ret_${label}_net_pct`] = Number.isFinite(gross) ? +(gross - costPct).toFixed(3) : null
    out[`excess_${label}_net_pct`] = Number.isFinite(gross) && Number.isFinite(benchRet) ? +(gross - costPct - benchRet).toFixed(3) : null
  }
  return out
}
const hhmm = (ms: number) => new Date(ms + 8 * 3600_000).toISOString().slice(11, 16)

async function main() {
  const byDate = new Map<string, typeof candidates>()
  for (const c of candidates) byDate.set(c.tradeDate, [...(byDate.get(c.tradeDate) ?? []), c])
  const results: Record<string, unknown>[] = []
  for (const [tradeDate, list] of [...byDate].sort(([a], [b]) => a.localeCompare(b))) {
    const data = await fetchDay(tradeDate, [...new Set([...list.map(c => c.symbol), BENCH])])
    const benchRows = data[BENCH] ?? []
    const benchSessions = sessions(benchRows), previousSession = benchSessions.filter(d => d < tradeDate).at(-1)
    for (const c of list) {
      const base: Record<string, unknown> = { trade_date: tradeDate, symbol: c.symbol, weight: c.weight }
      const rows = data[c.symbol] ?? []
      const bars = sessionBars(rows, tradeDate), benchBars = sessionBars(benchRows, tradeDate)
      if (!previousSession || bars.length < 20 || benchBars.length < 20) { results.push({ ...base, status: 'data_missing', bars: bars.length }); continue }
      const previousClose = dayClose(rows, previousSession), benchmarkPreviousClose = dayClose(benchRows, previousSession)
      const orHigh = Math.max(...bars.filter(b => b.startMs < tw(tradeDate, '09:15')).map(b => b.high))
      const maxBuyPrice = normalizeTwLimitPrice(orHigh * (1 + chasePct), 'buy')
      const limitUp = resolveTwEquityPriceBand(previousClose).limitUp ?? NaN
      const priorTR = previousAtrTR(sessionBars(rows, previousSession), previousSession, previousClose, previousClose)
      const deadline = tw(tradeDate, deadlineHHMM)
      const input = (nowMs: number, entryDeadlineMs: number | null): SwingEntryInput => ({
        tradeDate, nowMs, label: 'start', bars: bars.filter(b => b.startMs < nowMs), benchmarkBars: benchBars.filter(b => b.startMs < nowMs),
        previousClose, benchmarkPreviousClose, previousSession,
        // MA60 is evidence only (R2b); the replay has no 60-session benchmark history and does not need it.
        benchmarkPriorCloses: benchSessions.filter(d => d < tradeDate).map(d => ({ date: d, close: dayClose(benchRows, d) })),
        quote: { price: bars.filter(b => b.startMs < nowMs).at(-1)?.close ?? previousClose, observedAtMs: nowMs },
        limitUp, maxBuyPrice, boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
        quoteMaxAgeMs: 90_000, entryDeadlineMs,
      })
      // The live system re-assesses on each completed 5-minute bar; the first pass latches (paper_second_breakout_state_v2).
      let evidence: ReturnType<typeof assessSecondBreakout> | null = null
      for (let now = tw(tradeDate, '09:20'); now <= tw(tradeDate, '13:20'); now += 5 * MIN) {
        const e = assessSecondBreakout(input(now, deadline), priorTR)
        if (e.status === 'unknown') { evidence = e; break }
        if (e.status === 'passed') { evidence = e; break }
        evidence = e
      }
      const trigger = evidence?.status === 'passed' ? evidence.triggerMs! : null
      const fillFor = (entryDeadlineMs: number | null): Fill => {
        if (!trigger) return null
        const saved = authorizeSecondBreakout(input(trigger + 1, entryDeadlineMs), evidence as any)
        if (!saved.authorization) return null
        const until = recoveryDeadline(tradeDate, trigger, entryDeadlineMs)
        for (const b of bars.filter(b => b.startMs >= trigger && b.startMs < until)) {
          const d = recoverSecondBreakout(saved, { nowMs: b.startMs, price: b.open, observedAtMs: b.startMs, planReady: true, candidateAllowed: true, quoteMaxAgeMs: 90_000 })
          if (d?.action === 'pass') return { minute: hhmm(b.startMs), price: b.open }
        }
        return null
      }
      const p0 = fillFor(null), p1 = fillFor(deadline)
      // No look-ahead: the fallback decision is made at --fallback-at from what is known then (no trigger yet).
      let p2: Fill = trigger && trigger < tw(tradeDate, fallbackHHMM) ? p1 : null
      if (!trigger || trigger >= tw(tradeDate, fallbackHHMM)) {
        for (const b of bars.filter(b => b.startMs >= tw(tradeDate, fallbackHHMM) && b.startMs < deadline)) {
          if (b.low <= maxBuyPrice && b.open < limitUp) { p2 = { minute: hhmm(b.startMs), price: Math.min(b.open, maxBuyPrice) }; break }
        }
      }
      results.push({ ...base, status: evidence?.status ?? 'none', reason: evidence?.reason ?? null,
        trigger: trigger ? hhmm(trigger) : null, trigger_kind: evidence?.triggerKind ?? null,
        previous_close: previousClose, or_high: orHigh, max_buy_price: maxBuyPrice, limit_up: limitUp,
        p0_window30: p0, p1_deadline: p1, p2_fallback: p2,
        p0: forward(rows, benchRows, tradeDate, p0), p1: forward(rows, benchRows, tradeDate, p1), p2: forward(rows, benchRows, tradeDate, p2) })
    }
  }
  writeFileSync(join(outDir, 'replay_rows.json'), JSON.stringify(results, null, 1))
  const usable = results.filter(r => r.status !== 'data_missing')
  const summary: Record<string, unknown> = {
    candidates: results.length, data_missing: results.length - usable.length,
    signal_passed: usable.filter(r => r.status === 'passed').length,
    signal_unknown: usable.filter(r => r.status === 'unknown').length,
    params: { chasePct, deadline: deadlineHHMM, fallbackAt: fallbackHHMM, costPct },
  }
  for (const p of ['p0', 'p1', 'p2'] as const) {
    const key = { p0: 'p0_window30', p1: 'p1_deadline', p2: 'p2_fallback' }[p]
    const filled = usable.filter(r => r[key])
    const stat = (field: string) => {
      const xs = filled.map(r => (r[p] as any)[field]).filter((x: unknown): x is number => typeof x === 'number')
      const ws = filled.filter(r => typeof (r[p] as any)[field] === 'number').map(r => Number(r.weight))
      const wsum = ws.reduce((a, b) => a + b, 0)
      return xs.length ? { n: xs.length, mean: +(xs.reduce((a, b) => a + b, 0) / xs.length).toFixed(3),
        weighted_mean: +(xs.reduce((a, x, i) => a + x * ws[i], 0) / wsum).toFixed(3),
        weight_pp: +(wsum * 100).toFixed(2) } : { n: 0 }
    }
    summary[key] = { filled: filled.length, fill_weight_pp: +(filled.reduce((a, r) => a + Number(r.weight), 0) * 100).toFixed(2),
      ret_t1_net: stat('ret_t1_net_pct'), ret_t5_net: stat('ret_t5_net_pct'), excess_t5_net: stat('excess_t5_net_pct') }
  }
  writeFileSync(join(outDir, 'replay_summary.json'), JSON.stringify(summary, null, 1))
  console.log(JSON.stringify(summary, null, 1))
}
main().catch(error => { console.error(String(error instanceof Error ? error.message : error)); process.exit(1) })
