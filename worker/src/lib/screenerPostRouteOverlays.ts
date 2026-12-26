/** Original formal post-route mutations, shared with frozen per-slate replay.
 * Pure: no live reads, persistence, model fitting or changed economic gates.
 */
import { buildScoreV2Components, readScoreV2Snapshot, type ScoreV2StorageRow } from './scoreV2Taxonomy'
import { recordPostRouteExternalVeto } from './screenerPostOverlaySeed'
import type { SymbolExternalEvidenceRiskOverlay } from './newsThemeRiskOverlay'

export interface OverlayCandidate { symbol: string; name?: string | null; score: number; reason: string; score_components?: string | null }
export interface OverlayEvent {
  symbol: string; name?: string | null; stage: string; decision: 'observe' | 'drop'; reasonCode: string;
  scoreBefore?: number | null; scoreAfter?: number | null; evidence?: Record<string, unknown>
}
export interface OverlayThemeContext {
  hotConcepts: Set<string>; symbolConceptTags: Map<string, string[]>; conceptBuzzScore: Map<string, number>;
  conceptCrowding: Map<string, number>; conceptEvidenceBreakdown: Map<string, Record<string, number>>
}
function round1(value: number): number { return Math.round(value * 10) / 10 }

function clampScore(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, Number.isFinite(value) ? value : min))
}

export function applyScoreV2NewsThemeAdjustment(
  candidate: { score: number; score_components?: string | null },
  requestedDelta: number,
  reason: string,
  riskFlags: string[] = [],
): number {
  const snapshot = readScoreV2Snapshot({ score_components: candidate.score_components } as ScoreV2StorageRow)
  if (!snapshot) return 0
  const riskAdjustment = requestedDelta < 0 ? requestedDelta : 0
  if (riskAdjustment === 0) return 0
  const alphaAdjustment = round1((snapshot.alphaAdjustment ?? 0) + riskAdjustment)
  const payload = buildScoreV2Components({
    ...snapshot.components,
    newsTheme: snapshot.components.newsTheme,
    technicalBreakdown: snapshot.technicalBreakdown,
    riskFlags: [...snapshot.riskFlags, ...riskFlags],
    reasons: [...snapshot.reasons, reason],
  })
  const finalScore = clampScore(round1(payload.total + alphaAdjustment), 0, 100)
  candidate.score_components = JSON.stringify({
    ...payload,
    alphaAdjustment,
    finalScore,
  })
  const appliedRankingDelta = round1(riskAdjustment)
  candidate.score = round1(candidate.score + appliedRankingDelta)
  return appliedRankingDelta
}

/** News sentiment tilt. Formal runtime screener fixes `enabled: false` (Wei 2026-12-05: TW news is
 * shadow-only; no KV switch). When off the score is untouched and each candidate with a non-zero
 * requested tilt still gets a shadow event saying what the tilt would have done. */
export function applyScreenerNewsSentiment(scored: OverlayCandidate[], overlayEligibleSymbols: Set<string>,
  newsAgg: Array<{ symbol: string; sentiment: string; cnt: number }>, options: { enabled: boolean }): OverlayEvent[] {
      const sentimentMap = new Map<string, { pos: number; neg: number; total: number }>()
      for (const r of (newsAgg ?? [])) {
        if (!sentimentMap.has(r.symbol)) sentimentMap.set(r.symbol, { pos: 0, neg: 0, total: 0 })
        const s = sentimentMap.get(r.symbol)!
        s.total += r.cnt
        if (r.sentiment === 'positive') s.pos += r.cnt
        if (r.sentiment === 'negative') s.neg += r.cnt
      }

      const events: OverlayEvent[] = []
      for (const c of scored) {
        if (!overlayEligibleSymbols.has(c.symbol)) continue
        const s = sentimentMap.get(c.symbol)
        if (!s || s.total === 0) continue
        const posRatio = s.pos / s.total
        const negRatio = s.neg / s.total
        const [requestedDelta, reason, riskFlags]: [number, string, string[]] =
          posRatio > 0.6 ? [5, 'positive_news_sentiment', []]
            : posRatio > 0.4 ? [3, 'positive_news_sentiment', []]
              : negRatio > 0.4 ? [-3, 'negative_news_sentiment', ['negative_news_sentiment']]
                : [0, '', []]
        if (requestedDelta === 0) continue
        const before = c.score
        const appliedDelta = options.enabled
          ? applyScoreV2NewsThemeAdjustment(c, requestedDelta, reason, riskFlags)
          : 0
        // Same adjustment on a copy: the points the tilt would have moved the score by.
        const wouldApplyDelta = options.enabled
          ? appliedDelta
          : applyScoreV2NewsThemeAdjustment({ score: c.score, score_components: c.score_components }, requestedDelta, reason, riskFlags)
        events.push({
          symbol: c.symbol,
          name: c.name,
          stage: 'news_sentiment',
          decision: 'observe',
          reasonCode: options.enabled ? reason : `${reason}_shadow`,
          scoreBefore: before,
          scoreAfter: c.score,
          evidence: { enabled: options.enabled, pos: s.pos, neg: s.neg, total: s.total,
            requestedDelta, appliedDelta, wouldApplyDelta },
        })
      }
      return events
}

export function applyScreenerBuzz(scored: OverlayCandidate[], overlayEligibleSymbols: Set<string>, context: OverlayThemeContext) {
  const { hotConcepts, symbolConceptTags, conceptBuzzScore, conceptCrowding, conceptEvidenceBreakdown } = context
  const events: OverlayEvent[] = []
  for (const c of scored) {
    if (!overlayEligibleSymbols.has(c.symbol)) continue
    const tags = symbolConceptTags.get(c.symbol) ?? []
    const matchedHot = tags.filter(t => hotConcepts.has(t))
    if (matchedHot.length > 0) {
      const bestTag = matchedHot
        .map(tag => ({ tag, score: conceptBuzzScore.get(tag) ?? 0, crowding: conceptCrowding.get(tag) ?? 1 }))
        .sort((a, b) => b.score - a.score)[0]
      const sourceStrength = Math.max(0, bestTag?.score ?? 0)
      const crowdingPenalty = Math.min(2, Math.log10(Math.max(1, bestTag?.crowding ?? 1)))
      const buzzBonus = Math.max(0, Math.min(4, sourceStrength * 1.5 + matchedHot.length - crowdingPenalty))
      const before = c.score
      const appliedBuzzBonus = applyScoreV2NewsThemeAdjustment(c, buzzBonus, `buzz_evidence:${bestTag.tag}`)
      if (appliedBuzzBonus <= 0) continue
      c.reason += ` | buzz_evidence:${bestTag.tag}+${appliedBuzzBonus.toFixed(1)}`
      events.push({
        symbol: c.symbol,
        name: c.name,
        stage: 'buzz_evidence',
        decision: 'observe',
        reasonCode: 'weighted_keyword_evidence',
        scoreBefore: before,
        scoreAfter: c.score,
        evidence: {
          concept: bestTag.tag,
          matchedHot,
          sourceStrength,
          sourceBreakdown: conceptEvidenceBreakdown.get(bestTag.tag) ?? {},
          crowding: bestTag.crowding,
          crowdingPenalty,
          buzzBonus,
          appliedBuzzBonus,
        },
      })
    }
  }
  return events
}

export function applyScreenerExternalRisk(scored: OverlayCandidate[], overlayEligibleSymbols: Set<string>,
  evidenceRisk: Map<string, SymbolExternalEvidenceRiskOverlay>, layer2CoarseQueueSeed: readonly { symbol: string }[],
  postL15SafetyExcludedSymbols: Set<string>) {
  const events: OverlayEvent[] = []
    let vetoed = 0
    let penalized = 0
    for (let i = scored.length - 1; i >= 0; i--) {
      const c = scored[i]
      if (!overlayEligibleSymbols.has(c.symbol)) continue
      const overlay = evidenceRisk.get(c.symbol)
      if (!overlay) continue
      if (overlay.action === 'veto') {
        vetoed++
        recordPostRouteExternalVeto(c.symbol, overlay, layer2CoarseQueueSeed, postL15SafetyExcludedSymbols)
        events.push({
          symbol: c.symbol,
          name: c.name,
          stage: 'external_evidence_risk',
          decision: 'drop',
          reasonCode: overlay.flags[0] ?? 'major_negative_event',
          scoreBefore: c.score,
          scoreAfter: null,
          evidence: { ...overlay },
        })
        scored.splice(i, 1)
        continue
      }
      const before = c.score
      const appliedPenalty = applyScoreV2NewsThemeAdjustment(c, overlay.penalty, overlay.flags[0] ?? 'external_evidence_risk', overlay.flags)
      if (appliedPenalty < 0) {
        penalized++
        c.reason += ` | risk_overlay:${overlay.flags[0] ?? 'external_evidence'}`
        events.push({
          symbol: c.symbol,
          name: c.name,
          stage: 'external_evidence_risk',
          decision: 'observe',
          reasonCode: overlay.flags[0] ?? 'external_evidence_risk',
          scoreBefore: before,
          scoreAfter: c.score,
          evidence: { ...overlay },
        })
      }
    }
  return { vetoed, penalized, events }
}

export function applyScreenerSelectionHistory(scored: OverlayCandidate[],
  selectionFlagMap: Map<string, { highFreq: boolean; newMoney: boolean; freq20d: number }>,
  highFreqPenalty: number, newMoneyBonus: number) {
  const events: OverlayEvent[] = []
    let highFreqAdjusted = 0
    let newMoneyAdjusted = 0
    for (const c of scored) {
      const flag = selectionFlagMap.get(c.symbol)
      if (!flag) continue
      if (flag.highFreq && highFreqPenalty > 0) {
        const before = c.score
        c.score -= highFreqPenalty
        c.reason += ` | high_freq_penalty -${highFreqPenalty}`
        highFreqAdjusted++
        events.push({
          symbol: c.symbol,
          name: c.name,
          stage: 'diversity_cooldown',
          decision: 'observe',
          reasonCode: 'high_frequency_cooldown',
          scoreBefore: before,
          scoreAfter: c.score,
          evidence: { freq20d: flag.freq20d, highFreqPenalty },
        })
      }
      if (flag.newMoney && newMoneyBonus > 0) {
        const before = c.score
        c.score += newMoneyBonus
        c.reason += ` | new_money +${newMoneyBonus}`
        newMoneyAdjusted++
        events.push({
          symbol: c.symbol,
          name: c.name,
          stage: 'diversity_cooldown',
          decision: 'observe',
          reasonCode: 'new_money_boost',
          scoreBefore: before,
          scoreAfter: c.score,
          evidence: { freq20d: flag.freq20d, newMoneyBonus },
        })
      }
    }
  return { highFreqAdjusted, newMoneyAdjusted, events }
}

export function applyScreenerForeignFlow(scored: OverlayCandidate[], foreignRows: Array<{ total_foreign_net: number }>): number | null {
  if (!foreignRows || foreignRows.length < 10) return null
  const buyDays = foreignRows.filter(r => r.total_foreign_net > 0).length
  const foreignBuyRatio = buyDays / foreignRows.length
  if (foreignBuyRatio < 0.35) for (const c of scored) c.score -= 3
  return foreignBuyRatio
}

/** DelistingMonitor reads stock_prices over the 8 calendar days endDate-7..endDate. */
export const DELISTING_MONITOR_WINDOW_DAYS = 8
export const DELISTING_MONITOR_DEFAULT_MAX_SESSIONS = 2

/** Weekdays of the DelistingMonitor window, oldest first. */
export function delistingMonitorWindowWeekdays(endDate: string): string[] {
  const end = /^\d{4}-\d{2}-\d{2}$/.test(endDate) ? Date.parse(`${endDate}T00:00:00Z`) : NaN
  if (!Number.isFinite(end)) throw new Error(`delisting_monitor_end_date_invalid:${endDate}`)
  const dates: string[] = []
  for (let back = DELISTING_MONITOR_WINDOW_DAYS - 1; back >= 0; back--) {
    const day = new Date(end - back * 86400_000)
    if (day.getUTCDay() !== 0 && day.getUTCDay() !== 6) dates.push(day.toISOString().slice(0, 10))
  }
  return dates
}

/** HL1-4#a: drop a symbol that printed at most min(configuredMax, expected - 1) sessions in the
 * window, where expected = window weekdays not marked `holiday:*`. A normal week expects >= 5
 * sessions, so the threshold stays configuredMax; a long closure lowers it so a window that holds
 * only one or two real sessions cannot clear the slate. */
export function resolveDelistingMonitorMaxSessions(expectedSessions: number, configuredMax: number): number {
  return Math.min(configuredMax, expectedSessions - 1)
}

export function applyScreenerRecentSessionSafety<T extends OverlayCandidate>(finalCandidates: T[],
  recentRows: Array<{ symbol: string; days_count: number }>, postL15SafetyExcludedSymbols: Set<string>,
  maxExcludedSessions: number = DELISTING_MONITOR_DEFAULT_MAX_SESSIONS) {
  const delistRisk = new Set<string>()
  for (const r of recentRows) if (r.days_count <= maxExcludedSessions) delistRisk.add(r.symbol)
  const removed = finalCandidates.filter(c => delistRisk.has(c.symbol))
  const events: OverlayEvent[] = []
  for (const candidate of removed) {
    const symbol = String(candidate.symbol || '').trim().toUpperCase()
    if (!symbol) continue
    postL15SafetyExcludedSymbols.add(symbol)
    events.push({ symbol, name: candidate.name, stage: 'l1_post_route_safety_gate', decision: 'drop',
      reasonCode: 'delisting_monitor_insufficient_recent_sessions', scoreBefore: Number(candidate.score ?? 0), scoreAfter: null,
      evidence: { canonical_l15_route_present: true, recent_market_sessions_max: maxExcludedSessions } })
  }
  for (let i = finalCandidates.length - 1; i >= 0; i--) {
    if (delistRisk.has(finalCandidates[i].symbol)) finalCandidates.splice(i, 1)
  }
  return { removed, events }
}
