/**
 * Stored v2 drift verification (board#750 / #732 D3 Phase 1).
 *
 * Kept separate from `marketRiskStressV2.ts` so the live scoring path (`marketRiskRuntime.ts` ->
 * `marketRiskStressV2.ts`) has zero import edge to `LEGACY_V2_MEMBER_RULES_20261217`.
 */
import type { RiskConfig, StoredRiskV2Policy } from './riskConfig'
import type { RiskLevel } from './marketRiskStressV2'
import {
  computeStoredRiskV2,
  storedRiskV2FromQuality,
  storedRiskV2MemberRulesDigest,
  validRiskLevelThresholds,
  validStoredRiskV2MemberRules,
  validStoredRiskV2Policy,
} from './marketRiskStressV2'
import { LEGACY_V2_MEMBER_RULES_20261217 } from './marketRiskStressV2LegacySnapshot'
import { canonicalRiskJson, riskPacketChecksum } from './riskPacketCodec'

export interface StoredRiskV2DriftResult {
  date: string | null
  /** False when the stored row is not what its own quality receipt and echoed KV policy recompute to. */
  ok: boolean
  mismatches: string[]
  /** The KV policy echoed in the row differs from the current KV (expected after a KV change; not a drift). */
  policyChanged: boolean
  /** Level the runtime would derive today from the same receipt under the current KV. */
  currentLevel: RiskLevel | null
}

const LEGACY_POLICY_KEYS = ['group_caps', 'foreign_net_5d_trigger', 'margin_ratio_pct', 'thresholds', 'v1_thresholds'] as const

function isLegacyPreCutoverEchoedPolicy(echoed: unknown): echoed is Record<string, any> {
  if (!echoed || typeof echoed !== 'object' || Array.isArray(echoed)) return false
  const record = echoed as Record<string, unknown>
  return record.member_rules === undefined
    && record.member_rules_digest === undefined
    && record.foreign_net_5d_trigger === 'net_sell'
    && Object.keys(record).every(key => (LEGACY_POLICY_KEYS as readonly string[]).includes(key))
}

/**
 * Drift check for a market_risk_stress_v2 row: its columns, checksum and quality checksum must agree with the
 * json, and the json must equal a recompute of the quality receipt under the KV policy echoed in the row (the
 * KV of the write). Post-cutover rows carry `policy.member_rules` and `policy.member_rules_digest`; pre-cutover
 * rows without `member_rules` replay strictly against `LEGACY_V2_MEMBER_RULES_20261217`.
 * The runtime never reads this row (it recomputes from the receipt with the current KV), so a mismatch means
 * the audit row no longer describes what the code computes and must alert.
 */
export async function storedRiskV2Drift(
  row: Record<string, any> | null | undefined,
  quality: Record<string, any> | null | undefined,
  currentPortfolio: RiskConfig['portfolio'],
): Promise<StoredRiskV2DriftResult> {
  const mismatches: string[] = []
  const date = typeof row?.date === 'string' ? row.date : null
  const result = (policyChanged = false, currentLevel: RiskLevel | null = null): StoredRiskV2DriftResult =>
    ({ date, ok: mismatches.length === 0, mismatches, policyChanged, currentLevel })
  if (!row || !quality) { mismatches.push(row ? 'quality_missing' : 'row_missing'); return result() }
  let stored: any, receipt: any
  try { stored = JSON.parse(row.json) } catch { mismatches.push('json_invalid'); return result() }
  try { receipt = JSON.parse(quality.json) } catch { mismatches.push('quality_json_invalid'); return result() }
  if (await riskPacketChecksum(stored) !== row.checksum) mismatches.push('checksum')
  if (await riskPacketChecksum(receipt) !== quality.checksum) mismatches.push('quality_checksum_invalid')
  if (row.quality_checksum !== quality.checksum) mismatches.push('quality_checksum')
  for (const key of ['date', 'schema_version', 'status', 'score', 'calibrated_score', 'level'])
    if (stored?.[key] !== row[key]) mismatches.push('column_' + key)
  if (receipt?.date !== row.date) mismatches.push('quality_date')
  const echoed = stored?.policy
  const legacyRow = isLegacyPreCutoverEchoedPolicy(echoed)
  if (!legacyRow) {
    if (!echoed || typeof echoed !== 'object' || Array.isArray(echoed) || 'foreign_net_5d_trigger' in echoed
      || !validStoredRiskV2MemberRules(echoed.member_rules)
      || typeof echoed.member_rules_digest !== 'string'
      || echoed.member_rules_digest !== storedRiskV2MemberRulesDigest(echoed.member_rules)) {
      mismatches.push('echoed_policy_invalid')
      return result()
    }
  }
  const policy: StoredRiskV2Policy = {
    groupCaps: echoed?.group_caps,
    marginRatioPct: echoed?.margin_ratio_pct,
    memberRules: legacyRow ? LEGACY_V2_MEMBER_RULES_20261217 : echoed.member_rules,
  }
  if (!validStoredRiskV2Policy(policy) || !validRiskLevelThresholds(echoed?.thresholds) || !validRiskLevelThresholds(echoed?.v1_thresholds)
    || !['upper_bound', 'omit'].includes(stored?.missing_policy) || !receipt?.inputs || typeof receipt.inputs !== 'object') {
    mismatches.push('echoed_policy_invalid')
    return result()
  }
  const recomputed = computeStoredRiskV2({
    date: row.date, inputs: receipt.inputs, marginSource: receipt.sources?.margin, thresholds: echoed.thresholds,
    v1Thresholds: echoed.v1_thresholds, policy, missingPolicy: stored.missing_policy, qualityStatus: receipt.status,
  })
  const expectedStored = legacyRow
    ? {
      ...recomputed,
      policy: {
        group_caps: recomputed.policy.group_caps,
        foreign_net_5d_trigger: 'net_sell',
        margin_ratio_pct: recomputed.policy.margin_ratio_pct,
        thresholds: recomputed.policy.thresholds,
        v1_thresholds: recomputed.policy.v1_thresholds,
      },
    }
    : recomputed
  if (canonicalRiskJson(expectedStored) !== canonicalRiskJson(stored)) {
    for (const key of ['score', 'calibrated_score', 'level', 'status', 'missing', 'groups'] as const)
      if (canonicalRiskJson(recomputed[key]) !== canonicalRiskJson(stored[key])) mismatches.push('recompute_' + key)
    if (!mismatches.some(item => item.startsWith('recompute_'))) mismatches.push('recompute_json')
  }
  const current = storedRiskV2FromQuality(receipt, currentPortfolio)
  if (!current) mismatches.push('current_policy_invalid')
  return result(!current || canonicalRiskJson(current.policy) !== canonicalRiskJson(stored.policy), current?.level ?? null)
}
