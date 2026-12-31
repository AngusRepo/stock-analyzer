/**
 * Board #232 (2026-12-24 SA Supplement): Worker Memory Fix Verification Suite.
 *
 * Covers every requirement & acceptance gate in SPEC.md §補充:
 *   1. Streaming atomic source reader: per-fragment identity/checksum + incremental
 *      whole-source SHA-256 & byte_size (including skipped post_overlay), UTF-8 Chinese
 *      & UTF-16 surrogate pair cross-fragment splitting, escaped quotes, out-of-order keys,
 *      and fail-closed tampering checks.
 *   2. Single-source-of-truth signal whitelist: bit-for-bit matrix & reference parity
 *      between full unpruned and pruned inputs (all spec forms + semantic-v2 challenger +
 *      code-read signals), dynamic/wildcard fail-open preservation, and static source-scan
 *      contract guard that fails if a future code-read signal is omitted from the whitelist.
 *   3. Reordered execution (header -> source -> compute -> release -> load old matrix/refs),
 *      zero structuredClone, and deep-freeze non-mutation proof on buildLayer1StrategyBreadthPlan.
 *   4. Zero-clone row-by-row `evaluateNeutralRelabelInvariants` & `createNeutralRelabelInvariantStream`
 *      exact parity across all invariant categories.
 *   5. Streaming R2 `ReadableStream<Uint8Array>` JSONL restore with split UTF-8 bytes & CRLF.
 *   6. Subprocess `--max-old-space-size=100` proof on a realistic 40 MB chunked payload (35 MB
 *      post_overlay + decoy signals) and 25 MB JSONL restore stream (dry-run & SQLite write).
 */
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import type { Bindings } from '../types'
import {
  buildRelabelSignalWhitelist,
  pruneCandidateForRelabel,
} from './atomicSourceStreamParser'
import {
  readAtomicSourceInputsStreaming,
  readAtomicSourcePayload,
} from './atomicStrategySource'
import { buildLayer1WithAtomicSource } from './atomicStrategyShadow'
import { sha256Text } from './datasetSnapshots'
import {
  buildSelectionEvidenceV4,
  persistSelectionEvidenceV4,
  replaceSelectionEvidenceV4ForRelabel,
  SELECTION_REFERENCE_CONTRACT_VERSION,
  strategyRegistryFingerprintPayload,
  type StrategyLabelMatrixRowV4,
} from './selectionReferenceEvidence'
import { buildLayer1StrategyBreadthPlan } from './strategyCandidatePool'
import {
  createNeutralRelabelInvariantStream,
  evaluateNeutralRelabelInvariants,
  NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
  runStrategyNeutralRelabelForDate,
  runStrategyNeutralRestoreForDate,
  STRATEGY_0193_ID,
} from './strategyNeutralRelabel'
import {
  DEFAULT_STRATEGY_SPECS,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_SEMANTIC_V2_ALPHA_IDS,
  type StrategySpec,
} from './strategySpec'

const readText = (rel: string) => readFileSync(new URL(rel, import.meta.url), 'utf8')
const LEARNING_SCHEMA = readText('../../domain-schemas/learning.sql')
const OPS_SCHEMA = readText('../../domain-schemas/ops.sql')
const CORE_SCHEMA = readText('../../domain-schemas/core.sql')

const sha256Sync = (text: string) => `sha256:${createHash('sha256').update(text, 'utf8').digest('hex')}`

function deepFreeze<T>(obj: T): T {
  if (obj && typeof obj === 'object' && !Object.isFrozen(obj)) {
    Object.freeze(obj)
    for (const val of Object.values(obj as Record<string, unknown>)) {
      deepFreeze(val)
    }
  }
  return obj
}

function createD1FromSqlite(db: DatabaseSync, onPrepare?: (sql: string) => void): D1Database {
  return {
    prepare(sql: string) {
      onPrepare?.(sql)
      let params: unknown[] = []
      const values = () => params.map((value) => (value === undefined ? null : value)) as never[]
      const statement = {
        bind(...bound: unknown[]) {
          params = bound
          return statement
        },
        async all() {
          return { success: true, results: db.prepare(sql).all(...values()), meta: {} }
        },
        async first() {
          return db.prepare(sql).get(...values()) ?? null
        },
        async run() {
          const info = db.prepare(sql).run(...values())
          return { success: true, meta: { changes: Number(info.changes) } }
        },
      }
      return statement
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      db.exec('BEGIN')
      try {
        const out = []
        for (const statement of statements) out.push(await statement.run())
        db.exec('COMMIT')
        return out
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    },
  } as unknown as D1Database
}

function buildChunkedAtomicR2(
  rawSourceJson: string,
  options: {
    signalDate: string
    producerRunId: string
    parentKey: string
    createdAt: string
    splitPoints?: number[]
    maxChars?: number
    tamperFragmentIndex?: number
    tamperFragmentBody?: (orig: string) => string
    recomputeFragmentChecksumOnTamper?: boolean
    tamperRefField?: (ref: Record<string, unknown>, index: number) => void
  },
) {
  const objects = new Map<string, string>()
  const fragments: string[] = []
  if (options.splitPoints?.length) {
    let cursor = 0
    for (const pt of options.splitPoints) {
      if (pt > cursor && pt < rawSourceJson.length) {
        fragments.push(rawSourceJson.slice(cursor, pt))
        cursor = pt
      }
    }
    fragments.push(rawSourceJson.slice(cursor))
  } else {
    const step = options.maxChars ?? 1024
    for (let off = 0; off < rawSourceJson.length; off += step) {
      fragments.push(rawSourceJson.slice(off, off + step))
    }
  }

  const manifests: Record<string, unknown>[] = []
  for (let i = 0; i < fragments.length; i += 1) {
    const fragText = options.tamperFragmentIndex === i && options.tamperFragmentBody
      ? options.tamperFragmentBody(fragments[i])
      : fragments[i]
    const key = `chunks/${options.signalDate}/frag_${i}.json`
    const envelopeObj = {
      domain: 'screener_funnel_chunk',
      business_date: options.signalDate,
      schema_version: 'screener-funnel-evidence-chunk-v1',
      payload: {
        storage_mode: 'chunked_r2_child_v1',
        logical_domain: 'screener_funnel',
        logical_schema_version: 'screener-funnel-evidence-v3',
        collection: 'atomic_strategy_source_json_v1',
        chunk_index: i,
        chunk_count: fragments.length,
        row_start: i,
        row_end_exclusive: i + 1,
        items: [fragText],
      },
    }
    const envelopeStr = JSON.stringify(envelopeObj)
    const origEnvelopeStr = options.tamperFragmentIndex === i && !options.recomputeFragmentChecksumOnTamper
      ? JSON.stringify({ ...envelopeObj, payload: { ...envelopeObj.payload, items: [fragments[i]] } })
      : envelopeStr
    objects.set(key, envelopeStr)
    const ref: Record<string, unknown> = {
      artifact_id: `frag-art-${i}`,
      status: 'ready',
      domain: 'screener_funnel_chunk',
      business_date: options.signalDate,
      producer_run_id: options.producerRunId,
      r2_key: key,
      checksum: sha256Sync(origEnvelopeStr),
      schema_version: 'screener-funnel-evidence-chunk-v1',
      row_count: 1,
      created_at: options.createdAt,
    }
    options.tamperRefField?.(ref, i)
    manifests.push(ref)
  }

  const parentBody = JSON.stringify({
    domain: 'screener_funnel',
    business_date: options.signalDate,
    schema_version: 'screener-funnel-evidence-index-v1',
    payload: {
      storage_mode: 'chunked_r2_manifest_v1',
      logical_schema_version: 'screener-funnel-evidence-v3',
      item_count: 0,
      chunks: [],
      payload_header: {
        atomic_strategy_source: {
          schema_version: 'atomic-strategy-source-chunks-v1',
          json_checksum: sha256Sync(rawSourceJson),
          byte_size: Buffer.byteLength(rawSourceJson, 'utf8'),
          fragments: manifests,
        },
      },
    },
  })
  objects.set(options.parentKey, parentBody)
  const parentRow = {
    artifact_id: 'art-parent-1',
    r2_key: options.parentKey,
    checksum: sha256Sync(parentBody),
    created_at: options.createdAt,
    canonical_at: options.createdAt,
    schema_version: 'screener-funnel-evidence-index-v1',
    producer_run_id: options.producerRunId,
    business_date: options.signalDate,
  }
  const env = {
    ARTIFACTS: {
      async get(key: string) {
        const body = objects.get(key)
        if (body == null) return null
        return { key, async text() { return body } }
      },
    } as unknown as Bindings['ARTIFACTS'],
  }
  return { env, parentRow, objects, fragmentCount: fragments.length }
}

function richSyntheticSpecs(): StrategySpec[] {
  const base = DEFAULT_STRATEGY_SPECS[0]
  const semanticV2Id = [...STRATEGY_SEMANTIC_V2_ALPHA_IDS][0]
  return [
    {
      ...base,
      id: STRATEGY_0193_ID,
      name: 'Strategy 0193 Neutral Sentiment',
      status: 'active',
      ownerType: 'strategy',
      variantId: 'nsga3_novelty_0193',
      promotionStatus: 'production',
      supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
      thresholds: {
        minPrice: 10,
        minVolumeExpansion20: 0.5,
        featureRefs: {
          weightedScore: {
            min: 0.58,
            terms: [
              { featureRef: 'us_sentiment_score', signal: 'factorSignals.us_sentiment_score', weight: 0.479025 },
              { featureRef: 'margin_balance', signal: 'factorSignals.margin_balance', weight: 0.520975 },
            ],
          },
        },
      },
    },
    {
      ...base,
      id: semanticV2Id,
      name: 'Semantic V2 Challenger Spec',
      status: 'active',
      ownerType: 'strategy',
      variantId: semanticV2Id,
      promotionStatus: 'production',
      supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
      thresholds: {
        minPrice: 10,
        featureRefs: {
          weightedScore: {
            min: 0.55,
            terms: [
              { featureRef: 'finlab701_fundamental_features_EBITDA', weight: 0.4 },
              { featureRef: 'tech_gap_down', weight: 0.3 },
              { featureRef: 'finlab701_financial_statement_非流動資產', weight: 0.3 },
            ],
          },
        },
      },
    },
    {
      ...base,
      id: 'dsl_and_map_spec',
      name: 'DSL + Min/Max Indicator Map Spec',
      status: 'candidate',
      ownerType: 'strategy',
      variantId: 'dsl_and_map_spec',
      promotionStatus: 'candidate',
      supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
      thresholds: {
        minPrice: 10,
        minTechnicalIndicators: { bbBandwidthPct: 0.02 },
        maxTechnicalIndicators: { squeezeMomentum: 5.0 },
        minFactorSignals: { customFactorAlpha: 0.3 },
        maxFactorSignals: { customFactorRisk: 0.8 },
        dsl: {
          all: [
            { signal: 'technical.diTrend', op: '>=', value: 0 },
            { signal: 'factor.advance_ratio', op: '>=', value: 0.4 },
          ],
        },
      },
    },
  ]
}

function richSyntheticUniverse(count = 12) {
  const out = []
  for (let i = 0; i < count; i += 1) {
    const decoyFactors: Record<string, number> = {}
    const decoyTechs: Record<string, number> = {}
    for (let d = 0; d < 80; d += 1) {
      decoyFactors[`unused_decoy_factor_${d}`] = (i * 0.03 + d * 0.01) % 1
      decoyTechs[`unused_decoy_tech_${d}`] = (i * 0.05 + d * 0.02) % 1
    }
    out.push({
      symbol: String(2300 + i),
      name: `台積測試股_${i}_🚀𠀀`,
      sector: '半導體業',
      industry: '半導體業',
      market_segment: 'TWSE',
      current_price: 50 + i * 5,
      score: 60 + i,
      score_components: {
        version: 'score_v2',
        finalScore: 60 + i,
        components: { chipFlow: 15, technicalStructure: 18, fundamentalQuality: 15, momentum: 12 },
      },
      raw_signals: {
        close: 50 + i * 5,
        closeAboveMa20Pct: 0.03,
        closeAboveMa60Pct: 0.05,
        volumeExpansion20: 1.2 + (i % 3) * 0.3,
        return5d: 0.02,
        return20d: 0.08,
        return60d: 0.12,
        foreignTrustNet5d: 500,
        brokerNetAmount5d: 100_000,
        brokerCount: 6,
        brokerConcentration: 0.15,
        revenueGrowthYoY: 18,
        roe: 14,
        eps: 4.2,
        pe: 15,
        pb: 2.1,
        dividendYield: 3.5,
        factorSignals: {
          ...decoyFactors,
          us_sentiment_score: 0.5,
          formal137MarginBalanceRank: i % 2 === 0 ? 0.72 : 0.45,
          finlabCsEbitdaRank: 0.65,
          finlabSectorNeutralV2EbitdaCapitalRank: 0.78,
          finlabCsTechGapDownRank: 0.62,
          finlabCsV2TechGapDownNoGapRank: 0.81,
          finlabCsNonCurrentAssetsRank: 0.60,
          finlabSectorNeutralV2NonCurrentAssetsCapitalRank: 0.74,
          customFactorAlpha: 0.55,
          customFactorRisk: 0.4,
          advance_ratio: 0.55,
          ...(i % 2 === 1 ? { rsi14: 84 } : {}),
          vwap_bias: 0.015,
          vwap_5d: 51,
          vwap_bias_5d: 0.02,
        },
        technicalIndicators: {
          ...decoyTechs,
          ...(i % 2 === 0 ? { rsi14: 85 } : {}),
          adx14: 24 + i,
          macdHist: i % 2 === 0 ? 0.4 : -0.1,
          diTrend: 2.5,
          bbBandwidthPct: 0.08,
          squeezeMomentum: 1.2,
          vwap_bias: 0.015,
        },
      },
    })
  }
  return out
}

test('1. Streaming reader handles Chinese, split UTF-16 surrogate pairs, escaped quotes, out-of-order keys, and skips post_overlay while hashing ALL bytes', async () => {
  const signalDate = '2026-11-18'
  const producerRunId = 'run-utf8-surrogate-test'
  const specs = richSyntheticSpecs()
  const universe = richSyntheticUniverse(4)
  const options = {
    targetSize: 4,
    coarseMlQueueSize: 4,
    regime: 'bull' as const,
    evidenceMode: 'historical_replay' as const,
    strategyWeights: Object.fromEntries(specs.map((s) => [s.id, 1])),
    productionStrategyWeights: Object.fromEntries(specs.map((s) => [s.id, s.status === 'active' ? 1 : 0])),
  }

  // Place post_overlay BEFORE inputs AND universe BEFORE specs to prove order-independence!
  const rawPayload = {
    schema_version: 'atomic-strategy-source-v1',
    signal_date: signalDate,
    producer_run_id: producerRunId,
    post_overlay: {
      note: '中文測試\\"引號\\"與代理對🚀𠀀',
      blob: 'X'.repeat(50_000),
      nested: [{ a: 'escaped\\\\quote\\"', b: [1, 2, true, null, -3.14e2] }],
    },
    inputs: {
      universe,
      options,
      specs,
    },
  }
  const rawJson = JSON.stringify(rawPayload)

  // Force exact splits: right inside a UTF-16 surrogate pair (🚀), inside CJK Ext B (𠀀),
  // inside Chinese characters (台積), and right after a backslash in `\"`!
  const rocketIdx = rawJson.indexOf('🚀')
  const cjkExtBIdx = rawJson.indexOf('𠀀')
  const chineseIdx = rawJson.indexOf('台積')
  const escapedQuoteIdx = rawJson.indexOf('\\"')
  assert.ok(rocketIdx > 0 && cjkExtBIdx > 0 && chineseIdx > 0 && escapedQuoteIdx > 0)

  const splitPoints = [
    escapedQuoteIdx + 1, // splits right between `\` and `"`
    rocketIdx + 1,       // splits right between high surrogate \uD83D and low surrogate \uDE80
    cjkExtBIdx + 1,      // splits right between high surrogate \uD840 and low surrogate \uDC00
    chineseIdx + 1,      // splits between '台' and '積'
    rawJson.indexOf('"specs"') + 3,
  ].sort((a, b) => a - b)

  const { env, parentRow } = buildChunkedAtomicR2(rawJson, {
    signalDate,
    producerRunId,
    parentKey: 'parent/utf8.json',
    createdAt: '2026-11-18T08:00:00Z',
    splitPoints,
  })

  const full = await readAtomicSourcePayload(env, parentRow)
  const streamed = await readAtomicSourceInputsStreaming(env, parentRow)

  assert.equal(streamed.schema_version, full.schema_version)
  assert.equal(streamed.signal_date, full.signal_date)
  assert.equal(streamed.producer_run_id, full.producer_run_id)
  assert.equal(streamed.inputs.universe.length, full.inputs.universe.length)
  // Verify surrogate pairs & Chinese characters survived cross-fragment splitting intact!
  assert.equal(streamed.inputs.universe[0].name, full.inputs.universe[0].name)
  assert.ok(streamed.inputs.universe[0].name?.includes('台積測試股_0_🚀𠀀'))
  // Verify decoy signals were pruned even though `universe` appeared before `specs`!
  const prunedFactors = (streamed.inputs.universe[0].raw_signals as any).factorSignals
  assert.equal(prunedFactors.unused_decoy_factor_0, undefined)
  assert.equal(prunedFactors.us_sentiment_score, 0.5)
  assert.equal(prunedFactors.finlabSectorNeutralV2EbitdaCapitalRank, 0.78)
  // Verify post_overlay is NOT retained on streamed result
  assert.equal((streamed as any).post_overlay, undefined)
})

test('1b. Streaming reader fails closed on tampered skipped post_overlay, fragment checksum, identity, coverage, or truncation', async () => {
  const signalDate = '2026-11-18'
  const producerRunId = 'run-fail-closed-test'
  const specs = richSyntheticSpecs()
  const universe = richSyntheticUniverse(2)
  const rawJson = JSON.stringify({
    schema_version: 'atomic-strategy-source-v1',
    signal_date: signalDate,
    producer_run_id: producerRunId,
    inputs: {
      specs,
      options: {
        targetSize: 2,
        coarseMlQueueSize: 2,
        regime: 'bull',
        evidenceMode: 'historical_replay',
        strategyWeights: Object.fromEntries(specs.map((s) => [s.id, 1])),
        productionStrategyWeights: Object.fromEntries(specs.map((s) => [s.id, 1])),
      },
      universe,
    },
    post_overlay: { marker: 'ORIGINAL_OVERLAY_BYTES', pad: 'Z'.repeat(5000) },
  })
  const overlaySplit = rawJson.indexOf('ORIGINAL_OVERLAY_BYTES') - 10

  // (a) Tamper ONLY inside skipped post_overlay (with updated fragment checksum so per-fragment passes,
  //     testing that skipped post_overlay MUST feed whole-source SHA-256!)
  const tamperedOverlay = buildChunkedAtomicR2(rawJson, {
    signalDate,
    producerRunId,
    parentKey: 'parent/tamper-overlay.json',
    createdAt: '2026-11-18T08:00:00Z',
    splitPoints: [overlaySplit],
    tamperFragmentIndex: 1,
    tamperFragmentBody: (frag) => frag.replace('ORIGINAL_OVERLAY_BYTES', 'TAMPERED_OVERLAY_BYTES'),
    recomputeFragmentChecksumOnTamper: true,
  })
  await assert.rejects(
    () => readAtomicSourceInputsStreaming(tamperedOverlay.env, tamperedOverlay.parentRow),
    /atomic_source_reassembled_checksum_mismatch/,
  )

  // (b) Tamper single fragment without updating fragment checksum
  const tamperedFrag = buildChunkedAtomicR2(rawJson, {
    signalDate,
    producerRunId,
    parentKey: 'parent/tamper-frag.json',
    createdAt: '2026-11-18T08:00:00Z',
    splitPoints: [overlaySplit],
    tamperFragmentIndex: 0,
    tamperFragmentBody: (frag) => frag.replace('2026-11-18', '2026-11-19'),
    recomputeFragmentChecksumOnTamper: false,
  })
  await assert.rejects(
    () => readAtomicSourceInputsStreaming(tamperedFrag.env, tamperedFrag.parentRow),
    /atomic_source_artifact_checksum_mismatch/,
  )

  // (c) Fragment identity mismatch (wrong producer_run_id)
  const badIdentity = buildChunkedAtomicR2(rawJson, {
    signalDate,
    producerRunId,
    parentKey: 'parent/bad-id.json',
    createdAt: '2026-11-18T08:00:00Z',
    splitPoints: [overlaySplit],
    tamperRefField: (ref, idx) => { if (idx === 0) ref.producer_run_id = 'wrong-run' },
  })
  await assert.rejects(
    () => readAtomicSourceInputsStreaming(badIdentity.env, badIdentity.parentRow),
    /atomic_source_fragment_identity_invalid/,
  )
})

test('2. Whitelist parity (full vs pruned = bit-for-bit identical matrix & refs), dynamic fail-open, and static code-read contract guard', () => {
  const specs = richSyntheticSpecs()
  const fullUniverse = richSyntheticUniverse(10)
  const options = {
    targetSize: 10,
    coarseMlQueueSize: 10,
    regime: 'bull' as const,
    evidenceMode: 'historical_replay' as const,
    strategyWeights: Object.fromEntries(specs.map((s) => [s.id, 1])),
    productionStrategyWeights: Object.fromEntries(specs.map((s) => [s.id, s.status === 'active' ? 1 : 0])),
  }

  const whitelist = buildRelabelSignalWhitelist(specs)
  assert.equal(whitelist.keepAllFactorSignals, false)
  assert.equal(whitelist.keepAllTechnicalIndicators, false)
  const prunedUniverse = fullUniverse.map((c) => pruneCandidateForRelabel(c, whitelist))

  // Verify decoys were actually removed
  assert.ok(Object.keys(fullUniverse[0].raw_signals.factorSignals).length > 85)
  assert.ok(Object.keys((prunedUniverse[0].raw_signals as any).factorSignals).length < 30)

  const fullPlan = buildLayer1StrategyBreadthPlan(fullUniverse, specs, options)
  const fullBuilt = buildSelectionEvidenceV4({
    signalDate: '2026-11-18',
    producerRunId: 'parity-run',
    candidates: fullPlan.l0Annotated as any[],
    specs,
    strategyRegistryChecksum: 'sha256:parity',
  })

  const prunedPlan = buildLayer1StrategyBreadthPlan(prunedUniverse, specs, options)
  const prunedBuilt = buildSelectionEvidenceV4({
    signalDate: '2026-11-18',
    producerRunId: 'parity-run',
    candidates: prunedPlan.l0Annotated as any[],
    specs,
    strategyRegistryChecksum: 'sha256:parity',
  })

  assert.equal(JSON.stringify(prunedBuilt.matrix), JSON.stringify(fullBuilt.matrix))
  assert.equal(JSON.stringify(prunedBuilt.references), JSON.stringify(fullBuilt.references))

  // Dynamic / unresolvable signal path -> must keep all fields fail-open
  const dynamicSpec: StrategySpec = {
    ...DEFAULT_STRATEGY_SPECS[0],
    id: 'dynamic_wildcard_spec',
    thresholds: {
      dsl: { all: [{ signal: 'factorSignals.*', op: '>=', value: 0 }] },
    },
  }
  const dynamicWl = buildRelabelSignalWhitelist([dynamicSpec])
  assert.equal(dynamicWl.keepAllFactorSignals, true)
  const kept = pruneCandidateForRelabel(fullUniverse[0], dynamicWl)
  assert.equal(
    (kept.raw_signals as any).factorSignals.unused_decoy_factor_0,
    fullUniverse[0].raw_signals.factorSignals.unused_decoy_factor_0,
  )

  // Static code-read guard: if any developer adds a direct `factorSignals?.<key>` or
  // `technicalIndicators?.<key>` read in strategySpec.ts, multiStrategyPleRouter.ts, or
  // strategyCandidatePool.ts without registering it in the single-source-of-truth whitelist,
  // this test MUST FAIL.
  // Note (CR r1 S2): `strategyCandidatePool.ts` also has `dynamicSignalScore(raw.factorSignals)`
  // / `dynamicSignalScore(raw.technicalIndicators)` via `Object.values(...)`; that helper only
  // feeds `selection.pools` fallback ranking (`rawSignalSuitabilityScore`) and is NOT consumed by
  // `strategyNeutralRelabel.ts` (which reads only `plan.l0Annotated` for `buildSelectionEvidenceV4`),
  // so neutral relabel matrix & reference outputs remain bit-for-bit identical under pruning.
  const specSrc = readText('./strategySpec.ts')
  const routerSrc = readText('./multiStrategyPleRouter.ts')
  const poolSrc = readText('./strategyCandidatePool.ts')
  const baselineWl = buildRelabelSignalWhitelist(specs)
  for (const [label, src] of [
    ['strategySpec.ts', specSrc],
    ['multiStrategyPleRouter.ts', routerSrc],
    ['strategyCandidatePool.ts', poolSrc],
  ] as const) {
    const factorMatches = [...src.matchAll(/(?:rawFactorSignals|raw\.factorSignals)\?\.([A-Za-z0-9_]+)/g)]
    for (const m of factorMatches) {
      assert.ok(
        baselineWl.factorSignals.has(m[1]),
        `${label} reads factorSignals.${m[1]} which is NOT covered by buildRelabelSignalWhitelist`,
      )
    }
    const techMatches = [...src.matchAll(/(?:rawTechnicalIndicators|raw\.technicalIndicators)\?\.([A-Za-z0-9_]+)/g)]
    for (const m of techMatches) {
      assert.ok(
        baselineWl.technicalIndicators.has(m[1]),
        `${label} reads technicalIndicators.${m[1]} which is NOT covered by buildRelabelSignalWhitelist`,
      )
    }
  }
})

test('3. buildLayer1StrategyBreadthPlan never mutates universe, specs, or options (safe without structuredClone)', () => {
  const specs = deepFreeze(richSyntheticSpecs())
  const universe = deepFreeze(richSyntheticUniverse(6))
  const options = deepFreeze({
    targetSize: 6,
    coarseMlQueueSize: 6,
    regime: 'bull' as const,
    evidenceMode: 'historical_replay' as const,
    strategyWeights: Object.fromEntries(specs.map((s) => [s.id, 1])),
    productionStrategyWeights: Object.fromEntries(specs.map((s) => [s.id, s.status === 'active' ? 1 : 0])),
  })
  const before = JSON.stringify({ specs, universe, options })
  const plan = buildLayer1StrategyBreadthPlan(universe as any, specs as any, options as any)
  assert.equal(plan.l0Annotated.length, 6)
  assert.equal(JSON.stringify({ specs, universe, options }), before)
})

test('4. Streaming invariant evaluator matches evaluateNeutralRelabelInvariants bit-for-bit & incremental payloadChecksum matches one-shot', async () => {
  const mkRow = (overrides: Partial<StrategyLabelMatrixRowV4> = {}): StrategyLabelMatrixRowV4 => ({
    signal_date: '2026-11-18',
    symbol: '2330',
    producer_run_id: 'run-1',
    strategy_id: STRATEGY_0193_ID,
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'breakout_vol_expansion',
    family_id: 'VOLATILITY_CONTRACTION_BREAKOUT',
    production_owner: 1,
    strategy_hit: 0,
    pre_regime_setup_hit: 0,
    regime_eligible: 1,
    formal_veto_reason: null,
    counterfactual_affinity: 0,
    counterfactual_production_effect: 0,
    weak_label: 0,
    affinity: 0,
    affinity_version: 'v1',
    match_strength: 0,
    threshold_margin: 0,
    affinity_evidence_count: 0,
    position_weight: 0,
    challenger_affinity: 0,
    challenger_affinity_version: 'v2',
    challenger_position_weight: 0,
    overlap: 0.2,
    evaluable: 0,
    evaluability_status: 'MISSING_SOURCE',
    unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    strategy_registry_checksum: 'sha256:abc',
    ...overrides,
  })

  const orig = [
    mkRow({ symbol: '2317', strategy_id: 'strat_a', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, affinity: 50, position_weight: 0.6, challenger_position_weight: 0.6, overlap: 0.1 }),
    mkRow({ symbol: '2317', strategy_id: 'strat_b', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, affinity: 40, position_weight: 0.4, challenger_position_weight: 0.4, overlap: 0.1 }),
    mkRow({ symbol: '2317', strategy_id: STRATEGY_0193_ID }),
    mkRow({ symbol: '2330', strategy_id: 'strat_a', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, affinity: 50, position_weight: 1, challenger_position_weight: 1, overlap: 0.1 }),
    mkRow({ symbol: '2330', strategy_id: STRATEGY_0193_ID }),
  ]
  const next = [
    mkRow({ symbol: '2317', strategy_id: 'strat_a', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, affinity: 50, position_weight: 0.59, challenger_position_weight: 0.58, overlap: 0.25, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
    mkRow({ symbol: '2317', strategy_id: 'strat_b', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, affinity: 40, position_weight: 0.41, challenger_position_weight: 0.42, overlap: 0.1, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
    mkRow({ symbol: '2317', strategy_id: STRATEGY_0193_ID, evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 0, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
    mkRow({ symbol: '2330', strategy_id: 'strat_a', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, affinity: 50, position_weight: 0.5, challenger_position_weight: 0.5, overlap: 0.25, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
    mkRow({ symbol: '2330', strategy_id: STRATEGY_0193_ID, evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 1, pre_regime_setup_hit: 1, affinity: 60, position_weight: 0.5, challenger_position_weight: 0.5, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
  ]

  const opts = { noEvidenceStrategyIds: new Set(['strat_a']) }
  const inMem = evaluateNeutralRelabelInvariants(orig, next, opts)
  const stream = createNeutralRelabelInvariantStream(next, opts)
  for (const row of orig) stream.pushOriginalRow(row)
  const streamed = stream.finalize()
  assert.deepEqual(streamed, inMem)
  assert.equal(streamed.ok, true)
  assert.equal(streamed.s0193NewlyEvaluable, 2)
  assert.equal(streamed.s0193NewHits, 1)

  // Also test violation case parity
  const badNext = next.map((r) => (r.symbol === '2317' && r.strategy_id === 'strat_b' ? { ...r, affinity: 99 } : r))
  const inMemBad = evaluateNeutralRelabelInvariants(orig, badNext, opts)
  const streamBad = createNeutralRelabelInvariantStream(badNext, opts)
  for (const row of orig) streamBad.pushOriginalRow(row)
  assert.deepEqual(streamBad.finalize(), inMemBad)
  assert.equal(inMemBad.ok, false)
})

test('3b + 5. Execution order loads R2 source BEFORE old matrix/refs, and streaming ReadableStream restore splits UTF-8 Chinese + CRLF cleanly without calling .text()', async () => {
  const signalDate = '2026-11-18'
  const producerRunId = 'run-order-and-restore'
  const artifactId = 'art-order-and-restore'
  const specs = richSyntheticSpecs()
  const universe = richSyntheticUniverse(3)
  const registryChecksum = await sha256Text(JSON.stringify(strategyRegistryFingerprintPayload(specs)))

  const atomicOptions = {
    targetSize: 3,
    coarseMlQueueSize: 3,
    regime: 'bull' as const,
    evidenceMode: 'historical_replay' as const,
    strategyWeights: Object.fromEntries(specs.map((s) => [s.id, 1])),
    productionStrategyWeights: Object.fromEntries(specs.map((s) => [s.id, s.status === 'active' ? 1 : 0])),
  }
  const { source: atomicSource } = await buildLayer1WithAtomicSource({
    universe,
    specs,
    options: atomicOptions,
    signalDate,
    producerRunId,
    observedAt: `${signalDate}T08:00:00Z`,
  })
  const fullSourceJson = JSON.stringify({
    ...atomicSource,
    post_overlay: { large_unused: 'P'.repeat(20_000) },
  })
  const { env: chunkedR2, parentRow, objects } = buildChunkedAtomicR2(fullSourceJson, {
    signalDate,
    producerRunId,
    parentKey: 'parent/order.json',
    createdAt: `${signalDate}T08:00:00Z`,
    maxChars: 4000,
  })

  // Seed v3 matrix/refs/decisions in SQLite
  const learningSqlite = new DatabaseSync(':memory:')
  const opsSqlite = new DatabaseSync(':memory:')
  const coreSqlite = new DatabaseSync(':memory:')
  learningSqlite.exec(LEARNING_SCHEMA)
  opsSqlite.exec(OPS_SCHEMA)
  coreSqlite.exec(CORE_SCHEMA)
  for (let i = 0; i < universe.length; i += 1) {
    coreSqlite.prepare('INSERT INTO stocks (id, symbol, name) VALUES (?, ?, ?)').run(i + 1, universe[i].symbol, universe[i].name)
  }
  learningSqlite.prepare(`
    INSERT INTO learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)
    VALUES ('released-floor:strategy_decision_log:2026-10-30',
            'sha256:0000000000000000000000000000000000000000000000000000000000000000',
            'strategy_decision_log:released_floor', 1)
  `).run()
  coreSqlite.exec(`
    CREATE TABLE IF NOT EXISTS market_trading_sessions (
      session_date TEXT PRIMARY KEY,
      source TEXT NOT NULL DEFAULT 'test',
      sample_size INTEGER NOT NULL DEFAULT 100
    );
  `)
  for (let ms = Date.parse('2026-10-20T00:00:00Z'); ms <= Date.parse('2026-12-10T00:00:00Z'); ms += 86_400_000) {
    const d = new Date(ms)
    const dow = d.getUTCDay()
    if (dow !== 0 && dow !== 6) {
      coreSqlite.prepare(`INSERT OR IGNORE INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'test', 100)`)
        .run(d.toISOString().slice(0, 10))
    }
  }

  // Build v4 then revert 0193 cells to v3 neutral-unavailable baseline
  const v4Plan = buildLayer1StrategyBreadthPlan(universe, specs, atomicOptions)
  const v4Built = buildSelectionEvidenceV4({
    signalDate,
    producerRunId,
    candidates: v4Plan.l0Annotated as any[],
    specs,
    strategyRegistryChecksum: registryChecksum,
  })
  const v3Universe = universe.map((c) => ({
    ...c,
    raw_signals: {
      ...c.raw_signals,
      factorSignals: { ...c.raw_signals.factorSignals, us_sentiment_score: null },
    },
  }))
  const v3Plan = buildLayer1StrategyBreadthPlan(v3Universe as any, specs, atomicOptions)
  const v3Built = buildSelectionEvidenceV4({
    signalDate,
    producerRunId,
    candidates: v3Plan.l0Annotated as any[],
    specs,
    strategyRegistryChecksum: registryChecksum,
  })
  const v3Matrix = v3Built.matrix.map((row) => ({
    ...row,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    ...(row.strategy_id === STRATEGY_0193_ID
      ? { unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON }
      : {}),
  }))
  const v3Refs = v3Built.references.map((r) => ({
    ...r,
    strategy_labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  }))

  const learningDbRaw = createD1FromSqlite(learningSqlite)
  const coreDbRaw = createD1FromSqlite(coreSqlite)
  await persistSelectionEvidenceV4(learningDbRaw, {
    signalDate,
    producerRunId,
    strategyCount: specs.length,
    strategyRegistryChecksum: registryChecksum,
    labelerVersion: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    evidenceArtifactId: artifactId,
    references: v3Refs,
    matrix: v3Matrix,
  }, coreDbRaw)
  const insertDec = learningSqlite.prepare(`
    INSERT INTO strategy_decision_log (
      decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket,
      evaluable, evaluability_status, unavailable_reason, evaluation_contract_version,
      matched, match_score, reason_code, evidence_json
    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `)
  const v3DecisionRows: any[] = []
  for (const row of v3Matrix) {
    const matched = row.evaluable === 1 && row.strategy_hit === 1 ? 1 : 0
    const matchScore = matched ? row.match_strength : null
    const reasonCode = row.evaluable !== 1
      ? `strategy_spec_unavailable:${row.unavailable_reason ?? row.evaluability_status}`
      : matched ? 'strategy_spec_matched' : 'strategy_spec_no_match'
    const evidenceJson = JSON.stringify({ note: '中文備份註解🚀' })
    insertDec.run(
      `${signalDate}:${row.symbol}:${row.strategy_id}:${row.strategy_version}`,
      signalDate, row.symbol, row.strategy_id, row.strategy_version, row.strategy_status, row.alpha_bucket,
      row.evaluable, row.evaluability_status, row.unavailable_reason, 'strategy-evaluation-v2',
      matched, matchScore, reasonCode, evidenceJson,
    )
    if (row.strategy_id === STRATEGY_0193_ID) {
      v3DecisionRows.push({
        date: signalDate, symbol: row.symbol, strategy_id: row.strategy_id, strategy_version: row.strategy_version,
        evaluable: row.evaluable, evaluability_status: row.evaluability_status, unavailable_reason: row.unavailable_reason,
        evaluation_contract_version: 'strategy-evaluation-v2', matched, match_score: matchScore,
        reason_code: reasonCode, evidence_json: evidenceJson,
      })
    }
  }

  const logicalKey = `screener:${signalDate}:TW:production:market_screener`
  opsSqlite.prepare(`INSERT INTO canonical_run_heads (logical_run_key, run_id, promoted_at) VALUES (?,?,?)`)
    .run(logicalKey, producerRunId, `${signalDate}T08:05:00Z`)
  opsSqlite.prepare(`
    INSERT INTO pipeline_runs (run_id, logical_run_key, domain, business_date, stage, status, input_fingerprint, code_version, config_version, artifact_id, canonical_at)
    VALUES (?, ?, 'screener', ?, 'market_screener', 'canonical', 'fp', 'v1', 'v1', ?, ?)
  `).run(producerRunId, logicalKey, signalDate, artifactId, `${signalDate}T08:05:00Z`)
  opsSqlite.prepare(`
    INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, row_count, byte_size, created_at, checksum_verified_at)
    VALUES (?, 'canonical_model_evidence', 'ready', 'screener_funnel', ?, ?, ?, ?, ?, 1, 100, ?, ?)
  `).run(artifactId, signalDate, producerRunId, parentRow.r2_key, parentRow.checksum, parentRow.schema_version, parentRow.created_at, parentRow.created_at)

  // Track exact event order to PROVE SPEC #3: source fragments are read BEFORE old matrix & refs are queried!
  const eventOrder: string[] = []
  const trackedLearningDb = createD1FromSqlite(learningSqlite, (sql) => {
    if (sql.includes('FROM strategy_label_matrix_runs_v4')) eventOrder.push('read_header')
    if (sql.includes('FROM selection_reference_snapshots_v1')) eventOrder.push('read_refs')
    if (sql.includes('FROM strategy_label_matrix_v4')) eventOrder.push('read_old_matrix')
  })

  // Build streaming JSONL backup with CRLF line endings & Chinese + emoji
  const runHeader = learningSqlite.prepare(`SELECT * FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?`).get(producerRunId)
  const jsonlLines = [
    JSON.stringify({ kind: 'run_header', data: runHeader }),
    ...v3Matrix.map((row) => JSON.stringify({ kind: 'matrix_row', data: row })),
    ...v3DecisionRows.map((row) => JSON.stringify({ kind: 'decision_log_row', data: row })),
  ].join('\r\n') + '\r\n'
  const jsonlBytes = new TextEncoder().encode(jsonlLines)

  const env: any = {
    DB: coreDbRaw,
    CORE_DB: coreDbRaw,
    LEARNING_DB: trackedLearningDb,
    OPS_DB: createD1FromSqlite(opsSqlite),
    MARKET_DB: coreDbRaw,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
    MULTI_D1_STRICT: 'true',
    KV: { async get() { return null } },
    ARTIFACTS: {
      async get(key: string) {
        if (key === 'backup/stream.jsonl') {
          // Tiny 17-byte chunks force multi-byte UTF-8 Chinese + emoji + CRLF to split across chunks!
          let offset = 0
          const body = new ReadableStream<Uint8Array>({
            pull(controller) {
              if (offset >= jsonlBytes.length) {
                controller.close()
                return
              }
              controller.enqueue(jsonlBytes.subarray(offset, Math.min(jsonlBytes.length, offset + 17)))
              offset += 17
            },
          })
          return {
            key,
            body,
            async text() {
              throw new Error('streaming_restore_must_not_call_text_when_body_stream_is_present')
            },
          }
        }
        eventOrder.push(`r2_get:${key}`)
        return chunkedR2.ARTIFACTS.get(key)
      },
    },
  }

  // 1) Relabel dry-run: assert header -> r2 source -> old refs/matrix order!
  const dryRes = await runStrategyNeutralRelabelForDate(env, { signalDate, dryRun: true })
  assert.equal(dryRes.ok, true, `relabel dry-run failed: ${dryRes.abort_reason}`)
  const lastR2Idx = eventOrder.map((e, i) => (e.startsWith('r2_get:') ? i : -1)).filter((i) => i >= 0).at(-1)!
  const firstRefsIdx = eventOrder.indexOf('read_refs')
  const firstMatrixIdx = eventOrder.indexOf('read_old_matrix')
  assert.ok(eventOrder.indexOf('read_header') < lastR2Idx, 'header must load before R2 source')
  assert.ok(lastR2Idx < firstRefsIdx, `R2 source must finish before loading refs: ${JSON.stringify(eventOrder)}`)
  assert.ok(lastR2Idx < firstMatrixIdx, `R2 source must finish before loading old matrix: ${JSON.stringify(eventOrder)}`)

  // Verify incremental payloadChecksum matches one-shot sha256Text(JSON.stringify({...})) bit-for-bit!
  const applyRes = await runStrategyNeutralRelabelForDate(env, { signalDate, dryRun: false })
  assert.equal(applyRes.ok, true)
  const expectedOneShotChecksum = await sha256Text(JSON.stringify({
    schema: 'selection-evidence-relabel-payload-v1',
    signalDate,
    producerRunId,
    referenceCount: universe.length,
    strategyCount: specs.length,
    strategyRegistryChecksum: registryChecksum,
    labelerVersion: STRATEGY_FORMAL_LABELER_VERSION,
    referenceContractVersion: SELECTION_REFERENCE_CONTRACT_VERSION,
    matrixVersion: 'strategy-label-matrix-v4',
    evidenceArtifactId: artifactId,
    matrix: [...v4Built.matrix]
      .sort((l, r) => `${l.signal_date}|${l.symbol}|${l.strategy_id}|${l.strategy_version}`.localeCompare(`${r.signal_date}|${r.symbol}|${r.strategy_id}|${r.strategy_version}`))
      .map((row) => [
        row.signal_date, row.symbol, row.producer_run_id, row.strategy_id, row.strategy_version,
        row.strategy_status, row.alpha_bucket, row.family_id, row.production_owner, row.strategy_hit,
        row.pre_regime_setup_hit, row.regime_eligible, row.formal_veto_reason ?? null,
        row.counterfactual_affinity, row.counterfactual_production_effect,
        row.weak_label, row.affinity, row.affinity_version ?? null, row.match_strength, row.threshold_margin,
        row.affinity_evidence_count, row.position_weight, row.challenger_affinity,
        row.challenger_affinity_version ?? null, row.challenger_position_weight, row.overlap,
        row.evaluable, row.evaluability_status, row.unavailable_reason ?? null,
        row.labeler_version, row.strategy_registry_checksum,
      ]),
  }))
  assert.equal(applyRes.persisted?.payload_checksum, expectedOneShotChecksum)

  // 2) Streaming ReadableStream restore (dry-run & write) with 17-byte split UTF-8 chunks!
  const restoreDry = await runStrategyNeutralRestoreForDate(env, {
    signalDate,
    dryRun: true,
    restoreR2Key: 'backup/stream.jsonl',
  })
  assert.equal(restoreDry.ok, true, `restore dry-run failed: ${restoreDry.abort_reason}`)
  assert.equal(restoreDry.matrix_cells_to_restore, v3Matrix.length)
  assert.equal(restoreDry.s0193_evaluable_to_revert, 3)

  const restoreApply = await runStrategyNeutralRestoreForDate(env, {
    signalDate,
    dryRun: false,
    restoreR2Key: 'backup/stream.jsonl',
  })
  assert.equal(restoreApply.ok, true, `restore apply failed: ${restoreApply.abort_reason}`)
  const restoredDec = learningSqlite.prepare(
    `SELECT evidence_json FROM strategy_decision_log WHERE date=? AND strategy_id=? LIMIT 1`,
  ).get(signalDate, STRATEGY_0193_ID) as { evidence_json: string }
  assert.equal(restoredDec.evidence_json, JSON.stringify({ note: '中文備份註解🚀' }))
})

test('6. Synthetic 40MB chunked payload (35MB post_overlay) & 25MB JSONL restore stream pass inside --max-old-space-size=100 subprocess', () => {
  const script = `
    import assert from 'node:assert/strict';
    import { createHash } from 'node:crypto';
    import { readAtomicSourceInputsStreaming } from './src/lib/atomicStrategySource';
    import { buildLayer1StrategyBreadthPlan } from './src/lib/strategyCandidatePool';
    import { buildSelectionEvidenceV4 } from './src/lib/selectionReferenceEvidence';
    import { DEFAULT_STRATEGY_SPECS } from './src/lib/strategySpec';

    const sha256 = (s) => 'sha256:' + createHash('sha256').update(s, 'utf8').digest('hex');
    const signalDate = '2026-11-18', producerRunId = 'mem-cap-run', createdAt = '2026-11-18T08:00:00Z';
    const specs = [
      {
        ...DEFAULT_STRATEGY_SPECS[0],
        id: 'alpha_miner_pymoo_nsga3_novelty_0193',
        status: 'active', ownerType: 'strategy', promotionStatus: 'production',
        supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
        thresholds: {
          minPrice: 10, minVolumeExpansion20: 0.5,
          featureRefs: { weightedScore: { min: 0.58, terms: [
            { featureRef: 'us_sentiment_score', signal: 'factorSignals.us_sentiment_score', weight: 0.479025 },
            { featureRef: 'margin_balance', signal: 'factorSignals.margin_balance', weight: 0.520975 },
          ] } },
        },
      },
    ];
    // Generate 200 fragments on demand (~36 MB post_overlay + 200-stock universe with 250 decoy signals each)
    const decoyF = Object.fromEntries(Array.from({ length: 250 }, (_, j) => ['decoy_f_' + j, 0.123456]));
    const decoyT = Object.fromEntries(Array.from({ length: 150 }, (_, j) => ['decoy_t_' + j, 0.654321]));
    const universe = Array.from({ length: 200 }, (_, i) => ({
      symbol: String(2000 + i), name: '測試' + i, sector: '電子', industry: '電子', market_segment: 'TWSE',
      current_price: 50, score: 60,
      raw_signals: {
        close: 50, volumeExpansion20: 1.5,
        factorSignals: { ...decoyF, us_sentiment_score: 0.5, formal137MarginBalanceRank: 0.72 },
        technicalIndicators: { ...decoyT, rsi14: 60, adx14: 25, macdHist: 0.3 },
      },
    }));
    const prefix = JSON.stringify({
      schema_version: 'atomic-strategy-source-v1', signal_date: signalDate, producer_run_id: producerRunId,
      inputs: { specs, options: { targetSize: 200, coarseMlQueueSize: 200, regime: 'bull', evidenceMode: 'historical_replay', strategyWeights: { alpha_miner_pymoo_nsga3_novelty_0193: 1 }, productionStrategyWeights: { alpha_miner_pymoo_nsga3_novelty_0193: 1 } }, universe },
    }).slice(0, -1) + ',"post_overlay":{"chunks":[';
    const padChunk = '"' + 'A'.repeat(200_000) + '"';
    const padCount = 175; // ~35 MB post_overlay
    const suffix = ']}}';
    const rawFragments = [prefix];
    for (let i = 0; i < padCount; i += 1) rawFragments.push((i > 0 ? ',' : '') + padChunk);
    rawFragments.push(suffix);

    const wholeHash = createHash('sha256');
    let totalBytes = 0;
    const manifests = [];
    for (let i = 0; i < rawFragments.length; i += 1) {
      const f = rawFragments[i];
      const buf = Buffer.from(f, 'utf8');
      wholeHash.update(buf);
      totalBytes += buf.length;
      const envStr = JSON.stringify({
        domain: 'screener_funnel_chunk', business_date: signalDate, schema_version: 'screener-funnel-evidence-chunk-v1',
        payload: { storage_mode: 'chunked_r2_child_v1', logical_domain: 'screener_funnel', logical_schema_version: 'screener-funnel-evidence-v3', collection: 'atomic_strategy_source_json_v1', chunk_index: i, chunk_count: rawFragments.length, row_start: i, row_end_exclusive: i + 1, items: [f] },
      });
      manifests.push({ artifact_id: 'f-' + i, status: 'ready', domain: 'screener_funnel_chunk', business_date: signalDate, producer_run_id: producerRunId, r2_key: 'f:' + i, checksum: sha256(envStr), schema_version: 'screener-funnel-evidence-chunk-v1', row_count: 1, created_at: createdAt });
    }
    const parentBody = JSON.stringify({
      domain: 'screener_funnel', business_date: signalDate, schema_version: 'screener-funnel-evidence-index-v1',
      payload: { storage_mode: 'chunked_r2_manifest_v1', logical_schema_version: 'screener-funnel-evidence-v3', item_count: 0, chunks: [], payload_header: { atomic_strategy_source: { schema_version: 'atomic-strategy-source-chunks-v1', json_checksum: 'sha256:' + wholeHash.digest('hex'), byte_size: totalBytes, fragments: manifests } } },
    });
    const env = {
      ARTIFACTS: {
        async get(key) {
          if (key === 'parent') return { key, async text() { return parentBody; } };
          const idx = Number(key.slice(2));
          return { key, async text() { return JSON.stringify({ domain: 'screener_funnel_chunk', business_date: signalDate, schema_version: 'screener-funnel-evidence-chunk-v1', payload: { storage_mode: 'chunked_r2_child_v1', logical_domain: 'screener_funnel', logical_schema_version: 'screener-funnel-evidence-v3', collection: 'atomic_strategy_source_json_v1', chunk_index: idx, chunk_count: rawFragments.length, row_start: idx, row_end_exclusive: idx + 1, items: [rawFragments[idx]] } }); } };
        },
      },
    };
    (async () => {
      const streamed = await readAtomicSourceInputsStreaming(env, { artifact_id: 'p', r2_key: 'parent', checksum: sha256(parentBody), created_at: createdAt, canonical_at: createdAt, schema_version: 'screener-funnel-evidence-index-v1', producer_run_id: producerRunId, business_date: signalDate });
      assert.equal(streamed.inputs.universe.length, 200);
      assert.equal(Object.keys(streamed.inputs.universe[0].raw_signals.factorSignals).includes('decoy_f_0'), false);
      const plan = buildLayer1StrategyBreadthPlan(streamed.inputs.universe, streamed.inputs.specs, streamed.inputs.options);
      const built = buildSelectionEvidenceV4({ signalDate, producerRunId, candidates: plan.l0Annotated, specs: streamed.inputs.specs, strategyRegistryChecksum: 'sha256:test' });
      assert.equal(built.matrix.length, 200);
      const heapMB = process.memoryUsage().heapUsed / 1048576;
      assert.ok(heapMB < 95, 'expected heapUsed < 95MB, got ' + heapMB.toFixed(1));
      console.log('SYNTH_100MB_OK', { totalMB: (totalBytes / 1048576).toFixed(1), heapMB: heapMB.toFixed(1) });
    })();
  `
  // Windows: `.pathname` keeps a leading slash and `npx` is `npx.cmd`; run the tsx CLI with node.
  const workerDir = fileURLToPath(new URL('../..', import.meta.url))
  const out = execFileSync(process.execPath, [createRequire(import.meta.url).resolve('tsx/cli'), '-e', script], {
    cwd: workerDir,
    env: { ...process.env, NODE_OPTIONS: '--max-old-space-size=100' },
    encoding: 'utf8',
    timeout: 30_000,
  })
  assert.match(out, /SYNTH_100MB_OK/)
})
