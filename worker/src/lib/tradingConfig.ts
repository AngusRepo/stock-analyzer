import { l4OperatingModeError, validSingleBModel } from './paperStrategyMode'
import { swingExitConfigError } from './paperSwingPolicy'
import { validateR2Learning } from './l4R2LearningConfig'
import { validL4FeatureSchema, l4ReleaseEvidenceError } from './l4ReleaseEvidence'
import { evaluateBoundedLosses } from './riskChecks/p5Losses'
import { circuitPositionScales } from './circuitPositionScales'
import { L4_OPB_V2, L4_OPB_V3, L4_POLICY_V2, L4_V2_ALLOCATOR_KEYS, L4_V2_COST_OBJECTIVES, l4OpbV3Error } from './l4PolicySchema'
import { paperExecutionNow, paperExecutionDate, privateL4ResearchAllowed } from './paperExecutionScope'
/**
 * tradingConfig.ts — 統一交易參數管理
 *
 * 28 個可 runtime 調整的交易參數，存於 KV `trading:config`。
 * 讀取一次、快取 300s、fallback default。
 */

import { readCurrentLegacyRegimeLabel } from './marketRegimeState'
import { validateRegimePolicy, type RegimePolicyConfig } from './regimePolicyConfig'

// ─── Type ────────────────────────────────────────────────────────────────────

export type AlphaFrameworkRegime = 'bull' | 'bear' | 'volatile' | 'sideways'
export type AlphaFrameworkBucket =
  | 'trend_following'
  | 'mean_reversion'
  | 'breakout_vol_expansion'
  | 'defensive_accumulation'

export type AlphaFrameworkBucketWeights = Record<AlphaFrameworkBucket, number>

export interface AlphaFrameworkConfig {
  riskOverlay: {
    volatilityExpansionRatio: number
    volatilityExpansionMin3d: number
    extremeVolThreshold: number
    highVolThreshold: number
    // Relative liquidity buy ban (ml-controller alpha_framework.liquidity_gate, overlay A): lots20
    // below this multiple of the day's scored-pool median lots20 is never bought. Pre-registered;
    // never searched by Optuna (config/kv/manifest.json). Replaces liquidityLowVolume.
    // 不放進 DEFAULT_TRADING_CONFIG：merged config 是 Paper grant identity 的一部分，KV 沒設時欄位必須不存在（同 0c14f71f）；缺值時 controller 用 1.0（LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT）。
    liquidityPoolMedianRatio?: number
    // Retired (CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS)：沒有 reader；只在 trading:config 還存著時才出現在 merged config（不放 DEFAULT），12/7 R33 cutover 從 KV 移除。
    liquidityLowVolume?: number
    liquidityThinVolume: number
    skipSizingCap: number
    volatilityExpansionPenalty: number
    highVolPenalty: number
    extremeVolPenalty: number
    thinLiquidityPenalty: number
    lowLiquidityPenalty: number
    extendedAboveFairValuePenalty: number
    fragileStructurePenalty: number
    constructiveReturnMin: number
    fragileReturnMax: number
    // Extreme-vol admission floor E* (ml-controller services/l4_extreme_vol_admission.py, plan A).
    // Measured at monthly calibration; never searched by Optuna (config/kv/manifest.json fields).
    // 不放進 DEFAULT_TRADING_CONFIG：merged config 是 Paper grant identity 的一部分，KV 沒設時欄位必須不存在（同 0c14f71f）；缺值時用 EXTREME_VOL_ADMISSION_DEFAULTS（與 controller DEFAULT_ALPHA_POLICY 相同）。
    extremeVolAdmissionConfidence?: number
    extremeVolAdmissionMinDays?: number
    extremeVolAdmissionMinRows?: number
    extremeVolAdmissionEwcBandwidth?: number
    extremeVolAdmissionQuantiles?: number[]
    // Retired (CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS)：沒有 reader；只在 trading:config 還存著時才出現在 merged config（不放 DEFAULT），12/7 R33 cutover 從 KV 移除。
    extremeVolSkipConfidenceMin?: number
    fairValueRangeLookback: number
    fairValueAtrMultiplier: number
    fairValueMinPct: number
  }
  allocation: {
    engine: string
    controller: string
    opbArmPrior?: Record<string, unknown> | null
    buySignalCount: number
    slateSize: number
    scoreRoundDecimals: number
    objective: string
    // NEW-H1f: policy v2 owns these in l4Distribution.constraints. A raw copy is read back only while it is
    // still in KV (stage 1); no code default fills it, so the KV removal shows in the merged view.
    alphaStrength?: number
    riskAversion?: number
    turnoverPenalty?: number
    l2Penalty?: number
    utilityIterations: number
    weights: Record<AlphaFrameworkRegime, AlphaFrameworkBucketWeights>
  }
  classification: {
    breakoutNearHighRatio: number
    breakoutReturnMin: number
    breakoutVolumeRatioMin: number
    breakoutForecastMin: number
    trendReturnMin: number
    trendForecastMin: number
    meanReversionRsiMax: number
    meanReversionReturnMax: number
    meanReversionForecastMin: number
  }
  regimeBucketMultipliers: Record<AlphaFrameworkRegime, AlphaFrameworkBucketWeights>
  scoring: {
    bucketBonus: AlphaFrameworkBucketWeights
    regimeWeightImpact: number
    overlayPenaltyImpact: number
    scoreMin: number
    scoreMax: number
    confidenceWeightImpact: number
    confidencePenaltyImpact: number
    confidenceMin: number
    confidenceMax: number
    marketHeatImpact: number
    marketHeatExpectedReturnMax: number
    marketHeatExpectedReturnMinScore: number
  }
  executionOverlay: {
    sizingMin: number
    sizingMax: number
    highVolSizingMultiplier: number
    extremeVolSizingMultiplier: number
    thinLiquiditySizingMultiplier: number
    lowLiquiditySizingMultiplier: number
    highVolStopMultiplier: number
    extremeVolStopMultiplier: number
    meanReversionStopMultiplier: number
    bullTrendTargetMultiplier: number
    nonBullTrendTargetMultiplier: number
    defensiveRiskTargetMultiplier: number
  }
  quality: {
    outcomeLimit: number
    minSamples: number
    minRegimeSamples: number
    minBucketSamples: number
    posteriorFullConfidenceSamples: number
    posteriorWeightImpactBps: number
    minBucketWeightBps: number
    returnPctPerRBps: number
    directionCorrectFallbackRBps: number
  }
}

export interface TradingConfig {
  l4R2Learning?: import('./l4R2LearningConfig').L4R2LearningConfig
  /** Regime-conditional knobs (regimePolicyConfig.ts). Optional: absent = program defaults (pre-move values). */
  regimePolicy?: RegimePolicyConfig
  /**
   * Card #1018 SPEC §G.2 + SA 12/29: Premarket wait deadlines (optional sources default '08:00' TW;
   * trading-restriction list wait deadline default '08:30' TW before today-only buy-halt fallback).
   * Deliberately omitted from DEFAULT_TRADING_CONFIG so absent KV leaves Paper grant identity unchanged;
   * resolves to PREMARKET_CONFIG_DEFAULTS via resolvePremarketConfig() / resolvePremarketRestrictionsConfig().
   */
  premarket?: {
    optionalSourcesDeadlineTw?: string
    restrictionsDeadlineTw?: string
  }
  l4Distribution?: { policy_schema?: typeof import('./l4PolicySchema').L4_POLICY_V2; scope: 'paper' | 'private_research'; artifact: Record<string, unknown>; constraints: Record<string, unknown>; opb?: Record<string, unknown>; operating_mode?: import('./paperStrategyMode').SingleBMode; strategy_role?: 'B';sealedExecution?:Record<string,unknown>;sealedExecutionCalibration?:Record<string,unknown> }

  fees: {
    commission: number     // 買賣手續費率（預設 0.001425 = 0.1425%）
    tax: number            // 賣出交易稅率（預設 0.003 = 0.3%）
    dayTradeTax: number    // 當沖賣出交易稅率（預設 0.0015 = 0.15%，減半至 2027 底）
    minCommission: number  // 最低手續費 NT$（預設 20）
    // 決策用的手續費折數（月退佣後實付比例，2.5 折 = 0.25），只進 L4 決策成本（decisionFees），
    // 成交扣款（calcCommission）仍收全額 commission。KV 是唯一 owner，由 policy chain 的 prepare-fees
    // step 寫入（Wei 12/2 選項 2）。不放進 DEFAULT_TRADING_CONFIG：merged config 是 Paper grant identity
    // 的一部分，KV 沒設時欄位必須不存在（同 0c14f71f／6ed5029c）；沒設＝沒有折扣（決策成本＝全額）。
    commissionDiscountFactor?: number
  }
  circuit: {
    /** Sole P5 scale/window owner (required in Paper scope); no guessed defaults. */
    lossGuard?: import('./riskChecks/p5Losses').P5LossGuardPolicy
    /** Relative P3/P4/P6 layer scales; never defaulted (see circuitPositionScales.ts). */
    positionScales?: import('./circuitPositionScales').CircuitPositionScales
    maxPositionPct: number       // 正常最大單一部位佔比（預設 0.08）
    buyConfThreshold: number     // 正常買入信心門檻（預設 0.60）
    sellConfThreshold: number    // 正常賣出信心門檻（預設 0.65）
    drawdownReducedPosPct: number // 回撤時縮減部位（預設 0.04）
    drawdownRaisedConf: number   // 回撤/低準確率時提高的信心門檻（預設 0.70）
    // Deprecated（FG-11c-P2，P2 退役）：新程式不讀；保留是為了 config identity 跟 live grant 一致；KV 欄位與 Optuna l2 那一維交給 CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS 移除。
    lowAccuracyThreshold: number
    // ── Sprint 4-1: L2 drawdown scaling 常數 ───────────────────────────────
    drawdownScaleStart: number   // 開始縮減部位的回撤起點（預設 0.03）
    mddMultFloor: number         // mddMultiplier 下限（預設 0.2 = 縮到 20%）
    // ── 2026-04-18 #36 paper.ts hardcode 一次到位 ───────────────────────────
    lockedDropPct: number              // Legacy telemetry only; execution uses official limit-down tick price.
    lockedVolRatio: number             // 鎖股低量判定（預設 0.1 = 10% 前日量）
    drawdownConfTriggerRatio: number   // drawdown 超過 halt × N 時提高 conf 門檻（預設 0.5 = halt 一半）
    defaultAccuracy: number            // 無歷史時預設準確率 fallback（預設 0.5）
    layer7ScaleRatio: number           // P7 觸發時新買單檔上限的倍數（預設 0.3；riskChain NEW_BUY_SCALE_LAYERS）
    // P7 R33 cohort policy (FG-11c). 不放進 DEFAULT_TRADING_CONFIG：merged config 是 Paper grant identity 的一部分，
    // KV 沒設時欄位必須不存在（同 0c14f71f）；缺值時用 P7_COHORT_POLICY_DEFAULTS。Never searched by Optuna (config/kv/manifest.json).
    layer7?: Partial<P7CohortPolicy>
    preMarketGapThreshold: number      // 盤前隱含 gap 觸發 risk gate（預設 0.05）
    limitUpPct: number                 // Legacy telemetry only; execution uses official reference-price band + TW tick.
    limitDownPct: number               // Legacy telemetry only; execution uses official reference-price band + TW tick.
  }
  exit: {
    hardStopPct: number          // 硬上限止損（預設 -0.12）
    fallbackInitStopMult: number // 無 ATR 時初始止損倍數（預設 0.93 = -7%）
    fallbackTp1Mult: number      // 無 ML 目標時 TP1 倍數（預設 1.03 = +3%）
    fallbackTp2Mult: number      // 無 ML 目標時 TP2 倍數（預設 1.06 = +6%）
    tp1SellRatio: number         // TP1 賣出比例（預設 0.5 = 50%）
    timeStopDays: number         // 時間止損天數（預設 20）
    timeStopMinProfit: number    // 時間止損最低獲利（預設 0.005）
    trailMultDefault: number     // Trailing stop 預設倍數（預設 3.0）
    trailMultAt3pct: number      // 獲利 >3% 時 trail 倍數（預設 2.5）
    trailMultAt8pct: number      // 獲利 >8% 時 trail 倍數（預設 2.0）
    fallbackAtrPct: number       // ATR 不可用時的替代 %（預設 0.02）
    // Retired execution toggle retained for KV schema compatibility only.
    // S12 structural exits are primary; the fixed paper SL/TP cascade remains
    // the safety fallback. Dynamic priority is comparison-only and inert.
    dynamicExitPriorityEnabled: boolean
    // Swing stop (NEW-H1d owner) and holding limit; no default (a default would change the merged
    // config digest and hide a missing KV value), required in every mode.
    swingHardStopPct?: number
    swingMaxHoldSessions?: number
  }
  position: {
    dailyBuyLimit: number        // 每日自動買入上限 NT$
    manualDailyLimit: number     // 每日手動買入上限 NT$
    maxPctOfCash: number         // legacy cash pacing hint; execution hard cap uses available cash + NAV risk caps
    minCashToTrade: number       // 最低可交易現金（預設 10000）
    minStopPct: number           // 最低停損 %（預設 0.03）
    partialFillThreshold: number // 佔日均量超過此比例 → partial fill（預設 0.05 = 5%）
    partialFillRate: number      // 超過部分的未成交比例（預設 0.2 = 80% fill）
    maxPositions: number         // 最大持有部位數（預設 5）
    riskPctPerTrade: number      // 每筆交易風險佔 portfolio %（預設 0.015）
    minPositionValue: number     // 最低部位金額（預設 30000）
    maxDailySwaps: number        // 每日最大換股次數（預設 1）
    swapThreshold: number        // 換股評分門檻倍數（預設 1.15）
    swapMinHoldDays: number      // 換股最低持有天數（預設 3）
    // Legacy Kelly fields remain for KV compatibility. Runtime accepts only
    // a checksum-bound promoted paper-kelly-pav-v1 artifact.
    kelly: {
      enabled: boolean         // legacy field; never enables raw-confidence Kelly
      halfKelly: boolean       // legacy field; artifact owns fractional Kelly
      confClipLo: number       // legacy field; artifact owns probability calibration
      confClipHi: number       // legacy field; artifact owns probability calibration
      maxKellyPct: number      // independent runtime hard cap（<= 15%）
    }
    // ── Sprint 4-1: Paper.ts L3 hardcode 接 KV ─────────────────────────────
    swapWeights: {
      pnl: number              // swap pnlScore 權重（預設 0.35）
      time: number             // swap timeScore 權重（預設 0.25）
      tp1: number              // swap tp1_hit 懲罰權重（預設 0.20）
      loss: number             // swap 虧損懲罰權重（預設 0.20）
      // 2026-04-18 #36 Round 2: swap scoring magic numbers
      tp1NotHitPenalty: number   // tp1 沒命中時基礎懲罰分（預設 40）
      lossPenalty: number        // pnl 為負時加扣（預設 20）
      tp1MissMultiplier: number  // tp1 命中後折扣因子（預設 0.5 → 1 - 0.5 = 0.5 剩餘懲罰）
    }
    tp1ProximityRatio: number  // 接近 tp1 判定比例（預設 0.97）
    requoteDeviationMax: number  // 重掛 entry 偏離容忍（預設 0.05）
    requoteDiscount: number      // 重掛新 entry 折扣（預設 0.985）
    requoteStopFallback: number  // ml_stop_loss fallback 係數（預設 0.92）
    maxQuoteAgeMs: number        // broker quote 最大可接受延遲（預設 60000ms）
    maxEntryChasePct: number     // 強勢股盤中追價上限（預設 0.006 = 0.6%）
    strongBreakoutMaxEntryChasePct: number // 量價確認突破追價上限（預設 0.018 = 1.8%）
    // L4 第一筆成交後續買截止（台灣時間 HH:MM，不晚於 13:21）。不放進 DEFAULT_TRADING_CONFIG：merged config 是 Paper grant identity 的一部分，KV 沒設時欄位必須不存在（同 0c14f71f）；
    // 缺值時讀取端用 L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT（13:20）。
    // PAPER-EXEC-FILL-GAP E1：同一個截止時間也是 swing 訊號首筆授權的期限（l4EntryDeadlineMs），一個 owner。
    l4EntryContinuationDeadline?: string
    // #603 Phase 1-B (#644)：13:20 second_waiting 限價補買開關（boolean，single owner）。不放進 DEFAULT_TRADING_CONFIG；缺值或 false 等於關閉。
    l4SecondWaitingDeadlineFill?: boolean
    // PAPER-EXEC-FILL-GAP E3 / #710 T1：執行報價時效唯一 owner（ms）。book＝Shioaji 執行盤口、
    // l5Board／l5OddLot＝交易所 source age 上限，同時是非 swing L5 品質閘門的時效上限（同一概念、一個 owner）、
    // signal＝swing 訊號與 recovery 的報價。同 l4EntryContinuationDeadline 不放進 DEFAULT；缺值用 EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT。
    executionQuoteMaxAgeMs?: ExecutionQuoteMaxAgeMs
    // #710 T3：L5 最小深度檔數唯一 owner（boardLot／oddLot，整數 [1, 5]）。同 executionQuoteMaxAgeMs 不放進 DEFAULT_TRADING_CONFIG（保留 Paper grant identity）；
    // 缺值用 L5_MIN_DEPTH_LEVELS_DEFAULT（{ boardLot: 5, oddLot: 5 }）。
    l5MinDepthLevels?: L5MinDepthLevels
    // #601：出場冷卻天數唯一 owner（trading:config.position.cooldownDays）。不放進 DEFAULT_TRADING_CONFIG（保留 Paper grant identity）；
    // 缺值或部分設定時以 DEFAULT_COOLDOWN_DAYS 補齊（ModelRebalance/EhatDecay 預設 0）。
    cooldownDays?: CooldownDaysConfig
    // board#249 Part B/C：swing first-signal 結構常數與邊界分鐘 recheck 重試設定唯一 owner。
    // 不放進 DEFAULT_TRADING_CONFIG（保留 Paper grant identity）；缺值使用程式預設＋告警，型別錯逐欄驗證並 fail-closed（不擋整體 config 與無關交易）。
    swingEntry?: SwingEntryConfig
    // board#802 (Wei 12/21 AQ, A2)：條件換股同計畫共用池 fallback 開關（預設關閉，不放進 DEFAULT_TRADING_CONFIG 以保留 Paper grant identity）。
    l4Rotation?: L4RotationConfig
    // board#802 (Wei 12/21 AQ, B)：連續買不到回饋禁買開關與視窗參數（預設關閉，不放進 DEFAULT_TRADING_CONFIG 以保留 Paper grant identity）。
    l4UnfillableFeedback?: L4UnfillableFeedbackConfig
    // ── 2026-04-18 #36: calcRiskPct tiers 從 paper.ts hardcode 搬過來 ──────
    riskPctBaseline: number                // 預設一般信號 risk（預設 0.01 = 1%）
    riskPctBuy: number                     // BUY 且 conf≥buyConf 時（預設 0.015 = 1.5%）
    riskPctStrongBuy: number               // STRONG_BUY 且 conf≥strongConf 時（預設 0.02 = 2%）
    riskPctBuyConfThreshold: number        // riskPctBuy 門檻（預設 0.70）
    riskPctStrongBuyConfThreshold: number  // riskPctStrongBuy 門檻（預設 0.80）
    downgradeRiskMultiplier: number        // DOWNGRADE verdict → riskPct × N（預設 0.5 半倉）
    // 2026-04-18 #36 Round 2 (補齊至 26)
    gapChaseBuffer: number                 // gap-aware 追價 buffer（預設 0.995 = 留 0.5%）
    fillSlippageTicks: number              // 預設下單滑價 tick 數（預設 1）
    maxEntryPremiumPct: number             // pending buy entry 不可高於最新收盤價的比例（預設 0.01）
  }
  screener: {
    minPrice: number             // 最低股價（預設 15）
    maxPrice: number             // 最高股價（預設 2000）
    minAvgVolume: number         // legacy config compatibility only; L0.5 decision effect is false
    minDailyTurnover: number     // L0.5 20-session median daily traded value capacity floor
    max5dDrop: number            // 最大 5 日跌幅（預設 -0.10）
    minVolRatio: number          // 動量掃描最低量比（預設 1.2）
    strongVolRatio: number       // 量能放大標記門檻（預設 1.5）
    minMomReturn: number         // 動量最低 5 日漲幅（預設 0.005）
    minMomAvgVol: number         // 動量最低均量（預設 50000）
    topNPerSector: number        // 每族群取 top N（預設 8）
    topNMomentum: number         // 動量 top N（預設 15）
    maxCandidates: number        // Bottom-up 最終候選上限（預設 25）
    emergingMaxCandidates: number // 興櫃研究觀察候選上限（retired，預設 0）
    candidatePoolSize?: number   // Screener enrichment top pool（預設由 screenerPolicy 解析）
    mlShortlistSize?: number     // 送入 ML/recommendation 的上市櫃 shortlist（預設由 screenerPolicy 解析）
    emergingResearchSize?: number // 興櫃研究 shortlist（retired；screenerPolicy 固定為 0）
    scoreCalibrationEnabled?: boolean
    scoreCalibrationMinSize?: number
    scoreCalibrationPercentileWeight?: number
    scoreCalibrationZScoreWeight?: number
    maxPerIndustry: number       // 同官方產業上限（預設 5）
    correlationThreshold: number // 報酬率去重門檻（預設 0.8）
    correlationWindow: number    // 去重計算天數（預設 60）
    chipScoreTiers: number[]     // deprecated compatibility only; runtime chip lane uses continuous signed score
    chipIntensityThresholds: number[] // deprecated compatibility only; runtime chip lane uses continuous signed score
    consecBuyBonusTiers: number[]    // 連續買超加分（預設 [3,1]，對應 >=5天, >=3天）
    consecBuyDayThresholds: number[] // 連續買超天數門檻（預設 [5,3]）
    rsiScoreTiers: number[]          // deprecated compatibility only; runtime RSI score uses continuous trend-quality curve
    macdNegativeFactor: number       // MACD 負值比較因子（預設 0.5）
    keltnerMultiplier: number        // 肯特納通道 ATR 倍數（預設 1.5）
    natrThreshold: number            // NATR 低波動門檻（預設 3）
    excessReturnRange: number[]      // 超額報酬 normalize 範圍（預設 [-0.03, 0.05]）
    volRatioRange: number[]          // 量比 normalize 範圍（預設 [0.7, 2.5]）
    // #16 Sector leader correlation bonus (2026-04-21, dannyquant_tw 啟發)
    sectorLeaderBonusPoints: number  // 加分點數（預設 5）
    sectorLeaderCorrThreshold: number // avg 60d corr 觸發門檻（預設 0.7）
    // HL1-4#a DelistingMonitor：近 8 日成交 session 數 <= 此值即剔除（未設定時預設 2；長休市時由 holiday:* 自動下修）。
    // 資料品質門檻，不是 alpha 參數 → 不屬於 Optuna search space。
    delistingMonitorMaxRecentSessions?: number
    // board#912 (Wei 12/23 AQ): L0 disposition precursor block + pre-L0 official restriction refresh TTL.
    // Deliberately omitted from DEFAULT_TRADING_CONFIG so an absent KV section preserves Paper grant config identity.
    // Resolved per-field by resolveDispositionPrecursorConfig (defaults: enabled=true, otcConsecutiveDays=2,
    // listedConsecutiveDays=3, refreshTtlMinutes=30).
    dispositionPrecursor?: DispositionPrecursorConfig
  }
  rrg: {
    leadingBonus: number         // Leading 象限加分（預設 10）
    improvingBonus: number       // Improving 象限加分（預設 7）
    weakeningBonus: number       // Weakening 象限加分（預設 0）
    laggingPenalty: number       // Lagging 象限扣分（預設 -5）
    // ── 2026-04-18 #36: paper.ts T2 confidence adj hardcodes ──────────────
    leadingNegMomConfAdj: number   // Leading 但 momentum<0 時 conf 調整（預設 -0.03）
    improvingConfAdj: number       // Improving 象限 conf 調整（預設 -0.02）
  }
  barrier: {
    upperMult: number            // 停利 ATR 倍數（預設 3.0）— Optuna #1 搜尋
    lowerMult: number            // 停損 ATR 倍數（預設 2.0）
    upperPctCap: number          // 停利百分比封頂（預設 0.07）
    lowerPctCap: number          // 停損百分比封頂（預設 0.03）
    maxDays: number              // 最大持有天數（預設 20）
  }
  // ── Sprint 3 P0-4: Hybrid Ranking (Architecture C) ─────────────────────────
  // Why: 解決 "filter 後 0 BUY signal" 問題。combined_score = α*screener + β*ml_conf + γ*signal_tier
  //      若 has_buy_signal 數量 < topK，用 combined_score 排序 promote 到 has_buy_signal=1
  // α/β/γ 未來 Sprint 7+ 用 Optuna 搜；目前 hardcode 合理 default
  ranking: {
    enabled: boolean             // feature flag（預設 true，直接解 0-signal 問題）
    topK: number                 // 目標持有部位數（預設 3，對齊 paper.ts morningSetup LIMIT 3）
    alpha: number                // screener weight 預設 0.40
    beta: number                 // ml_confidence weight 預設 0.40
    gamma: number                // signal_tier weight 預設 0.20
    // Deprecated compatibility only. Score V2 screener ranking uses
    // canonical chipFlow + technicalStructure, not this legacy denominator.
    screenerDenominator: number
    promoteMinConf: number       // promoted row 的 confidence 保底（預設 0.60，對齊 buyConfThreshold）
  }
  // Research/observability threshold envelope only. Formal Active-8 signals
  // are owned by the immutable learned conformal artifact and never force top-K BUYs.
  // These values cannot control serving admission or allocation.
  ensemble_v2: {
    strongBuyThreshold: number       // 絕對 STRONG_BUY 門檻（預設 0.85）
    buyThreshold: number             // 絕對 BUY 門檻（預設 0.70）
    sellThreshold: number            // 絕對 SELL 門檻（預設 0.30）
    strongSellThreshold: number      // 絕對 STRONG_SELL 門檻（預設 0.15）
  }
  mlPool: {
    useEnsembleV2: boolean
    degradedDampening: number
  }
  // ── 2026-04-07 added: Optuna #2 Signal 月搜結果 destination ────────────────
  // 之前寫進 ml:adaptive_params 是錯的（adaptive_params 應該只裝 daily delta）
  signal: {
    strongSignalScore: number    // STRONG_BUY 門檻（預設 0.72）
    buySignalScore: number       // BUY 門檻（預設 0.52） — Optuna 月搜的 baseline
    holdSignalScore: number      // HOLD 門檻（預設 0.36）
    consensusThreshold: number   // 共識門檻（預設 0.60）
    modelVoteBullishThreshold: number // per-model rank score 看漲門檻 fallback（會再套 regime adjustment）
    modelVoteBearishThreshold: number // per-model rank score 看跌門檻 fallback（會再套 regime adjustment）
    modelVoteRegimeAdjustments: Record<AlphaFrameworkRegime, number> // bull 可放寬，bear/volatile/sideways 可拉寬觀望帶
    // ── 2026-04-18 #36: news analyst hardcode ─────────────────────────────
    newsNegativeConfThreshold: number  // 新聞 bias=negative 觸發 conf 門檻（預設 0.5）
    newsNegativeConfBoost: number      // 觸發時 buyConfThreshold 上調量（預設 0.05）
    newsNegativeConfCap: number        // 上調後 buyConfThreshold 硬上限（預設 0.75）
  }
  // ── 2026-04-07 added: Optuna #3 SL/TP 月搜結果 destination ─────────────────
  // 之前 sl_mult_base/tp_mult_base 寫進 ml:adaptive_params 是錯的
  sltp: {
    slMultBase: number           // SL × ATR 倍數 baseline（預設 2.0）
    tpMultBase: number           // TP × ATR 倍數 baseline（預設 1.5）
    trailSwitch3pct: number      // profit-lock 第一階觸發 (預設 0.03)
    trailSwitch8pct: number      // profit-lock 第二階觸發 (預設 0.08)
    volThresholdLow: number      // 低波動定義 (預設 0.015)
    volThresholdHigh: number     // 高波動定義 (預設 0.03)
    // ── Sprint 5.1 Phase 7 Layer B (2026-04-09): per-vol-branch multipliers ──
    // 原本 ensemble.py 內部 hardcode 0.75/0.67/1.25/1.33，從沒進 Optuna search space
    // 預設值等同原 hardcode，behaviour 不變；進 Optuna 後可 tune
    slMultLow: number            // 低波動 SL 倍率相對 base（預設 0.75）
    tpMultLow: number            // 低波動 TP 倍率相對 base（預設 0.67）
    slMultHigh: number           // 高波動 SL 倍率相對 base（預設 1.25）
    tpMultHigh: number           // 高波動 TP 倍率相對 base（預設 1.33）
    // ── Sprint 5.1 Phase 7 Layer C (2026-04-09): extreme low vol skip ───────
    volSkipThreshold: number     // vol_pct < threshold → NO_SIGNAL (預設 0.005)
    // ── 2026-04-18 #36: TP2 multiplier from paper.ts hardcode ──────────────
    tp2DistanceMultiplier: number  // TP2 = entry + atr × tpMult × N（預設 2.0 = TP2 是 TP1 兩倍距離）
  }
  // ── #28b T2.2 (2026-04-21): Per-regime sltp overlay ─────────────────────
  // Optional — when empty (default), paper.ts uses flat sltp.* above. When
  // present, active market_regime_state label picks the matching overlay;
  // legacy ml:regime remains only as a migration mirror/fallback.
  // fields in overlay override matching sltp.* fields; unset fields fall back
  // to flat sltp.* (partial override pattern, Kubernetes ConfigMap style).
  //
  // Four HMM regime labels (aligned with ml-service/app/regime.py):
  //   bull_market / volatile / sideways / bear_market
  // Produced by /optuna/per_regime robust search → sandbox → challenger → prod.
  sltp_per_regime?: {
    bull_market?:  Partial<TradingConfig['sltp']>
    volatile?:     Partial<TradingConfig['sltp']>
    sideways?:     Partial<TradingConfig['sltp']>
    bear_market?:  Partial<TradingConfig['sltp']>
  }
  // ── 2026-04-07 added: L2 daily formula 內部係數（adaptive.py 用） ──────────
  // 把 hardcoded formula 常數搬到 KV，讓未來 Optuna 可搜
  L2_formula: {
    // confidence delta formula: delta = risk * risk_mult + (0.6 - acc) * perf_mult
    confidence_risk_mult: number      // 預設 0.15
    confidence_perf_mult: number      // 預設 0.20
    confidence_delta_clip_lo: number  // 預設 -0.10
    confidence_delta_clip_hi: number  // 預設 +0.20
    // effective clip 套在 baseline + delta 上
    confidence_effective_clip_lo: number  // 預設 0.45（注意：原 hardcode 0.55）
    confidence_effective_clip_hi: number  // 預設 0.75
    // FG-02/03: ml:adaptive_params 超過 N 個日曆天（台北日期）視為過期：
    // confidence_delta 以 0 計（regime override 之後套用）、P2 不讀 recent_accuracy_30d
    // 不放進 DEFAULT_TRADING_CONFIG：effective config 是 Paper grant identity 的一部分，KV 沒設時欄位必須不存在；
    // 缺值由 adaptiveParamsFreshness 用 ADAPTIVE_PARAMS_MAX_AGE_DAYS_DEFAULT（7，對齊 controller ML threshold overlay guard）
    adaptive_params_max_age_days?: number
    // SL/TP 加碼（per market_risk_level）
    sltp_add_orange_sl: number     // 預設 0.3
    sltp_add_orange_tp: number     // 預設 0.3
    sltp_add_red_sl: number        // 預設 0.5
    sltp_add_red_tp: number        // 預設 0.5
    sltp_add_black_sl: number      // 預設 1.0
    sltp_add_black_tp: number      // 預設 0.5
    // Bandit protection
    bandit_loss_thresh_high: number   // 預設 0.6 (虧損率)
    bandit_loss_thresh_med: number    // 預設 0.4
    bandit_max_mult_high: number      // 預設 1.5
    bandit_max_mult_med: number       // 預設 2.0
    bandit_max_mult_low: number       // 預設 2.5
    // PF quality 加權
    pf_quality_30d_weight: number     // 預設 0.7
    pf_quality_90d_weight: number     // 預設 0.3
    pf_quality_clip_lo: number        // 預設 0.3
    pf_quality_clip_hi: number        // 預設 1.8
    // ── Sprint 4-1: 盤前夜盤 RiskGate + medium risk sizing ──────────────────
    night_drop_severe_pct: number      // 夜盤嚴重跌幅（預設 -1.5 = -1.5%）
    night_drop_mild_pct: number        // 夜盤中度跌幅（預設 -0.8 = -0.8%）
    night_drop_severe_adjust: number   // 嚴重跌 entry 調整（預設 0.98 = -2%）
    night_drop_mild_adjust: number     // 中度跌 entry 調整（預設 0.99 = -1%）
    medium_risk_scale: number          // medium_risk_levels 當日 kelly／risk_pct 倉位縮放（預設 0.5）
    // 哪些 canonical market risk level 套用 medium_risk_scale。未設定／[] = 不套用，等於修正前實際行為
    // （舊程式比對 'medium' 從未命中）。backtest 補上 canonical level parity 前 validator 只接受 []；Paper 與 backtest 共用這個欄位。
    // 刻意不放進 DEFAULT_TRADING_CONFIG：加預設會改變 Worker merged config，與既有 release grant 的 trading_config digest 不符。
    medium_risk_levels?: Array<'green' | 'yellow' | 'orange' | 'red' | 'black'>
  }
  // ── #28b T1.3/T1.4 (2026-04-21): Risk event trigger thresholds ────────────
  // Used by daily-report cron (lib/riskTriggers.ts) to decide when to enqueue
  // Optuna re-tune requests into pending_optuna_queue. KV-driven so Wei can
  // tune as the strategy stabilises (industry systematic L/S always uses
  // config-driven thresholds, not hardcode — see mistake.md M33 context).
  risk: {
    sharpe_rolling_threshold: number     // rolling 30d sharpe < this → T1.3 trigger (預設 0.5，業界 systematic L/S 常用 0.3-0.5 區間)
    dd_spike_threshold: number           // 單日 drawdown > this → T1.4 trigger (預設 0.08 = 8%)
  }
  // ── 盤中出場規則檢查（board#821，observe-only）────────────────────────────
  // 盤中讀取 swingExitView + activatedPlan/swingDecayEvidence，通報離真正出場規則的距離。
  // 這層只發通知；實際賣出 owner 固定為 paperSwingRuntime / paperExitPolicy。
  intraday: {
    rescoreEnabled: boolean              // feature flag（預設 true）
    rescoreCooldownMin: number           // 同一檔狀態改變通知後 N 分鐘內不再重複通知（預設 60）
  }
  // ── F4: Intraday Momentum Confirmation（買入二次確認）─────────────────────
  momentum: {
    minVolumeRatio: number               // 最低 volume ratio vs 20d avg（預設 0.8）
    minRangePosition: number             // 最低 day range position（預設 0.3 = 30%）
    strongBreakoutVolumeRatio: number    // 強勢突破最低 volume ratio（預設 1.5）
    strongBreakoutRangePosition: number  // 強勢突破最低 day range position（預設 0.7）
    // 2026-04-18 #36 Round 2
    tradingDayMinutes: number            // 台股交易時段分鐘數（預設 270 = 9:00-13:30）
    minutesFractionFloor: number         // minutesSinceOpen/total 下限（預設 0.1 防早盤分母太小）
    avgVolumeLookbackDays: number        // 量能基準最近 N 日（預設 20）
    intradayVolumeLotSize: number        // Shioaji total_volume 單位換算股數（預設 1000）
  }
  // ── board#214: Fixed training price lookback (replaces VIX/TWII bias regime) ─
  // Single fixed lookback across all profiles (sessions, excluding R33_FEATURE_WARMUP_SESSIONS=252).
  // Deliberately omitted from DEFAULT_TRADING_CONFIG and from mergeConfig output unless raw KV
  // sets a valid priceLookbackSessions, so absent/invalid KV leaves the merged config (Paper grant
  // identity) unchanged. Callers needing the effective value use resolveMlTrainingConfig (default 1280).
  mlTraining?: MlTrainingConfig
  alphaFramework: AlphaFrameworkConfig
}

export interface MlTrainingConfig {
  priceLookbackSessions: number
}

// ─── Defaults ────────────────────────────────────────────────────────────────

export const DEFAULT_TRADING_CONFIG: TradingConfig = {
  fees: {
    commission: 0.001425,
    tax: 0.003,
    dayTradeTax: 0.0015,
    minCommission: 20,
  },
  circuit: {
    maxPositionPct: 0.08,
    buyConfThreshold: 0.60,
    sellConfThreshold: 0.65,
    drawdownReducedPosPct: 0.04,
    drawdownRaisedConf: 0.70,
    lowAccuracyThreshold: 0.45,
    // Sprint 4-1
    drawdownScaleStart: 0.03,
    mddMultFloor: 0.2,
    // 2026-04-18 #36
    lockedDropPct: -0.10,
    lockedVolRatio: 0.1,
    drawdownConfTriggerRatio: 0.5,
    defaultAccuracy: 0.5,
    layer7ScaleRatio: 0.3,
    preMarketGapThreshold: 0.05,
    limitUpPct: 0.10,
    limitDownPct: -0.10,
  },
  exit: {
    hardStopPct: -0.10,
    fallbackInitStopMult: 0.93,
    fallbackTp1Mult: 1.03,
    fallbackTp2Mult: 1.06,
    tp1SellRatio: 0.5,
    timeStopDays: 20,
    timeStopMinProfit: 0.005,
    trailMultDefault: 3.0,
    trailMultAt3pct: 2.5,
    trailMultAt8pct: 2.0,
    fallbackAtrPct: 0.02,
    dynamicExitPriorityEnabled: false,  // retired/inert; must not change execution order
  },
  position: {
    dailyBuyLimit: 800_000,
    manualDailyLimit: 800_000,
    maxPctOfCash: 0.30,
    minCashToTrade: 10_000,
    minStopPct: 0.03,
    partialFillThreshold: 0.05,
    partialFillRate: 0.2,
    // P1#12: Portfolio Construction
    maxPositions: 5,              // hard cap on total positions
    riskPctPerTrade: 0.015,       // 1.5% of portfolio risk per trade (ATR fixed-risk)
    minPositionValue: 30_000,     // below this not worth transaction cost
    maxDailySwaps: 1,             // max position replacements per day
    swapThreshold: 1.15,          // new score must exceed weakest × 1.15
    swapMinHoldDays: 3,           // don't swap positions held < 3 days
    // Legacy KV compatibility only; promoted immutable artifact is the runtime owner.
    kelly: {
      enabled: false,
      halfKelly: true,
      confClipLo: 0.50,
      confClipHi: 0.75,
      maxKellyPct: 0.15,
    },
    // ── Sprint 4-1: Paper.ts L3 hardcode 接 KV ─────────────────────────────
    swapWeights: {
      pnl: 0.35,          // pnlScore 權重（預設 0.35）
      time: 0.25,         // timeScore 權重（預設 0.25）
      tp1: 0.20,          // tp1_hit 懲罰權重（預設 0.20）
      loss: 0.20,         // 虧損懲罰權重（預設 0.20）
      // Round 2
      tp1NotHitPenalty: 40,
      lossPenalty: 20,
      tp1MissMultiplier: 0.5,
    },
    tp1ProximityRatio: 0.97,    // 接近 tp1 判定比例（預設 0.97 = 距離 TP1 3%內）
    requoteDeviationMax: 0.05,  // 重掛 entry 偏離容忍（預設 0.05 = 5%，超過棄單）
    requoteDiscount: 0.985,     // 重掛新 entry 折扣（預設 0.985 = 下修 1.5%）
    requoteStopFallback: 0.92,  // ml_stop_loss 缺失時回退係數（預設 0.92 = entry × 0.92）
    maxQuoteAgeMs: 60_000,
    maxEntryChasePct: 0.006,
    strongBreakoutMaxEntryChasePct: 0.018,
    // 2026-04-18 #36
    riskPctBaseline: 0.01,
    riskPctBuy: 0.015,
    riskPctStrongBuy: 0.02,
    riskPctBuyConfThreshold: 0.70,
    riskPctStrongBuyConfThreshold: 0.80,
    downgradeRiskMultiplier: 0.5,
    // Round 2
    gapChaseBuffer: 0.995,
    fillSlippageTicks: 1,
    maxEntryPremiumPct: 0.01,
  },
  screener: {
    minPrice: 15,
    maxPrice: 2000,
    minAvgVolume: 300_000,        // legacy observation only; not a selector
    minDailyTurnover: 13_000_000, // L0.5 median ADTV floor; production KV may override
    max5dDrop: -0.10,
    minVolRatio: 1.2,
    strongVolRatio: 1.5,
    minMomReturn: 0.005,
    minMomAvgVol: 50_000,
    topNPerSector: 8,
    topNMomentum: 15,
    maxCandidates: 25,
    emergingMaxCandidates: 0,
    candidatePoolSize: 120,
    mlShortlistSize: 40,
    emergingResearchSize: 0,
    scoreCalibrationEnabled: true,
    scoreCalibrationMinSize: 30,
    scoreCalibrationPercentileWeight: 0.65,
    scoreCalibrationZScoreWeight: 0.35,
    maxPerIndustry: 5,
    correlationThreshold: 0.8,
    correlationWindow: 60,
    chipScoreTiers: [32, 24, 16, 8, 2],
    chipIntensityThresholds: [0.80, 0.45, 0.20, 0.05, -0.05],
    consecBuyBonusTiers: [3, 1],
    consecBuyDayThresholds: [5, 3],
    rsiScoreTiers: [10, 6, 4, 2, 2],
    macdNegativeFactor: 0.5,
    keltnerMultiplier: 1.5,
    natrThreshold: 3,
    excessReturnRange: [-0.03, 0.05],
    volRatioRange: [0.7, 2.5],
    // #16 Sector leader correlation bonus defaults
    sectorLeaderBonusPoints: 5,
    sectorLeaderCorrThreshold: 0.7,
  },
  rrg: {
    leadingBonus: 10,
    improvingBonus: 7,
    weakeningBonus: 0,
    laggingPenalty: -5,
    // 2026-04-18 #36
    leadingNegMomConfAdj: -0.03,
    improvingConfAdj: -0.02,
  },
  barrier: {
    upperMult: 3.0,
    lowerMult: 2.0,
    upperPctCap: 0.07,
    lowerPctCap: 0.03,
    maxDays: 20,
  },
  // ── Sprint 3 P0-4: Hybrid Ranking ─────────────────────────────────────────
  ranking: {
    enabled: true,          // default ON（解 0-signal 問題）
    topK: 3,
    alpha: 0.40,
    beta: 0.40,
    gamma: 0.20,
    // Deprecated compatibility only; kept for older KV/config shapes.
    screenerDenominator: 60,
    promoteMinConf: 0.60,
  },
  // Research/observability threshold envelope; not a formal serving owner.
  ensemble_v2: {
    strongBuyThreshold: 0.85,
    buyThreshold: 0.70,
    sellThreshold: 0.30,
    strongSellThreshold: 0.15,
  },
  mlPool: {
    useEnsembleV2: true,
    degradedDampening: 0.1,
  },
  // ── 2026-04-07 NEW: Optuna #2 destination ─────────────────────────────────
  signal: {
    strongSignalScore: 0.72,
    buySignalScore: 0.52,
    holdSignalScore: 0.36,
    consensusThreshold: 0.60,
    modelVoteBullishThreshold: 0.55,
    modelVoteBearishThreshold: 0.45,
    modelVoteRegimeAdjustments: {
      bull: -0.02,
      bear: 0.03,
      volatile: 0.03,
      sideways: 0.02,
    },
    // 2026-04-18 #36
    newsNegativeConfThreshold: 0.5,
    newsNegativeConfBoost: 0.05,
    newsNegativeConfCap: 0.75,
  },
  // ── 2026-04-07 NEW: Optuna #3 destination ─────────────────────────────────
  sltp: {
    slMultBase: 2.0,
    tpMultBase: 1.5,
    trailSwitch3pct: 0.03,
    trailSwitch8pct: 0.08,
    volThresholdLow: 0.015,
    volThresholdHigh: 0.03,
    // Sprint 5.1 Phase 7 Layer B defaults match pre-2026-04-09 ensemble.py hardcode
    slMultLow: 0.75,
    tpMultLow: 0.67,
    slMultHigh: 1.25,
    tpMultHigh: 1.33,
    // Sprint 5.1 Phase 7 Layer C default: 0.5% daily vol skip
    volSkipThreshold: 0.005,
    // 2026-04-18 #36
    tp2DistanceMultiplier: 2.0,
  },
  // ── #28b T2.2 (2026-04-21): Per-regime overlay default empty ─────────────
  // Empty = fall back to flat sltp.* for all regimes (backward-compatible).
  // Populated by /optuna/per_regime → sandbox → challenger → prod flow.
  sltp_per_regime: {},
  // ── 2026-04-07 NEW: L2 daily formula 內部係數 ─────────────────────────────
  L2_formula: {
    confidence_risk_mult: 0.15,
    confidence_perf_mult: 0.20,
    confidence_delta_clip_lo: -0.10,
    confidence_delta_clip_hi: 0.20,
    confidence_effective_clip_lo: 0.45,
    confidence_effective_clip_hi: 0.75,
    sltp_add_orange_sl: 0.3,
    sltp_add_orange_tp: 0.3,
    sltp_add_red_sl: 0.5,
    sltp_add_red_tp: 0.5,
    sltp_add_black_sl: 1.0,
    sltp_add_black_tp: 0.5,
    bandit_loss_thresh_high: 0.6,
    bandit_loss_thresh_med: 0.4,
    bandit_max_mult_high: 1.5,
    bandit_max_mult_med: 2.0,
    bandit_max_mult_low: 2.5,
    pf_quality_30d_weight: 0.7,
    pf_quality_90d_weight: 0.3,
    pf_quality_clip_lo: 0.3,
    pf_quality_clip_hi: 1.8,
    // Sprint 4-1
    night_drop_severe_pct: -1.5,
    night_drop_mild_pct: -0.8,
    night_drop_severe_adjust: 0.98,
    night_drop_mild_adjust: 0.99,
    medium_risk_scale: 0.5,
  },
  // #28b T1.3/T1.4 defaults
  risk: {
    sharpe_rolling_threshold: 0.5,
    dd_spike_threshold: 0.08,
  },
  intraday: {
    rescoreEnabled: true,
    rescoreCooldownMin: 60,
  },
  momentum: {
    minVolumeRatio: 0.8,
    minRangePosition: 0.3,
    strongBreakoutVolumeRatio: 1.5,
    strongBreakoutRangePosition: 0.7,
    // Round 2
    tradingDayMinutes: 270,
    minutesFractionFloor: 0.1,
    avgVolumeLookbackDays: 20,
    intradayVolumeLotSize: 1000,
  },
  alphaFramework: {
    riskOverlay: {
      volatilityExpansionRatio: 1.8,
      volatilityExpansionMin3d: 0.025,
      extremeVolThreshold: 0.07,
      highVolThreshold: 0.035,
      liquidityThinVolume: 250_000,
      skipSizingCap: 0.35,
      volatilityExpansionPenalty: 1.5,
      highVolPenalty: 3.0,
      extremeVolPenalty: 8.0,
      thinLiquidityPenalty: 1.5,
      lowLiquidityPenalty: 5.0,
      extendedAboveFairValuePenalty: 1.0,
      fragileStructurePenalty: 2.0,
      constructiveReturnMin: 0.015,
      fragileReturnMax: -0.04,
      fairValueRangeLookback: 10,
      fairValueAtrMultiplier: 0.75,
      fairValueMinPct: 0.01,
    },
    allocation: {
      engine: 'sparse_tangent_inverse_risk',
      controller: 'OnlinePortfolioBandit',
      buySignalCount: 5,
      slateSize: 10,
      scoreRoundDecimals: 1,
      objective: 'mean_variance_alpha_utility',
      utilityIterations: 180,
      weights: {
        bull: {
          trend_following: 0.35,
          breakout_vol_expansion: 0.35,
          mean_reversion: 0.15,
          defensive_accumulation: 0.15,
        },
        bear: {
          defensive_accumulation: 0.40,
          mean_reversion: 0.25,
          trend_following: 0.20,
          breakout_vol_expansion: 0.15,
        },
        volatile: {
          defensive_accumulation: 0.45,
          breakout_vol_expansion: 0.20,
          trend_following: 0.20,
          mean_reversion: 0.15,
        },
        sideways: {
          mean_reversion: 0.35,
          defensive_accumulation: 0.25,
          breakout_vol_expansion: 0.20,
          trend_following: 0.20,
        },
      },
    },
    classification: {
      breakoutNearHighRatio: 0.995,
      breakoutReturnMin: 0.03,
      breakoutVolumeRatioMin: 1.15,
      breakoutForecastMin: 0.03,
      trendReturnMin: 0.015,
      trendForecastMin: 0.0,
      meanReversionRsiMax: 45.0,
      meanReversionReturnMax: 0.0,
      meanReversionForecastMin: 0.0,
    },
    regimeBucketMultipliers: {
      bull: {
        trend_following: 1.15,
        breakout_vol_expansion: 1.12,
        mean_reversion: 0.95,
        defensive_accumulation: 1.00,
      },
      bear: {
        trend_following: 0.78,
        breakout_vol_expansion: 0.82,
        mean_reversion: 0.90,
        defensive_accumulation: 1.08,
      },
      volatile: {
        trend_following: 0.86,
        breakout_vol_expansion: 0.92,
        mean_reversion: 0.84,
        defensive_accumulation: 1.10,
      },
      sideways: {
        trend_following: 0.92,
        breakout_vol_expansion: 0.96,
        mean_reversion: 1.12,
        defensive_accumulation: 1.00,
      },
    },
    scoring: {
      bucketBonus: {
        trend_following: 2.0,
        mean_reversion: 1.0,
        breakout_vol_expansion: 3.0,
        defensive_accumulation: 0.5,
      },
      regimeWeightImpact: 10.0,
      overlayPenaltyImpact: 1.0,
      scoreMin: -12.0,
      scoreMax: 8.0,
      confidenceWeightImpact: 0.25,
      confidencePenaltyImpact: 0.01,
      confidenceMin: 0.75,
      confidenceMax: 1.08,
      marketHeatImpact: 2.0,
      marketHeatExpectedReturnMax: 0.006,
      marketHeatExpectedReturnMinScore: 0.35,
    },
    executionOverlay: {
      sizingMin: 0.25,
      sizingMax: 1.25,
      highVolSizingMultiplier: 0.80,
      extremeVolSizingMultiplier: 0.55,
      thinLiquiditySizingMultiplier: 0.85,
      lowLiquiditySizingMultiplier: 0.45,
      highVolStopMultiplier: 1.18,
      extremeVolStopMultiplier: 1.35,
      meanReversionStopMultiplier: 0.95,
      bullTrendTargetMultiplier: 1.12,
      nonBullTrendTargetMultiplier: 1.05,
      defensiveRiskTargetMultiplier: 0.92,
    },
    quality: {
      outcomeLimit: 1000,
      minSamples: 30,
      minRegimeSamples: 6,
      minBucketSamples: 8,
      posteriorFullConfidenceSamples: 20,
      posteriorWeightImpactBps: 1200,
      minBucketWeightBps: 200,
      returnPctPerRBps: 200,
      directionCorrectFallbackRBps: 2500,
    },
  },
}

/** P7 (FG-11c): realized R33 excess of the Ê>cost picks over the scored pool, per prediction-date cohort. */
export interface P7CohortPolicy {
  cohorts: number               // non-overlapping cohorts the rule reads
  minNegativeCohorts: number    // fires when at least this many of them have excess < excessThreshold (D1=B)
  excessThreshold: number       // decimal 5-session excess
  minPicksPerCohort: number     // a cohort with fewer Ê>cost picks is skipped (Wei 12/1 Q1: 3)
  minPoolRowsPerCohort: number  // a cohort with fewer verified pool rows is skipped
  minVerifiedCoverage: number   // verified pool rows / all pool rows of that date
  maxEvidenceAgeSessions: number // ensemble verification not advanced for more sessions -> neutral
  lookbackCalendarDays: number  // lower bound of the verified_at index range
}
export const P7_COHORT_POLICY_DEFAULTS: Readonly<P7CohortPolicy> = Object.freeze({
  cohorts: 5, minNegativeCohorts: 4, excessThreshold: 0, minPicksPerCohort: 3, minPoolRowsPerCohort: 100,
  minVerifiedCoverage: 0.9, maxEvidenceAgeSessions: 10, lookbackCalendarDays: 75,
})

/** trading:config circuit.layer7 over the code defaults; the errors name each out-of-range field. */
export function resolveP7CohortPolicy(circuit: { layer7?: unknown }): { policy: P7CohortPolicy; errors: string[] } {
  const raw = circuit.layer7
  const errors: string[] = []
  if (raw !== undefined && (raw === null || typeof raw !== 'object' || Array.isArray(raw))) errors.push('circuit.layer7 must be an object')
  const policy = { ...P7_COHORT_POLICY_DEFAULTS, ...(errors.length ? {} : raw as Partial<P7CohortPolicy>) }
  for (const key of errors.length || raw === undefined ? [] : Object.keys(raw as object))
    if (!(key in P7_COHORT_POLICY_DEFAULTS)) errors.push(`circuit.layer7.${key} is not a P7 policy field`)
  const int = (key: keyof P7CohortPolicy, lo: number, hi: number) => {
    if (!Number.isInteger(policy[key]) || policy[key] < lo || policy[key] > hi) errors.push(`circuit.layer7.${key} must be an integer ${lo}-${hi}`)
  }
  int('cohorts', 3, 10)
  int('minNegativeCohorts', 1, Number.isInteger(policy.cohorts) ? policy.cohorts : 10)
  int('minPicksPerCohort', 1, 50)
  int('minPoolRowsPerCohort', 20, 100_000)
  int('maxEvidenceAgeSessions', 2, 30)
  int('lookbackCalendarDays', 30, 120)
  if (typeof policy.excessThreshold !== 'number' || !(policy.excessThreshold >= -0.05 && policy.excessThreshold <= 0.05))
    errors.push('circuit.layer7.excessThreshold must be in [-0.05, 0.05]')
  if (typeof policy.minVerifiedCoverage !== 'number' || !(policy.minVerifiedCoverage > 0 && policy.minVerifiedCoverage <= 1))
    errors.push('circuit.layer7.minVerifiedCoverage must be in (0, 1]')
  return { policy, errors }
}

// ─── KV 讀取（300s cache）──────────────────────────────────────────────────

const KV_KEY = 'trading:config'
const CACHE_TTL_MS = 300_000  // 5 min in-memory cache

let configCache = new WeakMap<KVNamespace, { value: TradingConfig; at: number }>()

/** L4 decision costs (economic, after the month-end rebate): buy = commission x factor, sell = that + tax, with
 * factor = trading:config.fees.commissionDiscountFactor (Wei 12/2: 0.25, written by the prepare-fees policy step).
 * Absent (or null) means no discount: decisions keep the charged commission, as before the step is activated.
 * Fills and the Paper ledger always charge the full commission (paperTradeMath). The round trip
 * buy_cost + sell_cost equals ml-controller r33_ensemble.round_trip_cost(fees) exactly (same operations). */
export function decisionFees(fees: TradingConfig['fees']): { buy_cost: number; sell_cost: number } {
  const factor = fees.commissionDiscountFactor ?? 1
  if (!commissionDiscountFactorValid(factor)) throw new Error('fees_commission_discount_factor_invalid')
  const buy = fees.commission * factor
  return { buy_cost: buy, sell_cost: buy + fees.tax }
}

function commissionDiscountFactorValid(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 && value <= 1
}

/** Readers' fallbacks for the optional overlay fields (same values as ml-controller DEFAULT_ALPHA_POLICY). */
export const LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT = 1.0
export const EXTREME_VOL_ADMISSION_DEFAULTS = Object.freeze({
  extremeVolAdmissionConfidence: 0.95,
  extremeVolAdmissionMinDays: 20,
  extremeVolAdmissionMinRows: 60,
  extremeVolAdmissionEwcBandwidth: 0.4,
  extremeVolAdmissionQuantiles: Object.freeze([0, 0.5, 0.75, 0.9]) as readonly number[],
})

// An optional field stays absent from the merged config unless trading:config sets it (null is absent).
const optionalOverlayField = <K extends string>(key: K, value: unknown): Partial<Record<K, any>> =>
  value === undefined || value === null ? {} : ({ [key]: value } as Record<K, any>)

export function mergeAlphaFrameworkConfig(partial?: Partial<AlphaFrameworkConfig> | any): AlphaFrameworkConfig {
  const d = DEFAULT_TRADING_CONFIG.alphaFramework
  const raw = partial ?? {}
  const rawOverlay = raw.riskOverlay ?? raw.risk_overlay ?? {}
  const rawAllocation = raw.allocation ?? {}
  // Carry the existing prior to the Python allocator under one canonical key.
  // Absence preserves the historical default shape; explicit null clears it.
  const rawOpbPrior = Object.prototype.hasOwnProperty.call(rawAllocation, 'opbArmPrior')
    ? rawAllocation.opbArmPrior : rawAllocation.opb_arm_prior
  if (rawOpbPrior !== undefined && rawOpbPrior !== null
    && (typeof rawOpbPrior !== 'object' || Array.isArray(rawOpbPrior))) {
    throw new Error('opb_arm_prior_config_invalid')
  }
  const rawClassification = raw.classification ?? {}
  const rawRegimeMultipliers = raw.regimeBucketMultipliers ?? raw.regime_bucket_multipliers ?? {}
  const rawScoring = raw.scoring ?? {}
  const rawBucketBonus = rawScoring.bucketBonus ?? rawScoring.bucket_bonus ?? {}
  const rawExecution = raw.executionOverlay ?? raw.execution_overlay ?? {}
  const rawQuality = raw.quality ?? {}
  const rawWeights = rawAllocation.weights ?? {}
  const mergeWeights = (regime: AlphaFrameworkRegime): AlphaFrameworkBucketWeights => ({
    ...d.allocation.weights[regime],
    ...(rawWeights[regime] ?? {}),
  })
  const mergeRegimeMultipliers = (regime: AlphaFrameworkRegime): AlphaFrameworkBucketWeights => ({
    ...d.regimeBucketMultipliers[regime],
    ...(rawRegimeMultipliers[regime] ?? {}),
  })
  const mergeBucketBonus = (): AlphaFrameworkBucketWeights => ({
    ...d.scoring.bucketBonus,
    ...rawBucketBonus,
  })
  return {
    riskOverlay: {
      ...d.riskOverlay,
      volatilityExpansionRatio: rawOverlay.volatilityExpansionRatio ?? rawOverlay.volatility_expansion_ratio ?? d.riskOverlay.volatilityExpansionRatio,
      volatilityExpansionMin3d: rawOverlay.volatilityExpansionMin3d ?? rawOverlay.volatility_expansion_min_3d ?? d.riskOverlay.volatilityExpansionMin3d,
      extremeVolThreshold: rawOverlay.extremeVolThreshold ?? rawOverlay.extreme_vol_threshold ?? d.riskOverlay.extremeVolThreshold,
      highVolThreshold: rawOverlay.highVolThreshold ?? rawOverlay.high_vol_threshold ?? d.riskOverlay.highVolThreshold,
      ...optionalOverlayField('liquidityPoolMedianRatio', rawOverlay.liquidityPoolMedianRatio ?? rawOverlay.liquidity_pool_median_ratio),
      ...optionalOverlayField('liquidityLowVolume', rawOverlay.liquidityLowVolume ?? rawOverlay.liquidity_low_volume),
      liquidityThinVolume: rawOverlay.liquidityThinVolume ?? rawOverlay.liquidity_thin_volume ?? d.riskOverlay.liquidityThinVolume,
      skipSizingCap: rawOverlay.skipSizingCap ?? rawOverlay.skip_sizing_cap ?? d.riskOverlay.skipSizingCap,
      volatilityExpansionPenalty: rawOverlay.volatilityExpansionPenalty ?? rawOverlay.volatility_expansion_penalty ?? d.riskOverlay.volatilityExpansionPenalty,
      highVolPenalty: rawOverlay.highVolPenalty ?? rawOverlay.high_vol_penalty ?? d.riskOverlay.highVolPenalty,
      extremeVolPenalty: rawOverlay.extremeVolPenalty ?? rawOverlay.extreme_vol_penalty ?? d.riskOverlay.extremeVolPenalty,
      thinLiquidityPenalty: rawOverlay.thinLiquidityPenalty ?? rawOverlay.thin_liquidity_penalty ?? d.riskOverlay.thinLiquidityPenalty,
      lowLiquidityPenalty: rawOverlay.lowLiquidityPenalty ?? rawOverlay.low_liquidity_penalty ?? d.riskOverlay.lowLiquidityPenalty,
      extendedAboveFairValuePenalty: rawOverlay.extendedAboveFairValuePenalty ?? rawOverlay.extended_above_fair_value_penalty ?? d.riskOverlay.extendedAboveFairValuePenalty,
      fragileStructurePenalty: rawOverlay.fragileStructurePenalty ?? rawOverlay.fragile_structure_penalty ?? d.riskOverlay.fragileStructurePenalty,
      constructiveReturnMin: rawOverlay.constructiveReturnMin ?? rawOverlay.constructive_return_min ?? d.riskOverlay.constructiveReturnMin,
      fragileReturnMax: rawOverlay.fragileReturnMax ?? rawOverlay.fragile_return_max ?? d.riskOverlay.fragileReturnMax,
      ...optionalOverlayField('extremeVolAdmissionConfidence', rawOverlay.extremeVolAdmissionConfidence ?? rawOverlay.extreme_vol_admission_confidence),
      ...optionalOverlayField('extremeVolAdmissionMinDays', rawOverlay.extremeVolAdmissionMinDays ?? rawOverlay.extreme_vol_admission_min_days),
      ...optionalOverlayField('extremeVolAdmissionMinRows', rawOverlay.extremeVolAdmissionMinRows ?? rawOverlay.extreme_vol_admission_min_rows),
      ...optionalOverlayField('extremeVolAdmissionEwcBandwidth', rawOverlay.extremeVolAdmissionEwcBandwidth ?? rawOverlay.extreme_vol_admission_ewc_bandwidth),
      ...optionalOverlayField('extremeVolAdmissionQuantiles', Array.isArray(rawOverlay.extremeVolAdmissionQuantiles ?? rawOverlay.extreme_vol_admission_quantiles)
        ? [...(rawOverlay.extremeVolAdmissionQuantiles ?? rawOverlay.extreme_vol_admission_quantiles)]
        : rawOverlay.extremeVolAdmissionQuantiles ?? rawOverlay.extreme_vol_admission_quantiles),
      ...optionalOverlayField('extremeVolSkipConfidenceMin', rawOverlay.extremeVolSkipConfidenceMin ?? rawOverlay.extreme_vol_skip_confidence_min),
      fairValueRangeLookback: rawOverlay.fairValueRangeLookback ?? rawOverlay.fair_value_range_lookback ?? d.riskOverlay.fairValueRangeLookback,
      fairValueAtrMultiplier: rawOverlay.fairValueAtrMultiplier ?? rawOverlay.fair_value_atr_multiplier ?? d.riskOverlay.fairValueAtrMultiplier,
      fairValueMinPct: rawOverlay.fairValueMinPct ?? rawOverlay.fair_value_min_pct ?? d.riskOverlay.fairValueMinPct,
    },
    allocation: {
      ...d.allocation,
      engine: rawAllocation.engine ?? rawAllocation.method ?? d.allocation.engine,
      controller: rawAllocation.controller ?? d.allocation.controller,
      ...(rawOpbPrior === undefined ? {} : { opbArmPrior: rawOpbPrior }),
      buySignalCount: rawAllocation.buySignalCount ?? rawAllocation.buy_signal_count ?? d.allocation.buySignalCount,
      slateSize: rawAllocation.slateSize ?? rawAllocation.slate_size ?? d.allocation.slateSize,
      scoreRoundDecimals: rawAllocation.scoreRoundDecimals ?? rawAllocation.score_round_decimals ?? d.allocation.scoreRoundDecimals,
      objective: rawAllocation.objective ?? rawAllocation.allocationObjective ?? rawAllocation.allocation_objective ?? d.allocation.objective,
      ...rawAllocationCopy('alphaStrength', rawAllocation.alphaStrength ?? rawAllocation.alpha_strength),
      ...rawAllocationCopy('riskAversion', rawAllocation.riskAversion ?? rawAllocation.risk_aversion),
      ...rawAllocationCopy('turnoverPenalty', rawAllocation.turnoverPenalty ?? rawAllocation.turnover_penalty),
      ...rawAllocationCopy('l2Penalty', rawAllocation.l2Penalty ?? rawAllocation.l2_penalty),
      utilityIterations: rawAllocation.utilityIterations ?? rawAllocation.utility_iterations ?? d.allocation.utilityIterations,
      weights: {
        bull: mergeWeights('bull'),
        bear: mergeWeights('bear'),
        volatile: mergeWeights('volatile'),
        sideways: mergeWeights('sideways'),
      },
    },
    classification: {
      ...d.classification,
      breakoutNearHighRatio: rawClassification.breakoutNearHighRatio ?? rawClassification.breakout_near_high_ratio ?? d.classification.breakoutNearHighRatio,
      breakoutReturnMin: rawClassification.breakoutReturnMin ?? rawClassification.breakout_return_min ?? d.classification.breakoutReturnMin,
      breakoutVolumeRatioMin: rawClassification.breakoutVolumeRatioMin ?? rawClassification.breakout_volume_ratio_min ?? d.classification.breakoutVolumeRatioMin,
      breakoutForecastMin: rawClassification.breakoutForecastMin ?? rawClassification.breakout_forecast_min ?? d.classification.breakoutForecastMin,
      trendReturnMin: rawClassification.trendReturnMin ?? rawClassification.trend_return_min ?? d.classification.trendReturnMin,
      trendForecastMin: rawClassification.trendForecastMin ?? rawClassification.trend_forecast_min ?? d.classification.trendForecastMin,
      meanReversionRsiMax: rawClassification.meanReversionRsiMax ?? rawClassification.mean_reversion_rsi_max ?? d.classification.meanReversionRsiMax,
      meanReversionReturnMax: rawClassification.meanReversionReturnMax ?? rawClassification.mean_reversion_return_max ?? d.classification.meanReversionReturnMax,
      meanReversionForecastMin: rawClassification.meanReversionForecastMin ?? rawClassification.mean_reversion_forecast_min ?? d.classification.meanReversionForecastMin,
    },
    regimeBucketMultipliers: {
      bull: mergeRegimeMultipliers('bull'),
      bear: mergeRegimeMultipliers('bear'),
      volatile: mergeRegimeMultipliers('volatile'),
      sideways: mergeRegimeMultipliers('sideways'),
    },
    scoring: {
      ...d.scoring,
      bucketBonus: mergeBucketBonus(),
      regimeWeightImpact: rawScoring.regimeWeightImpact ?? rawScoring.regime_weight_impact ?? d.scoring.regimeWeightImpact,
      overlayPenaltyImpact: rawScoring.overlayPenaltyImpact ?? rawScoring.overlay_penalty_impact ?? d.scoring.overlayPenaltyImpact,
      scoreMin: rawScoring.scoreMin ?? rawScoring.score_min ?? d.scoring.scoreMin,
      scoreMax: rawScoring.scoreMax ?? rawScoring.score_max ?? d.scoring.scoreMax,
      confidenceWeightImpact: rawScoring.confidenceWeightImpact ?? rawScoring.confidence_weight_impact ?? d.scoring.confidenceWeightImpact,
      confidencePenaltyImpact: rawScoring.confidencePenaltyImpact ?? rawScoring.confidence_penalty_impact ?? d.scoring.confidencePenaltyImpact,
      confidenceMin: rawScoring.confidenceMin ?? rawScoring.confidence_min ?? d.scoring.confidenceMin,
      confidenceMax: rawScoring.confidenceMax ?? rawScoring.confidence_max ?? d.scoring.confidenceMax,
      marketHeatImpact: rawScoring.marketHeatImpact ?? rawScoring.market_heat_impact ?? d.scoring.marketHeatImpact,
      marketHeatExpectedReturnMax: rawScoring.marketHeatExpectedReturnMax ?? rawScoring.market_heat_expected_return_max ?? d.scoring.marketHeatExpectedReturnMax,
      marketHeatExpectedReturnMinScore: rawScoring.marketHeatExpectedReturnMinScore ?? rawScoring.market_heat_expected_return_min_score ?? d.scoring.marketHeatExpectedReturnMinScore,
    },
    executionOverlay: {
      ...d.executionOverlay,
      sizingMin: rawExecution.sizingMin ?? rawExecution.sizing_min ?? d.executionOverlay.sizingMin,
      sizingMax: rawExecution.sizingMax ?? rawExecution.sizing_max ?? d.executionOverlay.sizingMax,
      highVolSizingMultiplier: rawExecution.highVolSizingMultiplier ?? rawExecution.high_vol_sizing_multiplier ?? d.executionOverlay.highVolSizingMultiplier,
      extremeVolSizingMultiplier: rawExecution.extremeVolSizingMultiplier ?? rawExecution.extreme_vol_sizing_multiplier ?? d.executionOverlay.extremeVolSizingMultiplier,
      thinLiquiditySizingMultiplier: rawExecution.thinLiquiditySizingMultiplier ?? rawExecution.thin_liquidity_sizing_multiplier ?? d.executionOverlay.thinLiquiditySizingMultiplier,
      lowLiquiditySizingMultiplier: rawExecution.lowLiquiditySizingMultiplier ?? rawExecution.low_liquidity_sizing_multiplier ?? d.executionOverlay.lowLiquiditySizingMultiplier,
      highVolStopMultiplier: rawExecution.highVolStopMultiplier ?? rawExecution.high_vol_stop_multiplier ?? d.executionOverlay.highVolStopMultiplier,
      extremeVolStopMultiplier: rawExecution.extremeVolStopMultiplier ?? rawExecution.extreme_vol_stop_multiplier ?? d.executionOverlay.extremeVolStopMultiplier,
      meanReversionStopMultiplier: rawExecution.meanReversionStopMultiplier ?? rawExecution.mean_reversion_stop_multiplier ?? d.executionOverlay.meanReversionStopMultiplier,
      bullTrendTargetMultiplier: rawExecution.bullTrendTargetMultiplier ?? rawExecution.bull_trend_target_multiplier ?? d.executionOverlay.bullTrendTargetMultiplier,
      nonBullTrendTargetMultiplier: rawExecution.nonBullTrendTargetMultiplier ?? rawExecution.non_bull_trend_target_multiplier ?? d.executionOverlay.nonBullTrendTargetMultiplier,
      defensiveRiskTargetMultiplier: rawExecution.defensiveRiskTargetMultiplier ?? rawExecution.defensive_risk_target_multiplier ?? d.executionOverlay.defensiveRiskTargetMultiplier,
    },
    quality: {
      ...d.quality,
      outcomeLimit: rawQuality.outcomeLimit ?? rawQuality.outcome_limit ?? d.quality.outcomeLimit,
      minSamples: rawQuality.minSamples ?? rawQuality.min_samples ?? d.quality.minSamples,
      minRegimeSamples: rawQuality.minRegimeSamples ?? rawQuality.min_regime_samples ?? d.quality.minRegimeSamples,
      minBucketSamples: rawQuality.minBucketSamples ?? rawQuality.min_bucket_samples ?? d.quality.minBucketSamples,
      posteriorFullConfidenceSamples: rawQuality.posteriorFullConfidenceSamples ?? rawQuality.posterior_full_confidence_samples ?? d.quality.posteriorFullConfidenceSamples,
      posteriorWeightImpactBps: rawQuality.posteriorWeightImpactBps ?? rawQuality.posterior_weight_impact_bps ?? d.quality.posteriorWeightImpactBps,
      minBucketWeightBps: rawQuality.minBucketWeightBps ?? rawQuality.min_bucket_weight_bps ?? d.quality.minBucketWeightBps,
      returnPctPerRBps: rawQuality.returnPctPerRBps ?? rawQuality.return_pct_per_r_bps ?? d.quality.returnPctPerRBps,
      directionCorrectFallbackRBps: rawQuality.directionCorrectFallbackRBps ?? rawQuality.direction_correct_fallback_r_bps ?? d.quality.directionCorrectFallbackRBps,
    },
  }
}

/** Deep merge: KV 值覆蓋 defaults，缺失欄位自動 fallback */
/** A v2-owned allocation copy is kept only when raw KV still holds it (NEW-H1f stage 1). */
function rawAllocationCopy(key: 'alphaStrength' | 'riskAversion' | 'turnoverPenalty' | 'l2Penalty', value: unknown) {
  return value === undefined ? {} : { [key]: value }
}

function mergeConfig(partial: Partial<any>): TradingConfig {
  const d = DEFAULT_TRADING_CONFIG
  // position 有 2 層 nested sub-object（kelly + swapWeights），需要深層 merge
  const mergedPosition = {
    ...d.position,
    ...partial.position,
    kelly: { ...d.position.kelly, ...(partial.position?.kelly ?? {}) },
    swapWeights: { ...d.position.swapWeights, ...(partial.position?.swapWeights ?? {}) },
    // NEW-H1f: trading:config owns maxPositions; a missing value fails validation instead of taking a default.
    maxPositions: partial.position?.maxPositions,
  }
  const resolvedMlTraining = resolveMlTrainingConfig(partial.mlTraining)
  if (resolvedMlTraining.warnings.length > 0) {
    console.warn(
      '[tradingConfig] mlTraining field degraded:',
      resolvedMlTraining.warnings.map((w) => `${w.field}: ${w.reason}`).join('; '),
    )
  }
  return {
    ...(partial.l4Distribution ? { l4Distribution: partial.l4Distribution } : {}),
    ...(partial.l4R2Learning ? { l4R2Learning: partial.l4R2Learning } : {}),
    ...(partial.regimePolicy !== undefined ? { regimePolicy: partial.regimePolicy } : {}),
    fees: { ...d.fees, ...partial.fees },
    circuit: { ...d.circuit, ...partial.circuit },
    exit: { ...d.exit, ...partial.exit },
    position: mergedPosition,
    screener: { ...d.screener, ...partial.screener },
    rrg: { ...d.rrg, ...partial.rrg },
    barrier: { ...d.barrier, ...partial.barrier },
    ranking: { ...d.ranking, ...partial.ranking },
    // #B Option 1 (2026-04-21):
    ensemble_v2: { ...d.ensemble_v2, ...partial.ensemble_v2 },
    mlPool: { ...d.mlPool, ...partial.mlPool },
    // 2026-04-07 added:
    signal: { ...d.signal, ...partial.signal },
    sltp: { ...d.sltp, ...partial.sltp },
    sltp_per_regime: partial.sltp_per_regime ?? d.sltp_per_regime ?? {},
    L2_formula: { ...d.L2_formula, ...partial.L2_formula },
    risk: { ...d.risk, ...partial.risk },
    intraday: { ...d.intraday, ...partial.intraday },
    momentum: { ...d.momentum, ...partial.momentum },
    ...(resolvedMlTraining.source === 'trading:config' ? { mlTraining: resolvedMlTraining.values } : {}),
    alphaFramework: mergeAlphaFrameworkConfig(partial.alphaFramework ?? partial.alpha_framework),
  }
}

export function buildChampionTradingConfig(current?: Partial<any> | null): TradingConfig {
  return mergeConfig(current ?? {})
}

export type TradingConfigRepairSeverity = 'critical' | 'schema'

export interface TradingConfigRepairChange {
  path: string
  current: unknown
  target: unknown
  severity: TradingConfigRepairSeverity
  reason: string
}

export interface TradingConfigRepairPlan {
  exists: boolean
  valid: boolean
  needsRepair: boolean
  changes: TradingConfigRepairChange[]
  legacyAllocationFields: string[]
  errors: string[]
  current: TradingConfig | null
  target: TradingConfig
}

const TRADING_CONFIG_OPERATIONAL_DEFAULTS: Array<{
  path: string
  target: unknown
  severity: TradingConfigRepairSeverity
  reason: string
}> = [
  {
    path: 'position.dailyBuyLimit',
    target: DEFAULT_TRADING_CONFIG.position.dailyBuyLimit,
    severity: 'critical',
    reason: 'Repo champion default is NT$800k; old production KV drifted below the approved daily capital limit.',
  },
  {
    path: 'position.manualDailyLimit',
    target: DEFAULT_TRADING_CONFIG.position.manualDailyLimit,
    severity: 'critical',
    reason: 'Manual buy daily cap should match the approved NT$800k daily capital limit.',
  },
  {
    path: 'alphaFramework.allocation.buySignalCount',
    target: DEFAULT_TRADING_CONFIG.alphaFramework.allocation.buySignalCount,
    severity: 'critical',
    reason: 'L4 sparse allocation should expose up to five buy signals while maxPositions remains a cap, not a forced fill target.',
  },
]

const LEGACY_ALPHA_ALLOCATION_FIELDS = [
  'topK',
  'method',
  'selectionPoolSize',
  'maxWeight',
  'activatedBy',
  'activationRunId',
  'enforceBuySignalOwner',
  'owner',
]

function cloneConfig<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T
}

function pathGet(target: any, path: string): unknown {
  return path.split('.').reduce((cursor, key) => cursor?.[key], target)
}

function pathSet(target: any, path: string, value: unknown): void {
  const parts = path.split('.')
  let cursor = target
  for (const part of parts.slice(0, -1)) {
    cursor[part] = cursor[part] ?? {}
    cursor = cursor[part]
  }
  cursor[parts[parts.length - 1]] = value
}

function detectLegacyAllocationFields(raw: any): string[] {
  const allocation = raw?.alphaFramework?.allocation ?? raw?.alpha_framework?.allocation ?? null
  if (!allocation || typeof allocation !== 'object' || Array.isArray(allocation)) return []
  return LEGACY_ALPHA_ALLOCATION_FIELDS.filter((field) => Object.prototype.hasOwnProperty.call(allocation, field))
}

export function buildTradingConfigOperationalTarget(current?: Partial<any> | null): TradingConfig {
  const target = cloneConfig(buildChampionTradingConfig(current ?? {}))
  for (const item of TRADING_CONFIG_OPERATIONAL_DEFAULTS) {
    pathSet(target, item.path, item.target)
  }
  return buildChampionTradingConfig(target)
}

function buildTradingConfigRepairChanges(current: TradingConfig | null, target: TradingConfig): TradingConfigRepairChange[] {
  if (!current) {
    return TRADING_CONFIG_OPERATIONAL_DEFAULTS.map((item) => ({
      path: item.path,
      current: null,
      target: item.target,
      severity: item.severity,
      reason: item.reason,
    }))
  }
  return TRADING_CONFIG_OPERATIONAL_DEFAULTS.flatMap((item) => {
    const currentValue = pathGet(current, item.path)
    const targetValue = pathGet(target, item.path)
    return Object.is(currentValue, targetValue)
      ? []
      : [{
          path: item.path,
          current: currentValue,
          target: targetValue,
          severity: item.severity,
          reason: item.reason,
        }]
  })
}

export async function buildTradingConfigRepairPlan(kv: KVNamespace): Promise<TradingConfigRepairPlan> {
  let raw: any = null
  const errors: string[] = []
  try {
    raw = await kv.get(KV_KEY, 'json')
  } catch (error: any) {
    errors.push(`trading:config read failed: ${error?.message ?? String(error)}`)
  }

  const exists = Boolean(raw && typeof raw === 'object' && !Array.isArray(raw))
  const current = exists ? buildChampionTradingConfig(raw) : null
  if (!exists) errors.push('trading:config missing or invalid')
  if (current) errors.push(...validateTradingConfig(current))

  const target = buildTradingConfigOperationalTarget(exists ? raw : null)
  const changes = buildTradingConfigRepairChanges(current, target)
  const legacyAllocationFields = detectLegacyAllocationFields(raw)

  return {
    exists,
    valid: exists && errors.length === 0,
    needsRepair: !exists || errors.length > 0 || changes.length > 0 || legacyAllocationFields.length > 0,
    changes,
    legacyAllocationFields,
    errors,
    current,
    target,
  }
}

export async function repairTradingConfigOperationalDefaults(
  kv: KVNamespace,
): Promise<TradingConfigRepairPlan & { written: boolean; snapshotId: string | null; skipped: boolean }> {
  const plan = await buildTradingConfigRepairPlan(kv)
  if (!plan.needsRepair) {
    return { ...plan, written: false, snapshotId: null, skipped: true }
  }
  const result = await setTradingConfig(kv, plan.target, { source: 'admin_config_repair_defaults' })
  return { ...plan, written: true, snapshotId: result.snapshotId, skipped: result.skipped }
}

export async function getTradingConfig(kv: KVNamespace, options: { bypassCache?: boolean } = {}): Promise<TradingConfig> {
  // In-memory cache（同一個 Worker isolate 內有效）
  const cached = configCache.get(kv)
  if (!options.bypassCache && cached && paperExecutionNow() - cached.at < CACHE_TTL_MS) return cached.value

  let raw: Partial<TradingConfig> | null
  try {
    raw = await kv.get(KV_KEY, 'json') as Partial<TradingConfig> | null
  } catch (error: any) {
    throw new Error(`trading:config read failed: ${error?.message ?? error}`)
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('trading:config missing; runtime config defaults are disabled')
  }
  const merged = buildChampionTradingConfig(raw)
  const privateResearch = privateL4ResearchAllowed(kv)
  const errors = validateTradingConfig(merged, privateResearch)
  if (errors.length > 0) {
    throw new Error(`trading:config validation failed: ${errors.join('; ')}`)
  }
  if (merged.l4Distribution?.scope!=='private_research') configCache.set(kv, { value: merged, at: paperExecutionNow() })
  return merged
}

/** 寫入 KV（admin API 用）+ 清除 cache + auto snapshot (#28b T3.1)
 *
 * @param meta optional caller context { source, push_id }. When provided,
 *   a content-addressed snapshot is written to `trading:config:snapshot:<ISO>:<hash8>`
 *   and indexed at `trading:config:snapshot_index`. No-op writes (identical
 *   hash to previous config) skip snapshot to avoid noise. Snapshot failures
 *   block the main config write so config changes remain auditable.
 */
export async function setTradingConfig(
  kv: KVNamespace,
  config: TradingConfig,
  meta?: { source?: string; push_id?: string },
  beforeWrite?: () => Promise<void>,
): Promise<{ snapshotId: string | null; skipped: boolean }> {
  // Read current raw trading:config and trading:risk_config once for owner-guard checks
  // before writing any snapshot or mutating KV (Card #589 Phase 2, board#688 Phase 3).
  const stored = await kv.get(KV_KEY, 'json') as Record<string, any> | null
  const rawRisk = await kv.get('trading:risk_config', 'json') as Record<string, any> | null
  if ((config?.circuit as Record<string, unknown> | undefined)?.drawdownHalt !== undefined) {
    throw new Error('trading_config_owner_guard:circuit.drawdownHalt_moved')
  }
  const riskHalt = rawRisk?.portfolio?.drawdownHalt
  if (riskHalt !== undefined && riskHalt !== null) {
    const { resolveDrawdownHalt } = await import('./riskChecks/p1Mdd')
    try {
      resolveDrawdownHalt(config?.circuit, rawRisk?.portfolio)
    } catch (error: any) {
      const msg = error instanceof Error ? error.message : String(error)
      throw new Error(`trading_config_owner_guard:${msg.replace(/^p1_/, '')}`)
    }
  }

  // 先 snapshot（讀 prev + hash compare）— main write 後面永遠跑
  let snapshotId: string | null = null
  let skipped = false
  try {
    // Hash the value actually in KV; the cache can be stale or a merged view.
    const prevHash = stored ? await hashConfig(stored as TradingConfig) : null
    const newHash = await hashConfig(config)
    if (prevHash === newHash) {
      skipped = true  // no-op write，不 pollute snapshot history
    } else {
      snapshotId = await writeSnapshot(kv, config, {
        source: meta?.source ?? 'unknown',
        push_id: meta?.push_id,
        prev_hash: prevHash,
        new_hash: newHash,
      })
    }
  } catch (e: any) {
    throw new Error(`trading:config snapshot failed; main config write blocked: ${e?.message ?? e}`)
  }

  // Recheck publication context AFTER asynchronous snapshot writes and before
  // replacing the current config. Callers without a guard retain existing behavior.
  await beforeWrite?.()
  await kv.put(KV_KEY, JSON.stringify(config))
  configCache.set(kv, { value: config, at: paperExecutionNow() })
  return { snapshotId, skipped }
}

/** 強制清除 in-memory cache（deploy 後或手動 reset） */
export function invalidateConfigCache(): void {
  configCache = new WeakMap()
}

// ─── #28b T3.1: KV Snapshot Versioning (2026-04-20) ─────────────────────────
//
// Content-addressed snapshot chain for every trading:config PUT. Design:
//   - trading:config:snapshot:<ISO>:<hash8>  → full cfg + meta, TTL 90d
//   - trading:config:snapshot_index         → last 100 entries, no TTL
//
// Why 90-day TTL: AWS Config / GCP Audit Log default for operational audit
// (non-regulated). Metadata in index outlives snapshot body (AWS CloudTrail
// Lake pattern — metadata永久、body 90d)，長期仍可列出何時何 source 改過。
//
// Why content-addressed: Git blob / Docker layer pattern — same content
// same hash means no-op writes skip snapshot, preventing noise pollution.
//
// Why deterministic hash: RFC 8785 JSON Canonicalization Scheme — recursive
// key sort ensures nested-dict reorder doesn't change hash.

const SNAPSHOT_INDEX_KEY = 'trading:config:snapshot_index'
const SNAPSHOT_TTL_SEC = 90 * 86400    // 90 days
const SNAPSHOT_MAX_ENTRIES = 100       // last 100 in index

export interface ConfigSnapshotMeta {
  source: string           // 'barrier' | 'sltp' | 'manual' | 'l2_sensitivity' | 'unknown' 等
  push_id?: string         // caller-supplied correlation id (optuna run_id 等)
  prev_hash: string | null // chain link — 上一個 config hash
  new_hash: string         // 自己 content hash
}

export interface ConfigSnapshotEntry {
  id: string               // 'trading:config:snapshot:<ISO>:<hash8>'
  pushed_at: string        // ISO timestamp
  source: string
  push_id?: string
  hash: string             // hash8
  prev_hash: string | null
  bytes: number            // snapshot body size
}

export interface ConfigSnapshotRecord {
  config: TradingConfig
  meta: ConfigSnapshotMeta
  pushed_at: string
  bytes: number
}

/** Recursive canonical JSON (RFC 8785 style) — sorts keys at every level. */
function canonicalJson(v: any): string {
  if (v === null || typeof v !== 'object') return JSON.stringify(v)
  if (Array.isArray(v)) return '[' + v.map(canonicalJson).join(',') + ']'
  const keys = Object.keys(v).sort()
  return '{' + keys.map(k => JSON.stringify(k) + ':' + canonicalJson(v[k])).join(',') + '}'
}

/** 8-hex-char (32-bit) content hash — safe for ≤1000 snapshots (birthday paradox ~1%). */
async function hashConfig(cfg: TradingConfig): Promise<string> {
  const canonical = canonicalJson(cfg)
  const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonical))
  const bytes = new Uint8Array(buf).slice(0, 4)
  return Array.from(bytes).map(b => b.toString(16).padStart(2, '0')).join('')
}

/** Write snapshot body + update index. Returns snapshot_id. */
async function writeSnapshot(
  kv: KVNamespace,
  config: TradingConfig,
  meta: ConfigSnapshotMeta,
): Promise<string> {
  const pushed_at = paperExecutionDate().toISOString()
  const id = `trading:config:snapshot:${pushed_at}:${meta.new_hash}`
  const body = JSON.stringify({ config, meta, pushed_at } satisfies Omit<ConfigSnapshotRecord, 'bytes'>)
  const bytes = body.length

  // Body write — 90 day TTL
  await kv.put(id, body, { expirationTtl: SNAPSHOT_TTL_SEC })

  // Append index + truncate to last SNAPSHOT_MAX_ENTRIES
  const idxRaw = await kv.get(SNAPSHOT_INDEX_KEY, 'json') as ConfigSnapshotEntry[] | null
  const idx = Array.isArray(idxRaw) ? idxRaw : []
  const entry: ConfigSnapshotEntry = {
    id, pushed_at,
    source: meta.source,
    push_id: meta.push_id,
    hash: meta.new_hash,
    prev_hash: meta.prev_hash,
    bytes,
  }
  idx.unshift(entry)  // desc by pushed_at (newest first)
  const trimmed = idx.slice(0, SNAPSHOT_MAX_ENTRIES)
  await kv.put(SNAPSHOT_INDEX_KEY, JSON.stringify(trimmed))

  return id
}

/** List recent snapshots (most recent first). Used by T3.2 rollback UI. */
export async function listSnapshots(
  kv: KVNamespace,
  limit: number = 20,
): Promise<ConfigSnapshotEntry[]> {
  const idxRaw = await kv.get(SNAPSHOT_INDEX_KEY, 'json') as ConfigSnapshotEntry[] | null
  const idx = Array.isArray(idxRaw) ? idxRaw : []
  return idx.slice(0, Math.max(0, Math.min(limit, SNAPSHOT_MAX_ENTRIES)))
}

/** Fetch full snapshot body. Returns null if expired (TTL 90d) or never existed. */
export async function getSnapshot(
  kv: KVNamespace,
  id: string,
): Promise<ConfigSnapshotRecord | null> {
  const raw = await kv.get(id, 'json') as Omit<ConfigSnapshotRecord, 'bytes'> | null
  if (!raw) return null
  return { ...raw, bytes: JSON.stringify(raw).length }
}

// ─── #28b T3.3: Sandbox Namespace (2026-04-20) ──────────────────────────────
//
// Separate KV namespace for refactor-time / test pushes. Secure-by-default
// (Q5 locked): all optuna-push calls route here unless caller sets ?prod=1
// + X-Confirm-Prod: true header. Sandbox writes DO NOT trigger the T3.1
// prod snapshot chain — they accumulate in their own index until promoted.
//
// Design refs:
//   - Kubernetes namespace isolation (separate storage realm)
//   - MLflow stage None → Staging → Production (explicit promotion)
//   - Snowflake RBAC secure-by-default
//
// Promotion path: POST /api/admin/config/promote {sandbox_id} → reads
// sandbox body → calls setTradingConfig (triggers T3.1 prod snapshot).
// The sandbox entry itself stays intact for audit.

const SANDBOX_INDEX_KEY = 'trading:config:sandbox_index'
const SANDBOX_TTL_SEC = 30 * 86400     // 30 days (shorter than prod 90d — ephemeral staging)
const SANDBOX_MAX_ENTRIES = 50

export interface SandboxEntry {
  id: string
  pushed_at: string
  source: string
  hash: string
  bytes: number
  push_id?: string
  note?: string
  metadata?: Record<string, unknown>
}

export interface SandboxRecord {
  config: TradingConfig
  source: string
  pushed_at: string
  hash: string
  bytes: number
  push_id?: string
  note?: string
  metadata?: Record<string, unknown>
}

/** Write a sandbox entry. Never touches prod trading:config or its snapshot chain. */
export async function writeSandbox(
  kv: KVNamespace,
  source: string,
  config: TradingConfig,
  meta?: { push_id?: string; note?: string; metadata?: Record<string, unknown> },
): Promise<string> {
  let pushed_at = paperExecutionDate().toISOString()
  const hash = await hashConfig(config)
  // Retry identity includes the complete config, source and input/run attestation.
  // Unknown input lineage deliberately cannot deduplicate across research runs.
  const lineage = meta?.push_id
  const identityBytes = lineage ? await crypto.subtle.digest('SHA-256', new TextEncoder().encode(
    canonicalJson({ source, config, lineage, group: meta?.metadata?.candidate_group ?? null }),
  )) : null
  const identity = identityBytes
    ? Array.from(new Uint8Array(identityBytes)).map(b => b.toString(16).padStart(2, '0')).join('')
    : pushed_at
  const id = `trading:config:sandbox:${source}:${identity}:${hash}`
  const existing = identityBytes ? await getSandboxEntry(kv, id) : null
  if (existing && canonicalJson(existing.config) !== canonicalJson(config)) {
    throw new Error('sandbox_identity_content_mismatch')
  }
  if (existing) pushed_at = existing.pushed_at
  const body = JSON.stringify({
    config, source, pushed_at, hash,
    push_id: meta?.push_id,
    note: meta?.note,
    metadata: meta?.metadata,
  })
  const bytes = body.length

  // Body — 30d TTL (sandbox is ephemeral)
  await kv.put(id, body, { expirationTtl: SANDBOX_TTL_SEC })

  // Index — no TTL, truncate to last SANDBOX_MAX_ENTRIES
  const idxRaw = await kv.get(SANDBOX_INDEX_KEY, 'json') as SandboxEntry[] | null
  const idx = Array.isArray(idxRaw) ? idxRaw.filter(entry => entry.id !== id) : []
  const entry: SandboxEntry = {
    id, pushed_at, source, hash, bytes,
    push_id: meta?.push_id,
    note: meta?.note,
    metadata: meta?.metadata,
  }
  idx.unshift(entry)
  const trimmed = idx.slice(0, SANDBOX_MAX_ENTRIES)
  await kv.put(SANDBOX_INDEX_KEY, JSON.stringify(trimmed))

  return id
}

/** List recent sandbox pushes (most recent first). Optional source filter. */
export async function listSandbox(
  kv: KVNamespace,
  limit: number = 20,
  sourceFilter?: string,
): Promise<SandboxEntry[]> {
  const idxRaw = await kv.get(SANDBOX_INDEX_KEY, 'json') as SandboxEntry[] | null
  const idx = Array.isArray(idxRaw) ? idxRaw : []
  const filtered = sourceFilter ? idx.filter(e => e.source === sourceFilter) : idx
  return filtered.slice(0, Math.max(0, Math.min(limit, SANDBOX_MAX_ENTRIES)))
}

/** Fetch a sandbox body. Returns null if expired (TTL 30d) or never existed. */
export async function getSandboxEntry(
  kv: KVNamespace,
  id: string,
): Promise<SandboxRecord | null> {
  if (!id.startsWith('trading:config:sandbox:')) return null
  const raw = await kv.get(id, 'json') as Omit<SandboxRecord, 'bytes'> | null
  if (!raw) return null
  return { ...raw, bytes: JSON.stringify(raw).length }
}

// ─── #28b T3.4: Challenger Slot (2026-04-20) ─────────────────────────────
//
// Single-slot challenger config living at `trading:config:challenger`.
// Paralleled by champion at `trading:config`. Weekly eval cron (T3.5)
// compares both via replay_period and auto-promotes or retires.
//
// Design refs:
//   - Plan A model_pool.json single-active/single-challenger pattern
//   - MLflow stage None → Staging → Production
//   - KV single-slot (vs GCS JSON pool): OK because we only track 1 challenger
//     at a time (Plan A tracks alpha predictors plus separate overlay metadata)

const CHALLENGER_KEY = 'trading:config:challenger'

export interface ChallengerState {
  config: TradingConfig
  hash: string
  shadow_since: string        // ISO timestamp
  source: string              // 'sandbox:<id>' | 'manual' | 'auto'
  source_id?: string          // e.g. sandbox_id it came from
  note?: string
}

/** Read current challenger (null if no challenger active). */
export async function getChallenger(kv: KVNamespace): Promise<ChallengerState | null> {
  return (await kv.get(CHALLENGER_KEY, 'json') as ChallengerState | null) ?? null
}

/** Set challenger slot (overwrites any existing challenger). */
export async function setChallenger(
  kv: KVNamespace,
  config: TradingConfig,
  meta: { source: string; source_id?: string; note?: string },
): Promise<ChallengerState> {
  const hash = await hashConfig(config)
  const state: ChallengerState = {
    config,
    hash,
    shadow_since: paperExecutionDate().toISOString(),
    source: meta.source,
    source_id: meta.source_id,
    note: meta.note,
  }
  await kv.put(CHALLENGER_KEY, JSON.stringify(state))
  return state
}

/** Retire (clear) challenger slot. */
export async function retireChallenger(kv: KVNamespace): Promise<void> {
  await kv.delete(CHALLENGER_KEY)
}

/** Expose content hash helper for external callers (T3.5 eval). */
export async function computeConfigHash(config: TradingConfig): Promise<string> {
  return hashConfig(config)
}

// ─── #28b T2.2 Regime-conditional sltp lookup ───────────────────────────────
//
// Resolves the effective sltp block for a given regime label by overlaying
// sltp_per_regime[label] onto flat sltp (partial override pattern).
// Unknown / null label → returns flat sltp (backward-compat).

export type RegimeLabel = 'bull_market' | 'volatile' | 'sideways' | 'bear_market'

/** Normalize regime label variants ('bull', 'bull_market', 'BULL') to canonical form. */
function _normalizeRegimeLabel(label: string): RegimeLabel | null {
  const lower = label.toLowerCase().trim()
  if (lower.startsWith('bull')) return 'bull_market'
  if (lower.startsWith('bear')) return 'bear_market'
  if (lower.startsWith('volatile')) return 'volatile'
  if (lower.startsWith('sideway')) return 'sideways'
  return null
}

export function resolveSltpForRegime(
  config: TradingConfig,
  regime: RegimeLabel | string | null | undefined,
): TradingConfig['sltp'] {
  const flat = config.sltp
  if (!regime) return flat
  const canonical = _normalizeRegimeLabel(String(regime))
  if (!canonical) return flat
  const perRegime = config.sltp_per_regime ?? {}
  const overlay = perRegime[canonical]
  if (!overlay) return flat
  // Shallow merge: overlay fields win, missing fields fall back to flat
  return { ...flat, ...overlay }
}

/** Fetch current market_regime_state label, with legacy ml:regime fallback. */
export async function getCurrentRegime(kv: KVNamespace): Promise<RegimeLabel | null> {
  const raw = await readCurrentLegacyRegimeLabel(kv)
  if (!raw) return null
  const label = raw.trim() as RegimeLabel
  const valid: Set<string> = new Set(['bull_market', 'volatile', 'sideways', 'bear_market'])
  return valid.has(label) ? label : null
}

/** Promote a sandbox entry to prod. Triggers T3.1 snapshot chain. */
export async function promoteSandbox(
  kv: KVNamespace,
  sandboxId: string,
  meta?: { push_id?: string; reason?: string },
): Promise<{ snapshotId: string | null; skipped: boolean; promotedFrom: string } | null> {
  const entry = await getSandboxEntry(kv, sandboxId)
  if (!entry) return null
  const r = await setTradingConfig(kv, entry.config, {
    source: `promote:${entry.source}`,
    push_id: meta?.push_id ?? sandboxId,
  })
  return { ...r, promotedFrom: sandboxId }
}

/** Restore a snapshot by writing its config back to KV as a new forward-commit
 *  (Git `git revert` pattern — not destructive reset). Triggers a new snapshot
 *  in the chain tagged source='restore' with meta linking to the restored id.
 *  Returns the new snapshot id (forward commit) or null if snapshot missing.
 */
export async function restoreSnapshot(
  kv: KVNamespace,
  snapshotId: string,
  meta?: { push_id?: string; restore_reason?: string },
): Promise<{ snapshotId: string | null; skipped: boolean; restoredFrom: string } | null> {
  const snap = await getSnapshot(kv, snapshotId)
  if (!snap) return null
  const r = await setTradingConfig(kv, snap.config, {
    source: 'restore',
    push_id: meta?.push_id ?? snapshotId,
  })
  return { ...r, restoredFrom: snapshotId }
}

// ─── C4: Config Validation ──────────────────────────────────────────────────

/** position.l4EntryContinuationDeadline when trading:config does not set it (the field is optional). */
export const L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT = '13:20'

/**
 * L4-FILL-WINDOW-EXTEND: position.l4EntryContinuationDeadline on tradeDate, or null when it is not
 * HH:MM Taiwan time after the 09:00 open and no later than the 13:21 entry-authorization limit.
 */
export function l4EntryContinuationDeadlineMs(tradeDate: string, hhmm: unknown): number | null {
  if (typeof hhmm !== 'string' || !/^\d{2}:\d{2}$/.test(hhmm) || !/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) return null
  const ms = Date.parse(`${tradeDate}T${hhmm}:00+08:00`)
  return Number.isFinite(ms) && ms > Date.parse(`${tradeDate}T09:00:00+08:00`)
    && ms <= Date.parse(`${tradeDate}T13:21:00+08:00`) ? ms : null
}

/**
 * PAPER-EXEC-FILL-GAP E1: the L4 entry deadline on tradeDate. A passed swing signal stays authorized until it
 * (never shorter than its 30-minute recovery), and a continuation after the first fill runs to it. Fails closed.
 */
export function l4EntryDeadlineMs(tradeDate: string, config: Pick<TradingConfig, 'position'>): number {
  const ms = l4EntryContinuationDeadlineMs(tradeDate, config.position.l4EntryContinuationDeadline ?? L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT)
  if (ms == null) throw new Error('l4_entry_deadline_invalid')
  return ms
}

/** #603 Phase 1-B (#644): single reader of position.l4SecondWaitingDeadlineFill. Unset = false; non-boolean fails closed. */
export function l4SecondWaitingDeadlineFillEnabled(config: Pick<TradingConfig, 'position'>): boolean {
  const value = config.position.l4SecondWaitingDeadlineFill
  if (value === undefined) return false
  if (typeof value !== 'boolean') throw new Error('l4_second_waiting_deadline_fill_invalid')
  return value
}

export interface ExecutionQuoteMaxAgeMs {
  book: number
  l5Board: number
  l5OddLot: number
  signal: number
  /** board#816 Rule ②: odd-lot stream connection-alive window (ms). Optional in KV for 4-key backwards compatibility; defaults to 60_000. */
  oddLotConnectionAlive?: number
  /** board#816 SPEC Supplement #2: max Taiwan stock ticks a fresh 10s board-lot trade may lie outside a stale (>10s) odd-lot [bid1, ask1]. Optional; defaults to 5. */
  oddLotStaleBoardPriceMaxTicks?: number
}
export interface ResolvedExecutionQuoteMaxAgeMs {
  book: number
  l5Board: number
  l5OddLot: number
  signal: number
  oddLotConnectionAlive: number
  oddLotStaleBoardPriceMaxTicks: number
}
/**
 * PAPER-EXEC-FILL-GAP E3 + board#816 Rules ②/③/④ + SPEC Supplement #2: default execution quote freshness bounds when KV omits the key.
 * Board-lot defaults (book 1500, l5Board 3000, signal 90_000) remain unchanged; odd-lot defaults align with
 * M1-c's 12/24 3-day sampling (l5OddLot 600_000 ms single-symbol cap, oddLotConnectionAlive 60_000 ms stream liveness,
 * oddLotStaleBoardPriceMaxTicks 5 ticks calibrated via 12/23-12/24 replay).
 */
export const EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT: Readonly<ResolvedExecutionQuoteMaxAgeMs> =
  Object.freeze({
    book: 1500,
    l5Board: 3000,
    l5OddLot: 600_000,
    signal: 90_000,
    oddLotConnectionAlive: 60_000,
    oddLotStaleBoardPriceMaxTicks: 5,
  })
/** Per-field bounds: board-lot stays seconds-old; odd-lot supports configurable 600s single-symbol cap + 60s liveness + stale-book board-price tick guard. */
export const EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS: Readonly<Record<keyof ResolvedExecutionQuoteMaxAgeMs, readonly [number, number]>> =
  Object.freeze({
    book: [500, 10_000],
    l5Board: [500, 30_000],
    l5OddLot: [500, 1_800_000],
    signal: [5_000, 180_000],
    oddLotConnectionAlive: [5_000, 300_000],
    oddLotStaleBoardPriceMaxTicks: [1, 20],
  })
const EXECUTION_QUOTE_MAX_AGE_REQUIRED_KEYS = ['book', 'l5Board', 'l5OddLot', 'signal'] as const
function validExecutionQuoteMaxAgeMsShapeAndBounds(value: unknown): value is ExecutionQuoteMaxAgeMs {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const obj = value as Record<string, unknown>
  const keys = Object.keys(obj)
  if (!EXECUTION_QUOTE_MAX_AGE_REQUIRED_KEYS.every((k) => k in obj)) return false
  if (!keys.every((k) => k in EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS)) return false
  return Object.entries(obj).every(([k, v]) => {
    const [min, max] = EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS[k as keyof ResolvedExecutionQuoteMaxAgeMs]
    return Number.isSafeInteger(v) && (v as number) >= min && (v as number) <= max
  })
}
function executionQuoteMaxAgeCrossFieldError(value: ExecutionQuoteMaxAgeMs): string | null {
  // #744: execution book freshness ceiling must not exceed L5 quality age gates (book <= l5Board && book <= l5OddLot).
  const violations: string[] = []
  if (value.book > value.l5Board) violations.push(`book (${value.book}) <= l5Board (${value.l5Board})`)
  if (value.book > value.l5OddLot) violations.push(`book (${value.book}) <= l5OddLot (${value.l5OddLot})`)
  return violations.length > 0
    ? `position.executionQuoteMaxAgeMs requires ${violations.join(' and ')}`
    : null
}
function validExecutionQuoteMaxAgeMs(value: unknown): value is ExecutionQuoteMaxAgeMs {
  return validExecutionQuoteMaxAgeMsShapeAndBounds(value) && executionQuoteMaxAgeCrossFieldError(value) == null
}
/** PAPER-EXEC-FILL-GAP E3 + board#816: the one reader of execution quote freshness. An invalid KV value fails closed. */
export function executionQuoteMaxAgeMs(config: Pick<TradingConfig, 'position'>): ResolvedExecutionQuoteMaxAgeMs {
  const value = config.position.executionQuoteMaxAgeMs
  if (value === undefined) return { ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT }
  if (!validExecutionQuoteMaxAgeMs(value)) throw new Error('execution_quote_max_age_invalid')
  return {
    ...value,
    oddLotConnectionAlive: value.oddLotConnectionAlive ?? EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT.oddLotConnectionAlive,
    oddLotStaleBoardPriceMaxTicks: value.oddLotStaleBoardPriceMaxTicks ?? EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT.oddLotStaleBoardPriceMaxTicks,
  }
}

export interface L5MinDepthLevels { boardLot: number; oddLot: number }
/** #710 T3: defaults preserve legacy 5-level depth gate when KV field is unset. */
export const L5_MIN_DEPTH_LEVELS_DEFAULT: Readonly<L5MinDepthLevels> =
  Object.freeze({ boardLot: 5, oddLot: 5 })
export const L5_MIN_DEPTH_LEVELS_BOUNDS: Readonly<Record<keyof L5MinDepthLevels, readonly [number, number]>> =
  Object.freeze({ boardLot: [1, 5], oddLot: [1, 5] })
function validL5MinDepthLevels(value: unknown): value is L5MinDepthLevels {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const keys = Object.keys(value).sort().join(',')
  return keys === 'boardLot,oddLot' && Object.entries(value).every(([k, v]) => {
    const [min, max] = L5_MIN_DEPTH_LEVELS_BOUNDS[k as keyof L5MinDepthLevels]
    return Number.isSafeInteger(v) && (v as number) >= min && (v as number) <= max
  })
}
/** #710 T3: single owner reader of L5 minimum depth levels. An invalid KV value fails closed. */
export function l5MinDepthLevels(config: Pick<TradingConfig, 'position'>): L5MinDepthLevels {
  const value = config.position.l5MinDepthLevels
  if (value === undefined) return { ...L5_MIN_DEPTH_LEVELS_DEFAULT }
  if (!validL5MinDepthLevels(value)) throw new Error('l5_min_depth_levels_invalid')
  return { ...value }
}

export type PostExitCooldownCategory =
  | 'HardStop'
  | 'InitStop'
  | 'TrailStop'
  | 'ML_SELL'
  | 'TP1'
  | 'TP2'
  | 'TimeStop'
  | 'ModelRebalance'
  | 'EhatDecay'
  | 'Unknown'

export type CooldownDaysConfig = Partial<Record<PostExitCooldownCategory, number>>

/** #601: single owner defaults for position.cooldownDays (missing KV field preserves legacy days; ModelRebalance/EhatDecay default 0). */
export const DEFAULT_COOLDOWN_DAYS: Readonly<Record<PostExitCooldownCategory, number>> = Object.freeze({
  HardStop: 5,
  InitStop: 3,
  TrailStop: 1,
  ML_SELL: 2,
  TP1: 0,
  TP2: 0,
  TimeStop: 1,
  ModelRebalance: 0,
  EhatDecay: 0,
  Unknown: 1,
})

const POST_EXIT_COOLDOWN_CATEGORIES = new Set<string>(Object.keys(DEFAULT_COOLDOWN_DAYS))

export function validCooldownDays(value: unknown): value is CooldownDaysConfig {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  return Object.entries(value).every(([k, v]) =>
    POST_EXIT_COOLDOWN_CATEGORIES.has(k) && Number.isSafeInteger(v) && (v as number) >= 0 && (v as number) <= 30,
  )
}

/** #601: resolve effective per-category cooldown days from trading:config.position.cooldownDays, falling back to DEFAULT_COOLDOWN_DAYS. */
export function resolveCooldownDays(config?: Pick<TradingConfig, 'position'> | null): Record<PostExitCooldownCategory, number> {
  const override = config?.position?.cooldownDays
  if (override === undefined) return { ...DEFAULT_COOLDOWN_DAYS }
  if (!validCooldownDays(override)) throw new Error('position_cooldown_days_invalid')
  return { ...DEFAULT_COOLDOWN_DAYS, ...override }
}

/**
 * board#249 Part B/C: Paper swing entry structural constants and signal-boundary quote recheck retry limits.
 * Deliberately omitted from DEFAULT_TRADING_CONFIG so an unset KV field leaves the merged config digest
 * (Paper grant identity) unchanged. Validated per-field by resolveSwingEntryConfig (never rejects unrelated
 * trading:config sections or protective exits).
 */
export interface SwingEntryConfig {
  orWindowMinutes?: number
  rsThreshold?: number
  atrMultiplier?: number
  firstSignalStart?: string
  orTouchToleranceTicks?: number
  rsBetaAdjusted?: boolean
  backfillCutoff?: string | null
  signalRecheckMaxRetries?: number
  signalRecheckMaxWaitMs?: number
}

export interface ResolvedSwingEntryConfig {
  orWindowMinutes: number
  rsThreshold: number
  atrMultiplier: number
  firstSignalStart: string
  firstSignalOffsetMinutes: number
  orTouchToleranceTicks: number
  rsBetaAdjusted: boolean
  backfillCutoff: string | null
  signalRecheckMaxRetries: number
  signalRecheckMaxWaitMs: number
}

export interface SwingEntryFieldError {
  field: string
  reason: string
}

export interface SwingEntryConfigResolution {
  values: ResolvedSwingEntryConfig
  missingFields: string[]
  /** Core signal field errors (orWindowMinutes / rsThreshold / atrMultiplier / firstSignalStart / non-object section): fail closed on swing entry. */
  errors: SwingEntryFieldError[]
  /** Auxiliary/default-off field fallbacks and unknown keys: emit alert without blocking swing entry. */
  warnings: SwingEntryFieldError[]
  ok: boolean
}

export const SWING_ENTRY_CONFIG_DEFAULTS: Readonly<ResolvedSwingEntryConfig> = Object.freeze({
  orWindowMinutes: 15,
  rsThreshold: 0,
  atrMultiplier: 1.5,
  firstSignalStart: '09:20',
  firstSignalOffsetMinutes: 20,
  orTouchToleranceTicks: 0,
  rsBetaAdjusted: false,
  backfillCutoff: null,
  signalRecheckMaxRetries: 1,
  signalRecheckMaxWaitMs: 2000,
})

export const SWING_ENTRY_CONFIG_BOUNDS = Object.freeze({
  orWindowMinutes: [5, 60] as readonly [number, number],
  rsThreshold: [-0.10, 0.10] as readonly [number, number],
  atrMultiplier: [0.1, 5.0] as readonly [number, number],
  orTouchToleranceTicks: [0, 5] as readonly [number, number],
  signalRecheckMaxRetries: [0, 5] as readonly [number, number],
  signalRecheckMaxWaitMs: [0, 10_000] as readonly [number, number],
})

const SWING_ENTRY_CONFIG_KEYS = new Set<string>([
  'orWindowMinutes',
  'rsThreshold',
  'atrMultiplier',
  'firstSignalStart',
  'orTouchToleranceTicks',
  'rsBetaAdjusted',
  'backfillCutoff',
  'signalRecheckMaxRetries',
  'signalRecheckMaxWaitMs',
])

const SWING_ENTRY_DEFAULT_FIELD_LIST = [
  'orWindowMinutes',
  'rsThreshold',
  'atrMultiplier',
  'firstSignalStart',
  'orTouchToleranceTicks',
  'rsBetaAdjusted',
  'backfillCutoff',
  'signalRecheckMaxRetries',
  'signalRecheckMaxWaitMs',
] as const

function parseTwSessionOffsetMinutes(hhmm: unknown): number | null {
  if (typeof hhmm !== 'string' || !/^\d{2}:\d{2}$/.test(hhmm)) return null
  const [hStr, mStr] = hhmm.split(':')
  const h = Number(hStr)
  const m = Number(mStr)
  if (!Number.isSafeInteger(h) || !Number.isSafeInteger(m) || h < 0 || h > 23 || m < 0 || m > 59) return null
  const totalMin = h * 60 + m
  const openMin = 9 * 60
  const lastEntryMin = 13 * 60 + 20
  if (totalMin <= openMin || totalMin > lastEntryMin) return null
  return totalMin - openMin
}

/**
 * board#249 Part B/C: per-field validation and resolution of trading:config.position.swingEntry.
 * - Absent section or absent field -> falls back to SWING_ENTRY_CONFIG_DEFAULTS and records field in missingFields (caller alerts).
 * - Core signal fields (orWindowMinutes / rsThreshold / atrMultiplier / firstSignalStart) invalid -> recorded in errors, ok=false (caller fails closed on swing entry without blocking unrelated config/exits).
 * - Default-off / auxiliary fields invalid -> ONLY that field falls back to its safest/conservative value (orTouchToleranceTicks->0, rsBetaAdjusted->false, backfillCutoff->null, signalRecheckMaxRetries->0, signalRecheckMaxWaitMs->0) and is recorded in warnings (alert only, does not block swing entry).
 * - Unknown keys -> recorded in warnings (alert only, forward-compatible with add-only links deployed before Worker).
 */
export function resolveSwingEntryConfig(config?: Pick<TradingConfig, 'position'> | null): SwingEntryConfigResolution {
  const raw = config?.position?.swingEntry as unknown
  if (raw === undefined) {
    return {
      values: { ...SWING_ENTRY_CONFIG_DEFAULTS },
      missingFields: [...SWING_ENTRY_DEFAULT_FIELD_LIST],
      errors: [],
      warnings: [],
      ok: true,
    }
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return {
      values: { ...SWING_ENTRY_CONFIG_DEFAULTS },
      missingFields: [],
      errors: [{ field: 'position.swingEntry', reason: 'must be a plain object' }],
      warnings: [],
      ok: false,
    }
  }
  const obj = raw as Record<string, unknown>
  const values: ResolvedSwingEntryConfig = { ...SWING_ENTRY_CONFIG_DEFAULTS }
  const missingFields: string[] = []
  const errors: SwingEntryFieldError[] = []
  const warnings: SwingEntryFieldError[] = []

  for (const key of Object.keys(obj)) {
    if (!SWING_ENTRY_CONFIG_KEYS.has(key)) {
      warnings.push({ field: `position.swingEntry.${key}`, reason: 'unknown field (ignored)' })
    }
  }

  // 1. orWindowMinutes (core)
  if (obj.orWindowMinutes === undefined) {
    missingFields.push('orWindowMinutes')
  } else if (
    typeof obj.orWindowMinutes !== 'number'
    || !Number.isSafeInteger(obj.orWindowMinutes)
    || obj.orWindowMinutes < SWING_ENTRY_CONFIG_BOUNDS.orWindowMinutes[0]
    || obj.orWindowMinutes > SWING_ENTRY_CONFIG_BOUNDS.orWindowMinutes[1]
    || obj.orWindowMinutes % 5 !== 0
  ) {
    errors.push({ field: 'position.swingEntry.orWindowMinutes', reason: 'must be an integer multiple of 5 in [5, 60]' })
  } else {
    values.orWindowMinutes = obj.orWindowMinutes
  }

  // 2. rsThreshold (core)
  if (obj.rsThreshold === undefined) {
    missingFields.push('rsThreshold')
  } else if (
    typeof obj.rsThreshold !== 'number'
    || !Number.isFinite(obj.rsThreshold)
    || obj.rsThreshold < SWING_ENTRY_CONFIG_BOUNDS.rsThreshold[0]
    || obj.rsThreshold > SWING_ENTRY_CONFIG_BOUNDS.rsThreshold[1]
  ) {
    errors.push({ field: 'position.swingEntry.rsThreshold', reason: 'must be a finite number in [-0.10, 0.10]' })
  } else {
    values.rsThreshold = obj.rsThreshold
  }

  // 3. atrMultiplier (core)
  if (obj.atrMultiplier === undefined) {
    missingFields.push('atrMultiplier')
  } else if (
    typeof obj.atrMultiplier !== 'number'
    || !Number.isFinite(obj.atrMultiplier)
    || obj.atrMultiplier < SWING_ENTRY_CONFIG_BOUNDS.atrMultiplier[0]
    || obj.atrMultiplier > SWING_ENTRY_CONFIG_BOUNDS.atrMultiplier[1]
  ) {
    errors.push({ field: 'position.swingEntry.atrMultiplier', reason: 'must be a finite number in [0.1, 5.0]' })
  } else {
    values.atrMultiplier = obj.atrMultiplier
  }

  // 4. firstSignalStart (core)
  let firstSignalStartValid = true
  if (obj.firstSignalStart === undefined) {
    missingFields.push('firstSignalStart')
  } else {
    const offset = parseTwSessionOffsetMinutes(obj.firstSignalStart)
    if (offset == null || offset % 5 !== 0) {
      firstSignalStartValid = false
      errors.push({ field: 'position.swingEntry.firstSignalStart', reason: 'must be HH:MM Taiwan time on a 5-minute boundary in (09:00, 13:20]' })
    } else {
      values.firstSignalStart = obj.firstSignalStart as string
      values.firstSignalOffsetMinutes = offset
    }
  }
  if (firstSignalStartValid && values.firstSignalOffsetMinutes < values.orWindowMinutes + 5) {
    errors.push({
      field: 'position.swingEntry.firstSignalStart',
      reason: `must be at least orWindowMinutes + 5 (${values.orWindowMinutes + 5}m after 09:00)`,
    })
  }

  // 5. orTouchToleranceTicks (default-off / auxiliary -> invalid degrades to 0 + warning)
  if (obj.orTouchToleranceTicks === undefined) {
    missingFields.push('orTouchToleranceTicks')
  } else if (
    typeof obj.orTouchToleranceTicks !== 'number'
    || !Number.isSafeInteger(obj.orTouchToleranceTicks)
    || obj.orTouchToleranceTicks < SWING_ENTRY_CONFIG_BOUNDS.orTouchToleranceTicks[0]
    || obj.orTouchToleranceTicks > SWING_ENTRY_CONFIG_BOUNDS.orTouchToleranceTicks[1]
  ) {
    values.orTouchToleranceTicks = 0
    warnings.push({ field: 'position.swingEntry.orTouchToleranceTicks', reason: 'must be an integer in [0, 5]; degraded to 0' })
  } else {
    values.orTouchToleranceTicks = obj.orTouchToleranceTicks
  }

  // 6. rsBetaAdjusted (Arm ②, default-off -> invalid degrades to false + warning)
  if (obj.rsBetaAdjusted === undefined) {
    missingFields.push('rsBetaAdjusted')
  } else if (typeof obj.rsBetaAdjusted !== 'boolean') {
    values.rsBetaAdjusted = false
    warnings.push({ field: 'position.swingEntry.rsBetaAdjusted', reason: 'must be boolean; degraded to false' })
  } else {
    values.rsBetaAdjusted = obj.rsBetaAdjusted
  }

  // 7. backfillCutoff (Arm ①, default-off null -> invalid degrades to null + warning; must be 5m boundary)
  if (obj.backfillCutoff === undefined) {
    missingFields.push('backfillCutoff')
  } else if (obj.backfillCutoff === null) {
    values.backfillCutoff = null
  } else {
    const cutoffOffset = parseTwSessionOffsetMinutes(obj.backfillCutoff)
    if (cutoffOffset == null || cutoffOffset % 5 !== 0) {
      values.backfillCutoff = null
      warnings.push({ field: 'position.swingEntry.backfillCutoff', reason: 'must be null or HH:MM Taiwan time on a 5-minute boundary in (09:00, 13:20]; degraded to null' })
    } else if (cutoffOffset < values.firstSignalOffsetMinutes) {
      values.backfillCutoff = null
      warnings.push({ field: 'position.swingEntry.backfillCutoff', reason: `must be at or after firstSignalStart (${values.firstSignalStart}); degraded to null` })
    } else {
      values.backfillCutoff = obj.backfillCutoff as string
    }
  }

  // 8. signalRecheckMaxRetries (Part C(b) auxiliary -> invalid degrades to 0 + warning)
  if (obj.signalRecheckMaxRetries === undefined) {
    missingFields.push('signalRecheckMaxRetries')
  } else if (
    typeof obj.signalRecheckMaxRetries !== 'number'
    || !Number.isSafeInteger(obj.signalRecheckMaxRetries)
    || obj.signalRecheckMaxRetries < SWING_ENTRY_CONFIG_BOUNDS.signalRecheckMaxRetries[0]
    || obj.signalRecheckMaxRetries > SWING_ENTRY_CONFIG_BOUNDS.signalRecheckMaxRetries[1]
  ) {
    values.signalRecheckMaxRetries = 0
    warnings.push({ field: 'position.swingEntry.signalRecheckMaxRetries', reason: 'must be an integer in [0, 5]; degraded to 0' })
  } else {
    values.signalRecheckMaxRetries = obj.signalRecheckMaxRetries
  }

  // 9. signalRecheckMaxWaitMs (Part C(b) auxiliary -> invalid degrades to 0 + warning)
  if (obj.signalRecheckMaxWaitMs === undefined) {
    missingFields.push('signalRecheckMaxWaitMs')
  } else if (
    typeof obj.signalRecheckMaxWaitMs !== 'number'
    || !Number.isSafeInteger(obj.signalRecheckMaxWaitMs)
    || obj.signalRecheckMaxWaitMs < SWING_ENTRY_CONFIG_BOUNDS.signalRecheckMaxWaitMs[0]
    || obj.signalRecheckMaxWaitMs > SWING_ENTRY_CONFIG_BOUNDS.signalRecheckMaxWaitMs[1]
  ) {
    values.signalRecheckMaxWaitMs = 0
    warnings.push({ field: 'position.swingEntry.signalRecheckMaxWaitMs', reason: 'must be an integer in [0, 10000]; degraded to 0' })
  } else {
    values.signalRecheckMaxWaitMs = obj.signalRecheckMaxWaitMs
  }

  return { values, missingFields, errors, warnings, ok: errors.length === 0 }
}

/** board#802 (Wei 12/21 AQ, A2 + v1.2/v1.3 R2/R3): trading:config.position.l4Rotation (omitted from DEFAULT_TRADING_CONFIG). */
export interface L4RotationConfig {
  pooledFallback?: boolean
  simtradeLookbackMinutes?: number
  consecutiveAttentionDays?: number
}

export interface ResolvedL4RotationConfig {
  pooledFallback: boolean
  simtradeLookbackMinutes: number
  consecutiveAttentionDays: number
}

export interface L4RotationConfigResolution {
  values: ResolvedL4RotationConfig
  warnings: SwingEntryFieldError[]
}

export const L4_ROTATION_CONFIG_DEFAULTS: Readonly<ResolvedL4RotationConfig> = Object.freeze({
  pooledFallback: false,
  simtradeLookbackMinutes: 15,
  consecutiveAttentionDays: 2,
})

export const L4_ROTATION_CONFIG_BOUNDS = Object.freeze({
  simtradeLookbackMinutes: [1, 120] as readonly [number, number],
  consecutiveAttentionDays: [1, 10] as readonly [number, number],
})

const L4_ROTATION_CONFIG_KEYS = new Set<string>([
  'pooledFallback',
  'simtradeLookbackMinutes',
  'consecutiveAttentionDays',
])

/**
 * board#802 (A2 + R2/R3): per-field resolution of trading:config.position.l4Rotation.
 * Absent or invalid fields degrade only that field to conservative defaults with warning;
 * never fails validateTradingConfig or blocks unrelated trading.
 */
export function resolveL4RotationConfig(config?: Pick<TradingConfig, 'position'> | null): L4RotationConfigResolution {
  const raw = config?.position?.l4Rotation as unknown
  if (raw === undefined) {
    return { values: { ...L4_ROTATION_CONFIG_DEFAULTS }, warnings: [] }
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return {
      values: { ...L4_ROTATION_CONFIG_DEFAULTS },
      warnings: [{ field: 'position.l4Rotation', reason: 'must be a plain object; degraded to defaults' }],
    }
  }
  const obj = raw as Record<string, unknown>
  const values: ResolvedL4RotationConfig = { ...L4_ROTATION_CONFIG_DEFAULTS }
  const warnings: SwingEntryFieldError[] = []
  for (const key of Object.keys(obj)) {
    if (!L4_ROTATION_CONFIG_KEYS.has(key)) {
      warnings.push({ field: `position.l4Rotation.${key}`, reason: 'unknown field (ignored)' })
    }
  }
  if (obj.pooledFallback !== undefined) {
    if (typeof obj.pooledFallback !== 'boolean') {
      values.pooledFallback = false
      warnings.push({ field: 'position.l4Rotation.pooledFallback', reason: 'must be boolean; degraded to false' })
    } else {
      values.pooledFallback = obj.pooledFallback
    }
  }
  if (obj.simtradeLookbackMinutes !== undefined) {
    if (
      typeof obj.simtradeLookbackMinutes !== 'number'
      || !Number.isSafeInteger(obj.simtradeLookbackMinutes)
      || obj.simtradeLookbackMinutes < L4_ROTATION_CONFIG_BOUNDS.simtradeLookbackMinutes[0]
      || obj.simtradeLookbackMinutes > L4_ROTATION_CONFIG_BOUNDS.simtradeLookbackMinutes[1]
    ) {
      values.simtradeLookbackMinutes = L4_ROTATION_CONFIG_DEFAULTS.simtradeLookbackMinutes
      warnings.push({
        field: 'position.l4Rotation.simtradeLookbackMinutes',
        reason: 'must be an integer in [1, 120]; degraded to 15',
      })
    } else {
      values.simtradeLookbackMinutes = obj.simtradeLookbackMinutes
    }
  }
  if (obj.consecutiveAttentionDays !== undefined) {
    if (
      typeof obj.consecutiveAttentionDays !== 'number'
      || !Number.isSafeInteger(obj.consecutiveAttentionDays)
      || obj.consecutiveAttentionDays < L4_ROTATION_CONFIG_BOUNDS.consecutiveAttentionDays[0]
      || obj.consecutiveAttentionDays > L4_ROTATION_CONFIG_BOUNDS.consecutiveAttentionDays[1]
    ) {
      values.consecutiveAttentionDays = L4_ROTATION_CONFIG_DEFAULTS.consecutiveAttentionDays
      warnings.push({
        field: 'position.l4Rotation.consecutiveAttentionDays',
        reason: 'must be an integer in [1, 10]; degraded to 2',
      })
    } else {
      values.consecutiveAttentionDays = obj.consecutiveAttentionDays
    }
  }
  return { values, warnings }
}

/** board#802 (Wei 12/21 AQ, B): trading:config.position.l4UnfillableFeedback (omitted from DEFAULT_TRADING_CONFIG). */
export interface L4UnfillableFeedbackConfig {
  enabled?: boolean
  consecutiveSessions?: number
  blockSessions?: number
}

export interface ResolvedL4UnfillableFeedbackConfig {
  enabled: boolean
  consecutiveSessions: number
  blockSessions: number
}

export interface L4UnfillableFeedbackConfigResolution {
  values: ResolvedL4UnfillableFeedbackConfig
  warnings: SwingEntryFieldError[]
}

export const L4_UNFILLABLE_FEEDBACK_DEFAULTS: Readonly<ResolvedL4UnfillableFeedbackConfig> = Object.freeze({
  enabled: false,
  consecutiveSessions: 2,
  blockSessions: 3,
})

export const L4_UNFILLABLE_FEEDBACK_BOUNDS = Object.freeze({
  consecutiveSessions: [1, 5] as readonly [number, number],
  blockSessions: [1, 10] as readonly [number, number],
})

const L4_UNFILLABLE_FEEDBACK_KEYS = new Set<string>([
  'enabled',
  'consecutiveSessions',
  'blockSessions',
])

/**
 * board#802 (B): per-field resolution of trading:config.position.l4UnfillableFeedback.
 * Absent or invalid fields degrade only that field to conservative defaults (enabled=false,
 * consecutiveSessions=2, blockSessions=3) with warning; never fails validateTradingConfig.
 */
export function resolveL4UnfillableFeedbackConfig(
  config?: Pick<TradingConfig, 'position'> | null,
): L4UnfillableFeedbackConfigResolution {
  const raw = config?.position?.l4UnfillableFeedback as unknown
  if (raw === undefined) {
    return { values: { ...L4_UNFILLABLE_FEEDBACK_DEFAULTS }, warnings: [] }
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return {
      values: { ...L4_UNFILLABLE_FEEDBACK_DEFAULTS },
      warnings: [{ field: 'position.l4UnfillableFeedback', reason: 'must be a plain object; degraded to defaults' }],
    }
  }
  const obj = raw as Record<string, unknown>
  const values: ResolvedL4UnfillableFeedbackConfig = { ...L4_UNFILLABLE_FEEDBACK_DEFAULTS }
  const warnings: SwingEntryFieldError[] = []
  for (const key of Object.keys(obj)) {
    if (!L4_UNFILLABLE_FEEDBACK_KEYS.has(key)) {
      warnings.push({ field: `position.l4UnfillableFeedback.${key}`, reason: 'unknown field (ignored)' })
    }
  }
  if (obj.enabled !== undefined) {
    if (typeof obj.enabled !== 'boolean') {
      values.enabled = false
      warnings.push({ field: 'position.l4UnfillableFeedback.enabled', reason: 'must be boolean; degraded to false' })
    } else {
      values.enabled = obj.enabled
    }
  }
  if (obj.consecutiveSessions !== undefined) {
    if (
      typeof obj.consecutiveSessions !== 'number'
      || !Number.isSafeInteger(obj.consecutiveSessions)
      || obj.consecutiveSessions < L4_UNFILLABLE_FEEDBACK_BOUNDS.consecutiveSessions[0]
      || obj.consecutiveSessions > L4_UNFILLABLE_FEEDBACK_BOUNDS.consecutiveSessions[1]
    ) {
      values.consecutiveSessions = L4_UNFILLABLE_FEEDBACK_DEFAULTS.consecutiveSessions
      warnings.push({
        field: 'position.l4UnfillableFeedback.consecutiveSessions',
        reason: 'must be an integer in [1, 5]; degraded to 2',
      })
    } else {
      values.consecutiveSessions = obj.consecutiveSessions
    }
  }
  if (obj.blockSessions !== undefined) {
    if (
      typeof obj.blockSessions !== 'number'
      || !Number.isSafeInteger(obj.blockSessions)
      || obj.blockSessions < L4_UNFILLABLE_FEEDBACK_BOUNDS.blockSessions[0]
      || obj.blockSessions > L4_UNFILLABLE_FEEDBACK_BOUNDS.blockSessions[1]
    ) {
      values.blockSessions = L4_UNFILLABLE_FEEDBACK_DEFAULTS.blockSessions
      warnings.push({
        field: 'position.l4UnfillableFeedback.blockSessions',
        reason: 'must be an integer in [1, 10]; degraded to 3',
      })
    } else {
      values.blockSessions = obj.blockSessions
    }
  }
  return { values, warnings }
}

/** board#214: defaults for trading:config.mlTraining (omitted from DEFAULT_TRADING_CONFIG to preserve Paper grant identity). */
export const ML_TRAINING_CONFIG_DEFAULTS: Readonly<MlTrainingConfig> = Object.freeze({
  priceLookbackSessions: 1280,
})

export const ML_TRAINING_PRICE_LOOKBACK_BOUNDS = Object.freeze([252, 1600] as const)

export interface MlTrainingFieldWarning {
  field: string
  reason: string
}

export interface MlTrainingConfigResolution {
  values: MlTrainingConfig
  warnings: MlTrainingFieldWarning[]
  source: 'trading:config' | 'default'
}

const ML_TRAINING_CONFIG_KEYS = new Set<string>(['priceLookbackSessions'])

/**
 * board#214: field-level validation and resolution of trading:config.mlTraining.
 * - Absent section or absent priceLookbackSessions -> falls back to ML_TRAINING_CONFIG_DEFAULTS (1280) without error.
 * - Invalid section or invalid priceLookbackSessions (non-integer or outside [252, 1600]) -> degrades ONLY this field
 *   to 1280 and records a warning, never failing validateTradingConfig or getTradingConfig.
 * - Unknown keys -> recorded in warnings (forward-compatible).
 */
export function resolveMlTrainingConfig(raw: unknown): MlTrainingConfigResolution {
  if (raw === undefined) {
    return {
      values: { ...ML_TRAINING_CONFIG_DEFAULTS },
      warnings: [],
      source: 'default',
    }
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return {
      values: { ...ML_TRAINING_CONFIG_DEFAULTS },
      warnings: [{
        field: 'mlTraining',
        reason: `must be a plain object; degraded to default ${ML_TRAINING_CONFIG_DEFAULTS.priceLookbackSessions}`,
      }],
      source: 'default',
    }
  }
  const obj = raw as Record<string, unknown>
  const warnings: MlTrainingFieldWarning[] = []
  for (const key of Object.keys(obj)) {
    if (!ML_TRAINING_CONFIG_KEYS.has(key)) {
      warnings.push({ field: `mlTraining.${key}`, reason: 'unknown field (ignored)' })
    }
  }
  const rawSessions = obj.priceLookbackSessions
  if (rawSessions === undefined) {
    return {
      values: { ...ML_TRAINING_CONFIG_DEFAULTS },
      warnings,
      source: 'default',
    }
  }
  const [minSessions, maxSessions] = ML_TRAINING_PRICE_LOOKBACK_BOUNDS
  if (
    typeof rawSessions !== 'number'
    || !Number.isSafeInteger(rawSessions)
    || rawSessions < minSessions
    || rawSessions > maxSessions
  ) {
    warnings.push({
      field: 'mlTraining.priceLookbackSessions',
      reason: `must be an integer in [${minSessions}, ${maxSessions}]; degraded to default ${ML_TRAINING_CONFIG_DEFAULTS.priceLookbackSessions}`,
    })
    return {
      values: { ...ML_TRAINING_CONFIG_DEFAULTS },
      warnings,
      source: 'default',
    }
  }
  return {
    values: { priceLookbackSessions: rawSessions },
    warnings,
    source: 'trading:config',
  }
}

/** board#912 (Wei 12/23 AQ): trading:config.screener.dispositionPrecursor (omitted from DEFAULT_TRADING_CONFIG). */
export interface DispositionPrecursorConfig {
  enabled?: boolean
  otcConsecutiveDays?: number
  listedConsecutiveDays?: number
  refreshTtlMinutes?: number
}

export interface ResolvedDispositionPrecursorConfig {
  enabled: boolean
  otcConsecutiveDays: number
  listedConsecutiveDays: number
  refreshTtlMinutes: number
}

export interface DispositionPrecursorConfigResolution {
  values: ResolvedDispositionPrecursorConfig
  warnings: SwingEntryFieldError[]
}

export const DISPOSITION_PRECURSOR_CONFIG_DEFAULTS: Readonly<ResolvedDispositionPrecursorConfig> = Object.freeze({
  enabled: true,
  otcConsecutiveDays: 2,
  listedConsecutiveDays: 3,
  refreshTtlMinutes: 30,
})

export const DISPOSITION_PRECURSOR_CONFIG_BOUNDS = Object.freeze({
  otcConsecutiveDays: [1, 10] as readonly [number, number],
  listedConsecutiveDays: [1, 10] as readonly [number, number],
  refreshTtlMinutes: [1, 720] as readonly [number, number],
})

const DISPOSITION_PRECURSOR_CONFIG_KEYS = new Set<string>([
  'enabled',
  'otcConsecutiveDays',
  'listedConsecutiveDays',
  'refreshTtlMinutes',
])

/**
 * board#912 (Wei 12/23 AQ): per-field resolution of trading:config.screener.dispositionPrecursor.
 * Absent or invalid fields degrade only that field to defaults (enabled=true, otcConsecutiveDays=2,
 * listedConsecutiveDays=3, refreshTtlMinutes=30) with warning; never fails validateTradingConfig.
 */
export function resolveDispositionPrecursorConfig(
  config?: Pick<TradingConfig, 'screener'> | null,
): DispositionPrecursorConfigResolution {
  const raw = config?.screener?.dispositionPrecursor as unknown
  if (raw === undefined) {
    return { values: { ...DISPOSITION_PRECURSOR_CONFIG_DEFAULTS }, warnings: [] }
  }
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return {
      values: { ...DISPOSITION_PRECURSOR_CONFIG_DEFAULTS },
      warnings: [{ field: 'screener.dispositionPrecursor', reason: 'must be a plain object; degraded to defaults' }],
    }
  }
  const obj = raw as Record<string, unknown>
  const values: ResolvedDispositionPrecursorConfig = { ...DISPOSITION_PRECURSOR_CONFIG_DEFAULTS }
  const warnings: SwingEntryFieldError[] = []
  for (const key of Object.keys(obj)) {
    if (!DISPOSITION_PRECURSOR_CONFIG_KEYS.has(key)) {
      warnings.push({ field: `screener.dispositionPrecursor.${key}`, reason: 'unknown field (ignored)' })
    }
  }
  if (obj.enabled !== undefined) {
    if (typeof obj.enabled !== 'boolean') {
      values.enabled = DISPOSITION_PRECURSOR_CONFIG_DEFAULTS.enabled
      warnings.push({ field: 'screener.dispositionPrecursor.enabled', reason: 'must be boolean; degraded to true' })
    } else {
      values.enabled = obj.enabled
    }
  }
  if (obj.otcConsecutiveDays !== undefined) {
    if (
      typeof obj.otcConsecutiveDays !== 'number'
      || !Number.isSafeInteger(obj.otcConsecutiveDays)
      || obj.otcConsecutiveDays < DISPOSITION_PRECURSOR_CONFIG_BOUNDS.otcConsecutiveDays[0]
      || obj.otcConsecutiveDays > DISPOSITION_PRECURSOR_CONFIG_BOUNDS.otcConsecutiveDays[1]
    ) {
      values.otcConsecutiveDays = DISPOSITION_PRECURSOR_CONFIG_DEFAULTS.otcConsecutiveDays
      warnings.push({
        field: 'screener.dispositionPrecursor.otcConsecutiveDays',
        reason: 'must be an integer in [1, 10]; degraded to 2',
      })
    } else {
      values.otcConsecutiveDays = obj.otcConsecutiveDays
    }
  }
  if (obj.listedConsecutiveDays !== undefined) {
    if (
      typeof obj.listedConsecutiveDays !== 'number'
      || !Number.isSafeInteger(obj.listedConsecutiveDays)
      || obj.listedConsecutiveDays < DISPOSITION_PRECURSOR_CONFIG_BOUNDS.listedConsecutiveDays[0]
      || obj.listedConsecutiveDays > DISPOSITION_PRECURSOR_CONFIG_BOUNDS.listedConsecutiveDays[1]
    ) {
      values.listedConsecutiveDays = DISPOSITION_PRECURSOR_CONFIG_DEFAULTS.listedConsecutiveDays
      warnings.push({
        field: 'screener.dispositionPrecursor.listedConsecutiveDays',
        reason: 'must be an integer in [1, 10]; degraded to 3',
      })
    } else {
      values.listedConsecutiveDays = obj.listedConsecutiveDays
    }
  }
  if (obj.refreshTtlMinutes !== undefined) {
    if (
      typeof obj.refreshTtlMinutes !== 'number'
      || !Number.isSafeInteger(obj.refreshTtlMinutes)
      || obj.refreshTtlMinutes < DISPOSITION_PRECURSOR_CONFIG_BOUNDS.refreshTtlMinutes[0]
      || obj.refreshTtlMinutes > DISPOSITION_PRECURSOR_CONFIG_BOUNDS.refreshTtlMinutes[1]
    ) {
      values.refreshTtlMinutes = DISPOSITION_PRECURSOR_CONFIG_DEFAULTS.refreshTtlMinutes
      warnings.push({
        field: 'screener.dispositionPrecursor.refreshTtlMinutes',
        reason: 'must be an integer in [1, 720]; degraded to 30',
      })
    } else {
      values.refreshTtlMinutes = obj.refreshTtlMinutes
    }
  }
  return { values, warnings }
}

export const PREMARKET_CONFIG_DEFAULTS = Object.freeze({
  optionalSourcesDeadlineTw: '08:00',
  restrictionsDeadlineTw: '08:30',
})
export const PREMARKET_OPTIONAL_SOURCES_DEADLINE_BOUNDS = Object.freeze({
  minTw: '06:45',
  maxTw: '08:15',
  minMinutes: 6 * 60 + 45,
  maxMinutes: 8 * 60 + 15,
})
export const PREMARKET_RESTRICTIONS_DEADLINE_BOUNDS = Object.freeze({
  minTw: '06:45',
  maxTw: '08:35',
  minMinutes: 6 * 60 + 45,
  maxMinutes: 8 * 60 + 35,
})

export function parsePremarketOptionalSourcesDeadlineTw(raw: unknown): {
  valid: boolean
  deadlineTw: string
  minutes: number
} {
  if (typeof raw !== 'string') {
    return { valid: false, deadlineTw: PREMARKET_CONFIG_DEFAULTS.optionalSourcesDeadlineTw, minutes: 8 * 60 }
  }
  const trimmed = raw.trim()
  const match = /^([01]\d|2[0-3]):([0-5]\d)$/.exec(trimmed)
  if (!match) {
    return { valid: false, deadlineTw: PREMARKET_CONFIG_DEFAULTS.optionalSourcesDeadlineTw, minutes: 8 * 60 }
  }
  const minutes = Number(match[1]) * 60 + Number(match[2])
  if (
    minutes < PREMARKET_OPTIONAL_SOURCES_DEADLINE_BOUNDS.minMinutes
    || minutes > PREMARKET_OPTIONAL_SOURCES_DEADLINE_BOUNDS.maxMinutes
  ) {
    return { valid: false, deadlineTw: PREMARKET_CONFIG_DEFAULTS.optionalSourcesDeadlineTw, minutes: 8 * 60 }
  }
  return { valid: true, deadlineTw: trimmed, minutes }
}

export function parsePremarketRestrictionsDeadlineTw(raw: unknown): {
  valid: boolean
  deadlineTw: string
  minutes: number
} {
  const defaultMinutes = 8 * 60 + 30
  if (typeof raw !== 'string') {
    return { valid: false, deadlineTw: PREMARKET_CONFIG_DEFAULTS.restrictionsDeadlineTw, minutes: defaultMinutes }
  }
  const trimmed = raw.trim()
  const match = /^([01]\d|2[0-3]):([0-5]\d)$/.exec(trimmed)
  if (!match) {
    return { valid: false, deadlineTw: PREMARKET_CONFIG_DEFAULTS.restrictionsDeadlineTw, minutes: defaultMinutes }
  }
  const minutes = Number(match[1]) * 60 + Number(match[2])
  if (
    minutes < PREMARKET_RESTRICTIONS_DEADLINE_BOUNDS.minMinutes
    || minutes > PREMARKET_RESTRICTIONS_DEADLINE_BOUNDS.maxMinutes
  ) {
    return { valid: false, deadlineTw: PREMARKET_CONFIG_DEFAULTS.restrictionsDeadlineTw, minutes: defaultMinutes }
  }
  return { valid: true, deadlineTw: trimmed, minutes }
}

export function resolvePremarketConfig(
  cfg?: Pick<TradingConfig, 'premarket'> | null,
): { optionalSourcesDeadlineTw: string; deadlineMinutes: number; fromKv: boolean } {
  const raw = cfg?.premarket?.optionalSourcesDeadlineTw
  if (raw === undefined || raw === null) {
    return {
      optionalSourcesDeadlineTw: PREMARKET_CONFIG_DEFAULTS.optionalSourcesDeadlineTw,
      deadlineMinutes: 8 * 60,
      fromKv: false,
    }
  }
  const parsed = parsePremarketOptionalSourcesDeadlineTw(raw)
  return {
    optionalSourcesDeadlineTw: parsed.deadlineTw,
    deadlineMinutes: parsed.minutes,
    fromKv: parsed.valid,
  }
}

export function resolvePremarketRestrictionsConfig(
  cfg?: Pick<TradingConfig, 'premarket'> | null,
): { restrictionsDeadlineTw: string; deadlineMinutes: number; fromKv: boolean } {
  const raw = cfg?.premarket?.restrictionsDeadlineTw
  if (raw === undefined || raw === null) {
    return {
      restrictionsDeadlineTw: PREMARKET_CONFIG_DEFAULTS.restrictionsDeadlineTw,
      deadlineMinutes: 8 * 60 + 30,
      fromKv: false,
    }
  }
  const parsed = parsePremarketRestrictionsDeadlineTw(raw)
  return {
    restrictionsDeadlineTw: parsed.deadlineTw,
    deadlineMinutes: parsed.minutes,
    fromKv: parsed.valid,
  }
}

export function isPastPremarketOptionalSourcesDeadline(
  tradeDate: string,
  nowMs: number,
  cfg?: Pick<TradingConfig, 'premarket'> | null,
): { past: boolean; deadlineTw: string; deadlineMs: number } {
  const { optionalSourcesDeadlineTw } = resolvePremarketConfig(cfg)
  const deadlineMs = Date.parse(`${tradeDate}T${optionalSourcesDeadlineTw}:00+08:00`)
  return {
    past: Number.isFinite(deadlineMs) && nowMs >= deadlineMs,
    deadlineTw: optionalSourcesDeadlineTw,
    deadlineMs,
  }
}

export function isPastPremarketRestrictionsDeadline(
  tradeDate: string,
  nowMs: number,
  cfg?: Pick<TradingConfig, 'premarket'> | null,
): { past: boolean; deadlineTw: string; deadlineMs: number } {
  const { restrictionsDeadlineTw } = resolvePremarketRestrictionsConfig(cfg)
  const deadlineMs = Date.parse(`${tradeDate}T${restrictionsDeadlineTw}:00+08:00`)
  return {
    past: Number.isFinite(deadlineMs) && nowMs >= deadlineMs,
    deadlineTw: restrictionsDeadlineTw,
    deadlineMs,
  }
}

/** Past the deadline each optional-source producer gets one last attempt: its three regular attempts end by ~07:10. */
export async function premarketOptionalSourcesLastChance(kv: KVNamespace, tradeDate: string): Promise<boolean> {
  const cfg = await kv.get('trading:config', 'json').catch(() => null) as TradingConfig | null
  return isPastPremarketOptionalSourcesDeadline(tradeDate, paperExecutionNow(), cfg).past
}

export function validateTradingConfig(config: TradingConfig, privateResearch = false): string[] {
  // Optional v2 controls are deliberately unset until their calibration is reviewed.
  const errors: string[] = []
  errors.push(...validateR2Learning(config.l4R2Learning))
  errors.push(...validateRegimePolicy(config.regimePolicy))
  if (config.premarket !== undefined) {
    if (!config.premarket || typeof config.premarket !== 'object' || Array.isArray(config.premarket)) {
      errors.push('premarket must be an object')
    } else {
      if (
        config.premarket.optionalSourcesDeadlineTw !== undefined
        && !parsePremarketOptionalSourcesDeadlineTw(config.premarket.optionalSourcesDeadlineTw).valid
      ) {
        errors.push(
          `premarket.optionalSourcesDeadlineTw must be HH:MM within [${PREMARKET_OPTIONAL_SOURCES_DEADLINE_BOUNDS.minTw}, ${PREMARKET_OPTIONAL_SOURCES_DEADLINE_BOUNDS.maxTw}]`,
        )
      }
      if (
        config.premarket.restrictionsDeadlineTw !== undefined
        && !parsePremarketRestrictionsDeadlineTw(config.premarket.restrictionsDeadlineTw).valid
      ) {
        errors.push(
          `premarket.restrictionsDeadlineTw must be HH:MM within [${PREMARKET_RESTRICTIONS_DEADLINE_BOUNDS.minTw}, ${PREMARKET_RESTRICTIONS_DEADLINE_BOUNDS.maxTw}]`,
        )
      }
    }
  }
  const isFiniteNumber = (value: unknown): value is number =>
    typeof value === 'number' && Number.isFinite(value)
  if (config.fees.commissionDiscountFactor != null && !commissionDiscountFactorValid(config.fees.commissionDiscountFactor))
    errors.push('fees.commissionDiscountFactor must be above 0 and at most 1')
  if(config.circuit.lossGuard) {
    try {evaluateBoundedLosses([],[],[],config.circuit.lossGuard)} catch {errors.push('circuit.lossGuard requires valid explicit session windows and loss categories')}
  } else if (config.l4Distribution?.scope === 'paper') {
    errors.push('circuit.lossGuard is required in the Paper scope (sole P5 owner)')
  }
  try {circuitPositionScales(config.circuit)} catch {errors.push('circuit.positionScales requires highVol/severeHighVol/momentumZone{RED,YELLOW} in (0,1]')}
  // The swing exit (stop and holding limit) reads these in every operating mode. validateTradingConfig has no
  // env, so it cannot see PAPER_INTRADAY_ENTRY_OWNER; Paper's deployed owner is the swing policy, so a config
  // without them is never runnable and is rejected at write and load time instead of at the first exit.
  if (swingExitConfigError(config.exit))
    errors.push('exit.swingHardStopPct (-1..0) and exit.swingMaxHoldSessions (integer >= 1) are required: the swing exit owner')
  if (config.circuit.layer7 !== undefined) errors.push(...resolveP7CohortPolicy(config.circuit).errors)
  if (!(typeof config.circuit.layer7ScaleRatio === 'number' && config.circuit.layer7ScaleRatio >= 0 && config.circuit.layer7ScaleRatio <= 1))
    errors.push('circuit.layer7ScaleRatio must be in [0, 1]')
  if (config.l4Distribution!=null) {
    const policy=config.l4Distribution
    const c=policy.constraints
    const a=policy.artifact as any
    const execution=policy.sealedExecution
    if(execution) {
      const keys=new Set(['schema_version','rotation_mode','expiry','require_matched_risk_horizon','uncertainty_calibration_checksum',
        'minimum_calibration_dates','execution_cost_calibration_checksum','minimum_cost_observations','minimum_covariance_windows'])
      if(execution.schema_version!=='l4-sealed-execution-v1' || execution.rotation_mode!=='selected_ready_or_filled'
        || execution.expiry!=='retain_until_next_seal' || Object.keys(execution).some(k=>!keys.has(k))
        || execution.require_matched_risk_horizon!=null && typeof execution.require_matched_risk_horizon!=='boolean')
        errors.push('l4Distribution.sealedExecution must preserve immutable selected legs and next-seal expiry')
      if(execution.require_matched_risk_horizon===true && (!Number.isSafeInteger(execution.minimum_covariance_windows) || Number(execution.minimum_covariance_windows)<2 || c?.covariance_horizon_sessions!==5))
        errors.push('l4Distribution.sealedExecution requires an explicit measured covariance window minimum')
      for(const [checksum,minimum] of [['uncertainty_calibration_checksum','minimum_calibration_dates'],['execution_cost_calibration_checksum','minimum_cost_observations']])
        if(execution[checksum]!=null && (!/^[a-f0-9]{64}$/.test(String(execution[checksum])) || !Number.isSafeInteger(execution[minimum]) || Number(execution[minimum])<1))
          errors.push(`l4Distribution.sealedExecution requires measured ${checksum} and explicit sample minimum`)
    }
    if (policy.operating_mode != null && !validSingleBModel(policy)) errors.push('single B mode requires its matching complete Paper artifact')
    if (l4OperatingModeError(policy)) errors.push('l4Distribution R33 feature schema and R33 operating_mode must appear together')
    if (policy.strategy_role != null && policy.operating_mode == null) errors.push('strategy_role requires an explicit operating_mode')
    const isolatedCandidate = privateResearch && policy.scope==='private_research'
    if ((!isolatedCandidate && policy.scope!=='paper') || a?.schema_version!=='l4-distribution-v1'
      || !validL4FeatureSchema(a)
      || !/^[a-f0-9]{64}$/.test(a?.model_checksum ?? '')
      || (!isolatedCandidate && (a?.release?.scope!=='paper' || a?.release?.decision!=='PASS'
        || a?.release?.model_checksum!==a?.model_checksum
        || !/^[a-f0-9]{64}$/.test(a?.release?.validation_receipt_checksum ?? '')))) errors.push('l4Distribution requires a validated Paper release')
    const schema=(policy as any).policy_schema
    // NEW-H1f: policy v1 is retired; v1 contexts survive only in frozen replays (ml-controller).
    if (schema!==L4_POLICY_V2) errors.push('l4Distribution.policy_schema must be l4-distribution-policy-v2 (v1 is retired)')
    else {
      // Risk owns the envelope (exposure/name/count/floor/fees); OPB arms only scale it.
      const opb=policy.opb as any
      if (!c || Object.keys(c).some(k=>!L4_V2_ALLOCATOR_KEYS.has(k)) || typeof c.cost_objective!=='string' || !L4_V2_COST_OBJECTIVES.has(c.cost_objective)
        || !Number.isSafeInteger(c.return_history_lookback_sessions) || Number(c.return_history_lookback_sessions)<60
        || Number(c.return_history_lookback_sessions)>504 || !isFiniteNumber(c.risk_aversion) || c.risk_aversion<0
        || ['alpha_strength','turnover_penalty','l2_penalty'].some(k=>!isFiniteNumber(c[k]) || c[k]<0))
        errors.push('l4Distribution v2 constraints must hold allocator-owned parameters only')
      const hasBetaWindow = Boolean(c && 'beta_window_sessions' in c)
      if (hasBetaWindow && (!Number.isSafeInteger(c.beta_window_sessions) || Number(c.beta_window_sessions) < 20
        || !Number.isSafeInteger(c.return_history_lookback_sessions)
        || Number(c.beta_window_sessions) > Number(c.return_history_lookback_sessions)))
        errors.push('l4Distribution v2 constraints.beta_window_sessions must be an integer between 20 and return_history_lookback_sessions')
      const hasBaseBetaFloor = Boolean(c && 'beta_exposure_floor' in c)
      if (hasBaseBetaFloor && (!isFiniteNumber(c.beta_exposure_floor) || c.beta_exposure_floor <= 0 || c.beta_exposure_floor > 2))
        errors.push('l4Distribution v2 constraints.beta_exposure_floor must be in (0, 2]')
      const hasArmBetaFloor = Boolean(opb?.schema_version===L4_OPB_V3 && Array.isArray(opb.arms)
        && opb.arms.some((arm: any) => arm && typeof arm === 'object' && 'beta_exposure_floor' in arm))
      if ((hasBaseBetaFloor || hasArmBetaFloor) && !hasBetaWindow)
        errors.push('l4Distribution v2 beta_exposure_floor requires constraints.beta_window_sessions')
      if (opb?.schema_version===L4_OPB_V3) {
        const error=l4OpbV3Error(opb)
        if (error) errors.push(`l4Distribution v3 OPB selection arms are invalid: ${error}`)
      } else if (opb?.schema_version!==L4_OPB_V2 || !Array.isArray(opb.arms) || opb.arms[0]?.id!=='base'
        || Object.keys(opb.arms[0]).length!==1 || 'exploration' in opb
        || !Number.isSafeInteger(opb.reward_window_observations) || opb.reward_window_observations<1
        || !isFiniteNumber(opb.reward_half_life_observations) || opb.reward_half_life_observations<=0
        || opb.arms.some((arm:any)=>Object.keys(arm).some(k=>!['id','exposure_fraction','name_fraction','risk_aversion'].includes(k))
          || ['exposure_fraction','name_fraction'].some(k=>arm[k]!==undefined && (!isFiniteNumber(arm[k]) || arm[k]<=0 || arm[k]>1))
          || arm.risk_aversion!==undefined && (!isFiniteNumber(arm.risk_aversion) || arm.risk_aversion<0)))
        errors.push('l4Distribution v2 OPB arms must be fractions of the risk envelope')
      // The market proxy is the v3 reward's (l4_opb_selection.validate_arms rejects it on v2).
      if (opb?.schema_version!==L4_OPB_V3 && opb && typeof opb==='object' && 'market_proxy' in opb)
        errors.push('l4Distribution opb.market_proxy is a v3 OPB field')
      if (opb?.schema_version!==L4_OPB_V3 && opb && typeof opb==='object' && 'arm_reference_exposure_cap' in opb)
        errors.push('l4Distribution opb.arm_reference_exposure_cap is a v3 OPB field')
      if (!config.circuit.positionScales) errors.push('l4Distribution v2 requires circuit.positionScales')
      if ('maxPctOfPortfolio' in (config.position as any))
        errors.push('l4Distribution v2 forbids position.maxPctOfPortfolio (risk_config owns the single-name cap)')
    }
    if (!isolatedCandidate) { const error=l4ReleaseEvidenceError(a); if (error) errors.push(error) }
    if (a?.l4plus?.enabled===true) errors.push('l4Distribution L4+ has not passed acceptance')
  }
  if (config.exit.hardStopPct > 0 || config.exit.hardStopPct < -0.30)
    errors.push('hardStopPct must be between -0.30 and 0')
  if (config.circuit.maxPositionPct < 0.01 || config.circuit.maxPositionPct > 0.50)
    errors.push('maxPositionPct must be 0.01-0.50')
  if (!Number.isSafeInteger(config.position.maxPositions) || config.position.maxPositions < 1)
    errors.push('position.maxPositions must be a positive integer (trading:config owns it; no default)')
  if (config.position.dailyBuyLimit < 0)
    errors.push('dailyBuyLimit must be >= 0')
  if (!isFiniteNumber(config.position.maxQuoteAgeMs) || config.position.maxQuoteAgeMs < 10_000 || config.position.maxQuoteAgeMs > 180_000)
    errors.push('position.maxQuoteAgeMs must be 10000-180000')
  if (!isFiniteNumber(config.position.maxEntryChasePct) || config.position.maxEntryChasePct < 0 || config.position.maxEntryChasePct > 0.03)
    errors.push('position.maxEntryChasePct must be 0-0.03')
  if (!isFiniteNumber(config.position.strongBreakoutMaxEntryChasePct) || config.position.strongBreakoutMaxEntryChasePct < 0 || config.position.strongBreakoutMaxEntryChasePct > 0.03)
    errors.push('position.strongBreakoutMaxEntryChasePct must be 0-0.03')
  if (config.position.l4EntryContinuationDeadline !== undefined
      && l4EntryContinuationDeadlineMs('2026-01-05', config.position.l4EntryContinuationDeadline) == null)
    errors.push('position.l4EntryContinuationDeadline must be HH:MM Taiwan time, after 09:00 and no later than 13:21')
  if (config.position.l4SecondWaitingDeadlineFill !== undefined
      && typeof config.position.l4SecondWaitingDeadlineFill !== 'boolean')
    errors.push('position.l4SecondWaitingDeadlineFill must be boolean')
  if (config.position.executionQuoteMaxAgeMs !== undefined) {
    if (!validExecutionQuoteMaxAgeMsShapeAndBounds(config.position.executionQuoteMaxAgeMs)) {
      errors.push('position.executionQuoteMaxAgeMs must set book, l5Board, l5OddLot and signal (and optional oddLotConnectionAlive, oddLotStaleBoardPriceMaxTicks), each an integer within EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS (book 500-10000, l5Board 500-30000, l5OddLot 500-1800000, signal 5000-180000, oddLotConnectionAlive 5000-300000, oddLotStaleBoardPriceMaxTicks 1-20)')
    } else {
      const crossFieldError = executionQuoteMaxAgeCrossFieldError(config.position.executionQuoteMaxAgeMs)
      if (crossFieldError) errors.push(crossFieldError)
    }
  }
  if (config.position.l5MinDepthLevels !== undefined && !validL5MinDepthLevels(config.position.l5MinDepthLevels))
    errors.push('position.l5MinDepthLevels must set boardLot and oddLot, each an integer within L5_MIN_DEPTH_LEVELS_BOUNDS (1-5)')
  if (config.position.cooldownDays !== undefined && !validCooldownDays(config.position.cooldownDays))
    errors.push('position.cooldownDays must map valid exit categories to integer days in [0, 30]')
  if (config.barrier.upperMult < 0.5 || config.barrier.upperMult > 10)
    errors.push('barrier.upperMult must be 0.5-10')
  if (config.barrier.lowerMult < 0.5 || config.barrier.lowerMult > 10)
    errors.push('barrier.lowerMult must be 0.5-10')
  if (!isFiniteNumber(config.momentum.minVolumeRatio) || config.momentum.minVolumeRatio < 0 || config.momentum.minVolumeRatio > 5)
    errors.push('momentum.minVolumeRatio must be 0-5')
  if (!isFiniteNumber(config.momentum.minRangePosition) || config.momentum.minRangePosition < 0 || config.momentum.minRangePosition > 1)
    errors.push('momentum.minRangePosition must be 0-1')
  if (!isFiniteNumber(config.momentum.strongBreakoutVolumeRatio) || config.momentum.strongBreakoutVolumeRatio < 0 || config.momentum.strongBreakoutVolumeRatio > 5)
    errors.push('momentum.strongBreakoutVolumeRatio must be 0-5')
  if (!isFiniteNumber(config.momentum.strongBreakoutRangePosition) || config.momentum.strongBreakoutRangePosition < 0 || config.momentum.strongBreakoutRangePosition > 1)
    errors.push('momentum.strongBreakoutRangePosition must be 0-1')
  if (!Number.isInteger(config.momentum.avgVolumeLookbackDays) || config.momentum.avgVolumeLookbackDays < 1 || config.momentum.avgVolumeLookbackDays > 120)
    errors.push('momentum.avgVolumeLookbackDays must be an integer between 1 and 120')
  if (!isFiniteNumber(config.momentum.intradayVolumeLotSize) || config.momentum.intradayVolumeLotSize <= 0 || config.momentum.intradayVolumeLotSize > 10_000)
    errors.push('momentum.intradayVolumeLotSize must be >0 and <=10000')
  // board#688 Phase 3: circuit.drawdownHalt is retired; sole owner is trading:risk_config.portfolio.drawdownHalt.
  const cc = config.circuit
  if ((cc as Record<string, unknown>).drawdownHalt !== undefined) {
    errors.push('circuit.drawdownHalt is retired: owner is trading:risk_config.portfolio.drawdownHalt (board#688)')
  }
  // mddMultFloor sanity (FinLab formula: 0 = full halt, 1 = no scaling)
  if (cc.mddMultFloor != null && (cc.mddMultFloor < 0.05 || cc.mddMultFloor > 0.95))
    errors.push('mddMultFloor must be 0.05-0.95')
  // Confidence clip: lo must be < hi
  const l2 = (config as any).L2_formula
  if (l2?.confidence_effective_clip_lo != null && l2?.confidence_effective_clip_hi != null) {
    if (l2.confidence_effective_clip_lo >= l2.confidence_effective_clip_hi)
      errors.push(`confidence clip lo (${l2.confidence_effective_clip_lo}) must be < hi (${l2.confidence_effective_clip_hi})`)
  }
  if (l2?.medium_risk_levels !== undefined && (!Array.isArray(l2.medium_risk_levels)
      || l2.medium_risk_levels.some((level: unknown) => !['green', 'yellow', 'orange', 'red', 'black'].includes(String(level)))))
    errors.push('L2_formula.medium_risk_levels must be an array of green|yellow|orange|red|black')
  // Not enableable until parity: backtest_engine keys on the stored v1 level and scales the whole budget, while
  // Paper keys on the canonical runtime level and scales only kelly / risk_pct (L4 sparse untouched). The backtest
  // has no canonical-level history, so a non-empty list would make Optuna / replay evidence diverge from Paper.
  else if (Array.isArray(l2?.medium_risk_levels) && l2.medium_risk_levels.length > 0)
    errors.push('L2_formula.medium_risk_levels must stay [] until backtest_engine has canonical-level parity with Paper (backtest uses v1 level and whole-budget scaling)')
  if (l2?.medium_risk_scale !== undefined && !(typeof l2.medium_risk_scale === 'number' && l2.medium_risk_scale >= 0 && l2.medium_risk_scale <= 1))
    errors.push('L2_formula.medium_risk_scale must be a number in [0, 1]')
  if (l2?.adaptive_params_max_age_days !== undefined
      && (!Number.isInteger(l2.adaptive_params_max_age_days) || l2.adaptive_params_max_age_days < 1 || l2.adaptive_params_max_age_days > 30))
    errors.push('L2_formula.adaptive_params_max_age_days must be an integer 1-30')
  if (typeof config.mlPool?.useEnsembleV2 !== 'boolean')
    errors.push('mlPool.useEnsembleV2 must be boolean')
  if (!isFiniteNumber(config.mlPool?.degradedDampening) || config.mlPool.degradedDampening < 0 || config.mlPool.degradedDampening > 1)
    errors.push('mlPool.degradedDampening must be 0-1')
  const alpha = config.alphaFramework
  const overlay = alpha?.riskOverlay
  const allocation = alpha?.allocation
  const classification = alpha?.classification
  const regimeBucketMultipliers = alpha?.regimeBucketMultipliers
  const scoring = alpha?.scoring
  const executionOverlay = alpha?.executionOverlay
  const quality = alpha?.quality
  if (!overlay) {
    errors.push('alphaFramework.riskOverlay is required')
  } else {
    if (!isFiniteNumber(overlay.volatilityExpansionRatio) || overlay.volatilityExpansionRatio < 0.5 || overlay.volatilityExpansionRatio > 5)
      errors.push('alphaFramework.riskOverlay.volatilityExpansionRatio must be 0.5-5')
    if (!isFiniteNumber(overlay.volatilityExpansionMin3d) || overlay.volatilityExpansionMin3d < 0 || overlay.volatilityExpansionMin3d > 0.30)
      errors.push('alphaFramework.riskOverlay.volatilityExpansionMin3d must be 0-0.30')
    if (!isFiniteNumber(overlay.highVolThreshold) || overlay.highVolThreshold <= 0 || overlay.highVolThreshold > 0.30)
      errors.push('alphaFramework.riskOverlay.highVolThreshold must be >0 and <=0.30')
    if (!isFiniteNumber(overlay.extremeVolThreshold) || overlay.extremeVolThreshold <= overlay.highVolThreshold || overlay.extremeVolThreshold > 0.50)
      errors.push('alphaFramework.riskOverlay.extremeVolThreshold must be > highVolThreshold and <=0.50')
    if (overlay.liquidityPoolMedianRatio !== undefined
        && (!isFiniteNumber(overlay.liquidityPoolMedianRatio) || overlay.liquidityPoolMedianRatio <= 0 || overlay.liquidityPoolMedianRatio > 10))
      errors.push('alphaFramework.riskOverlay.liquidityPoolMedianRatio must be above 0 and at most 10')
    // Retired liquidityLowVolume keeps the live validation while trading:config still stores it.
    if (overlay.liquidityLowVolume !== undefined && (!isFiniteNumber(overlay.liquidityLowVolume) || overlay.liquidityLowVolume < 0))
      errors.push('alphaFramework.riskOverlay.liquidityLowVolume must be >= 0')
    if (!isFiniteNumber(overlay.liquidityThinVolume) || overlay.liquidityThinVolume < (overlay.liquidityLowVolume ?? 0))
      errors.push('alphaFramework.riskOverlay.liquidityThinVolume must be >= liquidityLowVolume')
    if (!isFiniteNumber(overlay.skipSizingCap) || overlay.skipSizingCap < 0.05 || overlay.skipSizingCap > 1)
      errors.push('alphaFramework.riskOverlay.skipSizingCap must be 0.05-1')
    const penaltyKeys: (keyof AlphaFrameworkConfig['riskOverlay'])[] = [
      'volatilityExpansionPenalty',
      'highVolPenalty',
      'extremeVolPenalty',
      'thinLiquidityPenalty',
      'lowLiquidityPenalty',
      'extendedAboveFairValuePenalty',
      'fragileStructurePenalty',
    ]
    for (const key of penaltyKeys) {
      const value = overlay[key]
      if (!isFiniteNumber(value) || value < 0 || value > 50)
        errors.push(`alphaFramework.riskOverlay.${key} must be 0-50`)
    }
    if (!isFiniteNumber(overlay.constructiveReturnMin) || overlay.constructiveReturnMin < -0.50 || overlay.constructiveReturnMin > 0.50)
      errors.push('alphaFramework.riskOverlay.constructiveReturnMin must be -0.50-0.50')
    if (!isFiniteNumber(overlay.fragileReturnMax) || overlay.fragileReturnMax < -0.50 || overlay.fragileReturnMax > 0.50)
      errors.push('alphaFramework.riskOverlay.fragileReturnMax must be -0.50-0.50')
    if (overlay.extremeVolSkipConfidenceMin !== undefined
        && (!isFiniteNumber(overlay.extremeVolSkipConfidenceMin) || overlay.extremeVolSkipConfidenceMin < 0 || overlay.extremeVolSkipConfidenceMin > 1))
      errors.push('alphaFramework.riskOverlay.extremeVolSkipConfidenceMin must be 0-1')
    // The extreme-vol admission fields are optional: validated only when trading:config sets them.
    if (overlay.extremeVolAdmissionConfidence !== undefined
        && (!isFiniteNumber(overlay.extremeVolAdmissionConfidence) || overlay.extremeVolAdmissionConfidence <= 0.5 || overlay.extremeVolAdmissionConfidence >= 1))
      errors.push('alphaFramework.riskOverlay.extremeVolAdmissionConfidence must be above 0.5 and below 1')
    if (overlay.extremeVolAdmissionMinDays !== undefined
        && (!Number.isInteger(overlay.extremeVolAdmissionMinDays) || overlay.extremeVolAdmissionMinDays < 2 || overlay.extremeVolAdmissionMinDays > 10_000))
      errors.push('alphaFramework.riskOverlay.extremeVolAdmissionMinDays must be an integer between 2 and 10000')
    if (overlay.extremeVolAdmissionMinRows !== undefined
        && (!Number.isInteger(overlay.extremeVolAdmissionMinRows) || overlay.extremeVolAdmissionMinRows < 1 || overlay.extremeVolAdmissionMinRows > 1_000_000))
      errors.push('alphaFramework.riskOverlay.extremeVolAdmissionMinRows must be an integer between 1 and 1000000')
    if (overlay.extremeVolAdmissionEwcBandwidth !== undefined
        && (!isFiniteNumber(overlay.extremeVolAdmissionEwcBandwidth) || overlay.extremeVolAdmissionEwcBandwidth <= 0 || overlay.extremeVolAdmissionEwcBandwidth > 2))
      errors.push('alphaFramework.riskOverlay.extremeVolAdmissionEwcBandwidth must be above 0 and at most 2')
    const quantiles = overlay.extremeVolAdmissionQuantiles
    if (quantiles !== undefined && (!Array.isArray(quantiles) || quantiles.length === 0
        || !quantiles.every(q => isFiniteNumber(q) && q >= 0 && q < 1)
        || quantiles.some((q, i) => i > 0 && q <= quantiles[i - 1])))
      errors.push('alphaFramework.riskOverlay.extremeVolAdmissionQuantiles must be strictly increasing numbers in [0, 1)')
    if (!Number.isInteger(overlay.fairValueRangeLookback) || overlay.fairValueRangeLookback < 1 || overlay.fairValueRangeLookback > 60)
      errors.push('alphaFramework.riskOverlay.fairValueRangeLookback must be an integer between 1 and 60')
    if (!isFiniteNumber(overlay.fairValueAtrMultiplier) || overlay.fairValueAtrMultiplier < 0 || overlay.fairValueAtrMultiplier > 10)
      errors.push('alphaFramework.riskOverlay.fairValueAtrMultiplier must be 0-10')
    if (!isFiniteNumber(overlay.fairValueMinPct) || overlay.fairValueMinPct < 0 || overlay.fairValueMinPct > 0.50)
      errors.push('alphaFramework.riskOverlay.fairValueMinPct must be 0-0.50')
  }
  if (!allocation) {
    errors.push('alphaFramework.allocation is required')
  } else {
    if (!Number.isInteger(allocation.slateSize) || allocation.slateSize < 1 || allocation.slateSize > 30)
      errors.push('alphaFramework.allocation.slateSize must be an integer between 1 and 30')
    if (allocation.engine !== 'sparse_tangent_inverse_risk')
      errors.push('alphaFramework.allocation.engine must be sparse_tangent_inverse_risk')
    if (!Number.isInteger(allocation.buySignalCount) || allocation.buySignalCount < 1 || allocation.buySignalCount > 30)
      errors.push('alphaFramework.allocation.buySignalCount must be an integer between 1 and 30')
    if (!Number.isInteger(allocation.scoreRoundDecimals) || allocation.scoreRoundDecimals < 0 || allocation.scoreRoundDecimals > 6)
      errors.push('alphaFramework.allocation.scoreRoundDecimals must be an integer between 0 and 6')
    if (!['mean_variance_alpha_utility', 'alpha_utility_sparse', 'sparse_tangent_inverse_risk'].includes(allocation.objective))
      errors.push('alphaFramework.allocation.objective must be mean_variance_alpha_utility, alpha_utility_sparse, or sparse_tangent_inverse_risk')
    // NEW-H1f stage 1: the v2-owned copies may be absent; while present they keep their old ranges.
    for (const [key, max] of [['alphaStrength', 10], ['riskAversion', 100], ['turnoverPenalty', 1], ['l2Penalty', 1]] as const)
      if (allocation[key] !== undefined && (!isFiniteNumber(allocation[key]) || allocation[key]! < 0 || allocation[key]! > max))
        errors.push(`alphaFramework.allocation.${key} must be 0-${max}`)
    if (!Number.isInteger(allocation.utilityIterations) || allocation.utilityIterations < 40 || allocation.utilityIterations > 500)
      errors.push('alphaFramework.allocation.utilityIterations must be an integer between 40 and 500')
    const regimes: AlphaFrameworkRegime[] = ['bull', 'bear', 'volatile', 'sideways']
    const buckets: AlphaFrameworkBucket[] = [
      'trend_following',
      'mean_reversion',
      'breakout_vol_expansion',
      'defensive_accumulation',
    ]
    for (const regime of regimes) {
      const weights = allocation.weights?.[regime]
      if (!weights) {
        errors.push(`alphaFramework.allocation.weights.${regime} is required`)
        continue
      }
      let sum = 0
      for (const bucket of buckets) {
        const value = weights[bucket]
        if (!isFiniteNumber(value) || value < 0)
          errors.push(`alphaFramework.allocation.weights.${regime}.${bucket} must be a non-negative number`)
        else
          sum += value
      }
      if (sum <= 0)
        errors.push(`alphaFramework.allocation.weights.${regime} must have positive total weight`)
    }
  }
  if (!classification) {
    errors.push('alphaFramework.classification is required')
  } else {
    if (!isFiniteNumber(classification.breakoutNearHighRatio) || classification.breakoutNearHighRatio < 0.80 || classification.breakoutNearHighRatio > 1)
      errors.push('alphaFramework.classification.breakoutNearHighRatio must be 0.80-1')
    if (!isFiniteNumber(classification.breakoutReturnMin) || classification.breakoutReturnMin < -0.50 || classification.breakoutReturnMin > 0.50)
      errors.push('alphaFramework.classification.breakoutReturnMin must be -0.50-0.50')
    if (!isFiniteNumber(classification.breakoutVolumeRatioMin) || classification.breakoutVolumeRatioMin <= 0 || classification.breakoutVolumeRatioMin > 10)
      errors.push('alphaFramework.classification.breakoutVolumeRatioMin must be >0 and <=10')
    if (!isFiniteNumber(classification.breakoutForecastMin) || classification.breakoutForecastMin < -0.50 || classification.breakoutForecastMin > 0.50)
      errors.push('alphaFramework.classification.breakoutForecastMin must be -0.50-0.50')
    if (!isFiniteNumber(classification.trendReturnMin) || classification.trendReturnMin < -0.50 || classification.trendReturnMin > 0.50)
      errors.push('alphaFramework.classification.trendReturnMin must be -0.50-0.50')
    if (!isFiniteNumber(classification.trendForecastMin) || classification.trendForecastMin < -0.50 || classification.trendForecastMin > 0.50)
      errors.push('alphaFramework.classification.trendForecastMin must be -0.50-0.50')
    if (!isFiniteNumber(classification.meanReversionRsiMax) || classification.meanReversionRsiMax < 1 || classification.meanReversionRsiMax > 99)
      errors.push('alphaFramework.classification.meanReversionRsiMax must be 1-99')
    if (!isFiniteNumber(classification.meanReversionReturnMax) || classification.meanReversionReturnMax < -0.50 || classification.meanReversionReturnMax > 0.50)
      errors.push('alphaFramework.classification.meanReversionReturnMax must be -0.50-0.50')
    if (!isFiniteNumber(classification.meanReversionForecastMin) || classification.meanReversionForecastMin < -0.50 || classification.meanReversionForecastMin > 0.50)
      errors.push('alphaFramework.classification.meanReversionForecastMin must be -0.50-0.50')
  }
  if (!regimeBucketMultipliers) {
    errors.push('alphaFramework.regimeBucketMultipliers is required')
  } else {
    const regimes: AlphaFrameworkRegime[] = ['bull', 'bear', 'volatile', 'sideways']
    const buckets: AlphaFrameworkBucket[] = [
      'trend_following',
      'mean_reversion',
      'breakout_vol_expansion',
      'defensive_accumulation',
    ]
    for (const regime of regimes) {
      const multipliers = regimeBucketMultipliers[regime]
      if (!multipliers) {
        errors.push(`alphaFramework.regimeBucketMultipliers.${regime} is required`)
        continue
      }
      for (const bucket of buckets) {
        const value = multipliers[bucket]
        if (!isFiniteNumber(value) || value < 0 || value > 3)
          errors.push(`alphaFramework.regimeBucketMultipliers.${regime}.${bucket} must be 0-3`)
      }
    }
  }
  if (!scoring) {
    errors.push('alphaFramework.scoring is required')
  } else {
    const buckets: AlphaFrameworkBucket[] = [
      'trend_following',
      'mean_reversion',
      'breakout_vol_expansion',
      'defensive_accumulation',
    ]
    for (const bucket of buckets) {
      const value = scoring.bucketBonus?.[bucket]
      if (!isFiniteNumber(value) || value < 0 || value > 20)
        errors.push(`alphaFramework.scoring.bucketBonus.${bucket} must be 0-20`)
    }
    if (!isFiniteNumber(scoring.regimeWeightImpact) || scoring.regimeWeightImpact < 0 || scoring.regimeWeightImpact > 50)
      errors.push('alphaFramework.scoring.regimeWeightImpact must be 0-50')
    if (!isFiniteNumber(scoring.overlayPenaltyImpact) || scoring.overlayPenaltyImpact < 0 || scoring.overlayPenaltyImpact > 5)
      errors.push('alphaFramework.scoring.overlayPenaltyImpact must be 0-5')
    if (!isFiniteNumber(scoring.scoreMin) || !isFiniteNumber(scoring.scoreMax) || scoring.scoreMin > scoring.scoreMax)
      errors.push('alphaFramework.scoring.scoreMin must be <= scoreMax')
    if (!isFiniteNumber(scoring.confidenceMin) || !isFiniteNumber(scoring.confidenceMax) || scoring.confidenceMin > scoring.confidenceMax)
      errors.push('alphaFramework.scoring.confidenceMin must be <= confidenceMax')
    if (!isFiniteNumber(scoring.marketHeatImpact) || scoring.marketHeatImpact < 0 || scoring.marketHeatImpact > 20)
      errors.push('alphaFramework.scoring.marketHeatImpact must be 0-20')
    if (!isFiniteNumber(scoring.marketHeatExpectedReturnMax) || scoring.marketHeatExpectedReturnMax < 0 || scoring.marketHeatExpectedReturnMax > 0.10)
      errors.push('alphaFramework.scoring.marketHeatExpectedReturnMax must be 0-0.10')
    if (!isFiniteNumber(scoring.marketHeatExpectedReturnMinScore) || scoring.marketHeatExpectedReturnMinScore < 0 || scoring.marketHeatExpectedReturnMinScore > 1)
      errors.push('alphaFramework.scoring.marketHeatExpectedReturnMinScore must be 0-1')
  }
  if (!executionOverlay) {
    errors.push('alphaFramework.executionOverlay is required')
  } else {
    if (!isFiniteNumber(executionOverlay.sizingMin) || !isFiniteNumber(executionOverlay.sizingMax) || executionOverlay.sizingMin < 0 || executionOverlay.sizingMin > executionOverlay.sizingMax || executionOverlay.sizingMax > 3)
      errors.push('alphaFramework.executionOverlay.sizingMin/sizingMax must be 0-3 and min<=max')
    const multiplierKeys: (keyof AlphaFrameworkConfig['executionOverlay'])[] = [
      'highVolSizingMultiplier',
      'extremeVolSizingMultiplier',
      'thinLiquiditySizingMultiplier',
      'lowLiquiditySizingMultiplier',
      'highVolStopMultiplier',
      'extremeVolStopMultiplier',
      'meanReversionStopMultiplier',
      'bullTrendTargetMultiplier',
      'nonBullTrendTargetMultiplier',
      'defensiveRiskTargetMultiplier',
    ]
    for (const key of multiplierKeys) {
      const value = executionOverlay[key]
      if (!isFiniteNumber(value) || value <= 0 || value > 5)
        errors.push(`alphaFramework.executionOverlay.${key} must be >0 and <=5`)
    }
  }
  if (!quality) {
    errors.push('alphaFramework.quality is required')
  } else {
    if (!Number.isInteger(quality.outcomeLimit) || quality.outcomeLimit < 100 || quality.outcomeLimit > 5000)
      errors.push('alphaFramework.quality.outcomeLimit must be an integer between 100 and 5000')
    if (!Number.isInteger(quality.minSamples) || quality.minSamples < 1 || quality.minSamples > 1000)
      errors.push('alphaFramework.quality.minSamples must be an integer between 1 and 1000')
    if (!Number.isInteger(quality.minRegimeSamples) || quality.minRegimeSamples < 1 || quality.minRegimeSamples > 500)
      errors.push('alphaFramework.quality.minRegimeSamples must be an integer between 1 and 500')
    if (!Number.isInteger(quality.minBucketSamples) || quality.minBucketSamples < 1 || quality.minBucketSamples > 500)
      errors.push('alphaFramework.quality.minBucketSamples must be an integer between 1 and 500')
    if (!Number.isInteger(quality.posteriorFullConfidenceSamples) || quality.posteriorFullConfidenceSamples < 1 || quality.posteriorFullConfidenceSamples > 1000)
      errors.push('alphaFramework.quality.posteriorFullConfidenceSamples must be an integer between 1 and 1000')
    if (!Number.isInteger(quality.posteriorWeightImpactBps) || quality.posteriorWeightImpactBps < 0 || quality.posteriorWeightImpactBps > 10000)
      errors.push('alphaFramework.quality.posteriorWeightImpactBps must be an integer between 0 and 10000')
    if (!Number.isInteger(quality.minBucketWeightBps) || quality.minBucketWeightBps < 0 || quality.minBucketWeightBps > 2500)
      errors.push('alphaFramework.quality.minBucketWeightBps must be an integer between 0 and 2500')
    if (!Number.isInteger(quality.returnPctPerRBps) || quality.returnPctPerRBps < 1 || quality.returnPctPerRBps > 10000)
      errors.push('alphaFramework.quality.returnPctPerRBps must be an integer between 1 and 10000')
    if (!Number.isInteger(quality.directionCorrectFallbackRBps) || quality.directionCorrectFallbackRBps < 0 || quality.directionCorrectFallbackRBps > 10000)
      errors.push('alphaFramework.quality.directionCorrectFallbackRBps must be an integer between 0 and 10000')
    if (
      Number.isInteger(quality.minSamples) &&
      Number.isInteger(quality.minBucketSamples) &&
      quality.minBucketSamples > quality.minSamples
    )
      errors.push('alphaFramework.quality.minBucketSamples must be <= minSamples')
    if (
      Number.isInteger(quality.minSamples) &&
      Number.isInteger(quality.minRegimeSamples) &&
      quality.minRegimeSamples > quality.minSamples
    )
      errors.push('alphaFramework.quality.minRegimeSamples must be <= minSamples')
  }
  // HL1-4#a: data-quality threshold, not an alpha parameter (outside the Optuna search space).
  const delistingMax = config.screener?.delistingMonitorMaxRecentSessions
  if (delistingMax != null && (!Number.isInteger(delistingMax) || delistingMax < 0))
    errors.push('screener.delistingMonitorMaxRecentSessions must be an integer >= 0')
  return errors
}
