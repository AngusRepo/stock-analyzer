export interface CanonicalTradeLifecycle {
  version: 'canonical_trade_lifecycle_v1'
  tradeDate: string
  symbol: string
  owners: {
    context: 'market_regime_alpha_context_v1'
    entry: 'ohlcv_pre_trade_plan_v1' | 'or15_vwap_v1'
    exit: 'paper_sltp_atr_trailing_v1'
    fallbackExit: 'paper_sltp_atr_trailing_v1'
  }
  context: {
    marketRiskLevel: string | null
    marketRiskScore: number | null
    regime: string | null
    sizingMode: string | null
    targetExposure: number | null
    allocationAction: string | null
    allocationReason: string | null
  }
  entry: {
    entryPrice: number
    stopLoss: number | null
    chaseCeiling: number | null
    source: 'pre_trade_plan' | 'or15_vwap_entry'
    or15: { signalMs: number; orHigh: number; orLow: number; vwap: number } | null
    s12: null
  }
  exit: {
    initialStop: number
    trailingStop: number
    tp1: number
    tp2: number
    atr14: number
    stopMultiplier: number
    tpMultiplier: number
    tp2Multiplier: number
    tp1Source: 'sltp_atr_default' | 'or15_selection_plan_v1'
    tp2Source: 'sltp_atr_default' | 'or15_selection_plan_v1'
    fusionPolicy: null
    anchors: {
      atrTp1: number | null
      atrTp2: number | null
      mlTp1: number | null
      mlTp2: number | null
    }
    protectiveFloorPolicy: {
      breakEvenActivationPct: number
      breakEvenBufferPct: number
      tp1TouchProfitLockPct: number
      mfeProfitLock3Pct: number
      mfeProfitLock6Pct: number
    }
    fallbackOwner: 'paper_sltp_atr_trailing_v1'
  }
}

function finiteNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function positiveNumber(value: unknown): number | null {
  const n = finiteNumber(value)
  return n != null && n > 0 ? n : null
}

export function buildCanonicalTradeLifecycle(input: {
  tradeDate: string
  symbol: string
  marketRiskLevel: string | null
  marketRiskScore: number | null
  regime: string | null
  sizingMode: string | null
  targetExposure: number | null
  allocationAction: string | null
  allocationReason: string | null
  entryPrice: number
  stopLoss: number | null
  chaseCeiling: number | null
  or15Entry?: { signalMs: number; orHigh: number; orLow: number; vwap: number } | null
  initialStop: number
  trailingStop: number
  tp1: number
  tp2: number
  atr14: number
  stopMultiplier: number
  tpMultiplier: number
  tp2Multiplier: number
  atrTp1?: number | null
  atrTp2?: number | null
  mlTp1?: number | null
  mlTp2?: number | null
  protectiveFloorPolicy: CanonicalTradeLifecycle['exit']['protectiveFloorPolicy']
}): CanonicalTradeLifecycle {
  return {
    version: 'canonical_trade_lifecycle_v1',
    tradeDate: input.tradeDate,
    symbol: input.symbol,
    owners: {
      context: 'market_regime_alpha_context_v1',
      entry: input.or15Entry ? 'or15_vwap_v1' : 'ohlcv_pre_trade_plan_v1',
      exit: 'paper_sltp_atr_trailing_v1',
      fallbackExit: 'paper_sltp_atr_trailing_v1',
    },
    context: {
      marketRiskLevel: input.marketRiskLevel,
      marketRiskScore: input.marketRiskScore,
      regime: input.regime,
      sizingMode: input.sizingMode,
      targetExposure: finiteNumber(input.targetExposure),
      allocationAction: input.allocationAction,
      allocationReason: input.allocationReason,
    },
    entry: {
      entryPrice: input.entryPrice,
      stopLoss: input.stopLoss,
      chaseCeiling: input.chaseCeiling,
      source: input.or15Entry ? 'or15_vwap_entry' : 'pre_trade_plan',
      or15: input.or15Entry ?? null,
      s12: null,
    },
    exit: {
      initialStop: input.initialStop,
      trailingStop: input.trailingStop,
      tp1: input.tp1,
      tp2: input.tp2,
      atr14: input.atr14,
      stopMultiplier: input.stopMultiplier,
      tpMultiplier: input.tpMultiplier,
      tp2Multiplier: input.tp2Multiplier,
      tp1Source: input.or15Entry ? 'or15_selection_plan_v1' : 'sltp_atr_default',
      tp2Source: input.or15Entry ? 'or15_selection_plan_v1' : 'sltp_atr_default',
      fusionPolicy: null,
      anchors: {
        atrTp1: positiveNumber(input.atrTp1),
        atrTp2: positiveNumber(input.atrTp2),
        mlTp1: positiveNumber(input.mlTp1),
        mlTp2: positiveNumber(input.mlTp2),
      },
      protectiveFloorPolicy: input.protectiveFloorPolicy,
      fallbackOwner: 'paper_sltp_atr_trailing_v1',
    },
  }
}

export function serializeCanonicalTradeLifecycle(lifecycle: CanonicalTradeLifecycle): string {
  return JSON.stringify(lifecycle)
}

/** Price-coordinate change only. Never rescale returns, confidence, quantities,
 * risk multipliers, dates or immutable original order notes. */
export function adjustCanonicalCorporatePriceBasis(raw: unknown, factor: number, actionIds: string[], effectiveDate?: string): string | null {
  if (raw == null || raw === '') return null
  if (!Number.isFinite(factor) || factor <= 0 || !actionIds.length) throw new Error('corporate_price_basis_invalid')
  const value = typeof raw === 'string' ? JSON.parse(raw) : JSON.parse(JSON.stringify(raw))
  if (value?.version !== 'canonical_trade_lifecycle_v1') throw new Error('corporate_lifecycle_version_unknown')
  const old = value.corporatePriceBasis ?? { factor: 1, actionIds: [] }
  if (!Number.isFinite(old.factor) || old.factor <= 0 || !Array.isArray(old.actionIds)
    || actionIds.some(id => old.actionIds.includes(id))) throw new Error('corporate_price_basis_repeated_or_invalid')
  const scale = (object: Record<string, any> | null | undefined, fields: string[]) => {
    if (!object) return
    for (const key of fields) {
      const price = object[key]
      if (price == null) continue
      if (typeof price !== 'number' || !Number.isFinite(price) || price < 0) throw new Error('corporate_lifecycle_price_invalid:' + key)
      object[key] = price * factor
    }
  }
  if(value.swing && effectiveDate) value.swing.priceAdjustments=[...(value.swing.priceAdjustments??[]),{effectiveDate,factor}]
  scale(value.swing, ['entryPrice','entryOrLow'])
  scale(value.entry?.or15, ['orHigh','orLow','vwap'])
  scale(value.entry, ['entryPrice', 'stopLoss', 'chaseCeiling'])
  const s12 = value.entry?.s12
  scale(s12, ['demandZoneLow', 'demandZoneHigh', 'supplyZoneLow', 'supplyZoneHigh', 'structureStop'])
  scale(s12?.quality?.vwapContext, ['session', 'h1', 'h4', 'session60', 'daily', 'anchoredDay', 'anchoredWeek',
    'anchoredMonth', 'anchoredQuarter', 'anchoredYear', 'rolling7d', 'rolling30d', 'rolling90d', 'rolling365d',
    'previousDay', 'previousWeek', 'previousMonth', 'nearestAbove', 'nearestBelow', 'initialBalanceHigh', 'initialBalanceLow'])
  scale(s12?.exitPlan, ['tp1', 'mainExit', 'tp3', 'tp4', 'manualTp', 'trailingInitial'])
  scale(value.exit, ['initialStop', 'trailingStop', 'tp1', 'tp2', 'atr14'])
  scale(value.exit?.anchors, ['atrTp1', 'atrTp2', 'mlTp1', 'mlTp2'])
  value.corporatePriceBasis = { factor: old.factor * factor, actionIds: [...old.actionIds, ...actionIds] }
  return JSON.stringify(value)
}
