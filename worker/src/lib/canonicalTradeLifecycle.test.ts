import { buildCanonicalTradeLifecycle } from './canonicalTradeLifecycle'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const protectiveFloorPolicy = {
  breakEvenActivationPct: 0,
  breakEvenBufferPct: 0,
  tp1TouchProfitLockPct: 0,
  mfeProfitLock3Pct: 0.03,
  mfeProfitLock6Pct: 0.08,
}

const planLifecycle = buildCanonicalTradeLifecycle({
  tradeDate: '2026-07-08',
  symbol: '1785',
  marketRiskLevel: 'low',
  marketRiskScore: 0.2,
  regime: 'volatile',
  sizingMode: 'risk_parity',
  targetExposure: 0.92,
  allocationAction: 'buy',
  allocationReason: 'allocator_open_slot',
  entryPrice: 141.5,
  stopLoss: 123,
  chaseCeiling: null,
  initialStop: 117.75,
  trailingStop: 117.75,
  tp1: 175.4625,
  tp2: 209.425,
  atr14: 9.5,
  stopMultiplier: 2.5,
  tpMultiplier: 3.575,
  tp2Multiplier: 2,
  atrTp1: 175.4625,
  atrTp2: 209.425,
  mlTp1: 186.43,
  mlTp2: 203.53,
  protectiveFloorPolicy,
})
assert(planLifecycle.owners.entry === 'ohlcv_pre_trade_plan_v1', 'a pre-trade-plan fill keeps the OHLCV plan as entry owner')
assert(planLifecycle.owners.exit === 'paper_sltp_atr_trailing_v1', 'a pre-trade-plan fill keeps paper SLTP exit ownership')
assert(planLifecycle.owners.fallbackExit === 'paper_sltp_atr_trailing_v1', 'ATR trailing must remain explicit fallback owner')
assert(planLifecycle.exit.initialStop === 117.75, 'the lifecycle must preserve the executable paper SLTP stop')
assert(planLifecycle.exit.anchors.atrTp1 === 175.4625 && planLifecycle.exit.anchors.mlTp1 === 186.43, 'the lifecycle must preserve ATR and ML anchors')
assert(planLifecycle.exit.fallbackOwner === 'paper_sltp_atr_trailing_v1', 'exit block must expose fallback owner')
// Retired S12 fields stay in the stored JSON as null so new lifecycles keep the existing byte layout.
assert(planLifecycle.entry.s12 === null && planLifecycle.exit.fusionPolicy === null, 'retired S12 / fusion fields are written as null')
assert(JSON.stringify(Object.keys(planLifecycle.entry)) === JSON.stringify(['entryPrice', 'stopLoss', 'chaseCeiling', 'source', 'or15', 's12']),
  'entry key order is unchanged')

const or15Lifecycle = buildCanonicalTradeLifecycle({
  tradeDate: '2026-08-03',
  symbol: '1605',
  marketRiskLevel: 'low',
  marketRiskScore: 0.2,
  regime: 'bull',
  sizingMode: 'risk_parity',
  targetExposure: 0.5,
  allocationAction: 'add',
  allocationReason: 'test',
  entryPrice: 102,
  stopLoss: 99,
  chaseCeiling: null,
  or15Entry: { signalMs: Date.parse('2026-08-03T09:17:00+08:00'), orHigh: 101, orLow: 99, vwap: 100.5 },
  initialStop: 99,
  trailingStop: 99,
  tp1: 106,
  tp2: 110,
  atr14: 2,
  stopMultiplier: 1.5,
  tpMultiplier: 2,
  tp2Multiplier: 2,
  protectiveFloorPolicy,
})
assert(or15Lifecycle.owners.entry === 'or15_vwap_v1', 'A fill must name A as its entry owner')
assert(or15Lifecycle.owners.exit === 'paper_sltp_atr_trailing_v1', 'A fill must use the existing Paper exit owner')
assert(or15Lifecycle.exit.initialStop === 99 && or15Lifecycle.entry.or15?.orLow === 99, 'A fill must persist the ORL initial stop')
