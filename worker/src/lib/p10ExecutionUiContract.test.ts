import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const uiHelper = readFileSync('../frontend/src/lib/pendingBuyExecutionUi.ts', 'utf8')
const botDashboard = readFileSync('../frontend/src/pages/BotDashboard.tsx', 'utf8')
// 待買候選（推薦候選）在 batch3 改成模擬交易室：BotDashboard 組資料、simroomModel 算每列、SimRoom 畫列與明細。
// 待買相關的契約改為檢查這三個檔案，保護的行為不變。
const simroomModel = readFileSync('../frontend/src/lib/simroomModel.ts', 'utf8')
const simroom = readFileSync('../frontend/src/components/simroom/SimRoom.tsx', 'utf8')
const obsPage = readFileSync('../frontend/src/pages/ObservabilityPage.tsx', 'utf8')
const paperRoutes = readFileSync('src/routes/paper.ts', 'utf8')
const code = (source: string) => source.replace(/^\s*\/\/.*$/gm, '')

for (const status of [
  'pending',
  'checked_waiting',
  'submitted',
  'requoted',
  'partially_filled',
  'stale_quote',
  'quote_unavailable',
  'filled',
  'skipped',
  'cancelled',
  'expired',
  'rejected',
]) {
  assert(uiHelper.includes(`${status}:`), `frontend execution UI helper must label ${status}`)
}

assert(
  uiHelper.includes('formatPartialFillRemaining'),
  'frontend must expose a partial-fill remaining formatter',
)
assert(
  uiHelper.includes('formatExecutionStatusBadge'),
  'frontend must expose a human-readable execution status formatter',
)
assert(
  uiHelper.includes('formatPendingBuyExecutionBadge'),
  'frontend must expose an item-aware pending-buy execution formatter',
)
assert(
  uiHelper.includes('盤中已檢查，等待條件'),
  'frontend must distinguish checked-but-waiting pending buys from never-checked pending buys',
)
// S12 retired (Wei 12/2): no S12 trace, holding-defense, takeover or SMCVWAP copy remains in the execution UI.
assert(
  !/S12|SMCVWAP|formatS12|接手角色/.test(code(uiHelper)),
  'frontend execution UI must not carry retired S12 trace or holding-defense labels',
)
assert(
  uiHelper.includes('formatCanonicalTradeLifecycleBadge') && uiHelper.includes("return OWNER_LABELS[owner] ?? '其他規則'"),
  'frontend must expose canonical trade lifecycle labels; retired or unknown owners show generic copy, never the code',
)
assert(
  botDashboard.includes('<SimRoom') && botDashboard.includes('buildSimRow(b,') &&
    simroomModel.includes('executionBadge: formatPendingBuyExecutionBadge(item ?? {})') &&
    simroom.includes('const executionBadge = row.executionBadge') &&
    simroom.includes('執行狀態：{executionBadge.label}'),
  'Bot dashboard must use item-aware execution status labels',
)
assert(
  // 交易門檻：每列的卡住原因（第一個未通過的關卡＋中文原因；11/26 起原碼不進 title），沒有原因時用 trade.gateReason。
  simroomModel.includes(': trade.gateReason ?? (allocatorAction') &&
    simroom.includes('{row.blockerText}') && !simroom.includes('title={row.reasonCode') &&
    // 配置器與五檔是同一張條件表裡的兩格（最近檢查值，送單時重查）。
    simroomModel.includes("key === 'allocation' && preview?.allocator") &&
    // 配置器結論：沒有擋單原因時寫「L4 配置可買，等待進場條件」；配置格也寫可買／可加碼。
    simroomModel.includes("allocatorAction === 'buy' || allocatorAction === 'add' ? 'L4 配置可買，等待進場條件'") &&
    simroomModel.includes('allocatorActionLabel(preview.allocator.action)') &&
    // l5Status 中文轉換：pass→L5 報價通過、其餘→未通過／缺五檔；原碼不進畫面也不進 title（11/26 起）。
    simroomModel.includes('l5StatusLabel(preview.allocator.l5_status)') &&
    simroomModel.includes("if (key === 'pass') return 'L5 報價通過'") &&
    simroomModel.includes("return 'L5 報價未通過'") &&
    !simroom.includes('title={c.raw}') &&
    // S12 退役（12/2）：即時卡只剩 OR15 一個 owner，不再有 S12 結構狀態列與 S12 進場價。
    !/S12|s12|owner/.test(code(simroomModel)) &&
    !/S12|s12Text|row\.owner/.test(simroom),
  'Bot dashboard pending-buy cards must show one readable OR15 real-time gate card without the retired S12 owner branch',
)
assert(
  !/S12|s12_holding_defense|s12_near_pressure|Fusion TP1/.test(botDashboard),
  'Bot dashboard holdings table must not surface retired S12 holding analysis, S12 targets or near pressure',
)
assert(
  botDashboard.includes('formatCanonicalTradeLifecycleBadge') && botDashboard.includes('p.canonical_trade_lifecycle'),
  'Bot dashboard holdings table must surface canonical lifecycle owner status',
)
assert(
  uiHelper.includes('formatPositionRiskPlan') &&
    uiHelper.includes("? 'paper SLTP'") &&
    !/primaryS12|s12_holding_defense|s12_near_pressure|tw_equity_exit_fusion_v2|exitPlanPrice|position_stop_trailing/.test(code(uiHelper)) &&
    botDashboard.includes('const riskContractBadge = lifecycleBadge') &&
    botDashboard.includes('止損 / 停利 contract：{riskContractBadge.label}'),
  'Bot dashboard holdings table must align stop/take-profit UI with the risk-plan formatter and no longer read S12 holding plans',
)
assert(
  !uiHelper.includes('ATR trailing 備援') && !uiHelper.includes('paper SLTP 備援'),
  'holding risk-plan UI must not surface fallback ATR/SLTP as primary display copy',
)
assert(
  simroomModel.includes('partialRemaining: formatPartialFillRemaining(item?.watch_points)') &&
    simroom.includes('{row.partialRemaining ??'),
  'Bot dashboard must surface partial-fill remaining shares',
)
assert(
  !botDashboard.includes('execution: {b.execution_status') && !simroom.includes('execution: {'),
  'Bot dashboard must not render raw execution status labels',
)
assert(
  !/s12_holding_defense|legacyS12Symbols|s12_near_pressure|listApprovedS12TwCalibrationArtifacts|resolveTwEquityExitFusionV2|tp_fusion_/.test(paperRoutes),
  'paper positions API must not read or expose retired S12 holding-defense, calibration or Exit Fusion V2 fields',
)
assert(
  paperRoutes.includes('canonical_trade_lifecycle') &&
    paperRoutes.includes('trade_lifecycle_json') &&
    paperRoutes.includes('paper_orders'),
  'paper positions API must expose canonical lifecycle from position row first and latest buy order note fallback',
)
assert(
  // Swing positions carry no TP; non-swing holdings show only their own position TP (no Fusion runner override).
  paperRoutes.includes('const tp1Price = swing ? null : finiteNumber(pos.tp1_price)') &&
    paperRoutes.includes('const tp2Price = swing ? null : finiteNumber(pos.tp2_price)'),
  'paper positions API must report the position TP without the retired Exit Fusion V2 override',
)
// HC-O1 (12/07): the OBS copy of these states was a dead constant; the execution UI helper is where they are labelled.
assert(
  uiHelper.includes('checked_waiting') && uiHelper.includes('quote_unavailable') && uiHelper.includes('partially_filled'),
  'execution UI must recognize P10 execution realism states',
)
