import { knownOr15Reason } from './pendingBuyTradePreview'

/**
 * 交易紀錄的備註（paper_orders.note）與待買／盤後未買原因 → 一句中文；原始字串只放 title，不上畫面。
 * 出場與進場分兩張表：同一個字（例如 target）在兩邊意思不同，混用會把 L4 目標鎖定翻成「停利出場」。
 */
export type OrderReasonView = { text: string; raw: string }

// Worker paperExitAttribution.exitCategory() 的分類（新版 sell note 一定有 exit_category）。
const EXIT_CATEGORY_LABEL: Record<string, string> = {
  take_profit: '停利出場',
  hard_stop: '停損出場',
  structural_stop: '結構停損出場',
  portfolio_derisk: '組合風控減碼',
  model_rotation: 'L4 目標權重調整',
  time_stop: '持有到期出場',
  forced_close: '收盤前強制平倉',
}

// 舊版 note 沒有 exit_category，只有 reason 字串：先剝掉 [Intraday]／[L4Target] 前綴與 (mkt=…) 註記再對照。
// 只認 Worker 實際會寫的字樣（paperExitPolicy、paperSwingLifecycle；7 月前舊出場的 tp1／tp2 也歸停利）。
const EXIT_REASON_PATTERNS: Array<[RegExp, string]> = [
  [/(^|_)tp[12](\b|_|$)|take[ _]?profit/i, '停利出場'],
  [/trailing[ _]?stop|trail_stop|atr_trail/i, '移動停損出場'],
  [/^initstop|初始停損/i, '初始停損出場'],
  [/^hard[ _]stop|swing_hard_stop/i, '停損出場'],
  [/swing_daily_orl|structural_stop/i, '結構停損出場'],
  [/ehat_decay/i, '預期報酬衰退出場'],
  [/^time[ _]stop|swing_20_sessions|max_hold/i, '持有到期出場'],
  [/^ml[ _]sell$/i, '模型賣出訊號'],
  [/force[ _]close|forced_close/i, '收盤前強制平倉'],
]

const RISK_LEVEL_ZH: Record<string, string> = { red: '紅燈', orange: '橘燈', yellow: '黃燈', black: '黑燈', green: '綠燈', p9: 'P9' }

/** 剝掉 Worker 加的 [xxx] 前綴與「(mkt=…, -1 tick fill)」成交註記，留下主因代碼。 */
export function stripReasonDecoration(raw: string): string {
  return raw.replace(/^(\[[^\]]*\]\s*)+/, '').replace(/\s*\(mkt[ =][^)]*\)\s*$/i, '').trim()
}

function leadingTags(raw: string): string[] {
  const head = raw.match(/^(\[[^\]]*\]\s*)+/)?.[0] ?? ''
  return [...head.matchAll(/\[([^\]]*)\]/g)].map((m) => m[1].trim())
}

export function humanExitReason(code: unknown, fallback: string): string {
  if (typeof code !== 'string' || !code.trim()) return fallback
  const raw = code.trim()
  const tags = leadingTags(raw)
  const core = stripReasonDecoration(raw)
  if (tags.some((tag) => /^L4Target$/i.test(tag))) return 'L4 目標權重調整'
  if (tags.some((tag) => /^PortfolioRisk$/i.test(tag))) {
    const level = RISK_LEVEL_ZH[String(core.match(/^([a-z0-9]+)/i)?.[1] ?? '').toLowerCase()]
    return level ? `組合風控減碼（市場風險${level}）` : '組合風控減碼'
  }
  // 主因優先；主因認不得時才看前綴（例如 [13:24 daytrade force close]）。
  for (const text of [core, ...tags]) {
    for (const [pattern, label] of EXIT_REASON_PATTERNS) if (pattern.test(text)) return label
  }
  return fallback
}

// 待買列／盤後未買原因：先用盤中進場說明（knownOr15Reason），再用這張表。
const ENTRY_REASON_LABEL: Record<string, string> = {
  l4_target_locked: 'L4 目標鎖定，不再加碼',
  l4_target_met_or_cash_reserved: '已達 L4 目標或保留現金',
  l4_target_zeroed_by_daily_review: '當日風控覆核將目標改為 0%',
  l4_target_missing: '缺 L4 目標權重',
  l4_target_reconciliation: 'L4 目標與持倉對帳中',
  l4_target_remaining: 'L4 目標尚有剩餘股數',
  l4_target_capped: 'L4 目標受預算或上限限制，進場完成',
  l4_sparse_weight: 'L4 權重過小，不進場',
  l4_distribution_execution_plan_expired: 'L4 執行計畫已過期',
  l4_distribution_execution_plan_not_found: '找不到 L4 執行計畫',
  l4_distribution_execution_head_changed: 'L4 計畫版本已更新，舊計畫不執行',
  l4_distribution_pending_plan_missing: '缺 L4 待執行計畫',
  l4_board_lot_book_not_ready: '整股委託簿未就緒',
  l4_odd_lot_book_not_ready: '零股委託簿未就緒',
  l4_entry_fill_outside_original_authorization: '可成交價超出原授權範圍',
  regime_gate_closed: '盤勢閘門關閉，不進場',
  swing_entry_window_closed: '今日進場時段已結束',
  swing_entry_window_not_open: '進場時段尚未開始',
  swing_next_bar_submission_missed: '訊號後未趕上送單時窗',
  swing_plan_not_authorized: '計畫未授權進場',
  swing_existing_position_or_daily_fill: '已持有或今日已成交',
  daily_plan_existing_position: '已持有，不重複進場',
  paper_outside_continuous_session: '非盤中連續交易時段',
  // 以下對照 Worker paperEntryTasks／l4PortfolioPlan／preTradeExecutionPolicy 實際寫入的擋單原因。
  // l4TargetExecutionDecision：hardVeto = 進場風控否決或五檔品質未通過。
  l4_hard_risk_veto: '進場風控或五檔品質未通過，L4 不進場',
  // 同產業持股數已達 riskCfg.position.maxPerSector。
  position_sector_cap: '同產業持股已達上限',
  // assessPositionCorrelation：與現有持股相關性過高。
  position_correlation_cap: '與現有持股相關性過高',
  // 相關持股目標為 0 且賣單綁定本檔：等待對方賣出後下一輪再試，不永久否決。
  position_correlation_waiting_exit: '等待相關持股賣出後進場',
  // 舊版當日覆核紀錄（Card #916 之前未細分原因碼與對象）。
  execution_hard_risk_veto: '當日進場風控否決',
  in_plan_backfill_out: '盤中逾時未觸發，額度改配給備援標的',
  in_plan_backfill_in: '盤中由未觸發標的移轉額度補進',
  // validateOrder（canonical 下單風控）未核准。
  paper_order_risk_blocked: '下單風控驗證未通過',
  quote_unavailable: '報價暫不可用',
  authoritative_market_data_unavailable: '盤中行情暫不可用',
  execution_book_unavailable: '委託簿暫不可用',
  // preTradeExecutionPolicy DEFER：`stale_quote:<age>`，等新報價再查。
  stale_quote: '報價過期，等待新報價',
  untrusted_quote_source: '報價來源未受信任，等待券商報價',
  broker_quote_required: '需要券商即時報價',
  // loadTradingRestrictionBuckets 的 hardBlockedSymbols（處置、下市等官方交易限制）。
  restricted_execution_gate: '官方交易限制（處置、下市等），不進場',
  max_daily_buy_orders_reached: '今日買單數已達上限',
  // 組合層級閘門（paperEntryTasks 對全部待買各寫一筆 paper_order blocked，然後停止本輪新倉）。
  holding_risk_evidence_unavailable: '持倉風險資料不全，暫停新倉',
  // circuit breaker cb.halt。
  portfolio_risk_halt: '組合熔斷，暫停新倉',
  // checkP8DailyPnl：當日虧損達上限；基準淨值缺失時 fail-closed 為 p8_fail_closed。
  p8_daily_loss: '當日虧損達上限，暫停新倉',
  p8_fail_closed: '前一日淨值基準缺失，暫停新倉',
  // checkP9IntradayDrawdown：盤中回撤達上限；無法評估時為 p9_state_unavailable。
  p9_intraday_drawdown_halt: '盤中回撤達上限，暫停新倉',
  p9_state_unavailable: '盤中回撤無法評估，暫停新倉',
  // 持股既無即時報價也無前一交易日收盤，淨值未知，不依它配置新倉。
  intraday_nav_marks_missing: '持股缺報價、淨值無法估算，暫停新倉',
  // 卡 #208：確定停牌持股不買不賣，每個交易日留一筆「停牌、未送單」事件。
  halted_holding_no_order: '停牌、未送單',
  // finlabL5MarketData 五檔品質。
  l5_depth_incomplete: '五檔深度不足',
  missing_l5_quote: '缺五檔報價',
  stale_l5_quote: '五檔報價過期',
  wide_l5_spread: '五檔價差過大',
  thin_top_ask: '賣一掛量不足',
  weak_l5_imbalance: '五檔買盤偏弱',
  execution_book_stale_or_incomplete: '五檔報價過期或資料不完整',
  non_shioaji_source: '非券商即時五檔來源',
  normalize_failed: '五檔報價格式異常',
  // 自動換股：替代標的沒有券商報價或掛價不可成交。
  auto_swap_replacement_not_executable: '換股標的目前無法成交',
  // 盤後未買與進場檢查補充原因碼（不露出英文代碼）。
  swing_beta_unavailable: '缺個股 β 值，無法計算相對強度',
  swing_entry_config_invalid: '進場設定值異常，暫停檢查',
  swing_invalid_time: '交易時間異常，無法檢查',
  swing_saved_signal: '已保存突破訊號，等待送單檢查',
  rod_cancelled: '收盤前取消未成交委託',
  cash_limit: '可用現金不足',
  allocator_no_plan: '資金配置沒有可用方案',
  allocator_full_requires_replacement: '持倉已滿，需要先替換',
  allocator_replace_requires_sell_first: '替換買入需要先賣出',
  allocator_budget_below_min: '配置金額低於最低交易金額',
  missing_executable_l1: '缺少可成交一檔報價',
  market_risk_halt: '市場風險停新買',
  account_risk_halt: '帳戶風控停新買',
  p1_mdd_halt: '回撤達上限，帳戶風控停新買',
  p5_stop_cooldown: '停損冷卻中，暫停新買',
  stop_day_freeze: '當日停損凍結，暫停新買',
  cooldown_active: '出場冷卻中，暫停新買',
  deadline_not_second_waiting: '未進入二次突破等待狀態',
  deadline_window_not_open: '截止補進時窗尚未開始',
  deadline_window_closed: '截止補進時窗已結束',
  deadline_ineligible_status: '不符合截止補進條件',
  risk_kill_switch_active: '系統總開關已啟動，暫停新倉',
  l4_original_entry_price_or_deadline: '超出 L4 原授權價格或進場期限',
  paper_order_risk_adjustment_below_lot: '風控調降後股數低於最低交易單位',
  or15_limit_above_structure_max_buy: '委託價超過結構追價上限',
  or15_depth_fill_above_structure_max_buy: '委託簿可成交價超過結構追價上限',
  or15_depth_fill_below_structural_stop: '委託簿可成交價低於結構停損',
  or15_fill_below_structural_stop: '可成交價低於結構停損',
  or15_insufficient_net_reward_risk: '淨風報比不足，不進場',
  or15_fill_below_breakout_or_vwap: '可成交價低於突破價或均價',
  authoritative_lot_book_mismatch: '整股／零股委託簿與報價不一致',
  execution_shadow_guard_blocked: '執行保護閘門擋下，不進場',
  limit_up_chase: '已達漲停，不追價',
  risk_requote_exhausted: '市場風險重報價次數已用盡，今日不買',
  l4_in_plan_backfilled: '盤中逾時未觸發，額度改配給備援標的',
  duplicate: '重複買單意圖，略過',
  paper_order_intents_missing: '缺少委託意圖紀錄，無法送單',
  daily_plan_no_original_remainder: '原計畫無剩餘可買股數',
}

export const ENTRY_REASON_CODES: readonly string[] = Object.keys(ENTRY_REASON_LABEL)

export function humanEntryReason(code: unknown, fallback: string): string {
  if (typeof code !== 'string' || !code.trim()) return fallback
  const core = stripReasonDecoration(code.trim())
  // `stale_quote:95s`、`limit_up_chase-10.0%;limit=110`、`risk_requote_exhausted-red` 這類
  // 「代碼:細節」或經 formatExecutionStatusEvent 轉成 `-`／`;` 的字串，切出主代碼再對照。
  const head = core.split(/[:;-]/)[0]
  return knownOr15Reason(core) ?? knownOr15Reason(head) ?? ENTRY_REASON_LABEL[core] ?? ENTRY_REASON_LABEL[head] ?? fallback
}

/** 將當日覆核原因碼（含對象與相關性等細節，如 `position_correlation_cap:2412:0.7033`）轉為中文句；舊紀錄照舊可讀。 */
export function formatDailyReviewReason(code: unknown, fallback = '當日覆核調整'): string {
  if (typeof code !== 'string' || !code.trim()) return fallback
  const core = stripReasonDecoration(code.trim())
  const parts = core.split(':')
  const head = parts[0]
  if (head === 'position_correlation_cap') {
    const peer = parts[1]?.trim()
    const corr = parts[2] != null && parts[2].trim() !== '' ? Number(parts[2]) : NaN
    if (peer && Number.isFinite(corr)) return `和持股 ${peer} 相關性 ${corr.toFixed(2)}，超過上限`
    if (peer) return `和持股 ${peer} 相關性超過上限`
    return ENTRY_REASON_LABEL.position_correlation_cap
  }
  if (head === 'position_sector_cap') {
    const sector = parts[1]?.trim()
    const ratio = parts[2]?.trim()
    if (sector && ratio) return `同產業（${sector}）持股已達上限（${ratio}）`
    if (sector) return `同產業（${sector}）持股已達上限`
    return ENTRY_REASON_LABEL.position_sector_cap
  }
  if (head === 'in_plan_backfill_out' && parts[1]?.trim()) {
    return `逾時未觸發，額度改配給 ${parts[1].trim()}`
  }
  if (head === 'in_plan_backfill_in' && parts[1]?.trim()) {
    return `由 ${parts[1].trim()} 移轉額度補進`
  }
  return humanEntryReason(core, fallback)
}

export function formatDailyReviewReasons(reasons: unknown, fallback = '當日覆核調整'): string | null {
  if (!Array.isArray(reasons) || reasons.length === 0) return null
  const labels = [...new Set(
    reasons
      .filter((r): r is string => typeof r === 'string' && r.trim().length > 0)
      .map((r) => formatDailyReviewReason(r, fallback)),
  )]
  return labels.length ? labels.join('；') : null
}

function parseNote(note: unknown): Record<string, any> | null {
  if (!note) return null
  if (typeof note === 'object') return note as Record<string, any>
  if (typeof note !== 'string') return null
  try {
    const parsed = JSON.parse(note)
    return parsed && typeof parsed === 'object' ? parsed : null
  } catch {
    return null
  }
}

function money(value: unknown): string | null {
  const n = Number(value)
  return value != null && value !== '' && Number.isFinite(n) && n > 0 ? `$${n.toFixed(n >= 1000 ? 0 : 2)}` : null
}

export function humanOrderReason(order: any): OrderReasonView {
  const rawNote = order?.note
  const raw = typeof rawNote === 'string' ? rawNote : rawNote ? JSON.stringify(rawNote) : ''
  const side = String(order?.side ?? '').toLowerCase()
  const fallback = side === 'sell' ? '依出場規則賣出' : side === 'buy' ? '依計畫進場' : '—'
  const note = parseNote(rawNote)
  if (!note) {
    // 非 JSON 的舊 note（例如 "[intraday] Hard stop -8.1% (mkt=…)"）：只顯示解析出的主因，原字串留在 title。
    if (typeof rawNote === 'string' && rawNote.trim()) {
      return { text: side === 'buy' ? humanEntryReason(rawNote, fallback) : humanExitReason(rawNote, fallback), raw }
    }
    return { text: fallback, raw }
  }
  if (side !== 'buy') {
    const category = typeof note.exit_category === 'string' ? EXIT_CATEGORY_LABEL[note.exit_category] : undefined
    if (category === '組合風控減碼') return { text: humanExitReason(note.reason, category), raw }
    if (category) return { text: category, raw }
    const reason = note.exit_reason ?? note.reason
    if (reason) return { text: humanExitReason(reason, fallback), raw }
    return { text: fallback, raw }
  }
  const entry = money(note.ml_entry)
  if (entry) {
    const parts = [`計畫進場 ${entry}`]
    // Show the stop and target armed at the fill (effective_*). The ML plan prices stay in the raw
    // note only: a swing position never exits on them.
    const swing = typeof note.exit_input_source === 'string' && note.exit_input_source.startsWith('swing_')
    const stop = money('effective_initial_stop' in note ? note.effective_initial_stop : note.ml_stop)
    const t1 = swing ? null : money('effective_tp1' in note ? note.effective_tp1 : note.ml_t1)
    if (stop) parts.push(`停損 ${stop}`)
    if (t1) parts.push(`目標 ${t1}`)
    if (swing) parts.push('無目標價')
    return { text: parts.join(' · '), raw }
  }
  if (note.reason) return { text: humanEntryReason(note.reason, fallback), raw }
  return { text: fallback, raw }
}
