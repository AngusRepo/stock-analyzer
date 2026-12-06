# PAPER-EXEC-FILL-GAP 調查 findings（2026-11-30 一）

資料：`audits/risk-cap-utilization-20261130/inputs/derived/*.json`（11/30 15:05 TW 唯讀 D1 匯出）＋本 session 唯讀 D1 查詢（皆先 EXPLAIN，走 `idx_paper_execution_events_symbol`）。

## F1. 11/20 之後可觀察的天數很少（已證實）
- 11/20 缺計畫；11/23、11/24、11/26 黑燈 halt（市場上限 0，屬第 3 階段 E owner）。
- 有計畫且非黑燈：11/25、11/27、11/30（11/30 尚無 snapshot）。
- 修正上線時間（`wrangler deployments list`）：MA60 evidence-only（73a4d00f）11/25 開盤前已在線；or15 L4 守門修正（89d14c96）最早出現在 11/25 20:34 TW 部署 fe7b4bdb。→ 兩個修正都在線的只有 11/27、11/30。
- MA60 修正後沒有殘留：11/25 之後 0 筆 `swing_market_below_ma60`。

## F2. 11/25：訊號已 pass，30 分鐘 recovery window 內被執行層擋到過期（已證實）
- 2233（3.16%）、6472（6.25%）09:20 `swing_saved_signal_recovery` pass，09:20–09:49 每分鐘重試：
  - `l4_odd_lot_book_not_ready`：零股 L5 `wide_l5_spread`（spread 0.99%–1.30% > `FINLAB_L5_MAX_SPREAD_PCT` 預設 0.006），少數 `missing_l5_quote`。
  - `or15_market_risk_guard`：舊規則（L4 計畫下仍以紅燈擋），修正 11/25 晚上才部署。
  - `l4_hard_risk_veto`：board-lot L5 quality 非 pass → `hardVeto`（`paperEntryTasks.ts:1144`）。
- 09:50 起 `swing_recovery_expired` 到收盤（`paperSecondBreakout.ts:21-24`，`signal + 30 min` 寫死）。
- 影響：11/25 9.4 pp 計畫權重整天沒買。

## F3. 11/27：部分成交後的剩餘部位補不到（已證實）
- 2072：計畫 6.25%，買到 3.87%；剩餘部位被零股 spread、`l4_hard_risk_veto`、`swing_chase_limit` 擋住，09:50 recovery 過期。
- 9925：計畫 6.25%，買到 4.20%；09:25–09:34 `l4_hard_risk_veto`，09:35 成交一筆後沒有再補。
- 2206 filled。

## F4. 持股報價閘門整批擋單（已證實，屬卡 PAPER-HOLDING-QUOTE-GATE／AUD-20）
- `paperEntryTasks.ts:719-732`：任一持股缺報價時，該 tick 所有 pending buy 都記成 `holding_risk_evidence_unavailable` 並 return。
- 頻率：10/08 2、10/13 8、10/14 4、10/15 16、11/27 8、11/30 7 分鐘（每天約 250 個 tick）。占比小，但如果剛好落在 30 分鐘 window 內，會吃掉重試機會。

## F5. 進場時機扣減大多發生在舊 owner 時期（已證實）
- 進場時機 331 pp·天：9/29–10/02 屬 s12/or15 owner；10/05–10/15 屬 ATR-once v1（second-breakout 10/15 才生效），合計約 263 pp·天。
- 10/16–11/24 幾乎都被 MA60 先擋：MA60 在 `assessSwingEntry` 第一個條件就 short-circuit，其他條件都是 null（例：2467 11/18 detail）。**所以這段期間看不出 second-breakout 規則會不會觸發**。
- MA60 修正後：11/25 8932、11/30 1563 整天 `swing_second_breakout_waiting`；11/30 6732 整天 `swing_atr_waiting_first_signal`。
- 全期 120 個候選檔次中，只有 19 個曾經 pass。

## F6. 「未執行」都發生在 10/20 以前（已證實）
- 9/22、9/24（s12 `s12_market_data_unavailable`，只有收盤 rod_cancelled）、9/23 halted、9/29、10/02、10/12、10/16（pending run 收盤後才建立）、10/20。
- 10/21 之後 0 筆。9/22–10/02 的程式路徑（s12／or15 owner）已被 swing owner 取代。10/12、10/16 屬上游 premarket 延遲（Bug A 設計缺口，第 3 階段平行項目）。

## F7. 報價時效的 owner（已讀程式）
- board L5 `maxQuoteAgeMs = env.FINLAB_L5_MAX_QUOTE_AGE_MS ?? min(cfg.position.maxQuoteAgeMs ?? 60000, 3000)`。
- odd L5 `FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS`（wrangler.toml 10000）。
- book `EXECUTION_BOOK_MAX_AGE_MS ?? 1500`。
- recovery quote `90_000`（`paperSecondBreakout.ts:104` 寫死）。
- spread 門檻 0.006 對 board／odd 共用。
