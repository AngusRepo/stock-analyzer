# PAPER-EXEC-FILL-GAP 實作計畫草案（2026-11-30 一，待 Wei go）

證據在 findings.md。原則：執行層只管「怎麼買」，可以延後或放棄單筆，但不重算金額，也不因單檔問題擋掉全部。

## 11/20 之後仍在扣的項目（已證實，3 天樣本：11/25、11/27、11/30）
| 原因 | pp·天 | 狀態 |
|---|---:|---|
| 進場訊號整天沒觸發（8932、1563、6732） | 15.8 | 規則鎖在 R2b，等 B#6a，但 B#6a 尚未開工 |
| 訊號 pass 後，30 分鐘 window 內被執行層擋到過期（2233、6472、2072 剩餘部位） | 11.8 | 6472 主因 or15 守門，已修；其餘 ≈5.6 仍在 |
| board lot 成交後剩餘部位沒有 continuation（9925） | 2.0 | 零股補足，重播顯示無效益 |
| 分鐘線斷線（11/30 11:00–12:40） | — | 卡 SHIOAJI-RESEARCH-RELOGIN-1130（M1-c） |
| 持股報價閘門 | 小 | 卡 PAPER-HOLDING-QUOTE-GATE，修法 A |
| 未執行（run 缺或晚到） | 0 | 10/21 之後沒有再發生 |
| sector／corr／validateOrder 升級成整天權重 0 | 0 | 9/22–11/30 沒有發生過 |

## 修法候選（本階段範圍：進場時機＋執行流程）
- **E1 recovery window**：訊號 pass 後的授權有效到當日最後進場時間 13:20；價格條件（maxBuyPrice、漲停、報價時效）照舊每次檢查。window 長度改成 KV 入口。
  - 檔案：`paperSecondBreakout.ts`、`tradingConfig.ts`。
  - identity：需要 re-pin。
  - 效果：3 天樣本最多補回約 5.6 pp·天（推論）。
- **E2 零股 spread**：零股不再套用 board lot 的 0.6% spread 門檻，價格只由 maxBuyPrice 控制；或改成獨立的 KV 門檻。
  - 檔案：`paperEntryTasks.ts`、`finlabL5MarketData.ts`。
  - identity：需要 re-pin。
  - 效果：與 E1 一起計算。
- **E3 單一 owner**：報價時效（3s／10s／1.5s／90s）收到同一個 KV 群組；追價上限（0.018 進場、0.006 rotation gate）收成一個 key。
  - identity：需要 re-pin。
  - 效果：不直接影響成交，屬於 CLAUDE.md KV 規則合規。
- **E4 持股報價閘門**：刪掉 `paperEntryTasks.ts:719-732` 的前置閘門，交給 AUD-20 估值（:851-883，沒有估值才擋）。
  - identity：需要 re-pin。
  - 效果：99 個 blocked 事件，0 次錯過 window。
- **E5 validateOrder 逐筆處理**：`paper_order_risk_blocked`（G6／G14）只 defer 該筆，不觸發 requestL4Replan 整天歸零。G6 的參考價改用即時報價。sector／corr 交給第 3 階段（限制 owner）。
  - 實測發生次數 0。
- **E6 進場規則證據**：用 Shioaji 歷史 kbars 唯讀重播 10/05–11/30 候選，比較「沒有訊號就放棄」和「deadline 時以限價買入」的觸發率與反事實報酬。
  - 需要 Wei 授權使用 research 服務的 token 與 Shioaji 額度。
  - 重播結果再決定是否加 deadline fallback，視為 R33-NEW-23 的證據。

## Wei 11/30 回覆與後續查證
- Q1 E1：延到 13:20。查證：main 上的 d1096ffb（11/30 08:21，**尚未部署**）已把**首筆成交後**的 continuation 延到 KV `position.l4EntryContinuationDeadline`（預設 13:20），但首筆前仍是 30 分鐘。E1 改成讓首筆授權也使用同一個 KV deadline（單一 owner）。
- Q2 E2：零股只用 maxBuyPrice 擋。
- Q3 E6：先做歷史 kbars 重播。限制：本機沒有 research token，shioaji-research 今天斷線（卡 SHIOAJI-RESEARCH-RELOGIN-1130）。改成由我寫唯讀重播腳本，等服務修好後交給 M1-c 執行。
- Q4：Wei 要「有問題就解決」。逐項查證：
  - E4 持股報價閘門：是真問題（split owner），修法正確。
  - E3 單一 owner：是真問題。KV 現值為進場 0.018、rotation gate 0.006，同一檔兩邊算出的 maxBuyPrice 不同；90s 寫死。修法是收進同一個 KV 群組，不同用途保留各自欄位。
  - E5 validateOrder：是真問題（G6 以昨收為參考，突破股漲超過 7% 但未漲停會被擋，並觸發整天 replan）。實測 0 次，是因為之前都先被 MA60 擋。
  - 零股補足（9925）：**d1096ffb 已修**，等部署，不必再做。

## 協調
- 第 3 階段（RISK-E session）擁有曝險、單檔上限、sector／corr 限制。E5 不碰 sector／corr 那兩段。
- re-pin 合併一次，由 parent／M1-c 統整。

## 驗證
- `worker/ci/run_suite.sh`，加上新的 node:test：E1 授權到 13:20 仍 pass、價格條件仍擋；E2 零股寬 spread 但價格 ≤ maxBuyPrice 時可以成交。
- 自派 subagent 驗證，並用 prod 資料唯讀重跑 11/25、11/27 的 tick（如果可行）。

## 實作狀態（11/30 晚，未 commit，等 /commit）
| 項目 | 狀態 | 檔案 |
|---|---|---|
| E1 首筆授權延到 KV deadline（13:20） | ✅ | paperSecondBreakout.ts（`recoveryDeadline` 加 entryDeadlineMs、新增 `recoveryDeadlineInBounds`）、paperSecondBreakoutState.ts、paperSwingAssessment.ts、paperSwingExecution.ts（等式改邊界：已 latch 的 deadline 不因 KV 盤中變更而失效）、paperSwingPolicy.ts |
| E2 零股只用 maxBuyPrice | ✅ | finlabL5MarketData.ts `maxOddLotSpreadPct`；paperEntryTasks.ts 只對 swing owner 傳 null |
| E3 報價時效／追價單一 owner | ✅ | tradingConfig.ts `position.executionQuoteMaxAgeMs`（不進 DEFAULT，讀取端預設）＋`l4EntryDeadlineMs`；l4RotationGate 改用 strongBreakoutMaxEntryChasePct；paperExitTasks 不合法時退回預設 |
| E4 持股報價閘門 | ✅ | paperEntryTasks.ts 刪前置閘門，交給 AUD-20 `intraday_nav_marks_missing` |
| E5 G6 參考價改即時 ask | ✅ | paperEntryTasks.ts validateOrder `refClose: authoritativeSnapshot.ask ?? prevClose` |
| E5 `paper_order_risk_blocked` 不觸發 replan | ✅（parent 11/30 同意，合併時由 parent 解該行） | paperEntryTasks.ts l4HardVetoes 只留 sector／corr |
| E6 重播腳本 | ✅ 待 M1-c 執行 | replay/replay.ts＋run_replay.sh＋candidates.csv（96 筆／26 天）；合成資料離線自測通過 |

## 測試（11/30）
- tsc（tsconfig.json、tsconfig.tests.json）乾淨。
- worker node:test 全套（不含需 Python 者）：2735 tests、2679 pass、0 fail、56 skip。
- 需 Python 的 worker 測試（`.venv-ctl-tests`）：修正後 paperEntryWiringBehaviour／l4NativeFullChain／paperSwingNative 51/51 pass；全 9 檔中唯一剩下的失敗是 pairedNavPromotionEvidence 的 `react-dom/server` 無法 resolve（worktree 沒裝 frontend 依賴，與本改動無關，推論）。
- 新測試 paperExecFillGap.test.ts（E1×3、E2、E3×2、E5）＋E1 原生 full-chain 兩個（首筆 10:30 可買、13:20 後不買）。

## identity
- 改動檔都在 nativePaperJobMain import closure → 需要 re-pin（new grant），與第 3 階段合併一次。
- KV `executionQuoteMaxAgeMs` 不放進 DEFAULT_TRADING_CONFIG，merged config 不變；只有改 KV 值時才會動到 config digest（E-7 drift 流程）。

## 後續（不在本次範圍）
- wrangler.toml `FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS`（controller grant 比對用）、`FINLAB_L5_MAX_SPREAD_PCT` 等 L5 env 門檻、`EXECUTION_BOOK_MAX_DISAGREEMENT_TICKS` 仍是 env，未收進 KV。
- 9925 零股補足：d1096ffb 已修，等部署。

## Subagent 驗證（11/30 晚）與跟進
結論：沒有會重算金額或「單檔擋全部」的 bug；tsc 與測試通過。已修的發現：
- rotation gate 的 G6 仍用昨收（已證實）→ 改用 `snapshot.ask`（同進場），同時少一次 D1 讀取（loadPreviousMarketCloseBySymbols）。
- E5 G6 原本對所有 owner 都改成 ask → 限定 swing owner（swing 有授權 maxBuyPrice 當價格上限，G6 只當 fat-finger collar）；OR15／S12 保留昨收 +7%。
- E1 讓 R14 late authorization 每分鐘重評到 13:20（D1 讀取約 5 倍）→ 跳過 bar-minute 的 bypass 只在原 30 分鐘內，之後每 5 分鐘一次（新增原生測試）。
- E3 四個欄位共用 500–180000 ms → 各自上下限（book ≤10s、l5Board ≤30s、l5OddLot ≤60s、signal 5–180s）。
- 重播 P2 有 look-ahead → 改成在 fallback 時點只看當下已知資訊。

## 要讓 Wei 知情的取捨（不改）
- E4：持股缺即時報價時，NAV／drawdown 改用昨收計（AUD-20），盤中急跌又缺報價時 drawdown 會低估、新買單照常；以前整個 tick 擋住。AUD-20 的報價只檢查 `last>0`，沒有檢查時效（既有設計）。
- E5：`paper_order_risk_blocked` 不再 replan，該檔預算會閒置到截止，不會重新分配；每個 tick 重試一次（約 260 tick／天上限）。G5 以 fill 價算股數、以 limit 價檢查，limit 明顯高於 fill 時可能整天擋（swing limit≈ask，風險低）。
- E3：runtime 已不讀 wrangler `FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS`，但 controller admission（`active8_paper_admission.py:133`、`postScreenerContinuation.ts:243`）仍以它為核准條件；今天值相同（10000），之後改 KV `l5OddLot` 走 E-7 manifest／drift 流程，不經 admission。建議後續清理 env 並改 admission。
- 13:05 之後才出現的訊號：deadline 取 min(+30 分, 13:21) = 13:21（沿用原 cutoff）。

## Wei 11/30 晚追加決定（AskUserQuestion）與實作
- (a) 持股報價補時效檢查，用 90 秒：`paperEntryTasks.ts` AUD-20 迴圈只收 `observedAt` 在 `quoteMaxAgeMs.signal`（KV，預設 90 000 ms）內的報價，過期的改用昨收；觀測時點共用 `executionBookTiming.ts` `intradayQuoteObservedAtMs`（`paperSwingAssessment.ts` 兩處改用同一函式）。
- (b) 維持延後＋修 G5：首筆以 limit 價定股數（`entrySizingLot(budget, limitPrice, null)`），G5 用同一價格檢查，不再出現 fill 價定量、limit 價檢查而整天擋。
- (c) 今晚一次做完：刪 wrangler `FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS` 與 `types.ts` 宣告；controller 只允許這一個精確退役：
  - `strategy_nav_runtime_approval.py` `RETIRED_EXECUTION_VARIABLES = {FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS: '10000'}`；manifest `retired_execution_variables` 必須非空且等於 grant 實際刪掉的（prior 釘 10000、grant 沒有），否則 `strategy_nav_runtime_source_release_invalid`；未宣告就刪 → `strategy_nav_runtime_economic_configuration_changed`。
  - `release_admission.py` `new_grant`：不論 Worker 是否已部署，grant configuration 一律不含此變數（釘部署後狀態）；`source_only_normalized`／`match_live_step` 容許 live 已無此變數；identity-delta 記錄 `retired_execution_variables`。
  - 空窗（已接受）：Worker 部署後到新 grant 生效前，serving 比對 live（無變數）vs 舊 grant（有）→ `active8_nav_current_configuration_changed_or_unverified` fail-closed。L4 policy 步驟（`activate_l4_policy`）要在 Worker 部署之後才啟用，P grants 由新 S grant 衍生，不含此變數。
  - `postScreenerContinuation.ts:243` 是 9/29 歷史核准的檢查，不動。
  - `release_build.py` guard：沒刪 controller 檔、requirements／constraints／Dockerfile 未改。
  - 已知：`test_release_tools.py::test_main_manifest_matches_its_own_source_identities` 失敗，因 `strategy_nav_runtime_approval.py` 屬 L3 source identity，re-pin 更新 manifest 後才會過（re-pin 與第 3 階段一起）。
- KV 注意：日後 M1-c 若真的寫入 `trading:config position.executionQuoteMaxAgeMs`，`trading_config` 屬 grant configuration，同樣需要新 grant；目前不寫（讀取端預設＝現值）。
- Parent 要求（11/30 晚）：宣告獨立成新 block、不改既有宣告行；補「沒宣告就擋」的測試（`test_new_grant_blocks_a_dropped_variable_without_a_reviewed_retirement`：清單外變數、清單為空 → `live_step_unmatched`）。
- Subagent 審查（11/30 晚）：
  - [已修] Medium：`activate_l4_policy` 先寫 KV 才比對 live 設定 → 新增 `pinned_before_write`，在 dry-run／寫入前比對 trading/risk 以外欄位（sources、native owner、Worker variables），不一致 → `runtime_configuration_not_pinned_before_write`；附 2 個測試。
  - [已修] Low：文件補空窗兩個方向，以及空窗內 pipeline 失敗不會自動重試，要手動補跑。
  - [不改，後續] Low：時間戳在未來的報價（無 timingReceipt、quoteTime 在未來）age 為負，會被當新鮮；`paperSwingAssessment` 原本就這樣，嚴格 `<= now` 會因時鐘偏差誤丟報價。
  - [不改] 測試強度：AUD-20 估值迴圈只有 source-string 測試，沒有行為測試。
