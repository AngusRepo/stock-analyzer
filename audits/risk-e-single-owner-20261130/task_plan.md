# RISK-E-SINGLE-OWNER 實作計畫（第 3 階段，merge A）— 11/30 一 草案，等 Wei go

基準：worktree `claude/risk-e-single-owner-d860f1` = origin/main 96f9c9d5（比稽核時的 8e976533 多 52 個 commit，行號以 96f9c9d5 為準）。

## 1. 新舊語意對照
| 項目 | 現行（96f9c9d5） | merge A（本階段） |
|---|---|---|
| 總曝險 E | `riskChain.ts:141` = 市場 level target（`trading:risk_config.portfolio.*TargetExposure`），帳戶層不進 E | E = halt ? 0 : levelTarget × min(1, min(P1,P5,P6,P7 的 maxPositionPct ÷ circuit.maxPositionPct))；合併只在 `riskChain.ts` 寫一次 |
| 單檔上限 | 0.25 × min(1, cb.maxPositionPct ÷ 0.08)（`riskPositionSizing.ts:18`），各層取 min，含 P3/P4 | halt ? 0 : `risk_config.position.maxSingleNamePct`（0.25）固定；不再從 gauge 換算 |
| P3/P4 | 市場 level 決定 E，P3/P4 又把單檔壓到 0.04/0.02 → 重複扣 | 只保留 halt（black／blocked）；maxPositionPct 只當診斷寫 audit |
| P2/P8/S1/P9 | halt 或只改門檻 | 不變（halt → E=0） |
| OPB arm | E × exposure_fraction、name × name_fraction | 不變（只在 E 內選） |
| 上限 < 鎖定持股 | `l4_portfolio.py:123-124` 丟 `l4_portfolio_locked_exposure_requires_risk_exit`，當天沒計畫 | 待 Q1 |
| de-risk | `paperExitTasks.ts:1431-1455`、`:1904-1907` 只在 orange 以上觸發，目標＝市場 target | 目標自動變 E（讀 `cb.targetExposurePct`）；觸發條件待 Q2 |
| risk audit | `risk_state_json` 只有市場 target | 加 `marketTargetExposurePct`、`accountExposureScale`、`exposureInputs{P1,P5,P6,P7}`、`exposureOwner`；不加欄位、不跑 migration |

## 2. 要改的檔案（* = identity closure）
Worker
- *`worker/src/lib/riskChain.ts:94-147`：E 合併（唯一 owner），輸出新欄位。
- `worker/src/lib/riskTypes.ts:32-55`：CircuitBreakerState 加欄位。
- *`worker/src/lib/riskPositionSizing.ts:1-27`：`resolveCircuitAdjustedSingleNameCap` 換成 `riskNameCap(riskCfg, halt)`（單一 owner）。
- *`worker/src/lib/l4AccountContext.ts:26-28`：name_cap 改讀 `riskNameCap`；exposure_cap 照讀 `cb.targetExposurePct`（已是 E）。
- *`worker/src/lib/paperEntryTasks.ts:552-554、582-586`：單檔上限改 `riskNameCap`。`:1142` riskExposureCap 已讀 E，不改字。其他段落（進場時機、hard veto、零股、報價閘門）不碰，屬第 4 階段。
- *`worker/src/lib/l4RotationGate.ts:78-79`：單檔上限改 `riskNameCap`；`:103` 已讀 E。
- `worker/src/lib/dailyMarketRiskPacket.ts:21-28`：市場 packet 的 name_cap 改固定值（帳戶層本來就不在 packet）。
- *`worker/src/lib/l4PortfolioPlan.ts:126`：驗證器接受 locked floor（依 Q1）。`:224` 不改。
- *`worker/src/lib/pendingBuyOrchestrator.ts:1103、1149`：audit 字串同時寫市場 target 與 E。
- *`worker/src/lib/paperExitTasks.ts:1431-1435、1904`：只有 Q2 選「超過 E 就減」才改觸發條件。
Controller
- *`ml-controller/services/l4_portfolio.py:123-124`（＋`l4_sealed_execution.py:106` feasible 用 effective cap）：依 Q1。
- `ml-controller/tests/test_strategy_nav_distribution.py:225`：依 Q1 改預期。

不改：任何 KV 值、D1 schema、`requirements.txt`、不刪 ml-controller 檔案（`release_build.py:244-249` guard）。

## 3. 測試清單
- Worker：`ci/run_suite.sh` 全套（node:test）＋ tsc 兩份 config。新增／改：riskChain merge A 單元測試（P1/P5/P6/P7 各自與組合、P3/P4 不進 E、halt、market null）、riskPositionSizing、l4AccountContext、l4PortfolioPlan（floor）、l4RotationGate、portfolioDeRisk/marketRiskConfigOutageDeRisk、marketCrashDefenseClosureContract、p5LossesPolicy、pendingBuyP6OwnerAndSourceDateContract。
- Controller：pytest `tests/` 中 l4_portfolio／distribution／sealed_execution／strategy_nav_distribution。
- prod 唯讀 consumer 驗證：用 prod D1/KV 唯讀跑 `runPortfolioChecks` → l4AccountContext risk_limits、paperEntryTasks name cap、rotation gate、de-risk plan、dailyMarketRiskPacket；比對新舊 E。D1 查詢先 EXPLAIN，不得 SCAN。
- 重播：merge A＋floor＋de-risk 變體（本目錄 replay/）。
- 完成後派 subagent 獨立驗證。

## 4. re-pin 與第 4 階段（exec-fill-gap）協調
- 兩邊各自在自己的 branch 開發，不各自 re-pin。
- 都完成後，整合 branch（main ＋ 兩邊 commit），由 M1-c 在整合 branch 跑一次 `release.py admission --new-grant --no-publish`，authorization 逐字讀已 commit 的 manifest，只改兩份 manifest。
- `paperEntryTasks.ts` 分工：本階段只動 :528、:552-554、:582-586（單檔上限）；其餘歸第 4 階段。碰到對方範圍先停下回報 parent。

## 5. KV 收束
待 Q3。

## 6. Wei 決定（11/30 一晚，AskUserQuestion）
- Q1 鎖定持股 > E：floor＋de-risk（優化器上限 max(E, 鎖定權重)，plan 不加欄位，constraints.exposure_cap 仍記 E；驗證器與 sealed feasible 自行計算 locked floor）。
- Q2 de-risk：目標改 E（halt 前），觸發條件不變（橘燈以上）。paperExitTasks 不需改字：cb.targetExposurePct 直接變成 halt 前的 E。
- Q3 KV：本階段不搬 KV、不寫 prod KV。單檔只讀 maxSingleNamePct；corr 最少觀測數改由 KV minCorrelationOverlap 經 risk_limits 傳給 controller；死欄位留給 CFG-RETIRE 移除型 change type。
- Q4 re-pin：兩邊都不在自己 branch re-pin；M1-c 開整合 branch 跑一次 new-grant；lossGuard 先上，第 3＋4 階段在後。

## 7. NEW-H1f 併入（Wei 11/30 晚）— 草案，等 Wei 逐題拍板

### 盤點結論（行號以 96f9c9d5 為準，已抽查證實）
- 4 個孤兒欄位是 `alphaFramework.allocation` 的 alphaStrength、riskAversion、turnoverPenalty、l2Penalty。
  - policy v2 已把它們搬到 `l4Distribution.constraints`（`optunaConfigMerge.ts:5-8` L4_OWNED_ALLOCATION_ALIASES）。
  - v2 決策路徑不讀它們，只有 v1 fallback、legacy、validator 還在讀。
- 真正擋住刪除的是補值：Worker `mergeConfig` 會用 DEFAULT 補回這 4 個 key（`tradingConfig.ts:979-982`）和 maxPositions（`:1057-1062`）。
  - 後果一：KV 刪掉了，merged view 還是有值，grant 看不到這次刪除。
  - 後果二：admin PUT、Optuna、repair-defaults、snapshot rollback 都會把 merged view 整份寫回 KV。
- maxPositions：prod 值是 5，`l4Distribution`（v2）已經沒有 max_positions。程式補值點：
  - `tradingConfig.ts:522／1057`
  - `paperEntryTasks.ts:943 ?? 5`
  - `paperExitTasks.ts:1227 ?? 5`
  - `fiveSlotCapitalAllocator.ts:410`
  - `backtest_engine.py:2639`
  - Optuna 從來沒搜尋或寫入過 maxPositions。
- activation schema：`l4_policy_activation.py:19-23` 的 4 種都不能刪 allocation key，必須新增 schema、新的 release packet 和 `activate_l4_policy` 子命令。
- v1→v2 的 `SCHEMA`／`policy_v2_from_v1` 不能刪：`strategy_nav_runtime_approval.py:47-58` 會用 grant 的 activation chain 重驗。（推論：live grant 的 chain 含 P1。）
- v2 本身也有補值：`l4_allocation_contract.py:38-41` 的 risk_groups 對 4 個參數做 setdefault，v2 validator 只要求 risk_aversion 必填。prod 這 4 個值都有。

### 實作草案（範圍依 Wei 回答調整）
1. Worker 第 1 階段 fail-closed（KV 寫入之前部署）：
   - mergeConfig 不再補這 4 個 key 和 maxPositions。
   - maxPositions 缺值或不是正整數時，getTradingConfig 驗證失敗。
   - 3 處 `?? 5` 改成讀已驗證的值。
   - 寫入端不再把被刪的 key 寫回 KV。
2. controller 新 activation schema：
   - 只准刪列名的 allocation key，`controller`、`opbArmPrior` 禁刪（E-7）。
   - 動 `l4_policy_activation.py`、`l4_release_packet.py`、`tools/activate_l4_policy.py` 和測試。
3. Worker 第 2 階段（KV 刪除並生效後）：v2 validator 禁止這 4 個 key 出現（先例 `tradingConfig.ts:1764`）。
4. 清 v1：範圍待 Wei 決定。
5. KV 寫入流程（M1-c 執行，Wei 逐次 go）：
   1. Worker 第 1 階段上線、controller 新 schema 上線。
   2. 依序 prepare packet → grant → new-grant admission → stage → activate → 讀回驗證。
   3. 新值上傳 GCS，開 PR 更新 manifest digest。

### 衝突
- 第 4 階段同樣改 `tradingConfig.ts` validateTradingConfig（:1699 之後、:1788），H1f 要改 :1740-1788、:1915-1934，區塊相鄰。動工前先跟 parent 協調。
- `dailyMarketRiskPacket.ts`：merge A 已經改了 :26-28，H1f 要改 v1 區塊 :30-41，同一個 worktree，不會衝突。

### Wei 決定（11/30 晚，AskUserQuestion）
- H1 清 v1：只清讀到孤兒欄位或 max_positions 的分支（Worker v1 validator、dailyMarketRiskPacket v1 fallback、controller run() 的 v1 else 分支）。v1→v2 activation 和重播碼保留。
- H2 刪除範圍：只刪 4 個（alphaStrength、riskAversion、turnoverPenalty、l2Penalty）。
- H3 v2 必填：拿掉 l4_allocation_contract risk_groups 的 setdefault；Worker 與 controller 的 v2 validator 都要求 4 個值必填。
- H4 maxPositions：owner 是 trading:config.position.maxPositions，由 Optuna 負責，「這次一起修」。
  - 我先回報過：Optuna 的 backtest 走舊版 regime_aware_allocate，不是 L4 v2；而且 Optuna 目前只寫 sandbox、已暫停。Wei 仍選擇一起修。
  - 範圍：backtest 改接 L4 v2 allocator、解除 Optuna 暫停（corporate coverage fail-closed）、定 sandbox→prod 的 promotion 流程、maxPositions 加進搜尋空間。
- identity 查核（實跑 native_identity_inputs HEAD，共 239 個 path）：backtest_engine、optuna_scripts、optunaConfigMerge、adminOptunaRoutes 都不在 closure，也不在 approved_sources。所以 Optuna／backtest 這條線不必跟第 3+4 階段同一次 re-pin，可以獨立出 PR；H1f 本體（tradingConfig.ts、l4_allocation_contract 等）在 closure 內，跟著 re-pin。

## 8. Optuna 工作線（maxPositions 由 Optuna 負責；另開 branch／PR）

### Wei 決定（11/30 晚，AskUserQuestion）
- 評估器：用真 allocator 的 replay harness（replay_e.py 這一脈，搬進 repo）。
- E-hat：每次搜尋讀當下 live bundle 的 sealed OOF；模型換了就重新搜尋。不用 core4 重建。
- risk_params：objective 改用 harness 重做（現在 7 個參數對分數沒影響卻會被推送）。
- 上線方式：預先核准範圍＋自動上線（bounded autonomy），不經 M1-c 逐次執行。
  - 範圍 maxPositions ∈ [4, 8]；每次最多 ±1；範圍外或沒有驗證收據 → fail-closed。
  - 驗證閘：多起始日位移（walk-forward）扣成本淨超額全勝現值＋PBO < 0.5＋樣本外天數足夠；任一不過只留紀錄。
  - 每次變更發通知、可自動回滾；關掉 `adminOptunaRoutes.ts:639` 的 `?prod=1` 後門，只留這條受控路徑。
- GA：套用跟 Optuna 同一套 corporate coverage 排除規則（1/5），一起恢復排程。

### 影響與協調（要先處理）
- bounded autonomy 要改 serving 驗證：`active8_nav_adoption.verify_current_configuration`（:278）逐 key 比 digest、`active8_paper_admission` 也在驗 grant。兩者都在 identity closure → 這部分要跟第 3+4 階段同一次 re-pin，而且第 4 階段也在改 `active8_paper_admission`，動工前要跟 parent 協調。
- 自動寫 KV 等於新增一個 prod 寫入執行者（排程 job）。與「prod 寫入／觸發只由 M1-c 執行」規則衝突：Wei 已選 bounded autonomy，CLAUDE.md 與 memory 的規則文字由 Wei／parent 修改，我不改。
- 解除暫停仍要 M1-c 執行＋Wei go；前置：PR #342、NEW-H1e、NEW-1030-10。

### 步驟草案
1. harness 搬進 repo（不在 closure）：讀 live bundle sealed OOF、真 l4_* allocator、扣成本。
2. Optuna `position` source：只搜 maxPositions，範圍／步幅寫在 KV 的核准範圍（不寫死），結果寫 sandbox＋`parameter_candidates`＋驗證收據。
3. 驗證閘：walk-forward 多起始日、PBO、樣本外天數；產出收據（checksum）。
4. 自動上線路徑：Worker `/api/admin/optuna-push` 新增受控 promotion（範圍、±1、收據檢查、通知、回滾快照）；移除 `?prod=1` 後門。
5. serving 驗證接受「grant 註明範圍內＋有效收據」的 maxPositions（closure 內，跟 re-pin）。
6. risk_params objective 改用 harness。
7. GA coverage 規則對齊。
8. 測試、自派 subagent 驗證、開 PR（Wei /commit 後）、PR 號回報 parent。
