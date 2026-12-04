# 第 3 階段 handback（RISK-E-SINGLE-OWNER＋NEW-H1f）— 11/30 深夜

- worktree：`/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/.claude/worktrees/risk-e-single-owner-d860f1`
- branch：`claude/risk-e-single-owner-d860f1`，base 96f9c9d5。
- 全部未 commit，等 Wei `/commit`。
- 詳細紀錄：worktree 內 `audits/risk-e-single-owner-20261130/`（findings.md、task_plan.md §1–8、progress.md）。

## 測試結果

### controller 全套
- 指令：`pytest -q --continue-on-collection-errors tests`，與 oldmain 96f9c9d5 的基準失敗清單比對。
- 只在新版失敗的有 2 個，都是 identity 雜湊差異，re-pin 後會過：
  - `tests/test_release_tools.py::test_main_manifest_matches_its_own_source_identities`
  - `tests/test_native_storage_equivalence.py::test_exact_running_behavior_release_retains_separate_identity`
- `test_nav_l3_mature_evidence::test_original_l3_ten_session_review_is_real_not_a_renamed_ev_gate` 單獨跑也是 identity 差異（allocator／l3 source identity），re-pin 會處理。
- 全套開跑之後又修了幾處（alpha_framework 還原 CRLF、raw snake alias、allocator adapter cap、v2 OPB 斷言）。受影響的檔都已單獨重跑：
  - test_l4_policy_activation＋test_release_new_grant_live_step＋test_native_pending_entry：163 passed
  - test_alpha_framework＋worker_merge：82 passed
  - test_paired_native_models：36 passed

### Worker
- node:test 全套 2790 個：1 個失敗，是 `src/monitoring/errorBrief.test.ts` 的效能計時測試。這次沒改 monitoring；單獨重跑兩次都 21/21 通過，判斷是全套與 controller 全套同時跑、機器高負載所致。
- worker-python 3 檔（CI controller shard 1，需設 `NAV_TEST_PYTHON`）：50/50。
- tsc：`-p .` 與 `tsconfig.tests.json` 都通過。

### 獨立驗證（subagent）
- 用 prod KV 快照推演「Worker 第 1 階段上線、KV 未刪」與「KV 刪掉 4 個 key 後」兩個狀態：值都不變，`validate_activation_chain` 通過，`controller`／`opbArmPrior` 不會被刪到。
- 抓到 3 項，都已修好。

## 會跟其他 branch 重疊的檔與行號
- `tools/activate_l4_policy.py`（與第 4 階段 e94b7a35 重疊）：
  - 行號以我的 worktree 為準，括號內是 base 行號：
    - L16-19：docstring
    - L197-199（base L192 之後）：`LINK_COMMANDS`
    - L202-203：choices
    - L223-224：`--continue-from` 檢查
    - L247：engineering_receipt
    - L297：起點判斷 tuple
    - L301：previous
    - L355-377（base L347 之後）：prepare-allocation handler
  - L197-199 跟第 4 階段的 `pinned_before_write`（L193-209）插在同一處，會有文字衝突，兩段都保留即可。
  - prepare-allocation 只在本機寫 `policy-chain.json`，不寫 KV。真正寫 KV 的 `activate` 會先經過 `pinned_before_write`。
- `worker/src/lib/tradingConfig.ts`，base 行號的 hunk：
  - -75,4　-769,4　-979,4　-1054　-1062（mergeConfig 加 maxPositions）
  - -1741,2　-1747　-1766,5（v1 retired、v2 knob）
  - -1777（maxPositions 檢查，在 maxPositionPct 之後、dailyBuyLimit 之前）
  - -1925,8（allocation 可選 range check）
- `worker/src/lib/paperEntryTasks.ts`，base 行號的 hunk：-34　-552,2　-582,5（merge A 曝險／單檔上限）　-943（maxPositions 不補 5）。
- 沒改：`release_admission.py`、`strategy_nav_runtime_approval.py`，也沒有 Worker env 變數退役。

## 部署與 KV
- 順序：
  1. 先部署 Worker，再部署 controller。
  2. M1-c 依序做 `prepare-allocation` → grant → new-grant admission → activate → 讀回確認，每一步要 Wei go。
  3. 新值上傳 GCS，開 PR 更新 manifest digest。E-7 drift 告警屬預期。
- KV 刪除時，Worker 第 1 階段必須已經上線。`prepare-allocation` 偵測不到 Worker 是否已上線；沒上線的話，activate 寫完之後 readback 會失敗，可以用 `--to source` 回退。
- merge A 對 prod 的影響：
  - E 從 0.20 變 0.10（紅燈 × P5 0.5）。
  - 單檔上限從 0.0625 變 0.25。
  - de-risk 約賣出 2206 的 NT$4,046。

## follow-up（不在這次範圍）
- admin PUT（`adminConfigCoreRoutes.ts:145`）仍能把那 4 個 key 寫回 KV。第 2 階段 validator 禁止這 4 個 key 就能擋住。
- snapshot restore 完全不驗證，是既有問題。
- `recommendation_service.py:3494-3497`：沒有 L4 的舊路徑仍寫死 1/2/0/0，而且 `or 1.0` 會把 0 變成 1；prod 不會走到。
- `tradingConfig.ts` DEFAULT 的 `maxPositions:5` 已經是死值。
- Worker 剩下的 v1 runtime 分支已經進不去，可以清掉。
- P9 盤中停損：E 設成 0 再 de-risk 的語意要再確認。
- KV 若存了無效的 overlap 值，會被當成 0，讓 controller 端的 plan 失敗。

## 補充（回覆 parent 11/30 追問）

### 兩次 subagent 獨立驗證：阻擋項與 Medium 以上
細節在同目錄 findings.md「subagent 獨立驗證（11/30 一晚）」與「NEW-H1f subagent 獨立驗證」兩節。

已修（阻擋級）：
1. merge A：`l4_opb_arm_replay.py:312` 拿凍結 snapshot 的 `risk_limits` 重解，舊 context 沒有 `min_correlation_overlap` → nightly replay 會連續 failed。修法：key 不存在時沿用舊 code 當時的 `MIN_RETURN_OBSERVATIONS`（20）；key 存在就讀 KV，不合法值照樣 raise。已補測試。
2. NEW-H1f：3 個需要 Python 的 Worker 測試（paperSwingNative、paperEntryWiringBehaviour、l4NativeFullChain）仍用 v1 policy，50 個失敗 → 改 `useV2PrivatePolicy`，50/50 通過。
3. NEW-H1f：`alpha_framework.py` 被改成 LF（bytes 綁 source identity）→ 已還原 CRLF。
4. NEW-H1f：`prepare-allocation` 只刪 camelCase key，raw 若存 snake_case 會刪不到 → 改成刪所有 alias，至少要有一個；補測試。

不修（Medium，理由）：
- admin PUT（`adminConfigCoreRoutes.ts:145`）能把 4 個 key 寫回 KV：只有人手動 PUT 才會發生；第 2 階段 validator 禁止這 4 key 時一起擋。
- `prepare-allocation` 偵測不到 Worker 是否已部署：靠部署順序；順序錯時 activate 後 readback 會失敗，可 `--to source` 回退，不會靜默寫壞。
- KV 的 `minCorrelationOverlap` 若無效，Worker 當 0，controller 才 raise，整份 L4 計畫失敗：fail-closed；prod 現值 20 有效。
- snapshot restore 不驗證：既有問題，跟這次 diff 無關。
- P9 盤中 halt 把 E 設 0＋de-risk：既有設計，diff 沒碰，語意待確認。
- 低於 Medium：recommendation_service 無 L4 舊路徑寫死 1/2/0/0（prod 不走）、DEFAULT maxPositions 死值、v1 runtime 分支已進不去。

### 「Worker 第 1 階段」是什麼
- 是 NEW-H1f 的程式分段，不是部署分批：
  - 第 1 階段（在這支 branch）：mergeConfig 不再補 4 個 knob 和 maxPositions、v1 policy retired。
  - 第 2 階段（未來另一個 PR，不在這次 release）：validator 禁止這 4 個 key。
- 所以這次只有一次 Worker 部署，第 3 階段＋第 4 階段一起上。順序：Worker → controller → M1-c `prepare-allocation` → grant → admission → activate → 讀回（每步 Wei go）。
- 跟第 4 階段「Worker 先部署，L4 policy 才能啟用」一致：KV 刪 4 key 發生在 activate，在 Worker 部署之後。
- 11/30 唯讀查 prod `trading:config`（未寫入）：`l4Distribution.policy_schema = l4-distribution-policy-v2`、constraints 有 4 個 knob、`circuit.positionScales` 存在、沒有 `position.maxPctOfPortfolio`、`position.maxPositions = 5`。→ Worker 先上、KV 還沒刪時，第 1 階段的「v1 retired」「maxPositions 不補預設」都不會讓現行 config 驗證失敗。

## 11/30 審查修正（parent 轉 Wei 定案：「先拿掉 P7，重播後再加」「帳戶層只在盤前定 E」）

### 改了什麼
1. **P7 移出 E**：`EXPOSURE_SCALE_LAYERS = ['P1','P5','P6']`，P7 回到現行行為，只影響新買。`EXPOSURE_OWNER` 升為 `risk_chain_merge_a_v2`。
   - 測試：`riskPositionSizing.test.ts` 鎖住「P7 觸發時 E 不變」，P7=0 也不變。
2. **帳戶層只在盤前定 E**：`riskChain.accountRiskCutoff(now)`。
   - 盤中（09:00–13:30）：
     - P5 只看 `created_at < 今天 09:00 TW` 的賣出；
     - P1 只看 `date < 今天` 的 snapshot。
   - 盤外：截止到現在，跟以前一樣。
   - 效果：同一天每次 poll 的帳戶層 scale 都等於開盤前的值。盤中的停損賣出不會讓 E 變小，也就不會觸發 de-risk 賣出；收盤後的 evening plan capture 才會算進去。
   - 盤中 de-risk 只會來自市場層變化，或 P9 halt（`mergeIntradayPortfolioRisk`，沒動）。
   - **為什麼不另存快照**：這兩層讀的都是 append-only 的歷史表，用「開盤時間」當截止點，就能重算出開盤前的結果，不需要新的 KV key 或 D1 表。現成的產物也不適合拿來存：`risk_audit_log` 是 fire-and-forget 寫入，不保證寫得進去；pending-buy meta 在 daily plan 模式下不一定會寫。
   - 結果會帶 `accountRiskAsOf`，audit 可以看出這次用的是哪個截止點。
   - EXPLAIN（prod paper-db 唯讀）：P1 走 `idx_paper_snapshots (account_id=? AND date<?)`；P5 legacy 走 `idx_paper_orders_account_side_id`；windowed 走 `idx_paper_orders_account_side_created`＋`_side_id`。沒有任何資料表 SCAN，只有單列 CTE `bounds`，跟 base 相同。
3. **B1 P1 halt 讓 E 回升**：halt 層可以宣告 `haltExposureScale`。
   - P1 回撤 halt 時宣告 `mddMultFloor`，所以 E = target × floor。
   - fail-closed 的 halt 不宣告，維持排除在 E 之外（資料缺失不會變成「全部賣掉」）。
   - 實測：回撤 14.9% → E 0.19；15.1%（halt）→ E 0.19。0–30% 的掃描結果單調不增。
4. **B2 單檔上限的生產 consumer**：
   - `l4AccountContext`：在 P5、RED、RED＋P5 三種情況下，`risk_limits.name_cap` 都等於 `maxSingleNamePct`（0.25），`exposure_cap` 等於 chain 的 E。
   - `paperEntryWiringBehaviour`（需要 `NAV_TEST_PYTHON`）：RED＋P5 時，account 的 `name_cap` = 0.25、`exposure_cap` = 0.10。allocator 的 `max_pct_portfolio=0.25`，下單目標 80,000，大於舊 gauge 的 4%（40,000）。
     - 成交是部分成交，原因是 fixture 五檔掛單量只有 1 張，跟 sizing 無關。
   - M1（P3 不進 E）：新增經過 `runPortfolioChecks` 的整合測試。orange 時 E = `orangeTargetExposure`，`exposureInputs` = {}。
5. **de-risk 最小賣出金額**：`buildPortfolioDeRiskPlan` 新增必填 `minTradeValue`，兩個呼叫點都傳 `cfg.position.minPositionValue`，沒有新增常數。
   - 部分減碼的金額低於門檻就跳過；整檔出清照常賣，跟 L4 target exit 一致。
   - 原本 prod 推演中「賣出 2206 NT$4,046」這種小額減碼，現在不會送出。
6. `alpha_framework.py`：base 原本 607–612 行是 LF，已還原成 base 的位元組，diff 只剩實質修改。

新測試檔：`worker/src/lib/riskAccountExposure.test.ts`（7 個）。`paperEntryWiringBehaviour.test.ts` 新增 `p5Stops` 選項和 1 個測試。

### 寫進 PR 描述、這次不改
- 紅燈時單檔可以吃滿整個 E（0.10–0.20 NAV），單筆最大下單比舊版放大約 1.6–4 倍。這是 merge A 的設計。
- OPB `name_fraction` 的基數從 0.0625 改成 0.25，前後的 reward 歷史不能直接比較。
- 回滾 Worker 前要先回滾 KV。
- `pinned_before_write` 無法證明 Worker 第 1 階段已經部署。
- maxPositions 缺值時，`getTradingConfig` 會 throw；controller 的 `l4_release_packet.py:39`、`paired_nav_strategy_bundle.py:73` 缺值時會 KeyError，列為後續項目。
- 合併 e94b7a35 時，只有 `tools/activate_l4_policy.py` 約 197 行會有一處衝突，兩邊都保留。

### 11/30 修正後的測試
- tsc：`-p .` 與 `tsconfig.tests.json` 都通過。
- Worker node:test 全套（設 `NAV_TEST_PYTHON`）有 4 個失敗，全部已處理：
  - `p5LossesPolicy`「empty account…」、`paperExecutionScope`「P5 stop losses…」：真的被這次修改弄壞。legacy P5 盤外原本沒有時間條件，我加了 `created_at<now`。修法是只有盤中才加截止條件，盤外查詢跟 base 逐字相同；修完重跑 21/21 通過。
  - `pairedNavPromotionEvidence`：環境問題，缺 `frontend/node_modules`（CI 由 controller_deps 先裝）。照 CI 裝好後，連同 `paperEntryWiringBehaviour` 一起 15/15 通過。
  - `strategyLabelMatrixWriters`：環境問題。本機為了跑 controller 測試 build 了 `ml-controller/worker-dist`（gitignored），被這支測試掃到；CI 的 worker job 不會 build 它。刪掉後 2/2 通過。
- controller 相關 14 個檔（這次改到的 test 檔）：431 passed。

## 11/30 複核後修正：P7 接回「只縮新買」

### 問題
merge A 之後，單檔上限不再經過 gauge 換算，P7 也就完全不起作用。彙總出來的 maxPositionPct 只寫進 log／audit，沒有任何 sizing 讀它。Wei 選的是「P7 維持現行做法（只影響新買）」。

### 做法：套在新買的單檔上限，不套曝險
- `riskChain.mergeNewBuyNameScale`（`NEW_BUY_SCALE_LAYERS = ['P7']`）：在 gauge 上換算成比例，結果是 `newBuyNameScale`（沒觸發時為 1，P7 觸發時為 `layer7ScaleRatio`）。halt 中的 P7 不讀，因為 halt 本來就會關掉新買。
- `riskNameCap(cap, halt, newBuyScale = 1)`：比例無效時 fail-closed，回傳 0。
- 只有兩個新買的 sizer 會傳這個比例：
  - `paperEntryTasks.ts` 的 `effectiveMaxPositionPct`：餵給 `l4TargetExecutionDecision`（只產生 buy／add／skip）和 allocator 的 `max_pct_portfolio`；
  - `l4RotationGate.ts` 的 `nameCap`：換股的替補買進。
- **不傳**的地方：
  - `l4AccountContext` 的 `name_cap`；
  - `paperEntryTasks` 的 replan 檢查（第 552 行）。
  - 原因：L4 plan 也會用 name_cap 限制已持有部位（`l4_portfolio.py:109-113`）。如果 P7 進到這裡，plan 會去減碼現有持股，等於 P7 造成賣出。
- E 和 de-risk 目標都不受 P7 影響。
- **為什麼選單檔上限，不選新買曝險**：base 的 P7 就是「單檔上限 × layer7ScaleRatio」（`resolveCircuitAdjustedSingleNameCap`）。P7 單獨觸發時，新做法的數值跟 base 完全相同（0.25 × 0.3 = 0.075）。
  - 如果改套新買曝險：綠燈時新買曝險變成 E × 0.3（0.95 → 0.285），單檔仍可到 0.25，力道和形式都跟 base 不同。
- **跟 base 的差異**：base 的 P7 也會壓 plan 的 name_cap，所以會連帶減碼現有持股。這次刻意不做這部分，完全照 Wei 的「只影響新買」。
  - P7 和 P5 同時觸發時：base 取兩者最嚴（0.25 × min(0.5, 0.3)）；現在 P5 縮 E、P7 縮單檔，各管各的。

### 測試
- `riskPositionSizing.test.ts`：`riskNameCap` 的比例、比例無效時 fail-closed、`mergeNewBuyNameScale` 只讀 P7。
- `riskAccountExposure.test.ts`「P7 shrinks only the new-buy name cap…」：觸發真的 P7（5 個全錯的 cohort），E 和 exposureInputs 跟沒有 P7 時相同，持股剛好在 E 時 de-risk 的 required 為 false，新買單檔上限 = 0.075。
- `paperEntryWiringBehaviour.test.ts`「P7 entry…」：P7 觸發時，account 的 `name_cap` 仍是 0.25、`exposure_cap` 仍是綠燈目標；allocator 的 `max_pct_portfolio` = 0.075，下單目標 = 0.075 × NAV。
- `l4RotationGate.test.ts`（FILL-WINDOW-EXTEND）：單檔上限有兩個來源，`maxSingleNamePct` = 0.075 或 `newBuyNameScale` = 0.3。兩種情況下替補都只能準備 1 張，credit 不夠，gate 不放行。這也補上了 rotation gate name cap 原本沒有測試覆蓋的缺口。

### 寫進 PR 描述（後續項目）
- P6 讀的是 `screener_momentum_snapshots` 最新一列，沒有套盤前截止。盤中如果有人重跑 screener，E 可能在盤中變動。正常排程下不會發生。
- 最小賣出門檻會留下殘留超額：最壞 NT$29,840，約 NAV 的 3.1%。E 很小時（例如 0.04），殘留最多可到目標的約 78%。
- 帳戶層的盤前截止是**每次用 SQL 截止條件重算**（P5 `created_at < 今天 09:00 TW`、P1 `date < 今天`），**不是存快照**。
- Mutation 7 個全部讓新測試 fail：entry 端拿掉 P7、P7 放回 E、P7 放進 plan name_cap、chain 不回報 P7、rotation gate 拿掉 P7、rotation gate 忽略 name cap、rotation gate 忽略 maxSingleNamePct。腳本是 scratchpad 的 `p7_mutations.py`。
- tsc 兩組都通過。Worker node:test 全套（設 `NAV_TEST_PYTHON`，已裝 frontend、沒有 worker-dist）：0 失敗。這次沒有改 controller。
