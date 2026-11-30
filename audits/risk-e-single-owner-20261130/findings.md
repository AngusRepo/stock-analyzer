# RISK-E-SINGLE-OWNER findings（11/30 一，worktree HEAD 96f9c9d5 = origin/main）

## 語意規格（audits/risk-cap-utilization-20261130/replay_risk.py limits()，merge A）
- E = levelTarget × min(1, min(P1pos, P5pos, P6scale×base)/base)；base = circuit.maxPositionPct(0.08)
- name cap = risk_config.position.maxSingleNamePct (0.25) 固定；P3/P4 不再進 E 也不進 name cap
- halt（market black/blocked、P1 halt…）→ E=0、name=0
- brief 另加 P7 進 E（replay 未建模 P7）

## 現況程式（已讀）
- riskChain.ts:94-121：所有層 maxPositionPct 取 min；targetExposurePct 直接 = marketRisk.targetExposureCap（:141）
- 層：S1 halt；P1 scale(cc.maxPositionPct×mult)/halt；P2 只改 conf 或 fail-closed halt；P3/P4（canonicalMarketRestriction）pos min；P5 ×scale；P6 ×zone scale；P7 ×layer7ScaleRatio；P8 halt
- failClosedRiskCheck：halt + pos 0
- riskPositionSizing.ts resolveCircuitAdjustedSingleNameCap = 0.25 × min(1, cb.pos/0.08)
- intradayPortfolioRisk.ts:158 mergeIntradayPortfolioRisk（P9 overlay）：target min、pos min

## E consumer 盤點（96f9c9d5；brief 列 3 處，實際更多）
讀 cb.targetExposurePct（改 riskChain 後自動變 E）：
- l4AccountContext.ts:26 exposure_cap → controller risk_envelope → OPB arm × fraction
- paperEntryTasks.ts:554（非 daily-plan owner 的 replan 檢查）、:953/:965（市場 context、legacy fiveSlot targetExposureCap）、:1142 riskExposureCap
- l4RotationGate.ts:103
- paperExitTasks.ts:1431-1455（EOD de-risk）、:1904-1907（盤中 de-risk）；觸發 = cb.deRiskExistingPositions（marketRiskRuntime.ts:346，level ≥ orange）
- intradayPortfolioRisk.ts:163-172（P9 overlay，min）
- pendingBuyOrchestrator.ts:1103/:1149（audit 字串、pending meta）
讀 gauge 換算單檔上限（resolveCircuitAdjustedSingleNameCap）：
- l4AccountContext.ts:26-28、paperEntryTasks.ts:552-553、:582-586（→ :1125/:1143/:1217/:2336/:2354）、l4RotationGate.ts:78-79、dailyMarketRiskPacket.ts:26-28（不在 identity）
identity closure（native_identity_inputs 239 檔）：上述除 dailyMarketRiskPacket.ts、riskTypes.ts 外全部在內；l4_portfolio.py／l4_distribution_runtime.py／l4_opb_selection.py 在 allocator_source_identity。

## controller locked
- l4_distribution_runtime.py:229 locked = account.locked_symbols ∪ 池外持股；:245 再加「缺 L3 evidence 的持股」
- l4_portfolio.py:123 lower.sum() > exposure_cap → raise；prod 9/21 起 66 筆計畫無 locked（稽核已證實）
- l4_sealed_execution.py:106 feasible() 用 c['exposure_cap']
- 測試 test_strategy_nav_distribution.py:225 預期 raise（killSwitch＋池外持股 fixture）
- PAPER_DAILY_PLAN_OWNER=premarket_once_v1（wrangler.toml:134）→ 持股一律 forbidden_buys（l4AccountContext.ts:95）

## prod KV（11/30 唯讀，scratchpad 快照）
- circuit：maxPositionPct .08、highVolReducedPosPct .04、drawdownScaleStart .03／Halt .15、mddMultFloor .2、layer7ScaleRatio .3、positionScales{highVol .5, severeHighVol .5, momentumZone{RED .3,YELLOW .7}, lossStreak .5}；**無 lossGuard**
- risk_config.portfolio：green .95／yellow .68／orange .45／red .2／black 0
- risk_config.position：maxPerSector 2、maxSingleNamePct .25、corr .7／60、minCorrelationOverlap 20
- trading:config.position.maxPositions 5；risk_config.order.maxDailyBuyOrders 5（每日下單數，不同概念）
- controller MIN_RETURN_OBSERVATIONS=20 寫死（l4_numeric_contract.py:10），與 KV minCorrelationOverlap 20 同值兩個 owner

## prod 早盤 risk audit（execution-db，EXPLAIN = SEARCH idx_risk_audit_trigger）
| 日 | level | 現行 E | 層 | merge A 的 E |
|---|---|---|---|---|
| 11/29 | red | .20（單檔 .0625×5=31%>20%，E 綁） | P3,P5 | .20×.5=.10 |
| 11/26 | red | .20 | P3,P5,P6 YELLOW | .20×min(.5,.7)=.10 |
| 11/25 | black | 0 halt | | 0 |
| 11/24 | red | .20 | P3,P5,P6 RED | .20×.3=.06 |
| 11/18、11/17 | red | .20 | P3,P5,P6 RED | .06 |
→ 現況 regime 下 merge A 把 E 從 20% 降到 6–10%；NAV≈95 萬 → 5.7–9.5 萬，minPositionValue 3 萬 → 最多 1–3 檔。P5 目前是 legacy（無解除期限），lossGuard 由 M1-c 12/1 後上線。

## 補充重播（replay/replay_e.py，基底 = 第 2 階段 replay_risk.py）
- 第一輪瑕疵（已修）：floor 抬高 plan cap 後，買進預算用了被抬高的 cap，de-risk 賣掉後又買回（AfE k0 7/08 紅燈收盤持倉 65%）。prod l4TargetExecutionDecision 是 min(plan cap, 當下 E)，replay 改成同語意後全部重跑。
- 第二個瑕疵（已修，run2.sh）：AfEany 第一版在 blocked 日（halt → E=0）把持股全賣（23 筆 derisk 出在 blocked）。prod marketRiskRuntime.ts:339-347 在 blocked 時只有 config-degraded 才 de-risk，halt 只停買不代表賣到 0。de-risk 目標改用 halt 前的 E（lim['Ed']），blocked 日不賣。

## 設計約束（由上推得，已讀程式證實）
- 現行 riskChain.ts:141 targetExposurePct 在任何 halt 時仍是市場 target（不歸 0）；buy 端靠 cb.halt／buys_halted 停買（l4AccountContext.ts:26 exposure_cap = halt?0:target）。
- 因此 E（targetExposurePct）必須是「halt 前」的值：E = marketTarget × min(非 halt 的 P1/P5/P6/P7 縮放)。halt／fail-closed 的層（maxPositionPct=0）只貢獻 halt，不進縮放；否則 P2 證據缺失、P8、S1、任一層 fail-closed 都會讓 de-risk 在橘燈日賣到 0。

## 補充重播結果（out/，5 個起始日位移；P、A 與 out_replay2 逐位相同）
| 系列 | 定義 | 報酬均 | 相對 P | 勝 | MDD 均 | 持倉均 | 無計畫日 | derisk 筆 |
|---|---|---|---|---|---|---|---|---|
| P | prod 現況 | −1.23 | 0 | – | −6.40 | 36.4% | 6–8 | 7–10 |
| A | merge A（FULL） | −0.85 | +0.37 | 4/5 | −5.98 | 32.2% | 13–17 | 5–11 |
| Af | A＋locked floor | −0.86 | +0.36 | 4/5 | −5.99 | 32.2% | 0 | 5–11 |
| AfE | Af＋de-risk 目標＝E（halt 前），觸發橘燈以上 | −0.62 | +0.61 | 5/5 | −6.13 | 29.3% | 0 | 10–16 |
| AfEany | Af＋de-risk 目標＝E，超過 E 就減（blocked 不賣） | −0.80 | +0.43 | 5/5 | −6.12 | 29.0% | 0 | 11–17 |
- floor 只消掉無計畫日，報酬不變（A 的無計畫日幾乎全是 replay 池外持股無 Ê 的 artifact）。
- AfE vs AfEany 只差 5 筆黃燈 de-risk，−0.18 pp，在雜訊內（P 本身跨位移差 4.3 pp）。
- 檢查：AfEany 非 blocked 日收盤持倉超過 E+3pp 的天數 0；AfE 5 天（8/31 黃燈，trigger 不含黃燈）。
- 限制：期間沒有綠燈日；P7 未建模；P5 用 lossGuard 候選值，不是 prod legacy。

## prod 唯讀 consumer 對照（prod_readonly/harness.mts，11/30 一 16:5x，舊 = 96f9c9d5 detached worktree，同一份查詢快取）
- harness：D1 只放行 SELECT/WITH，每句先 EXPLAIN；base table 全表 SCAN 一律拒絕（小表白名單：單一帳戶表＋l4_replan_outbox_v1 28 列）；KV 只讀，put/delete 攔下不執行（實際 0 次）。新舊各 8–10 句，拒絕 0。
| consumer | 舊 | 新 |
|---|---|---|
| riskChain E（targetExposurePct） | 0.20（red） | 0.10 = 0.20 × P5 0.5（inputs {P5:.5}）|
| 單檔上限 | 0.0625 | 0.25 |
| l4AccountContext risk_limits | exposure .2／name .0625 | exposure .1／name .25／min_correlation_overlap 20 |
| de-risk（red 觸發） | 目標 .2，持倉 10.43% → 不減 | 目標 .1 → 減 2206 約 NT$4,046 |
| dailyMarketRiskPacket | exposure .2／name .0625 | exposure .2／name .25（市場 packet 不含帳戶層） |
- P5 目前 3/3 停損虧損（legacy，無解除期限）。上線後第一個交易日 de-risk 會小幅賣出 2206，屬 Wei 選的「目標改 E」語意；lossGuard 先上線的話 P5 可能已解除。

## controller 測試（11/30 一晚）
- l4 子集新舊相同（18 failed＋2 errors 全是既有）。
- 第二批 32 檔：新增 2 個失敗都在 `tests/test_r13_allocator_archive_replay.py`，原因是測試預期「鎖定權重 > cap 時 allocate 丟錯」。floor 後改為出計畫；`tools/r13_allocator_archive_replay.py` 的 aud1 旗標由輸入推得，floor 後仍為 true。兩個測試改成 floor 語意：exposure_cap .2＋鎖定 C .3 → status plan、exposure_after .3、positions_after 1；exposure_cap 0＋鎖定 → 無 run_error、days_refused 0、allocate_errors 0，aud1_zero_cap_with_locked 仍記 1 天。22 passed。
- `tests/test_strategy_nav_distribution.py:225` 仍引用舊錯誤字串，但該測試已 retired/skip，不改。

## subagent 獨立驗證（11/30 一晚）與後續處理
- 確定問題 1（已證實、已修）：`l4_opb_arm_replay.py:312` 直接用凍結 snapshot 的 `risk_limits` 重解。部署前凍結的 context 沒有 `min_correlation_overlap`，而 controller identity 改變後，`attach_daily_replay` 會重解整個 reward 窗口。base arm 遇到錯誤只會 raise，結果是 nightly replay 會連續多晚 failed；r13／opb_v3 這兩支離線重播也會因此壞掉。
  - 修法：`l4_position_constraints.py` 只有在 key 不存在時，才沿用當時的 numeric contract `MIN_RETURN_OBSERVATIONS`（20）。key 存在時一律讀 KV；值不合法（0、2、>window、float、None、字串）照樣 raise。
  - 測試已補，replay_e.py 的 HARD 也補上 overlap 20。
  - 這不算新增寫死的常數：沿用的就是舊 code 當時實際用的值，只套用在缺 key 的舊 context。
- 確定問題 2（預期內）：`test_release_tools::test_main_manifest_matches_its_own_source_identities` 失敗，原因是 allocator identity 改變，需要 re-pin。照 Q4 由 M1-c 在整合 branch 處理，兩份 manifest 都要更新。
- 需人判斷 1：「halt＋floor 會把 unlocked 持股賣光」。查 code 後確認是既有行為：halt 時 exposure_cap 本來就是 0，沒有鎖定持股時 allocator 會把權重全設 0，`l4TargetExitShares` 遇到 weight 0 就全賣。floor 只是讓有鎖定持股的日子跟這個行為一致，以前有鎖定持股時是 raise、沒出計畫。
- 需人判斷 2：P9 盤中 halt（`intradayPortfolioRisk.ts:69`）會把 targetExposurePct 設 0，並設 deRisk=true。這是既有設計，diff 沒有碰，跟「E 是 halt 前的值」屬於兩套語意，列為 follow-up。
- 需人判斷 3：KV minCorrelationOverlap 無效時，Worker 會 fail-closed 成 0。這個值能過 l4AccountContext 的 finite 檢查，送到 controller 才 raise，結果是整份 L4 計畫失敗。prod 目前是 20，有效。
- 其他經 subagent 確認沒問題的點：
  - E 公式
  - 舊函式沒有殘留引用
  - 單檔上限各讀者一致
  - floor 不會多出買進額度（l4TargetExecutionDecision 取 min(plan cap, 今天 E)）
  - controller、sealed、Worker 三處的 floor 語意一致
  - de-risk 讀 E
  - audit 自動序列化
  - paperEntryTasks 改動範圍

## controller 全套新舊對照（--continue-on-collection-errors，新舊同時跑）
- 只有新版失敗的 3 個：
  - `test_release_tools::test_main_manifest_matches_its_own_source_identities`：identity，re-pin 會處理。
  - `test_native_storage_equivalence::test_exact_running_behavior_release_retains_separate_identity`：execution_owner_version hash 改變，屬 identity，re-pin 會處理。
  - `test_nav_l3_mature_evidence::test_original_l3_ten_session_review_is_real_not_a_renamed_ev_gate`：全套時出 `paired_nav_previous_journal_missing`，單獨跑 2/2 pass。推論是新舊兩套同時跑互相干擾，跟這次改動無關。
- overlap 修正後，相關 45 檔補跑：629 passed、3 failed，3 個都是 base 既有失敗，沒有新增。

## Optuna／backtest 盤點（11/30 晚，subagent，我抽查證實的標 ✔）
- ✔ backtest_engine 沒有呼叫 L4 allocator：`regime_aware_allocate`（:1317）只排 slate；部位用 risk-parity；max_positions 只是逐檔進場的計數閘（:3446）。共用它的 source：sltp、screener、per_regime、l2_sensitivity、GA。
- ✔ `optuna_risk_params.py` 的 objective 只用 risk_pct 和 drawdown_halt。其他 7 個參數（max_position_pct、trail_*、min_hold_days）對分數沒有影響，卻會經 optunaConfigMerge 寫進 circuit.maxPositionPct、exit.trailMult*、sltp.trailSwitch*、position.swapMinHoldDays，等於推送隨機值（目前只到 sandbox）。
- ✔ 改 maxPositions 一定會讓 serving 驗證 fail-closed：`active8_nav_adoption.verify_current_configuration`（:278-292）逐 key 比對 digest。現有 activation schema 沒有任何一種能改 maxPositions（ALLOCATOR_KEYS 不含它）。
- ✔ `adminOptunaRoutes.ts:639` 的 `?prod=1` 加 `X-Confirm-Prod` 後門還在，repo 內沒有 caller。
- Optuna 暫停的根因（option (a) 全市場 corporate history）已經上線（#224、#241、#242），記憶檔已過時。還差這些：
  - PR #342（每週匯出）
  - GA 對全 universe 做 coverage，沒套 1/5 排除，會 infra_blocked
  - NEW-H1e（drawdownHalt 移出搜尋空間）
  - NEW-1030-10（replay／Optuna 對齊 Paper）
  - 改 scheduler json＋live resume（M1-c 執行，Wei go）
- `/optuna/*` 的 auth：ml-service 的路由已在 11/08 移除，全路由 token 驗證 #270 已 merge；現在的 `/optuna/*` 在 ml-controller，有 verify_token。Modal 端是否已部署未驗證。
- 可重用的評估器：replay_e.py 這一脈（用真的 allocator）。現有 grid 是 7-model、06-15～09-17 共 64 天，沒有綠燈日；live 用的是 core4 cohort（約 12/17～10/29）。archive 重播只有 41 天、橫跨 6 個模型，只適合當驗證。
- identity：harness 新檔、optuna_scripts、routers/optuna.py、optunaConfigMerge、adminOptunaRoutes、l4_policy_activation、tools/release 都不在 closure。

## NEW-H1f 實作後測試（11/30 晚）
- Worker 全套第一次跑：23 個失敗，只有兩類，都是 fixture：
  - 缺 `position.maxPositions`（刻意 fail-closed，prod KV 快照有 5）→ 共用 `l4NativeFixture`、各測試的原始 KV config 補 5。
  - 仍用 v1 policy → 改 v2 fixture（含 4 個 knob、circuit.positionScales、拿掉 maxPctOfPortfolio）。
    - `dailyMarketRiskPacket.test`：10/07 讀回是 v1，在測試內升成 v2（allocator 值照舊），不改原始 fixture 檔。
    - `l4NativeMorningEmerging` 的「v1 policy 由 SQL 丟掉 ROTC」測試刪除：Worker 已不接受 v1，該路徑無法再設定（後續可清 Worker 的 v1 runtime 分支，見 follow-up）。
- 修完：Worker 全套 2790 test、0 fail；tsc 通過。
- controller 全套比基準多約 33 個失敗，同兩類（controller 測試會實際叫起 Worker）：
  - `test_paired_native_session.native_config` 補 maxPositions。
  - `tests/l4_native_chain_allocator.py` 先用 `policy_v2_from_v1` 轉 v2、帳戶帶 risk_limits／fees，再在 v2 下產生 plan（Worker 比對 plan 的 policy identity，plan 必須在 v2 下產生）。
  - `services/alpha_framework.normalize_alpha_policy` 跟 Worker merge 對齊：4 個值 KV 有才帶，不補預設。
- 盤點補充（已證實）：`recommendation_service._apply_sparse_tangent_buy_selection`（:3494-3497）也讀這 4 個值，缺值用寫死 1/2/0/0。但 `apply_sparse_tangent_allocation`（:4528）在有 l4Distribution 時直接交給 L4 runtime 並 return，prod 不會走到；只在「沒有 L4」的舊路徑。KV 刪除後即使走到，值也不變。列 follow-up：舊路徑的寫死預設。
- merge A 時就有的 3 個 head 失敗（release_tools manifest、native_storage_equivalence、nav_l3_mature_evidence）單獨跑仍是 identity 雜湊差異 → re-pin 處理。

## NEW-H1f subagent 獨立驗證（11/30 晚）與處置
- prod 快照推演通過（已證實）：
  - Worker 第 1 階段、KV 還沒刪：merged view 無錯，4 值與 maxPositions=5 不變。
  - KV 刪 4 key 後：merged 無這 4 key、驗證無錯；controller normalize 不帶。
  - `prepare_policy_allocation_packet` 用 prod raw＋merged：只刪 4 個 camelCase key，next_merged 與 Worker 第 2 階段 merged digest 相同，`validate_activation_chain` 通過。controller／opbArmPrior 不會被刪。
- 抓到並已修：
  1. 3 個需要 Python 的 Worker 測試（`paperSwingNative`、`paperEntryWiringBehaviour`、`l4NativeFullChain`，CI controller shard 1 才跑）還寫 v1 policy，共 50 test 失敗。
     - 處置：`l4NativeFixture.testSupport.useV2PrivatePolicy`；allocator adapter 把測試指定的 cap 套到 v2 的 account risk_limits（v1 是取 policy 與帳戶的較小值）。
     - `l4NativeFullChain` 的 OPB 斷言改成 v2 語意：v2 只從夜間 paired replay delta 學習，一筆帳戶 reward 不會 learned_policy；v2 學習由 `test_l4_opb_v2.py` 覆蓋。
     - 結果 50/50 通過。
  2. `alpha_framework.py` 被我改成 LF（`.gitattributes` 規定不正規化，且 bytes 被 source release／allocator equivalence 綁定）→ 已還原 CRLF，diff 剩實際改動。
  3. `prepare-allocation` 只依 merged 的 camelCase key 刪 raw；raw 若存 snake_case 就刪不到 → 改成刪 raw 的所有 alias，並要求至少有一個；補測試。
- 推論、列 follow-up（不在這次範圍）：
  - admin PUT（`adminConfigCoreRoutes.ts:145`）與 snapshot restore 仍能把 4 key 寫回；restore 完全不驗證。第 2 階段 validator 禁止這 4 key 可擋 PUT；restore 不驗證是既有問題。
  - `prepare-allocation` 無法偵測 Worker 第 1 階段是否已部署（KV 有值時 merged 都有）；沒部署的話 activate 寫完 readback 會失敗，可 `--to source` 回退。部署順序要守。
  - `tradingConfig.ts:524` DEFAULT `maxPositions:5` 已是死值（mergeConfig 不用）；`recommendation_service.py:3494-3497` 無 L4 舊路徑仍寫死 1/2/0/0，`or 1.0` 會把 0 改成 1。
  - 刪 KV 後 E-7 drift 告警屬預期：新值上傳 GCS、開 manifest PR。
