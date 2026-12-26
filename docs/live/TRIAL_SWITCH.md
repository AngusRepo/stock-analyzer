# 實盤試單開關（832-TR / Card #926）

> 依據：`output/golive-r4-jan-832-20261221/SPEC.md`「附錄：試單」、Wei 2026-12-25 AQ 與 2026-12-26 AQ 決定。
> 實作模組：`ml-controller/services/live_trial.py`（由 intake、relay、submission control 與 gateway 共同引用）。
> 20 天正式 R4 gate 規則與凍結版 `docs/live/r4_gate_policy_v2.json`／`tools/live/r4_gate_check.py` 一律不動。

## 1. 預設狀態與 `trading:live_config.mode` 設計（規則 7）

- **預設關閉**：`LIVE_TRIAL_ENABLED` 未設或非 truthy 時，試單完全關閉（0 筆實盤下單能力）。
- **`trading:live_config.mode` 維持 `'paper'`**：
  - 試單期間 KV `trading:live_config.mode` **保持 `'paper'`**，不改動 `live-config-v1` schema 與 `trading_live_config_v1.seed.json`。
  - 正式 R4 gate G7 檢查 `trading:live_config.mode == 'paper'`（凍結版 `r4_gate_check.py`），兩者完全不衝突，不需在 1/22 檢查前後反覆切換 KV。
  - **正式與試單嚴格互斥（規則 1）**：
    - `mode='paper'` + `LIVE_TRIAL_ENABLED=1` → 僅接受獨立試單授權（`LIVE_TRIAL_AUTHORIZATION_JSON`），正式收據 `LIVE_GATE_RECEIPT_SHA256` 無法開啟試單。
    - `mode='live'` → 僅接受正式收據 `LIVE_GATE_RECEIPT_SHA256`，試單授權無法開啟正式實盤；若同時誤留 `LIVE_TRIAL_ENABLED=1`，一律 fail-closed 停止所有買賣送單（`live_trial_conflicts_with_formal_mode`），並**立即發出每日一次告警**且於收盤後照常執行未送賣單掃描。
    - **即使 `LIVE_TRIAL_ENABLED` 關閉**，正式 `resume()` 與狀態重驗也會拒絕任何等於現有試單授權雜湊、或曾在控制鏈試單紀錄出現過的值（`live_formal_receipt_conflicts_with_trial_authorization`）。

## 2. 獨立試單授權格式（規則 1–2）

放在 controller 與 gateway 的 env / Secret `LIVE_TRIAL_AUTHORIZATION_JSON`（無任何預設金額或預設值，所有欄位皆由 Wei 明確填寫）：

```json
{
  "schema_version": "live-trial-authorization-v1",
  "start_date": "<Wei 填 YYYY-MM-DD>",
  "end_date": "<Wei 填 YYYY-MM-DD>",
  "max_single_order_twd": "<Wei 填正數>",
  "max_cumulative_buy_twd": "<Wei 填正數>",
  "max_concurrent_symbols": "<Wei 填正整數>",
  "controller_release_sha": "<40-char lowercase git commit SHA matching controller STOCKVISION_SOURCE_SHA>",
  "gateway_release_sha": "<40-char lowercase git commit SHA matching gateway STOCKVISION_SOURCE_SHA>",
  "wei_approval_text": "<Wei 核准原文（不得以 < 開頭）>",
  "wei_approved_at": "<Wei 填含時區 ISO-8601 時間，如 2027-01-14T20:00:00+08:00，不得晚於現在>"
}
```

- **雙服務獨立版本 SHA**：`controller_release_sha` 與 `gateway_release_sha` 分別對應 controller 與 execution gateway 各自映像內的 `STOCKVISION_SOURCE_SHA`；兩端各自只比對自己的欄位，同時由完整 JSON 算出完全相同的授權雜湊 `trial_authorization_sha256`。
- **嚴格 Fail-Closed 檢核**：任一欄位缺漏、出現未知欄位、格式錯誤、金額 ≤ 0、檔數 < 1、日期區間倒置、`wei_approval_text` 以 `<` 佔位字開頭，或 `wei_approved_at` 晚於現在時間（開啟時與每筆送單前皆檢查，`trial_authorization_wei_approved_at_future`），一律拒絕。
- 授權摘要 `trial_authorization_sha256` 使用 domain-separated SHA-256（`live-trial-authorization-v1:<canonical JSON>`），且不得與 `LIVE_GATE_RECEIPT_SHA256` 相同。

## 3. 逐筆檢查、累計口徑與降級只賣（規則 3–4 & Wei 12/25 AQ）

- **每筆送單前重新讀取並驗證授權與三個上限**（intake `_send`、relay、gateway `validate_execution_packet` 與 `_SUBMIT_LOCK` 內皆重驗）：
  - 超過單筆金額上限（`trial_single_order_cap_exceeded`）
  - 超過累計買進上限（`trial_cumulative_buy_cap_exceeded`）
  - 超過同時持股檔數上限（`trial_max_concurrent_symbols_exceeded`）
  - 一律**直接拒絕，不縮小張數／股數後再送**；讀取累計或持股資料失敗亦一律拒絕買單。
- **上限金額與累計口徑**：
  - 上限金額僅計算 `股數 × 委託限價`（不含手續費與交易稅）。
  - 凡已送到券商之買單（包含在途、`UNKNOWN`、`CANCELLED`，以及「撤單失敗」後被標成 `REJECTED` 但已有 `broker_order_id` 或 `filled_shares > 0` 的單）一律以**委託全額**計入累計買進與當日檔數；僅「沒有券商委託編號且成交 0 股」的未送出拒絕單才不計入。
  - **停止後換新授權之累計重算**：一鍵退回紙上並簽發新授權重開後，gateway（依新 `approval_scope`）與 intake（排除 `<= last_pause_at` 之舊授權買單）皆從 0 起算新授權的累計買進額度。
- **到期（`today_tw > end_date`）或達到累計買進上限後**：
  - 買單一律拒絕（`trial_authorization_expired` / `trial_cumulative_buy_cap_exceeded`）。
  - 賣單與停損不受金額與檔數上限限制，到期後賣單仍可照常平倉。
- **未到開始日（`today_tw < start_date`）**：買單一律拒絕（`trial_authorization_not_started`），既有試單持股的賣單與停損仍照常送出（無系統買進紀錄時自然為 0 筆）。
- **5 秒封包延遲與鎖內讀寫次數（含試單）**：
  - Gateway 在 `_SUBMIT_LOCK` 內的登記前剩餘 TTL 檢查（`execution_packet_expired_before_reserve`）位於**所有試單與賣單鎖內讀取之後**、登記 intent（`reserve_intent`）之前：
    - 試單買單在鎖內額外多執行 **2 次帳本讀取**（`scope_buy_notional`、`open_buy_symbols`）；
    - 試單降級賣單在鎖內額外多讀取 **控制紀錄**（`_assert_allowed_in_lock` / `_read_control_state`），再加賣單帳本讀取（`system_position_ledger`）；
    - 登記與送單階段則執行 `reserve_intent`、`list_legs`、`claim_leg` 與 `mark_submit_ack`（寫入數同正式路徑）。
  - 若因 D1／KV 延遲導致登記前剩餘 TTL 不足，或登記後全部 leg 皆 `REJECTED` 且無委託編號／零成交，賣單於當日換新 `idempotency_key` 重送（`:sdr:N`）；多 leg 賣單僅部分送出時，未送股數當日以新 key 補送（`:rem:N`）並獨立發告警（不受降級「一天一次」告警去重影響）。
- **降級只賣模式（Wei 12/25 & 12/26 AQ）**：
  - 只要同時符合三個條件：（a）控制紀錄（`live_submission_control_v1`）可讀、（b）最新一筆是本次試單的開啟（依**開啟時存下的授權雜湊**判斷，而非拿新授權比對）、（c）從未按過停止（該授權雜湊未被 pause 撤銷），遇到以下任一授權／開關異常皆進入降級只賣模式（`degraded_sell_only`）：
    - 換版後 `STOCKVISION_SOURCE_SHA` 與授權不符（`trial_release_sha_mismatch`）
    - 授權讀不到或為空（`trial_authorization_read_failed`／`trial_authorization_missing`）
    - 授權內容壞掉（例如少欄位 `trial_authorization_keys_invalid`、金額非數字 `trial_authorization_max_single_order_twd_invalid`、核准文字為空 `trial_authorization_wei_approval_text_invalid` 等）
    - 已換成另一份有效新授權但尚未重新開啟（`trial_authorization_changed_since_resume`）
    - 重新部署時漏設 `LIVE_TRIAL_ENABLED`（`live_trial_disabled`；若控制表內沒有進行中的試單開啟紀錄，則維持預設 `idle`、0 筆買單、0 筆賣單、0 告警）
  - 降級只賣行為：**0 筆買單**，既有試單持股的賣單與停損**照常送出**；告警（ops log + Discord webhook，每日每個原因一次，零帳號／零金額／零代號／零機密）**一律在送單有結果之後才發送**，絕不擋在送單前面；發送逾時或失敗時該筆不重試，記一行 `logger.error`，留待下一輪重試。
  - 若三個條件任一不成立（**已按過一鍵停止**、**控制紀錄讀不到**、或**沒有進行中的試單開啟**）：買單與賣單皆為 **0 筆**，控制紀錄讀不到時同步發出 Discord 告警。

### 換版／重新部署後的重新開啟順序

> 必須依序執行：**收盤後按停止 → Wei 簽新授權 → 部署 → 開啟**。切勿在盤中執行此流程，否則部署期間停損賣出會暫時全停。

1. **收盤後先按一鍵停止（`pause`）**：於收盤後（13:30 TW 後）由 Wei 按下「一鍵退回紙上」（`POST /api/admin/execution/return-to-paper`）結束舊授權並記下本次停止時間（`last_pause_at`）。
   - ⚠️ **注意**：按下停止後，當下尚未送出的賣單（包含 `RECEIVED`／`DEFERRED` 與送單前被停止的賣單）會轉為 **`BLOCKED`（`live_paused_before_send`）且不會再自動重送**；因此務必於收盤後再操作。
2. **Wei 簽發新授權**：以嚴格晚於 `last_pause_at`（且不晚於現在）的 `wei_approved_at` 簽發新的 `LIVE_TRIAL_AUTHORIZATION_JSON`，填入新版 `controller_release_sha`、`gateway_release_sha` 與上限／日期區間。
3. **部署新版並更新 Secret**：部署新版 controller／gateway 映像，同步更新兩端 `LIVE_TRIAL_AUTHORIZATION_JSON` 並確認 `LIVE_TRIAL_ENABLED=1`。
   - 若僅先部署新版而尚未按停止，系統在過渡期會自動維持 `degraded_sell_only`（**買停、賣照送**並告警），不會中斷既有持股停損。
4. **由 Wei 親自重新開啟（`resume-trial`）**：確認新授權已生效於兩端且已完成券商／系統帳本對齊（暫停後重開必檢）後，由 Wei 透過 `/bot` 管理介面點擊「開始試單」並完成二次確認（Worker 以專用 `LIVE_TRIAL_RESUME_WORKER_SECRET` 簽署含 Wei `actor` 與一次性 `request_id` 的 HMAC＋`confirmation_code` 轉發至 controller `POST /finlab/execution/resume-trial`），系統即時發出一則 Discord 通知（僅含時間與操作人），恢復正常買賣送單（新授權累計買進從 0 起算）。Controller HTTP 路由不接受直接送原始 `trial_authorization_sha256`（一律 422 拒絕）。

### 試單結束與切換正式實盤操作規定

- **試單結束後要按停止**：試單期滿或結束試單時，務必先按下「一鍵停止／退回紙上」（`POST /api/admin/execution/return-to-paper`），再關閉 `LIVE_TRIAL_ENABLED` 與移除試單授權。若未先按停止就直接關閉 `LIVE_TRIAL_ENABLED`，控制鏈最新一筆仍是進行中的試單開啟紀錄，系統會進入降級只賣模式並每日發送一次 `live_trial_disabled` 告警。
- **從試單換正式，要先按停止**：從試單切換到正式實盤（設定 `trading:live_config.mode='live'`、關閉 `LIVE_TRIAL_ENABLED`）之前，**必須先按一鍵停止**結束試單開啟紀錄，再以正式收據重新開啟（`resume`）。若未先按停止，控制鏈最新一筆仍為試單開啟（`authorization_kind='trial'`），intake 與 gateway 都會因 `authorization_kind` 不符而拒絕正式買賣送單（`live_trial_formal_authorization_mismatch`）。

## 4. 一鍵退回紙上優先權（規則 5）、開啟前檢查與帳本分離（規則 6）

- 試單共用 R17 `live_submission_control_v1` 雜湊鏈：
  - 開啟試單：僅能透過 `/bot` 管理介面「開始試單」（`POST /api/admin/execution/resume-trial`，由 Wei 主管理員 JWT 二次確認並由 Worker 簽署含 Wei `actor` 與一次性 `request_id` 的專用 HMAC＋`confirmation_code` 轉發至 controller `POST /finlab/execution/resume-trial`；任何直接送原始 `trial_authorization_sha256`、未簽章、竄改 `actor` 或重放 `request_id` 的 HTTP 請求一律 422／409 拒絕），寫入 `approval_scope="trial-authorization-v1:<sha>"`。每次成功新開啟試單時，系統即時發送一則 Discord 通知（僅含台北時間與操作人，零機密／零金額／零雜湊）。
  - **首次啟動與暫停重開之券商檢查**：首次啟動試單（控制鏈無任何試單開啟紀錄）時，券商帳戶既有持股與未完成委託**皆必須為 0**（有持股、有掛單或讀不到券商狀態一律拒絕）；暫停後重開時，必須通過共用 `live_position_alignment.check_broker_ledger_alignment` 確認券商實際持股與未完成委託與系統帳本一致，否則拒絕並回傳差異明細與 `tools/live/live_position_align.py` 對齊指引。
  - 一鍵退回紙上：`POST /api/admin/execution/return-to-paper`（`control.pause`）永遠優先權最高，立即停止試單的所有新買單與新賣單。
  - **退回後重試舊授權一律拒絕**（`live_trial_authorization_revoked_by_pause`）：要再開必須由 Wei 簽發**新授權**（新的 `wei_approved_at` 須嚴格晚於 `last_pause_at` 且不可晚於現在，且雜湊未曾被 pause 撤銷）。
- **專用帳戶與開啟前檢查提醒（Wei 12/26 決定）**：
  - 本實盤帳戶專供程式交易使用，開始試單前帳戶持股必須為 **0**（開啟前檢查於卡 #964 / PR #917 強制執行）。
- 試單成交寫入 execution 網域的實盤帳本（`broker_execution_*`、`live_intake_orders_v1`、`live_account_observations_v1`），紙上帳本（paper 網域）照常運行、兩邊不互寫。

## 5. 實盤委託排程、開始試單入口與開啟前檢查清單（Card #964 W1–W5）

### 5.1 排程與觸發（預設全關／PAUSED）
- Controller 路由：`POST /live/intake/run`（`X-Controller-Token`＋Cloud Run IAM，與 PR #913 三個路由同一套驗證）。
  - 環境變數 `LIVE_INTAKE_ENABLED` 預設關閉（未設或非 truthy 直接回 `idle`，0 次 DB／KV 讀取、0 次 gateway 呼叫）。
  - 採用 execution D1 分散式租約（`live_intake_lease_v1`，90 秒 TTL）：重疊請求回 `already_running`；若前一輪逾時死掉，90 秒後接手的那一輪僅執行 `reconcile_only`（0 筆新單），下一輪恢復正常。
  - 單輪時間上限 **45 秒**：到時不再開始新的一筆，已送出的照常對帳。
  - 回應僅含計數與原因碼，不含帳號、金額或授權雜湊。
- Cloud Scheduler 兩個 job 皆以 **`PAUSED`** 建立（**請於試單開始日當天早上才啟用排程**，避免開始日前啟用心跳誤報；啟用排程時須同步將 `infra/gcp-scheduler-jobs.json` 對應項目的 `desiredState` 改為 `ENABLED`）：
  - `live-intake`：週一到五 09:00–13:30 TW 每分鐘執行送單與對帳（不改動紙上流程；每筆記下紙上成交時間、送出時間、延遲秒數與價差）。
  - `live-intake-close`：週一到五 13:35 TW 執行收盤對帳與當日待買單收尾，並於 13:37／13:40 TW 冪等重試（`35,37,40 13 * * 1-5`，`mode=close`，即使租約接手亦會執行收尾、**0 筆新單**；非 `ok`/`idle` 一律失敗並告警）。盤中收盤時間（`trading:live_config.session.continuous_close`，預設 13:30 TW）前呼叫 `mode=close`（即使帶 `force=1`）一律拒絕且不讀／不改任何委託。
- 告警：
  - `summary["warnings"]` 轉發至 Discord 與 ops `system_logs`（去重鍵含 order identifier／標的／原因，同輪超過 5 筆自動合併為 1 則批次告警；發送失敗時記錄 `logger.error` 並回滾去重以於下一輪重試；僅帶檔號、股數、原因，零帳號／零金額）。
  - 盤中心跳檢查由既有的 `intraday-check` 獨立執行（不靠 `live-intake` 自己報自己；即使 `intraday-check` 主流程失敗仍於 `finally` 執行心跳檢查）：僅正常非接手完成輪才計入成功，開著的交易日盤中連續 3 輪未成功執行（逾時、錯誤、`already_running`/接手循環或未被呼叫）即發 1 則告警。

### 5.2 「開始試單」入口（僅限 Wei 本人操作）
- 入口位於 `/bot` 頁面既有的實盤停止區塊（`ExecutionPaperReturn`，僅 admin 可見），Worker admin 路由 `POST /api/admin/execution/resume-trial` 嚴格拒絕匿名、非 admin、撤銷 JWT、非主管理員、未設定 `ADMIN_EMAIL`（一律 403 fail-closed）與所有 service token（排程、M1-c、任何 agent 皆不得呼叫）。
- 狀態查詢回傳依當前部署授權內容計算的 `confirmation_code`（非原始 `trial_authorization_sha256`），前端確認時回傳；Worker 須以專用密鑰 `LIVE_TRIAL_RESUME_WORKER_SECRET`（與 `ML_CONTROLLER_SECRET` 獨立）簽署 HMAC（涵蓋 `request_id`、`confirmation_code`、`timestamp` ±300s），controller 驗簽與 `confirmation_code` 任一不符即拒絕（422／409）。
- 沒有有效授權時按鈕維持不可按，並明確顯示缺漏／無效欄位。
- 按下後顯示授權內容（起訖日、單筆上限、累計上限、檔數上限），須二次確認才送出 `resume-trial`。若確認視窗開啟期間 20 秒輪詢回傳的 `confirmation_code` 或上限內容已變更，前端會立即自動關閉視窗並顯示重新檢視提示，絕不於開啟中的視窗默默替換金額。
- **停止按鈕永遠可以按**，不受開始試單流程影響。

### 5.3 開啟前 10 項唯讀檢查清單（全綠才請 Wei 按）

執行唯讀檢查工具：
```bash
# 線上唯讀檢查（不修改任何狀態、不下單、不印機密／標的／金額）
python3 tools/live/trial_preflight_check.py --live --expected-scheduler-state ENABLED

# 離線快照驗證
python3 tools/live/trial_preflight_check.py --snapshot-json <snapshot.json>
```

| # | 檢查項目 | 通過條件（全綠才可請 Wei 按「開始試單」） |
|---|---|---|
| 1 | Gateway 常駐 1 台 | `stockvision-execution-gateway` `min-instances = 1`（`max = 1`） |
| 2 | 三個開關 | `LIVE_INTAKE_ENABLED=1`、`LIVE_TRIAL_ENABLED=1`、`FINLAB_LIVE_SUBMIT_ENABLED=1`（及 `EXECUTION_GATEWAY_LIVE_RELAY_ENABLED=1`） |
| 3 | 授權欄位 | `LIVE_TRIAL_AUTHORIZATION_JSON` 10 欄齊全、無佔位字、金額／檔數為正、`wei_approved_at <= now`、日期窗有效 |
| 4 | 兩邊的 release SHA 與雙端授權一致 | Controller 與 Gateway 各自的 `STOCKVISION_SOURCE_SHA` 皆實測符合授權內對應的 `controller_release_sha`／`gateway_release_sha`，Gateway 已啟用 `LIVE_TRIAL_ENABLED`，且兩端 `confirmation_code` 完全一致 |
| 5 | `trading:live_config` | KV 可讀、通過 `validate_live_config`、`mode == 'paper'`、`pause.enabled == false` |
| 6 | 費率與報價時效 | KV `trading:config` 具 `fees.commission`、`fees.minCommission` 與 `position.executionQuoteMaxAgeMs` |
| 7 | Migration | Execution D1 已套用 0005–0011（含 `0010` 複合索引與 `0011` `live_intake_lease_v1` 共 7 張實盤表） |
| 8 | 排程狀態 | Cloud Scheduler `live-intake` 與 `live-intake-close` 狀態符合預期（上線初期為 `PAUSED`，**僅於試單開始日當天早上**由 Wei go 後啟用） |
| 9 | 控制紀錄最後一筆 | `live_submission_control_v1` 雜湊鏈完整可驗證，確認最後一筆序號、動作與時間 |
| 10 | 券商帳戶既有持股／未完成委託（僅列數量）與帳本對齊 | 僅顯示既有持股**檔數**與未完成委託**筆數**（不列標的、股數、金額與帳號）：首次啟動試單須為 **0 檔持股且 0 筆未完成委託**；暫停後重開須通過券商與系統帳本對齊（有差異請使用 `tools/live/live_position_align.py`） |
