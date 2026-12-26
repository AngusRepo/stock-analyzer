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
    - `mode='live'` → 僅接受正式收據 `LIVE_GATE_RECEIPT_SHA256`，試單授權無法開啟正式實盤；若同時誤留 `LIVE_TRIAL_ENABLED=1`，一律 fail-closed 拒絕（`live_trial_conflicts_with_formal_mode`）。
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
- **未到開始日（`today_tw < start_date`）**：買賣一律拒絕（`trial_authorization_not_started`）。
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

1. **換版並更新授權**：部署新版 controller／gateway 映像，並更新兩端 `LIVE_TRIAL_AUTHORIZATION_JSON`（填寫新的 `controller_release_sha`、`gateway_release_sha` 與新的 `wei_approved_at`，且確認 `LIVE_TRIAL_ENABLED=1`）。
   - 在按下重新開啟之前，系統維持在 `degraded_sell_only`（**買停、賣照送**），不會中斷既有試單持股的停損賣出。
2. **先按一鍵停止（`pause`）**：由 Wei 按下「一鍵退回紙上」（`POST /api/admin/execution/return-to-paper`）結束舊授權。
   - ⚠️ **注意**：按下停止後，當下尚未送出的賣單（包含 `RECEIVED`／`DEFERRED` 與送單前被停止的賣單）會轉為 **`BLOCKED`（`live_paused_before_send`）且不會再自動重送**；既有持股須待重新開啟後由後續策略／清倉流程處理或由 Wei 手動處置。
   - 新授權的 `wei_approved_at` 必須嚴格晚於本次停止時間（`last_pause_at`）且不可晚於現在，因此建議**先按停止，再以停止後的時間點簽發新授權**。
3. **由 Wei 親自重新開啟（`resume-trial`）**：確認新授權已生效於兩端後，由 Wei 呼叫 `POST /finlab/execution/resume-trial` 帶入新授權的 `trial_authorization_sha256`，恢復正常買賣送單（新授權累計買進從 0 起算）。

### 試單結束與切換正式實盤操作規定

- **試單結束後要按停止**：試單期滿或結束試單時，務必先按下「一鍵停止／退回紙上」（`POST /api/admin/execution/return-to-paper`），再關閉 `LIVE_TRIAL_ENABLED` 與移除試單授權。若未先按停止就直接關閉 `LIVE_TRIAL_ENABLED`，控制鏈最新一筆仍是進行中的試單開啟紀錄，系統會進入降級只賣模式並每日發送一次 `live_trial_disabled` 告警。
- **從試單換正式，要先按停止**：從試單切換到正式實盤（設定 `trading:live_config.mode='live'`、關閉 `LIVE_TRIAL_ENABLED`）之前，**必須先按一鍵停止**結束試單開啟紀錄，再以正式收據重新開啟（`resume`）。若未先按停止，控制鏈最新一筆仍為試單開啟（`authorization_kind='trial'`），intake 與 gateway 都會因 `authorization_kind` 不符而拒絕正式買賣送單（`live_trial_formal_authorization_mismatch`）。

## 4. 一鍵退回紙上優先權（規則 5）、開啟前檢查與帳本分離（規則 6）

- 試單共用 R17 `live_submission_control_v1` 雜湊鏈：
  - 開啟試單：`POST /finlab/execution/resume-trial`（帶入 `trial_authorization_sha256`），寫入 `approval_scope="trial-authorization-v1:<sha>"`。
  - 一鍵退回紙上：`POST /api/admin/execution/return-to-paper`（`control.pause`）永遠優先權最高，立即停止試單的所有新買單與新賣單。
  - **退回後重試舊授權一律拒絕**（`live_trial_authorization_revoked_by_pause`）：要再開必須由 Wei 簽發**新授權**（新的 `wei_approved_at` 須嚴格晚於 `last_pause_at` 且不可晚於現在，且雜湊未曾被 pause 撤銷）。
- **開啟前檢查提醒**：
  - `held_symbols` 來自券商整個股票帳戶的持股列表。若同帳戶內有 Wei 個人既有持股，這些標的也會計入 `max_concurrent_symbols`，可能導致第一筆試單買進即觸及檔數上限；開啟前須先核對券商帳戶持股數與設定的 `max_concurrent_symbols`。
- 試單成交寫入 execution 網域的實盤帳本（`broker_execution_*`、`live_intake_orders_v1`、`live_account_observations_v1`），紙上帳本（paper 網域）照常運行、兩邊不互寫。
