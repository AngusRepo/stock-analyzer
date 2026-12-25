# 實盤試單開關（832-TR / Card #926）

> 依據：`output/golive-r4-jan-832-20261221/SPEC.md`「附錄：試單」。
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

## 2. 獨立試單授權格式（規則 1–2）

放在 controller 與 gateway 的 env / Secret `LIVE_TRIAL_AUTHORIZATION_JSON`（無任何預設金額或預設值）：

```json
{
  "schema_version": "live-trial-authorization-v1",
  "start_date": "2027-01-15",
  "end_date": "2027-01-19",
  "max_single_order_twd": 5000,
  "max_cumulative_buy_twd": 15000,
  "max_concurrent_symbols": 2,
  "release_sha": "<40-char lowercase git commit SHA matching STOCKVISION_SOURCE_SHA>",
  "wei_approval_text": "<Wei 核准原文>",
  "wei_approved_at": "2027-01-14T20:00:00+08:00"
}
```

- 任一欄位缺漏、出現未知欄位、格式錯誤、金額 ≤ 0、檔數 < 1、日期區間倒置、讀取失敗，或 `release_sha` 與容器建置時的 `STOCKVISION_SOURCE_SHA` 不符，一律拒絕（0 筆下單）。
- 授權摘要 `trial_authorization_sha256` 使用 domain-separated SHA-256（`live-trial-authorization-v1:<canonical JSON>`），且不得與 `LIVE_GATE_RECEIPT_SHA256` 相同。

## 3. 逐筆檢查與到期行為（規則 3–4）

- **每筆送單前重新讀取並驗證授權與三個上限**（intake `_send`、relay、gateway `validate_execution_packet` 與 `_SUBMIT_LOCK` 內皆重驗）：
  - 超過單筆金額上限（`trial_single_order_cap_exceeded`）
  - 超過累計買進上限（`trial_cumulative_buy_cap_exceeded`）
  - 超過同時持股檔數上限（`trial_max_concurrent_symbols_exceeded`）
  - 一律**直接拒絕，不縮小張數／股數後再送**；讀取授權或累計資料失敗亦一律拒絕。
- **到期（`today_tw > end_date`）或達到累計買進上限後**：
  - 買單一律拒絕（`trial_authorization_expired` / `trial_cumulative_buy_cap_exceeded`）。
  - 賣單與停損不受金額與檔數上限限制，到期後賣單仍可照常平倉（前提：R17 未 pause 且授權結構與 `release_sha` 仍合法）。
- **未到開始日（`today_tw < start_date`）**：買賣一律拒絕（`trial_authorization_not_started`）。

## 4. 一鍵退回紙上優先權（規則 5）與帳本分離（規則 6）

- 試單共用 R17 `live_submission_control_v1` 雜湊鏈：
  - 開啟試單：`POST /finlab/execution/resume-trial`（帶入 `trial_authorization_sha256`），寫入 `approval_scope="trial-authorization-v1:<sha>"`。
  - 一鍵退回紙上：`POST /api/admin/execution/return-to-paper`（`control.pause`）永遠優先權最高，立即停止試單的所有新買單與新賣單。
  - **退回後重試舊授權一律拒絕**（`live_trial_authorization_revoked_by_pause`）：要再開必須由 Wei 簽發**新授權**（新的 `wei_approved_at > last_pause_at` 且雜湊未曾被 pause 撤銷）。
- 試單成交寫入 execution 網域的實盤帳本（`broker_execution_*`、`live_intake_orders_v1`、`live_account_observations_v1`），紙上帳本（paper 網域）照常運行、兩邊不互寫。
