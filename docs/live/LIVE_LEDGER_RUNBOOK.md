# Live 帳本操作規定（R18／NEW-H1g）

> 對象：Wei。依據：`ml-controller/services/live_ledger.py`、migration `0007_live_ledger.sql`（Wei 10/29 核准規則）。
> 實盤帳本和 Paper 帳本完全分開。實盤報酬用「扣掉出入金後」的 return index 計算，所以出入金一定要照下面的規定記錄。

## 1. 出入金一定要在當天的 snapshot 之前記錄
- 每個交易日收盤後，系統寫一筆 `live_daily_snapshots_v1`（當天的 NAV 和 return）。寫入後，那一天就**關帳**。
- 出入金（`live_cash_flows_v1`）要記在**入帳日（flow_date）當天收盤後、snapshot 寫入之前**。
- 已經關帳的日期不能補記。系統會拒絕，錯誤是 `live_cash_flow_date_already_closed`。
  - 原因：那一天的報酬已經固定，補進去的金額不會進任何一天的 return index，報酬就會被高估或低估。
- 週末或假日入帳的金額，也記在實際的入帳日，算進下一個 snapshot。snapshot 會加總「上一個 snapshot 日之後、到這一天為止」的所有出入金。

## 2. 每筆出入金的欄位
| 欄位 | 規定 |
|---|---|
| `flow_id` | 自己取的唯一編號，最長 128 字。同一個編號重送，內容一樣就是同一筆（冪等）；內容不一樣會被拒絕（`live_cash_flow_conflict`）。 |
| `flow_date` | `YYYY-MM-DD`，券商實際入帳日。 |
| `kind`／`amount` | 入金是 `deposit`、正數；出金是 `withdrawal`、負數。單位是新台幣**整數元**，不可以是 0 或有小數。 |
| `source` | `wei_manual` 或 `broker_statement`。 |
| `evidence_sha256` | 對帳單或轉帳憑證檔案的 sha256（64 位 hex）。原始檔自己保存，不放進 repo。 |

## 2a. snapshot 的持股報價
- 和 Live intake 同一套（Wei 10/30 Q1）：當天有成交用券商 snapshot 的最後成交價；當天沒成交，用券商合約表 `update_date` 為當天的參考價。合約表不是當天的或 `trading_suspended` 不給報價，那一天的 snapshot 就不寫（`live_ledger_mark_missing:<代號>`）。
- snapshot 的 `marks` 逐檔記下價格、日期和來源（`shioaji_snapshot_last_trade` 或 `shioaji_contract_reference_price`），事後可以查是哪一種報價。

## 3. 記錯或漏記
- 已經寫入的出入金和 snapshot 都**不能改、不能刪**（append-only）。
- 當天還沒關帳就發現記錯：不要再送一筆同 `flow_id` 的不同內容，先停下來回報，由 parent 判斷。
- 已關帳的日期漏記：系統不會接受補記。先按 pause（D-7）停止 Live 新委託，再回報 parent。這需要 Wei 決定怎麼處理，可能要開新的帳本 scope。

## 4. snapshot 被拒絕的情況
snapshot 寫入時會檢查下面幾件事，任何一件不成立就不寫入：
- 這段期間出入金的加總，等於 snapshot 記的 `net_external_flow`；不一致時回 `live_snapshot_flow_changed`。
- 沒有比它更晚的 snapshot；有的話回 `live_snapshot_out_of_order`。
- 它指向的上一筆 snapshot 的 sha 和帳本裡的一致；不一致時回 `live_snapshot_previous_mismatch`。

出現上面任何一個錯誤時，不要重送，也不要手動改 D1。請回報 parent。

## 5. 每日排程、對帳告警、出入金 CLI 與 PG 並發鎖（Card #963 W1–W5）
- **每日淨值排程（W1）**：GCP Scheduler `live-daily-snapshot`（`infra/gcp-scheduler-jobs.json`，交易日 TW `14:00–21:00` 每 30 分鐘觸發，預設 **PAUSED**，待 M1-c 上線並獲 Wei go 後開啟）。
  - 觸發入口：`POST /api/admin/trigger/live-daily-snapshot` → controller `POST /finlab/execution/live-daily-snapshot`（`ml-controller/services/live_ledger_runner.py`）。
  - 時間由 `trading:live_config.session.continuous_close` 推算，不寫死；`now` 或 `observed_at` 早於收盤一律拒絕（`live_ledger_observation_before_session_close`）。
  - 實盤尚未啟用（`mode='paper'` 且未開試單，或尚無任何實盤委託與歷史 snapshot）時回 `not_started`，不寫、不告警。試單期間自第一筆試單委託日起即開始記錄。
  - 同日重跑：既有紀錄驗證通過且內容相同則冪等不重寫；內容不同回報 `live_snapshot_conflict`，絕不覆蓋。
  - 失敗重試至 TW `21:00`：仍失敗時發送 Discord 告警，列明缺報價標的代號或失敗檢查碼（不含帳號或餘額）。
- **出入金 CLI（W2）**：`tools/live/live_cash_flow.py`（預設 dry-run 只印檢查結果，加 `--apply` 才寫入；執行者 M1-c，每筆須 Wei go）。
  ```sh
  # Dry-run 檢查（不寫入）
  python3 tools/live/live_cash_flow.py \
    --flow-id dep-20270115-01 --account-scope live:sinopac:<64-hex> \
    --flow-date 2027-01-15 --kind deposit --amount 100000 \
    --source wei_manual --evidence-sha256 <64-hex>
  # 確認無誤並獲 Wei go 後加 --apply 寫入（已關帳日期一律拒絕 live_cash_flow_date_already_closed）
  ```
- **現金對帳告警（W3）**：每次關帳前比對今日券商現金與 `昨日現金 + 今日成交淨額 + (昨日未交割 - 今日未交割) + 已記錄出入金`。
  - 容許差額僅涵蓋台股整數手續費與交易稅捨入（公式來源：`worker/src/lib/paperTradeMath.ts` `tw-equity-per-leg-floor-v1` 與證交稅無條件捨去；0 筆成交日容許差額嚴格為 `0` 元）。超過即**不關帳**並發 Discord 告警（`live_ledger_cash_reconciliation_mismatch`）。
  - 股利入帳、除權息日分開列原因（`live_ledger_cash_reconciliation_dividend_event`／`live_ledger_cash_reconciliation_ex_rights_event`／`live_ledger_corporate_action_*`），不併入出入金，也不靜默放過。
- **PG 同時寫入鎖（W5）**：PG 路徑（`PgLiveLedger`）在 `READ COMMITTED` transaction 第一步即設定 `SET LOCAL lock_timeout = '5s'` 並呼叫 `SELECT pg_advisory_xact_lock(key(account_scope))`，確保寫淨值與記出入金完全序列化（清冊見 `scripts/cloudsql/execution_live_ledger_sql_inventory.json`）。
- migration 0005–0009 尚未套用到 prod execution D1；上線後由 M1-c 依序套用並驗證首日讀回。
