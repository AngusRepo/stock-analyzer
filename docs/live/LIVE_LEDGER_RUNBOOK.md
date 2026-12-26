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
| `kind`／`amount` | 入金是 `deposit`、正數；出金是 `withdrawal`、負數；現金股利是 `cash_dividend`、正數（不計入 `net_external_flow`，計入報酬與現金對帳）。單位是新台幣**整數元**，不可以是 0 或有小數。 |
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
- **出入金與現金股利 CLI（W2）**：`tools/live/live_cash_flow.py`（預設 dry-run 只印檢查結果，加 `--apply` 才寫入；必須明確指定 `--target d1` 或 `--target pg`，不會因環境變數 `CLOUDSQL_EXECUTION_PG_DSN` 存在而隱式切換 PG；執行者 M1-c，每筆須 Wei go）。
  ```sh
  # Dry-run 檢查（不寫入；指定 --target d1 或 --target pg）
  python3 tools/live/live_cash_flow.py \
    --target d1 --flow-id dep-20270115-01 --account-scope live:sinopac:<64-hex> \
    --flow-date 2027-01-15 --kind deposit --amount 100000 \
    --source wei_manual --evidence-sha256 <64-hex>
  # 現金股利入帳補記（不算出入金、計入報酬與現金對帳）
  python3 tools/live/live_cash_flow.py \
    --target d1 --flow-id div-2330-20270715 --account-scope live:sinopac:<64-hex> \
    --flow-date 2027-07-15 --kind cash_dividend --amount 2500 \
    --source broker_statement --evidence-sha256 <64-hex> --apply
  # 確認無誤並獲 Wei go 後加 --apply 寫入（deposit/withdrawal 已關帳日期一律拒絕 live_cash_flow_date_already_closed）
  ```
- **現金對帳告警（W3）**：每次關帳前比對今日券商現金與 `昨日現金 + (上一筆後至今日)成交淨額 + (昨日未交割 - 今日未交割) + 已記錄出入金 + 已記錄現金股利`；首日（尚無上一筆 snapshot）亦會比對當日成交淨額與券商未交割清單，若券商未交割尚未更新則先不關帳，30 分鐘後重試。
  - 容許差額僅涵蓋台股整數手續費與交易稅捨入（公式來源：`worker/src/lib/paperTradeMath.ts` 手續費 `tw-equity-per-leg-floor-v1` 逐筆無條件捨去，證交稅 `calcTax` 以 `Math.round` 四捨五入；0 筆成交日容許差額嚴格為 `0` 元）。超過即**不關帳**並發 Discord 告警（`live_ledger_cash_reconciliation_mismatch`）。
  - 公司行為資料由 `market:corporate_actions:v1:<date>` 讀取；讀不到時回報 `live_ledger_corporate_actions_unavailable`（絕不靜默當成空事件）。股利入帳未補記前不關帳（`live_ledger_cash_reconciliation_dividend_event`）；透過 `--kind cash_dividend` 補記且金額對齊後即可關帳並保留股利事件原因，報酬計入股利且 `net_external_flow = 0`。除權息日另列原因（`live_ledger_corporate_action_ex_rights_review_required`）。
- **回撤停買啟用前置條件（W4）**：`trading:live_config.pause.enabled=true` **絕不可在第一筆每日 snapshot 寫入之前開啟**；否則會形成死鎖（尚無上一日 snapshot → 全面擋新買單 → 無實盤委託 → 永遠不會產生第一筆 snapshot）。須待首筆每日 snapshot 關帳完成並由 Wei 核准暫停線數字後，才可啟用 `pause.enabled=true`。
- **PG 同時寫入鎖（W5）**：PG 路徑（`PgLiveLedger`）在 `READ COMMITTED` transaction 第一步即設定 `SET LOCAL lock_timeout = '5s'` 並呼叫 `SELECT pg_advisory_xact_lock(key(account_scope))`，確保寫淨值與記出入金／現金股利完全序列化（清冊見 `scripts/cloudsql/execution_live_ledger_sql_inventory.json`）。
- migration 0005–0009 尚未套用到 prod execution D1；上線後由 M1-c 依序套用並驗證首日讀回。
