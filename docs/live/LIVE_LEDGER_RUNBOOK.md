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
| `flow_date` | `YYYY-MM-DD`，未關帳之入帳日（所有類別包含 `cash_dividend` 與 `commission_rebate` 皆不可補記於已關帳日；若入帳當日已關帳，改填下一個尚未關帳的交易日，CLI 拒絕時會印出建議日期）。 |
| `kind`／`amount` | 入金是 `deposit`、正數；出金是 `withdrawal`、負數；現金股利是 `cash_dividend`、正數；手續費月退是 `commission_rebate`、正數（`cash_dividend` 與 `commission_rebate` 皆不計入 `net_external_flow`，計入報酬與現金對帳）。單位是新台幣**整數元**，不可以是 0 或有小數。 |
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
- **出入金、現金股利與手續費月退 CLI（W2 / R5 / R6）**：`tools/live/live_cash_flow.py`（預設 dry-run 只印檢查結果，加 `--apply` 才寫入；必須明確指定 `--target d1` 或 `--target pg`，不會因環境變數 `CLOUDSQL_EXECUTION_PG_DSN` 存在而隱式切換 PG；執行者 M1-c，每筆須 Wei go）。
  - **已關帳日期一律拒絕（R5）**：所有類別（`deposit`、`withdrawal`、`cash_dividend`、`commission_rebate`）若填寫 `flow_date <= 最新已關帳日`，系統一律拒絕（`live_cash_flow_date_already_closed`）並印出 `next_open_trading_date`；傍晚才入帳的股利或手續費月退請改記在下一個尚未關帳的交易日。
  ```sh
  # Dry-run 檢查（不寫入；指定 --target d1 或 --target pg）
  python3 tools/live/live_cash_flow.py \
    --target d1 --flow-id dep-20270115-01 --account-scope live:sinopac:<64-hex> \
    --flow-date 2027-01-15 --kind deposit --amount 100000 \
    --source wei_manual --evidence-sha256 <64-hex>
  # 現金股利入帳補記（不算出入金、計入報酬與現金對帳；若當日已關帳請填下一個未關帳交易日）
  python3 tools/live/live_cash_flow.py \
    --target d1 --flow-id div-2330-20270715 --account-scope live:sinopac:<64-hex> \
    --flow-date 2027-07-15 --kind cash_dividend --amount 2500 \
    --source broker_statement --evidence-sha256 <64-hex> --apply
  # 手續費月退補記（R6：正數、不算出入金、計入報酬與現金對帳）
  python3 tools/live/live_cash_flow.py \
    --target d1 --flow-id rebate-20270215 --account-scope live:sinopac:<64-hex> \
    --flow-date 2027-02-15 --kind commission_rebate --amount 534 \
    --source broker_statement --evidence-sha256 <64-hex> --apply
  ```
- **配股／除權／減資／現金增資人工確認 CLI（R3 / SA 定案 #1）**：`tools/live/live_corporate_action_confirm.py`（預設 dry-run，加 `--apply` 寫入 append-only 確認紀錄至既有 `broker_execution_events`，不新增 migration；PG 路徑共用 `pg_advisory_xact_lock(account_scope)` + `5s` 逾時）。
  - 遇到配股、除權、減資、現金增資時，每日關帳先停在「待人工確認」（`live_ledger_corporate_action_pending_manual_confirmation`）並告警，絕不靜默卡死亦不自動猜數字；須由 M1-c 取得 Wei 核准原文後寫入確認，確認後若現金與持股亦對齊即可乾淨關帳（金額不對仍會阻擋）。
  ```sh
  python3 tools/live/live_corporate_action_confirm.py \
    --target d1 --confirmation-id ca-2330-20270715 \
    --account-scope live:sinopac:<64-hex> --business-date 2027-07-15 \
    --symbol 2330 --event-type ex_rights \
    --wei-approval-text "Wei 核准 2027-07-15 2330 除權關帳確認" \
    --evidence-sha256 <64-hex> --apply
  ```
- **持股與現金雙重對帳告警（W1 / W2 / W3 / R2 / R5）**：
  - **關帳前先比對持股（W2 / SA 定案 #3）**：呼叫共用 `live_position_alignment.check_broker_ledger_alignment` 比對系統帳本股數與券商實際持股；任一標的股數不一致（含成交晚到或 Wei 緊急手動賣出）即拒關（`live_ledger_holdings_mismatch`）、停買並發告警（列明檔號與股數差），30 分鐘後重試（賣單照常）。若為 Wei 緊急手動賣出（W1），待共用持股對齊流程（`align_ledger_with_broker`）完成後，即可乾淨關帳並接續原報酬（不算入金）。
  - **現金對帳（W3 / R2 / R6）**：比對今日券商現金與 `昨日現金 + (上一筆後至今日)成交淨額 + (昨日未交割 - 今日未交割) + 已記錄出入金 + 已記錄現金股利 + 已記錄手續費月退`。首日（尚無上一筆 snapshot）依台灣交易日曆（跳過週末與假日）計算每筆成交的 T+2 交割日，僅拿**尚未交割（`settlement_date > today`）**的成交比對券商未交割清單，已交割舊成交不再卡死首日開帳（R2）。
  - 容許差額僅涵蓋台股整數手續費與交易稅捨入（公式來源：`worker/src/lib/paperTradeMath.ts` 手續費 `tw-equity-per-leg-floor-v1` 逐筆無條件捨去，證交稅 `calcTax` 以 `Math.round` 四捨五入；0 筆成交日容許差額嚴格為 `0` 元）。超過即**不關帳**並發 Discord 告警（`live_ledger_cash_reconciliation_mismatch`）。
  - 公司行為資料由 `market:corporate_actions:v1:<date>` 讀取並檢查 `covered_symbols`（R5）；讀不到時回報 `live_ledger_corporate_actions_unavailable`；實盤持股不在 `covered_symbols` 時若金額對齊仍可關帳，若金額不符則明確回報 `live_ledger_corporate_actions_symbol_not_covered:<代號>`。股利事件日尚無入帳差額時註記 `live_ledger_dividend_not_yet_settled`（「股利尚未入帳」）；入帳未補記前拒關（`live_ledger_cash_reconciliation_dividend_event`）；透過 `--kind cash_dividend` 補記且金額對齊後關帳並保留事件原因。
- **回撤停買啟用前置條件（W4）**：`trading:live_config.pause.enabled=true` **絕不可在第一筆每日 snapshot 寫入之前開啟**；否則會形成死鎖（尚無上一日 snapshot → 全面擋新買單 → 無實盤委託 → 永遠不會產生第一筆 snapshot）。須待首筆每日 snapshot 關帳完成並由 Wei 核准暫停線數字後，才可啟用 `pause.enabled=true`。
- **PG 同時寫入鎖（W5）**：PG 路徑（`PgLiveLedger`）在 `READ COMMITTED` transaction 第一步即設定 `SET LOCAL lock_timeout = '5s'` 並呼叫 `SELECT pg_advisory_xact_lock(key(account_scope))`，確保寫淨值、記出入金／股利／手續費月退與寫人工確認完全序列化（清冊見 `scripts/cloudsql/execution_live_ledger_sql_inventory.json`）。
- migration 0005–0010 尚未套用到 prod execution D1；上線後由 M1-c 依序套用並驗證首日讀回。
