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
snapshot 寫入時會檢查下面五項並發寫入不變量（D1 原子條件寫入；PG 於 `pg_advisory_xact_lock(account_scope)` 鎖內重驗），任何一件不成立就不寫入：
- 這段期間出入金（`deposit`／`withdrawal`）、現金股利（`cash_dividend`）、手續費月退（`commission_rebate`）的加總，以及人工公司行為確認與持股對齊紀錄摘要，皆與 snapshot 計算當時完全一致；任一項變動時回 `live_snapshot_flow_changed`。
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
- **出入金、現金股利與手續費月退 CLI（W2 / R5 / R6 / SA G1）**：`tools/live/live_cash_flow.py`（預設 dry-run 只印檢查結果，加 `--apply` 才寫入；必須明確指定 `--target d1` 或 `--target pg`，不會因環境變數 `CLOUDSQL_EXECUTION_PG_DSN` 存在而隱式切換 PG；**執行域 PG cutover 完成前（1/9–1/10 前）預設拒絕 `--target pg`**，必須明確設定 `EXECUTION_PG_CUTOVER_ACTIVE=1` 才放行，防止誤寫到尚未啟用的 PG；執行者 M1-c，每筆須 Wei go）。
  - **已關帳日期一律拒絕（R5）**：所有類別（`deposit`、`withdrawal`、`cash_dividend`、`commission_rebate`）若填寫 `flow_date <= 最新已關帳日`，系統一律拒絕（`live_cash_flow_date_already_closed`）並印出 `next_open_trading_date`；傍晚才入帳的股利或手續費月退請改記在下一個尚未關帳的交易日。
  ```sh
  # Dry-run 檢查（不寫入；cutover 前一律使用 --target d1）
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
- **持股對齊 CLI（共用 `tools/live/live_position_align.py`，PR #913 r5 + PR #916 F1/F2）**：所有手動緊急賣出、配股、減資或前一日未結 leg 的持股對齊，統一使用 `tools/live/live_position_align.py`（預設 dry-run，加 `--apply` 寫入 append-only 紀錄至既有 `broker_execution_events`；cutover 前同樣預設拒絕 `--target pg`，須 `EXECUTION_PG_CUTOVER_ACTIVE=1` 才放行；執行者 M1-c，須 Wei 核准原文與憑證 SHA-256）：
  - **手動緊急賣出（`--kind manual_sell`）**：必須填寫 `--expected-delta-shares <負整數>` 與券商對帳單實收淨額 `--net-proceeds-twd <實收淨額>`；每日關帳絕不關閉現金對帳，會將 `net_proceeds_twd` 以正常嚴格捨入容許差額逐元核對，若缺金額拒關並回 `live_ledger_manual_sell_proceeds_required`（「手動賣出金額待補」），若款項尚未進券商未交割或另夾帶未記錄現金一樣拒關。
  - **配股入帳（`--kind stock_dividend`）**：`--expected-delta-shares <正整數>`；若伴隨除權配股事件，另須執行 `tools/live/live_corporate_action_confirm.py --event-type stock_dividend --apply`。
  - **減資（`--kind capital_reduction`）**：`--expected-delta-shares <負整數>`（現金減資退還股款時加填 `--net-proceeds-twd`）；若伴隨減資事件，另須執行 `tools/live/live_corporate_action_confirm.py --event-type capital_reduction --apply`。
  - **前一日委託沒結清、股數沒有差（`--kind reconciliation`）**：`--expected-delta-shares 0`、`--broker-shares <目前股數>`，不填金額；只結清前一日 leg。
  - **券商已成交但系統漏收（`--kind missed_fill`，Card #985）**：僅限 M1-c 或 Wei 透過 CLI 執行（無 HTTP 端點、無排程、絕不自動重啟試單）。必填 `--broker-order-id`、`--shares`（`> 0`）、`--price`（`> 0`）、`--filled-at`（ISO-8601 成交時間）、`--evidence <檔案>` 或 `--evidence-note <說明>`，並提供 `--broker-shares`／`--broker-holdings` 驗證補登後持股一致（選填 `--fee`、`--tax`、`--net-proceeds`）。委託編號對不上、同筆重送新 `request_id`、超過原委託剩餘股數、已關帳日或補完後與券商持股仍不符時一律拒絕（同 `request_id` 重跑為冪等 `replay`）；補登後委託／成交／部位／現金四邊一致，當日即可正常關帳且隔日停買自動解除。
    - 同一檔有兩筆以上漏收（整股＋零股兩張委託、或一張委託多個成交價）：主要那筆照常填，其他筆寫進 JSON 檔用 `--also-fills-file <檔案>` 一起送（欄位 `broker_order_id`、`shares`、`price`、`filled_at`，選填 `fill_seq`、`fee`、`tax`）。全部加起來要等於券商持股，任一筆不合格就一筆都不寫。
    - 送單後沒收到回覆、系統裡沒有委託編號：加 `--client-tag <6 碼>`，並必填 `--symbol`、`--side`、`--trade-date`。
    - 寫到一半斷線：用同一指令重跑，會把沒寫完的部分補完。`--actor` 只接受 `m1-c` 或 `wei`。
  - **實收淨額填錯**：同一指令改成正確金額、`--expected-delta-shares 0`，加 `--supersedes-alignment-id <填錯那筆的 alignment_id>`；舊紀錄保留，只有新金額進現金對帳。當天關帳後就不能再改。
  - `--target d1`／`pg` 寫入時一定要給 `--account-scope`；一張對帳單可以用在同一天賣出的多檔股票，每檔各跑一次。
  ```sh
  # 手動緊急賣出持股對齊（必填 --net-proceeds-twd）
  python3 tools/live/live_position_align.py \
    --target d1 --account-scope live:sinopac:<64-hex> \
    --kind manual_sell --symbol 2330 --expected-delta-shares -1000 \
    --broker-shares 0 --net-proceeds-twd 995575 --business-date 2027-01-15 \
    --wei-approval-text "Wei 核准 2027-01-15 2330 手動賣出 1000 股對齊" \
    --evidence-sha256 <64-hex> --apply
  # 配股持股對齊
  python3 tools/live/live_position_align.py \
    --target d1 --account-scope live:sinopac:<64-hex> \
    --kind stock_dividend --symbol 2330 --expected-delta-shares 100 \
    --broker-shares 1100 --business-date 2027-07-15 \
    --wei-approval-text "Wei 核准 2027-07-15 2330 配股 +100 股對齊" \
    --evidence-sha256 <64-hex> --apply
  # 減資持股對齊（若有現金退還再加 --net-proceeds-twd）
  python3 tools/live/live_position_align.py \
    --target d1 --account-scope live:sinopac:<64-hex> \
    --kind capital_reduction --symbol 2330 --expected-delta-shares -200 \
    --broker-shares 800 --business-date 2027-08-15 \
    --wei-approval-text "Wei 核准 2027-08-15 2330 減資 -200 股對齊" \
    --evidence-sha256 <64-hex> --apply
  # 漏收成交人工補登（Card #985；預設 dry-run，加 --apply 寫入 D1 或 PG）
  python3 tools/live/live_position_align.py \
    --target d1 --account-scope live:sinopac:<64-hex> \
    --kind missed_fill --broker-order-id BO-20270115-01 \
    --shares 500 --price 600.0 --filled-at 2027-01-15T10:12:30+08:00 \
    --fee 427 --broker-shares 500 --business-date 2027-01-16 \
    --evidence-note "券商成交對帳單 2027-01-15 BO-20270115-01 買進 500 股 @600" \
    --evidence /path/to/broker_fill_statement.pdf --apply
  ```
- **配股／除權／減資／現金增資人工確認 CLI（R3 / SA 定案 #1 / SA G1）**：`tools/live/live_corporate_action_confirm.py`（預設 dry-run，加 `--apply` 寫入 append-only 確認紀錄至既有 `broker_execution_events`，不新增 migration；cutover 前同樣預設拒絕 `--target pg`，須 `EXECUTION_PG_CUTOVER_ACTIVE=1`；PG 路徑共用 `pg_advisory_xact_lock(account_scope)` + `5s` 逾時）。
  - 遇到配股、除權、減資、現金增資時，每日關帳先停在「待人工確認」（`live_ledger_corporate_action_pending_manual_confirmation`）並告警，絕不靜默卡死亦不自動猜數字；須由 M1-c 取得 Wei 核准原文後寫入確認，確認後若現金與持股亦對齊即可乾淨關帳（金額不對仍會阻擋）。
  ```sh
  python3 tools/live/live_corporate_action_confirm.py \
    --target d1 --confirmation-id ca-2330-20270715 \
    --account-scope live:sinopac:<64-hex> --business-date 2027-07-15 \
    --symbol 2330 --event-type ex_rights \
    --wei-approval-text "Wei 核准 2027-07-15 2330 除權關帳確認" \
    --evidence-sha256 <64-hex> --apply
  ```
- **持股與現金雙重對帳告警（W1 / W2 / W3 / R2 / R5 / F1 / F4）**：
  - **關帳前先比對持股（W2 / SA 定案 #3）**：呼叫共用 `live_position_alignment.check_broker_ledger_alignment` 比對系統帳本股數與券商實際持股；任一標的股數不一致（含成交晚到、Wei 緊急手動賣出、配股或減資）即拒關（`live_ledger_holdings_mismatch`）、停買並發告警（列明檔號與股數差並指引 `tools/live/live_position_align.py`），30 分鐘後重試（賣單照常）。若僅因前一日未結委託 leg 阻擋（股數差異為空），明確回報 `live_ledger_unreconciled_prior_day_legs` 並列出 leg 明細與 `tools/live/live_position_align.py` 指引。
  - **現金對帳與當沖證交稅（W3 / R2 / R6 / F1 / F4）**：比對今日券商現金與 `昨日現金 + (上一筆後至今日)成交淨額 + 已記錄手動賣出／現金減資實收淨額 + (昨日未交割 - 今日未交割) + 已記錄出入金 + 已記錄現金股利 + 已記錄手續費月退`。首日（尚無上一筆 snapshot）依台灣交易日曆（跳過週末與假日）計算每筆成交的 T+2 交割日，僅拿**尚未交割（`settlement_date > today`）**的成交比對券商未交割清單，已交割舊成交不再卡死首日開帳（R2）。
  - **當沖證交稅設定（F4）**：由 `trading:live_config.day_trade_eligible_account` 明示（預設 `false`＝全部賣出皆按一般 `0.3%` 證交稅計算，絕不猜測；待 1/11 M1-c 向券商確認帳戶具備現股當沖資格並獲 Wei 核准後才可改為 `true`）。開啟 `true` 時，僅針對同日同標的**整股（1,000 股倍數）**計算 `min(同日整股買進股數, 同日整股賣出股數)` 套用 `0.15%` 當沖稅，其餘賣出股數與所有零股（`< 1,000` 股）一律按 `0.3%` 計稅。
  - 容許差額僅涵蓋台股整數手續費與交易稅捨入（公式來源：`worker/src/lib/paperTradeMath.ts` 手續費 `tw-equity-per-leg-floor-v1` 逐筆無條件捨去，證交稅 `calcTax` 以 `Math.round` 四捨五入；0 筆成交日容許差額嚴格為 `0` 元）。超過即**不關帳**並發 Discord 告警（`live_ledger_cash_reconciliation_mismatch`）。
  - 公司行為資料由 `market:corporate_actions:v1:<date>` 讀取並檢查 `covered_symbols`（R5）；讀不到時回報 `live_ledger_corporate_actions_unavailable`；實盤持股不在 `covered_symbols` 時若金額對齊仍可關帳，若金額不符則明確回報 `live_ledger_corporate_actions_symbol_not_covered:<代號>`。股利事件日尚無入帳差額時註記 `live_ledger_dividend_not_yet_settled`（「股利尚未入帳」）；入帳未補記前拒關（`live_ledger_cash_reconciliation_dividend_event`）；透過 `--kind cash_dividend` 補記且金額對齊後關帳並保留事件原因。
- **回撤停買啟用前置條件（W4）**：`trading:live_config.pause.enabled=true` **絕不可在第一筆每日 snapshot 寫入之前開啟**；否則會形成死鎖（尚無上一日 snapshot → 全面擋新買單 → 無實盤委託 → 永遠不會產生第一筆 snapshot）。須待首筆每日 snapshot 關帳完成並由 Wei 核准暫停線數字後，才可啟用 `pause.enabled=true`。
- **PG 同時寫入鎖（W5 / F3）**：PG 路徑（`PgLiveLedger`）在 `READ COMMITTED` transaction 第一步即設定 `SET LOCAL lock_timeout = '5s'` 並呼叫 `SELECT pg_advisory_xact_lock(key(account_scope))`，確保寫淨值、記出入金／股利／手續費月退、寫人工確認與寫持股對齊 5 類寫入完全序列化（清冊見 `scripts/cloudsql/execution_live_ledger_sql_inventory.json`）。
- migration 0005–0011 尚未套用到 prod execution D1；上線後由 M1-c 依序套用並驗證首日讀回。
