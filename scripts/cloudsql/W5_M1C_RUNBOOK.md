# W5 3-Day E2E D1 vs PG16 Flow Parity — M1-c 操作手冊 (Runbook)

> 適用範圍：Card #991 (W5) / PR #982、`output/cloudsql-wiring-20261227/SPEC.md §6` 與 12/28 SA 決定 (D1–D5)。
> 原則：本地完全離線重播（Python + Node 對外網路強制 kill-switch），僅連線本機 `127.0.0.1` 的 `sv_test_*`（比對重播）或本機 Cloud SQL Auth Proxy 轉接的 `sv_trial_*`（08:45 唯讀延遲量測）；絕不連線或修改正式庫。

---

## 1. 執行時程與收據對應 (1/1 – 1/9)

| 日期 | 任務 | 模式 / 指令 | 產出收據 (`target`) |
|---|---|---|---|
| **1/1（五）** | 單日試跑（抓缺漏外部回應、量測單日耗時） | `--trade-date 2026-12-28 --allow-missing-http-diagnostic` | 診斷 JSON / MD（開診斷旗標一律 NO_GO） |
| **1/2 – 1/5** | 正式三天連續重播 (`12/28 → 12/29 → 12/30`) + 選配情境日補測 | `--days 2026-12-28,2026-12-29,2026-12-30 --carry-forward --out-gate-receipt ...` | `w5_parity_receipt.json` (`target="local_replay"`) |
| **1/2 – 1/5** | 08:45 盤前延遲專用量測（Cloud SQL Auth Proxy 唯讀探測） | `--premarket-latency-only --pg-dsn postgresql://...@127.0.0.1:<proxy_port>/sv_trial_<name>` | `premarket_0845_latency.json` (`target="trial"`, 寫明 `trial_db_name`) |
| **1/8（五）盤後** | 前一交易日 (T-1) 單日比對 | `--trade-date 2027-01-08 --prior-parity-report w5_3day_full.json --out-gate-receipt ...` | `w5_prev_day_receipt.json` (`target="local_replay"`) |
| **1/9（六）切換** | PR #981 切換閘門驗收 | 驗證 `cutover_verdict == "GO"` 且 6 組全 GO | — |

---

## 2. 環境前置檢查

1. **程式碼**：用自己的 worktree（`git worktree add --detach <路徑> <PR #982 合併後的 commit>`），不要在主 repo 目錄跑；開跑前 `git status --short` 必須是空的，否則收據的 `git_sha` 不代表實際跑的程式。
   **Python 環境**：另開一個新的 venv，不要在共用的 venv 裡加裝套件。必須同時具備以下套件（和 controller 的 `requirements.txt` 同版，再加 `psycopg[binary]`）：
   ```bash
   $PYTHON -c "import psycopg, numpy, httpx, langgraph; from google.cloud import storage; print('PYTHON_ENV_OK')"
   ```
2. **Node + `worker/node_modules`**（必須含 `esbuild` 與 `pg`）：
   ```bash
   npm ci --prefix worker
   node -e "require('./worker/node_modules/pg'); require('./worker/node_modules/esbuild'); console.log('NODE_ENV_OK')"
   ```
   > 完成後若在乾淨 worktree 內，請記得移除暫存 `worker/node_modules` 以免影響 repo hygiene。
3. **本機 PG16 實例**（必須 `LC_COLLATE=C`、`UTF8`，DB 名以 `sv_test_` 開頭）：
   ```bash
   initdb -D "$PG_DIR" --locale=C --encoding=UTF8 -U postgres --auth=trust
   pg_ctl -D "$PG_DIR" -l "$PG_DIR/pg.log" -o "-k $PG_DIR -h 127.0.0.1 -p 55620" start
   # PG_DIR、WORK_DIR、TMPDIR 都要在 FireCuda（工具會把 7 個庫各複製一份到 TMPDIR）
   createdb -h 127.0.0.1 -p 55620 -U postgres --locale=C --template=template0 sv_test_w5_replay
   ```
   - 連線字串**必須**寫成 `postgresql://postgres@127.0.0.1:55620/sv_test_w5_replay`（**禁止**加 `?host=...`，安全檢查只認 URL hostname）。
4. **完整 SQL 對照表 (`pg_sql_registry.json`)**：
   - 12/28 的入庫版只有 `execution` 和 `research`；其餘 4 組要等登記表的 PR 合併後才跑得到。
   - 確認 `ml-controller/services/generated/pg_sql_registry.json`（或 `--registry <path>`）已包含全部 6 個 cutover domains（`core` / `market` / `ops` / `execution` / `paper` / `research`）翻譯；若缺少 domain，工具會 fail-closed 報 `pg_sql_missing`。

---

## 3. 輸入清單 (Input Checklist)

在啟動重播前，請確認以下 9 項輸入全部齊備（資料目錄放於 repo 外的私有目錄，例如 `$WORK_DIR`）：

- [ ] **1. 基準日 7-Domain JSONL 匯出**（`core`, `market`, `learning`, `ops`, `execution`, `paper`, `research`）+ `1/1` 的 `market` 與 `learning` 匯出。
- [ ] **2. 未過濾日期的 `1/1 market.sqlite`**（傳給 `--official-market-sqlite`，供 §6.2 #4 每日開跑前注入當天官方 `stock_prices` 等行情列）。
- [ ] **3. 正式 KV 匯出 JSON**（含 `trading:config`、`ml:adaptive_params`、`us:leading:<day>`、`market:news_analyst:<day>` 等）。
- [ ] **4. 每日外部 Cassette JSON**（`2026-12-28.json`、`2026-12-29.json`、`2026-12-30.json`），內含：
  - `http_fixtures`（由 `w5_jsonl_to_sqlite.py --cassette-date` 從本機 D1 快照重建：盤中行情＋`canonical_trading_restrictions` 6 個官方來源＋`canonical_futures_daily` 期交所報價＋固定無休市公告＋休市表＋除權息＋可選 `--ops-sqlite` 之 `finlab_backfill_runs`；**嚴禁打證交所、櫃買、期交所官網**。產生器會自動呼叫正式解析函式 round-trip 驗證，並於 `metadata.fixture_provenance` 逐檔標明 `rebuilt_from_d1` 或 `synthetic`，收據逐檔揭露）；
  - `gcs_objects`（供 `run_pipeline_v2_from_premarket` 寫入 `core.daily_recommendations` 所需的 `morning-input.json`、`l3-receipt.json`、`l3-<checksum>.json.gz`，以 `gs://<bucket>/<blob>` 為 key）；
  - `modal_inference`（供 `run_pipeline_v2` 所需的 Modal 推論錄影，若走非 premarket 路徑）。
- [ ] **5. 12/28 – 12/30 盤後 D1 Query Insights 新寫入清單**（用來合併進 `w5_expected_daily_writes.json`，只會增加、不允許減少）。
- [ ] **6. D1 非每日句子清單審查**（`w5_expected_daily_writes.json` 的 `non_daily_exclusions`）：預設 `signed_by: null` 仍算在分母內；僅在 **Claude** 於 CR 逐句填上 `"signed_by": "claude"` 後才會移出分母。
  - **SA 12/28 #1 條件**：`market:4d28e42b`、`market:8190743f` 已由 Claude 簽名移出，**前提條件**為 4 個不恢復工作（`weekly-cleanup`、`audit-json-retention`、`retention-hot-window-drain-market-broker-rank`、`retention-hot-window-drain-market-theme`）＋`retention-hot-window-drain-market-short` 全為 `PAUSED`，任一啟用即 `NO_GO`。必須透過 `--scheduler-states` 傳入 Cloud Scheduler 實況 JSON，指令固定用 `gcloud scheduler jobs list --location=asia-east1 --format='json(name,state)' > "$WORK_DIR/scheduler_states.json"`。**不可以用 `--format=json`**：那會把每個工作的 `Authorization` header（登入 token）一起寫進檔案。檔案超過 24 小時就當作沒給，所以 Step 4、5、7 每次跑之前都要重新匯出。
- [ ] **7. 情境日定義 JSON（選配，SA D2）**：針對三天真資料不會自然觸發的低頻條件（如停牌、除權息、處置股新增／解除），在獨立資料副本上構造條件並跑真實函式（不可用單句 SQL 取代）。
- [ ] **8. 單句比對清單 JSON（必備，Step 3b 產生）**：限 `ops`/`market`/`research`/`learning`（含 `ops:144ecafb`，SA 12/28 #2 維持單句比對）；`paper`、`core`、`execution` 會直接報錯拒絕，唯一例外是登入更新 `core:36f3e4e9`（SA 12/28 #3）。
- [ ] **9. 本機 Cloud SQL Auth Proxy 轉接至 `sv_trial_*`**（僅 Step 6 的 08:45 延遲量測使用，嚴禁連正式庫）。
- [ ] **10. Cloud Scheduler 工作狀態 JSON**（`$WORK_DIR/scheduler_states.json`，供 `--scheduler-states` 驗證 SA 12/28 #1 的 5 個必停工作皆為 `PAUSED`）。

---

## 4. 指令執行順序

```bash
export REPO="/path/to/w5-worktree"          # 見 §2-1，不是主 repo
export PYTHON="/path/to/w5-venv/bin/python"  # 見 §2-1
export WORK_DIR="/path/to/private-w5-work"
export TMPDIR="$WORK_DIR/tmp"; mkdir -p "$TMPDIR"
export PG_TEST_DSN="postgresql://postgres@127.0.0.1:55620/sv_test_w5_replay"
```

### Step 1 — JSONL 轉檔為 SQLite 並建立 12/28 基準快照
```bash
# 1a) 轉出 7-domain 基準快照（將基準日之後的資料切齊到 < 2026-12-28）
$PYTHON "$REPO/scripts/cloudsql/w5_jsonl_to_sqlite.py" \
  --export-root "$WORK_DIR/exports_baseline" \
  --out-dir "$WORK_DIR/baseline_sqlite" \
  --cutoff-date 2026-12-28

# 1b) 轉出一份「未過濾日期」的 1/1 market.sqlite（給 --official-market-sqlite），ops.sqlite 給 Step 2 用（基準快照只到 12/27，查不到當天的資料抓取紀錄）
$PYTHON "$REPO/scripts/cloudsql/w5_jsonl_to_sqlite.py" \
  --export-root "$WORK_DIR/exports_20270101" \
  --domains market,ops \
  --out-dir "$WORK_DIR/official_20270101"
```

### Step 2 — 產生每日外部 Cassette（從本機 D1 重建，不打官網，自動跑正式解析函式 round-trip 驗證）
```bash
for D in 2026-12-28 2026-12-29 2026-12-30; do
  $PYTHON "$REPO/scripts/cloudsql/w5_jsonl_to_sqlite.py" \
    --cassette-date "$D" \
    --market-sqlite "$WORK_DIR/official_20270101/market.sqlite" \
    --core-sqlite "$WORK_DIR/baseline_sqlite/core.sqlite" \
    --ops-sqlite "$WORK_DIR/official_20270101/ops.sqlite" \
    --kv-json "$WORK_DIR/prod_kv_snapshot.json" \
    --out-cassette "$WORK_DIR/cassettes/${D}.json"
done
```
> 若重建後的官網回應經正式解析函式（`officialRestrictionSources.ts`、`twseApi.ts`、`twseHolidayCalendar.ts`、`schedulerPolicy.ts`、`taifex_quote.py`、`official_market_events.py`）讀回與原 D1 列不一致，產生器會直接報 `official_fixture_roundtrip_mismatch` 失敗（重播亦視為 `NO_GO`）。每個 fixture 均在 `metadata.fixture_provenance` 標明 `rebuilt_from_d1` 或 `synthetic` 並逐檔寫入收據。
> 重建只用起訖日期判斷當天有沒有效，不看 `active`：1/1 匯出時，12/28～12/30 的注意股和已恢復交易的停牌都已經是 `active=0`。
> 重播會核對每個回應的 sha256；產生後改過、或沒有標明來源的 http 回應，一律 NO_GO。要手動補回應請用 `CassetteRecorder.record_http_fixture(..., source="synthetic")`（真的從網站錄下來的才可以填 `recorded`）。
> **驗不到的**：官網當天真正回了什麼、解析函式當天有沒有漏列。收據的 `cassette_rebuild_limits` 會寫這段。
> 若當天需執行 `run_pipeline_v2_from_premarket`（寫入 `core.daily_recommendations`），請將該日 GCS 的 `morning-input.json`、`l3-receipt.json`、`l3-<checksum>.json.gz` 寫入對應 cassette 的 `gcs_objects`（可用 `CassetteRecorder.record_gcs_object(gs_uri, raw_bytes)`）並在 `metadata.premarket_input_gcs_uri` 指定 `morning-input.json` URI。
> **不要**放同一批的 `phases/*` 檢查點或 `serving-publication.json`：放了程式會從檢查點接續，推薦／寫回那段等於沒跑。

### Step 3 — 合併 12/28–12/30 新寫入清單（只增不減）
```bash
$PYTHON "$REPO/scripts/cloudsql/w5_build_daily_writes_manifest.py" \
  --input "$WORK_DIR/d1_insights_20261228_20261230.json" \
  --out "$WORK_DIR/w5_expected_daily_writes_merged.json"
```
> 預設以 repo 內的 `w5_expected_daily_writes.json` 為底，只會加句子；已簽名的 `non_daily_exclusions` 和 `accepted_gaps` 會一起帶過來。「移出分母」的簽名只認 repo 內那份檔案。

### Step 3b — 產生單句比對輸入（登入 1 句＋清理 9 句）
重播的 18 支函式不會跑到這 10 句；沒帶這份檔，`core`、`ops` 一定是 `uncovered_daily_writes` → NO_GO。
```bash
$PYTHON - "$WORK_DIR/w5_expected_daily_writes_merged.json" "$WORK_DIR/baseline_sqlite" "$WORK_DIR/w5_single_statement_probes.json" <<'PY'
import json, sqlite3, sys
from pathlib import Path
manifest, base, out = sys.argv[1:4]
sql = {(w["domain"], w["sha8"]): w["d1_sql"] for w in json.loads(Path(manifest).read_text())["writes"]}
def one(db, q):
    row = sqlite3.connect(f"file:{base}/{db}.sqlite?mode=ro", uri=True).execute(q).fetchone()
    if row is None: raise SystemExit(f"{db} 基準快照沒有可用的列：{q}")
    return row
uid = one("core", "SELECT MIN(id) FROM users")[0]
run, policy = one("ops", "SELECT run_id, policy_id FROM data_retention_runs LIMIT 1")
D = "2026-12-28"
params = {
    ("core", "36f3e4e9"): ["w5 probe", "https://example.invalid/w5.png", uid],
    ("ops", "22799f1c"): ["w5-probe-bf", D + "T05:30:00Z", 5, 3, 1000, 10, 0, "a" * 64, "completed", "{}"],
    ("ops", "dc105900"): ["w5-probe-1", policy, D],
    ("ops", "44b39238"): ["w5-probe-2", policy, D],
    ("ops", "144ecafb"): ["w5-probe-3", policy, D, "w5 probe"],
    ("ops", "9fa9d790"): [policy, "w5-probe", "running", "2026-08-01", "100", 1, 250, 250, 0, 250, 0, run, None],
    ("ops", "6fb3017e"): [policy, "w5-probe", "2026-08-01", "200", 0],
    ("ops", "e5a27e07"): ["success", 10, 10, 0, 10, 4096, "w5 probe", run],
    ("ops", "ed4fe32a"): [run, "w5-probe", "success", 10, 10, 0, 10, 4096, "2026-08-01", "100", 0, "{}", None],
    ("ops", "0e30bbcd"): [run, "w5-probe", 10, 10, 4096, "{}"],
}
Path(out).write_text(json.dumps([{"domain": d, "sha8": s, "d1_sql": sql[d, s], "params": v} for (d, s), v in params.items()]))
PY
```
> 每句都在兩邊的 savepoint 內執行後還原，不會留下資料。Step 4、5、7 都要帶 `--single-statement-probes`。

### Step 4 — 第一次單日診斷試跑（1/1 執行，列出全部缺漏外部回應）
```bash
$PYTHON "$REPO/scripts/cloudsql/w5_e2e_flow_parity.py" \
  --pg-dsn "$PG_TEST_DSN" \
  --trade-date 2026-12-28 \
  --snapshot-dir "$WORK_DIR/baseline_sqlite" \
  --cassette "$WORK_DIR/cassettes/2026-12-28.json" \
  --official-market-sqlite "$WORK_DIR/official_20270101/market.sqlite" \
  --expected-daily-sql "$WORK_DIR/w5_expected_daily_writes_merged.json" \
  --single-statement-probes "$WORK_DIR/w5_single_statement_probes.json" \
  --scheduler-states "$WORK_DIR/scheduler_states.json" \
  --allow-missing-http-diagnostic \
  --out-json "$WORK_DIR/out/day1_diag.json" \
  --out-md "$WORK_DIR/out/day1_diag.md"
```
檢查 `day1_diag.json` 的 `run_evidence.unrecorded_http` 與 `coverage.missing_registry_details`，補齊 cassette 後再進 Step 5（正式跑**禁止**開 `--allow-missing-http-diagnostic`；開了一律 `diagnostic_mode:…` NO_GO）。

### Step 5 — 正式三天連續重播 (1/2 – 1/5)
```bash
$PYTHON "$REPO/scripts/cloudsql/w5_e2e_flow_parity.py" \
  --pg-dsn "$PG_TEST_DSN" \
  --days 2026-12-28,2026-12-29,2026-12-30 \
  --snapshot-root "$WORK_DIR/baseline_sqlite" \
  --cassette-root "$WORK_DIR/cassettes" \
  --carry-forward \
  --official-market-sqlite "$WORK_DIR/official_20270101/market.sqlite" \
  --expected-daily-sql "$WORK_DIR/w5_expected_daily_writes_merged.json" \
  --single-statement-probes "$WORK_DIR/w5_single_statement_probes.json" \
  --scheduler-states "$WORK_DIR/scheduler_states.json" \
  --out-json "$WORK_DIR/out/w5_3day_full.json" \
  --out-gate-receipt "$WORK_DIR/out/w5_parity_receipt.json" \
  --out-md "$WORK_DIR/out/w5_3day_report.md"
```
- 若有低頻情境日需補測（SA D2），加上 `--scenario-days "$WORK_DIR/scenario_days.json"`：
  ```json
  [
    {
      "name": "trading_halt_reentry",
      "trade_date": "2026-12-30",
      "snapshot_dir": "/path/to/private-w5-work/scenario_halt_sqlite",
      "cassette": "/path/to/private-w5-work/scenario_halt_cassette.json"
    }
  ]
  ```
- Exit code `0` 代表 `cutover_verdict == "GO"` 且已寫出 `w5_parity_receipt.json`（`target="local_replay"`）；Exit code `2` 代表 `NO_GO`（自動刪除舊的 gate receipt）；Exit code `3` 代表執行期例外。

### Step 6 — 08:45 延遲專用量測（SA 裁示 #2：Cloud SQL Auth Proxy → `sv_trial_*` 真跑盤前 SQL ＋ Cloud Run 同區實測 RTT）
```bash
$PYTHON "$REPO/scripts/cloudsql/w5_e2e_flow_parity.py" \
  --premarket-latency-only \
  --pg-dsn "postgresql://readonly_user@127.0.0.1:<cloud_sql_proxy_port>/sv_trial_20270102" \
  --trade-date 2027-01-02 \
  --pre-market-budget-ms 300000 \
  --replay-report "$WORK_DIR/out/w5_3day_full.json" \
  --cloud-run-rtt-ms <CloudRun同區實測RTT_ms> \
  --cloud-run-rtt-source "m1c_cloudrun_same_region_rtt_20261228" \
  --out-latency-receipt "$WORK_DIR/out/premarket_0845_latency.json"
```
- 強制驗證：host 必須為 `127.0.0.1`/`localhost`/`::1`、DB 名必須符合 `^sv_trial_[a-z0-9_]+$`、連線強制 `default_transaction_read_only=on` + `SET TRANSACTION READ ONLY` + `SHOW transaction_read_only == 'on'`。
- **SA 裁示 #2 + #4（12/28）實測＋保守相加算法**：
  - **在 `sv_trial_*` 真實執行**：取三天重播裡最重那天的 `pre_market_sql_profile`，對每句盤前 `SELECT` 在 `sv_trial_*` 跑 `EXPLAIN (ANALYZE, FORMAT JSON)` 量每句實際 DB `Planning + Execution Time`（乘上當日執行次數），對盤前寫入句跑唯讀 `EXPLAIN (GENERIC_PLAN, SUMMARY, FORMAT JSON)`（絕不寫入 `sv_trial_*`）。
  - **寫入句保守推算（SA #4）**：因 `sv_trial_*` 強制唯讀，寫入句改採 `max(plan_ms, 本機 PG16 寫入執行時間 × 2)` 作為保守值，並在收據明確標明 `write_latency_is_estimated: true` 與推算揭露文字。
  - **加上 Cloud Run 同區實測網路來回時間（含交易 BEGIN／COMMIT，SA #4）**：`(盤前總句數 + 2 × 盤前交易次數) × --cloud-run-rtt-ms`（每筆交易的 `BEGIN` 與 `COMMIT` 各計 1 次同區往返）。
    controller 的轉接層每筆交易還會多送 1～2 句 `SET LOCAL`，也各算一次往返（收據欄位 `tx_setup_round_trips`）。舊報告沒有 `pre_market_tx_count` 時是 NO_GO，不當成 0。
  - **收據透明拆帳**：`latency_breakdown` 明確分成 `measured_on_trial_db`（試搬庫實測）、`measured_inputs_external`（Cloud Run 同區 RTT ＋ 交易 BEGIN/COMMIT 往返 ＋ 本機寫入執行時間 × 2 推算）、`computed_projection`（相加結果與 08:45 比對）。缺 `--replay-report`（無 `pre_market_sql_profile`）或缺 `--cloud-run-rtt-ms` 一律 NO_GO。
- 產出收據：`target="trial"`、`trial_db_name="sv_trial_..."`、`represents_production_latency=true`。

### Step 7 — 1/8 盤後前一交易日 (T-1) 單日收據
```bash
$PYTHON "$REPO/scripts/cloudsql/w5_e2e_flow_parity.py" \
  --pg-dsn "$PG_TEST_DSN" \
  --trade-date 2027-01-08 \
  --snapshot-dir "$WORK_DIR/baseline_20270108_sqlite" \
  --cassette "$WORK_DIR/cassettes/2027-01-08.json" \
  --official-market-sqlite "$WORK_DIR/official_20270108/market.sqlite" \
  --expected-daily-sql "$WORK_DIR/w5_expected_daily_writes_merged.json" \
  --single-statement-probes "$WORK_DIR/w5_single_statement_probes.json" \
  --scheduler-states "$WORK_DIR/scheduler_states.json" \
  --receipt-kind prev_trading_day_parity \
  --prior-parity-report "$WORK_DIR/out/w5_3day_full.json" \
  --out-json "$WORK_DIR/out/w5_t1_20270108.json" \
  --out-gate-receipt "$WORK_DIR/out/w5_prev_day_receipt.json" \
  --out-md "$WORK_DIR/out/w5_t1_20270108.md"
```

> 單日不可能跑到每一句低頻寫入。`--prior-parity-report` 必須是同一份清單、結論 GO 的三天報告；只有「這天沒跑到」可以由它補，差異、失敗、缺錄影都不行。`baseline_20270108_sqlite` 用 1/8 盤後匯出、`--cutoff-date 2027-01-08` 切出來。

### 交給 PR #981 切換關卡
- `w5_parity_receipt.json` 旁邊會自動多一份 `w5_parity_raw.json`（`--out-json` 的原樣複本），兩個檔要一起放進 `receipts/`，不能改名、不能改內容。
- 08:45 那份要再包一次，關卡才讀得到：
```bash
"$PYTHON" "$REPO/scripts/cloudsql/p5_wrap_receipt.py" --kind premarket_latency_receipt \
  --raw-file "$WORK_DIR/out/premarket_0845_latency.json" --target trial --database-name "<sv_trial_…>" \
  --started-at "<檔內 started_at>" --finished-at "<檔內 finished_at>" --out-dir "$WORK_DIR/receipts"
```
- **前一交易日（SA 裁示 #1）**：PR #981 切換關卡會同時檢查兩份收據，缺一即擋：
  1. 本工具 Step 7 產出的 `w5_prev_day_receipt.json`（含旁邊自動產生的 `w5_prev_day_raw.json`）；
  2. 正式環境健檢收據（由 `p5_infra_prereqs_probe.py` 產生）。
- **1/2 之後合併新 PR 的重跑規則（SA 裁示 #4）**：
  - 若合併到**會動寫入程式**的 PR：只需重跑 Step 7 單日比對，不用重跑三天；
  - 若合併到**共用轉接層（`pgD1Adapter`／`pg_d1_adapter`／`node_pg_proxy`）或 SQL 登記表**的 PR：必須重跑 Step 5 三天完整比對。

---

## 5. 預估時間參考

| 階段 | 預估耗時 | 備註 |
|---|---:|---|
| Step 1 JSONL → SQLite 轉檔 + 截斷 | 約 2 – 5 分鐘 | 依 `market` / `learning` 資料量 |
| Step 2 每日 Cassette 生成 | < 1 分鐘 / 天 | 重建盤中 1m bar Yahoo/broker fixtures |
| PG16 基準快照載入（carry-forward 僅載一次） | 約 1 – 3 分鐘 | 僅 Day 1 載入一次 |
| 單日 18 支真實函式重播（D1 + PG16） | **1/1 單日試跑實測為準** | Worker 12 + Controller 6；預設 `--node-timeout-seconds 600`，真資料量大時可調高（例如 `1800`） |
| 單日全表 chunked 比對 | 約 1 – 3 分鐘 / 天 | 未變動表走 chunk hash fastpath |
| Step 6 08:45 `sv_trial_*` 唯讀延遲探測 | 以實測為準 | 盤前重播跑過的每一種句子各跑一次，不是固定幾句 |

---

## 6. NO_GO 排錯速查表

> 所有報告均強制紅字遮罩（`paper` / `execution` / 金流表絕不輸出金額、股數、價格或餘額）。檢視 `w5_3day_report.md` 與 `w5_3day_full.json` 的 `cutover_blockers`、`domain_rollup.<domain>.blockers` 與 `run_evidence`：

| Blocker 代碼 | 含義 | 處理方式 |
|---|---|---|
| `missing_from_production_registry:<n>` | `pg_sql_registry.json` 缺少某句 SQL 的 PG 翻譯 | 查 `coverage.missing_registry_details` 的 `(domain, sha8)`，補齊翻譯與測試後重跑 |
| `uncovered_daily_writes:<dom>:<n>` | 該組在三天合計（＋情境日）仍有分母內寫入未執行 | 查 `coverage.uncovered_write_statements`：<br>• 若屬非每日句（`d1_migrations` / 登入 / 週清）→ 交 Claude 審查並在 `non_daily_exclusions` 簽 `signed_by: "claude"`<br>• 若屬低頻交易事件（停牌/除權息）→ 用 `--scenario-days` 跑真實函式補齊<br>• 若為 `ops`/`market`/`research` 可用單句 probe 補測；`paper`/`core`/`execution` **不可**用單句 |
| `domain_not_compared:<dom>:<why>` | 該組沒有真的比對：`not_in_run` 沒放進這次比對、`no_tables`／`no_rows` 沒有表或兩邊都是空表、`written_tables_skipped` 有寫入的表漏比 | 補齊該組快照與流程輸入後重跑；不可豁免 |
| `daily_write_without_effect:<n>` | 句子有跑但三天合計 `changes == 0` | 確認基準資料/當日行情是否觸發寫入條件；切勿自填 `no_effect_reason`（必須 Claude 簽名） |
| `unrecorded_http:<METHOD> <target>` | 缺少外部 HTTP 錄影 | 查 `run_evidence.unrecorded_http`，將該回應補入當天 cassette 的 `http_fixtures` |
| `premarket_input_gcs_uri_missing` | `run_pipeline_v2_from_premarket` 缺少當日 GCS `morning-input.json` | 補齊 cassette 的 `gcs_objects` 與 `metadata.premarket_input_gcs_uri` |
| `official_market_data_missing` | 未傳 `--official-market-sqlite` 或當日無 `stock_prices` 列 | 確認傳入未過濾日期的 1/1 `market.sqlite` 且含該交易日行情 |
| `flow_not_completed:<eng>:<fn>:<why>` | 真實函式中途報錯或回傳未完成狀態 | 查該函式的 `error_code` / `error_type`，先補齊缺失的 KV/HTTP/GCS 輸入再排查程式 bug |
| `statement_result_mismatch:<n>` | 同一句 SQL 在 D1 與 PG 回傳列或異動列數不同 | **真正 parity 缺陷**：查 `run_evidence.statement_result_mismatches` 的 `(function, domain, sha8)` 修正 SQL 翻譯或 adapter |
| `unexplained_diffs:<dom>:<n>` | D1 與 PG 表內容不一致 | **真正 parity 缺陷**：查 `unexplained_diff_rows` 的 `(domain, table, column, diff_code)` 定位根因，不得直接把 bug 加進 allowlist |
| `sql_failed_only_on_pg` / `sql_failed_on_both` | 函式內被吞掉的 SQL 錯誤 | 查 `run_evidence.sql_errors` 的 `(function, domain, sha8)` 修復 |
| `daily_sql_manifest_incomplete:<dom>:<n>` | 自訂清單比 repo 內 325 句基準少了句子 | 用 `w5_build_daily_writes_manifest.py` 合併，不可刪減基準句（除非 Claude 簽名 D1 exclusion） |
| `diagnostic_mode:missing_http_answered_503` | 開了診斷旗標 | 補齊錄影後拿掉旗標重跑 |
| `unrecorded_http:MODAL …` / `GCS …` / `SOCKET …` | 缺 Modal、GCS 錄影，或程式直接連外被擋（就算例外被吞掉也會列） | 補 `modal_inference`／`gcs_objects`；SOCKET 要查是哪支程式 |
| `external_request_mismatch:…` | 兩邊送出去的內容或次數不同 | **真正 parity 缺陷**：先查該函式前面讀到的資料 |
| `node_pg_proxy_not_exercised` | 選股沒有真的走 PR #980 的代轉 | 查 `runBottomUpScreener` 的狀態和登記表 |
| `pre_market_deadline_exceeded` | 盤前階段超過 `--pre-market-budget-ms` | 檢查耗時瓶頸（注意：本機重播永遠不會給 08:45 GO，08:45 收據必須用 Step 6 跑 `sv_trial_*`） |
| `official_fixture_roundtrip_mismatch:...` | 從 D1 重建的官網錄影經正式解析函式讀回與原列不一致 | 修正 `w5_jsonl_to_sqlite.py` 重建格式並重新產生 cassette，不可跳過驗證 |
| `fixture_provenance_missing:N` / `fixture_changed_after_generation:N` / `official_fixture_roundtrip_unverified:N` | http 回應沒標來源、產生後被改過、或沒經過正式解析函式讀回 | 重跑 Step 2；手動補的用 `record_http_fixture(..., source=…)` |
| `pre_market_tx_count_missing` | Step 6 拿到的三天報告是舊版工具產的 | 用現在的版本重跑 Step 5 |
| `required_paused_job_not_paused:...` / `required_paused_jobs_unverified:market` | SA 12/28 #1：`market:4d28e42b`、`8190743f` 移出條件未滿足（4 個不恢復工作＋`market-short` 任一非 PAUSED 或未傳 `--scheduler-states`） | 確認 5 個工作均已 PAUSED 並重新匯出 `--scheduler-states` JSON |
| `w5_outbound_network_blocked` | 流程嘗試打外網（已由 kill-switch 攔截） | 補齊對應的 `http_fixtures` / `gcs_objects` / `modal_inference` cassette |

---

## 7. 安全性保證（不觸碰正式環境）

- **Python 端**：`outbound_network_kill_switch()` 攔截所有非 loopback 的 `socket` / `http.client` / `urllib` / `httpx`，並將 `services.kv_client`、`google.cloud.storage.Client`、`services.modal_client` 導向每引擎獨立記憶體替身。
- **Node 端**：`--require scripts/cloudsql/w5_node_network_guard.cjs` 攔截所有非 loopback TCP/TLS/UDP/HTTP/HTTPS/DNS/`fetch`，僅放行本機支援埠、真實 `LocalPgD1ProxyServer`（PR #980）埠、以及 PG 模式的本機 `sv_test_*` PG16 埠；環境變數採最小白名單，絕不洩漏 `PG_*` 給 Node 子程序。
- **PG 資料庫守門**：比對模式強制 `^sv_test_[a-z0-9_]+$` ＋ `_sv_parity_test_db_marker`；08:45 延遲模式強制 `^sv_trial_[a-z0-9_]+$` ＋ `default_transaction_read_only=on`。
