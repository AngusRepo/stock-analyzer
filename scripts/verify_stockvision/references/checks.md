# verify-stockvision 檢查參考手冊（#630）

## 1. Mac 工具鏈實測路徑（`tasks.md` 1.2）

| 工具 | Mac 實際路徑 | 備註 |
|---|---|---|
| Python（入口 venv） | `/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python`（另備 `/Volumes/FireCuda/CloudCode/venv-gemini-svc312/bin/python`） | 內含 `modal`，供單一入口執行（Homebrew `python3.12` 不含 `modal`） |
| `gcloud` | `/opt/homebrew/bin/gcloud` | 搭配 `CLOUDSDK_PYTHON=python3.12` |
| `gh` | `/opt/homebrew/bin/gh` | 固定 `--repo AngusRepo/stock-analyzer` |
| `pwsh` | `/opt/homebrew/bin/pwsh` | secret scan (`scripts/p12_secret_scan.ps1`) |
| `node` | `/opt/homebrew/bin/node` | 呼叫鎖定版 wrangler |
| `wrangler` | `worker/node_modules/.bin/wrangler`（指向 `worker/node_modules/wrangler/bin/wrangler.js`） | 不在系統 PATH，用鎖定版 |
| `modal` | `/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/modal`（亦見 `/Volumes/FireCuda/CloudCode/venv-gemini-svc312/bin/modal`） | 不在系統 PATH，用 FireCuda venv |

---

## 2. 九項檢查明細（D2、#206）

| # | Key | 檢查項目 | 重用工具／端點 | 預期值 | 失敗代表什麼與處理方式 |
|---:|---|---|---|---|---|
| 1 | `source_sha` | 原始碼一致性（逐單位選擇性部署） | `tools/verify_production_provenance.py`（格式與 manifest 檢查）＋ `tools/deploy_units.py::touched_units` ＋ `tools/release/release.py::controller_inputs_changed` ＋ Worker `/api/health`、Pages `/production-provenance.json`、Controller `/health`、`gcloud run services describe`、Modal `deployment_provenance()`、Monitoring `/v1/cicd/status`、`git show <sha>:infra/gcp-scheduler-jobs.json` | 每個單位滿足 `live == expected` 或「`live` 為 `expected` 祖先且 `live..expected` 無該單位輸入異動」，scheduler manifest 64-hex 一致 | 該單位輸入已變動但尚未部署、或 manifest 不一致；對照各單位短 SHA 與理由補部署 |
| 2 | `controller` | Cloud Run controller | `tools/verify_cloud_run_release.py` (`verify_traffic`, `verify_health`) ＋ `gcloud run services describe ml-controller --region=asia-east1 --format=json` ＋ `/health` | 100% 流量指向 `latestReadyRevisionName`、`status == "ok"`、image 含 `@sha256:`、SHA 符合 F9 逐單位規則 | 流量停在舊 revision、分流殘留或健康檢查失敗；檢視 Cloud Run revision 與 log（**不用 `paper` 模式**） |
| 3 | `jobs` | Application jobs | `tools/application_job_inventory.py` (`read_live_inventory`, `verify_inventory`) | 所有納管 Cloud Run Jobs 的 image、source SHA、`REVIEWED_JOB_RUNTIME` 一致 | Job 尚未同步更新或 runtime 設定漂移；確認 controller rollout Step 3/4 |
| 4 | `modal` | Modal provenance | `tools/verify_cloud_run_release.py` (`verify_modal_runtime`) ＋ `modal.Function.from_name('stockvision-ml', 'deployment_provenance').remote()` | `source_sha` 符合 F9 逐單位規則（不呼叫推論或訓練模型）；缺 `modal` 套件標 `unavailable` | Modal 尚未部署同版或 provenance env 缺失 |
| 5 | `d1` | D1 唯讀查詢 | `references/d1-queries.sql`（3 條預審查詢，程式層限 `SELECT`/`WITH` 單語句）＋ `wrangler d1 execute <db> --remote --json` | 每條先 `EXPLAIN QUERY PLAN` 皆為 `SEARCH`（0 `SCAN`）；交易日（週一至五且無 `holiday:<date>`）`>= 21:45 TW` 盤後鏈期間自動 `skipped(window)`，週末照常執行 | `FAIL(scan)` 表示索引失效或計畫退化（該查詢不會被執行）；holiday 讀取失敗時保守跳過並註明 |
| 6 | `kv` | KV 與 config drift | 監控 Worker `GET /v1/kv-drift`（**不讀** `trading:config`／`trading:risk_config` 值、**永不讀** `kv-config:digest-key`）＋ `holiday:<today>/<next_trading_day>` ＋ live controller SHA `native_execution_behavior_release.json` `runtime_admission` 帶後綴 key（如 `ml:active8:paper_runtime_approval:v1:repin-...`）僅取存在性與版本欄位 | `kv-drift=clean` 且 live `runtime_admission` grant 存在 | `DRIFT` 代表 live KV 與 manifest 不一致；live grant 缺失判 `FAIL`（即使舊 base key 存在仍 `FAIL`）；缺 live SHA 或 `MONITORING_READ_TOKEN` 時標 `unavailable` |
| 7 | `scheduler` | Scheduler IaC drift | `scripts/scheduler_iac_drift_readback.py --live-gcloud`（另卡交付） | JSON 合法且 `orphans`、`missing`、`retired_still_live`、`parity_drift` 四欄齊全（接受 list 或 dict，依 `#575` 格式 `parity_drift: {}`）且 `len()==0` | 工具尚未上線或缺少 gcloud 憑證（exit 2）標 `unavailable`；非 JSON、缺欄或任一欄位非空一律 fail-closed 判 `FAIL` |
| 8 | `cd` | CD run 實跑驗證 | `git ls-remote origin refs/heads/main` ＋ `gh run list/view --repo AngusRepo/stock-analyzer --json url,jobs` ＋ `git show <live_sha>:ml-controller/services/native_execution_behavior_release.json` | 檢查每個單位對應其 `live SHA` 的最新 `status=completed` CD run（`--checks cd` 單獨執行亦會自動讀回 live SHA，讀不到標 `unavailable`），Deploy／Verify 成功且無任何 step failure 或 `Verify Pages skipped` | 列出任何 `failure` 步驟名稱；controller `new-grant` 手動 rollout 維持 `FAIL` 並明示「沒有 CD 部署紀錄（live 由手動 new-grant rollout 部署）」與 live SHA、`release_id`（取自 `runtime_admission` 後綴）及選填 receipt `attempt`；進行中 run 標 `unavailable` |
| 9 | `ensemble_coverage` | 每檔整體預測覆蓋率（#206） | `references/d1-queries.sql`（`ops_pipeline_execution_status`、`learning_predictions_model_counts`，皆先 `EXPLAIN QUERY PLAN` 禁 `SCAN`）＋ 官方交易日曆（KV `market:twse_holiday_schedule:v2:<year>` ＋ `holiday:<date>`） | 最近一個官方交易日：`pipeline_execution` 為 `success`，`ensemble` 筆數 > 0 且等於每一個 base model 筆數（不寫死模型名單與數量）；該場別 `pipeline_execution=waiting`、`last_error=awaiting_premarket`（晚上流程已封存）且尚未過應完成時間（下一個官方交易日 `08:45 TW`，含連假與週六補班日不開市規則）時顯示 `等待中`（不算 FAIL 也不算 PASS，附預計完成時間）；交易日 `21:45–隔日 07:35 TW` 與每日 `01:00–07:00 TW`（learning D1 維護窗）自動 `skipped(window)` | 過了應完成時間仍 `waiting` 判 `FAIL`；`waiting` 但 `last_error` 不是 `awaiting_premarket`（已派工、沒有完成回報）判 `FAIL`；缺少 Cloudflare 憑證或 `wrangler` 無法驗證時維持 `unavailable`（證據 `—`，不誤判 `FAIL`）；有憑證但官方交易日曆讀不到／格式無效一律 fail-closed 判 `FAIL`；`last_error` 含 `formal_layer3_active8_ensemble_unavailable`／`_failed`／`_incomplete`、缺 `ensemble`、筆數與任一 base model 不符、或非 `waiting` 異常（含缺列／`error`）一律 `FAIL`（observed 僅印日期、筆數、模型數、錯誤代碼，不印股號）；D1 讀不到標 `unavailable`；出現 `SCAN` 判 `FAIL(scan)` 且不執行 |

---

## 3. 調查 Q1–Q4 實碼錨點（`origin/main` `96b64432`）

- **Q1｜各元件暴露 source SHA 的位置**：
  - **Worker**：`GET /api/health`（`worker/src/index.ts:176` → `worker/src/lib/runtimeVersion.ts:11-26`）於 `provenance.sourceSha`（來源 `CF_VERSION_METADATA.tag`）與 `provenance.versionId`。
  - **Pages**：`GET /production-provenance.json`（`tools/deploy_pages_with_provenance.mjs:78-93` 寫入 `dist/production-provenance.json`）於頂層 `sourceSha` 與 `schedulerManifestSha256`。
  - **監控 Worker**：無公開路由（全在 Access 後），於 `worker/src/monitoring/cicd.ts:229-233` 透過自身 `CF_VERSION_METADATA.tag` 回報在 `GET /v1/cicd/status` 的 `units[unit=="monitoring"].live_sha`；亦可透過 `node scripts/deploy_monitoring_worker_with_provenance.mjs --live`（CF API）讀取。
  - **Controller service**：`GET /health`（`ml-controller/main.py:140-162`）於 `provenance.sourceSha`（來源環境變數 `STOCKVISION_SOURCE_SHA`，由 `deploy_ml_controller.sh:351` 注入）與 `provenance.schedulerManifestSha256`；Cloud Run image digest 來自 `gcloud run services describe` 的 `spec.template.spec.containers[0].image`。
  - **Modal**：`deployment_provenance()`（`ml-service/modal_app.py:261-283`）回傳 `source_sha`、`tree_sha`、`source_branch`、`scheduler_manifest_sha256`（讀自 Modal image env `_RELEASE_PROVENANCE_ENV`）。
- **Q2｜`tools/verify_production_provenance.py` snapshot JSON 欄位與產生者**：
  - 必填 5 個物件（`tools/verify_production_provenance.py:10-50`）：`cloud_run.{source_sha, image_digest(@sha256:), scheduler_manifest_sha256}`、`modal.{source_sha}`、`worker.{source_sha, version_id}`、`pages.{source_sha, scheduler_manifest_sha256}`、`scheduler.{manifest_sha256}`。
  - 目前 CD workflow 尚未產生該整合 snapshot JSON，僅單元測試 `ml-controller/tests/test_production_provenance_contract.py:11-22` 構造；本工具 `scripts/verify_stockvision/checks.py::check_source_sha` 為第一個 runtime 組裝者。
- **Q3｜驗證方式**：
  - **Worker `/api/health`**（`worker/src/index.ts:176`）、**Pages `/production-provenance.json`**、**Controller `/health`**（`ml-controller/main.py:140`，未掛 `verify_token`）：**無需驗證**（公開唯讀 JSON）。
  - **監控 Worker `/v1/...`**（`worker/src/monitoring/auth.ts:1-4,130-145`）：**雙層 fail-closed 驗證** — ① Cloudflare Access JWT（header `Cf-Access-Jwt-Assertion`，或 Access service token `CF-Access-Client-Id`/`CF-Access-Client-Secret`）→ 403；② `Authorization: Bearer <MONITORING_READ_TOKEN>` → 401。
- **Q4｜`tools/verify_cloud_run_release.py` 各模式參數、權限與唯讀性**：
  - `traffic`（`:110-122`）：`--service`、`--revision`、`--region`；需 `gcloud` Cloud Run read 權限；**純唯讀**。
  - `health`（`:123-136`）：`--url`、`--source-sha`、`--tree-sha`、`--branch`、`--scheduler-sha`；公開 HTTP GET `/health`；**純唯讀**。
  - `inventory`（`:71-81`）：`--image`、`--source-sha`、`--service`、`--region`；需 `gcloud` Cloud Run services/jobs read 權限；**純唯讀**。
  - `modal`（`:82-89`）：`--source-sha`；需 Modal read/invoke 權限呼叫 `deployment_provenance`（無模型推論）；**純唯讀**。
  - `paper`（`:90-109`）：**本 skill 依 Wei W2 明令排除**，因其會呼叫 Secret Manager 取值。
  - 以上所有模式皆不寫入任何外部狀態。
