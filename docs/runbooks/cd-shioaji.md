# shioaji-proxy / shioaji-research 的 CD 部署

適用：`.github/workflows/deploy-controller.yml` 的 `shioaji-plan` 與 `shioaji` job，程式在 `tools/deploy_shioaji.py`，建置配方在 `cloudbuild.shioaji-proxy.yaml` 與 `cloudbuild.shioaji-research.yaml`。

## 1. 部署流程與安全契約

- **PR-centered CD**：`Build`（commit tag、digest 鎖定、烤入 `STOCKVISION_SOURCE_SHA`）→ `no-traffic` staged revision → 可重用 `cd-verify` tag URL `/health` 讀回 → 切 100% traffic → `Verify shioaji` → 記錄 confirmed point artifact（`shioaji-proxy-confirmed` / `shioaji-research-confirmed`）→ 透過 `ci/board/mark_live.py` 移卡至 Live。
- **雙 Header `/health` 讀回**：
  - `Authorization: Bearer <PROXY_SERVICE_TOKEN>`（App 層認證；缺少或錯誤時只回最小 payload，CD 一律 fail-closed 為 `health_not_authenticated`，不得當成「無 `sourceSha`」）。
  - `X-Serverless-Authorization: Bearer <ID token>`（Cloud Run IAM invoker，audience 為該服務的 `run.app` URL）。
  - `PROXY_SERVICE_TOKEN` 由 `get-secretmanager-secrets` 讀取並僅透過環境變數傳入，絕不寫入 `$GITHUB_OUTPUT`、log、artifact 或例外訊息。
- **Secret 綁定核對**：
  - 比對 live service 的 secret env 與 `tools/deploy_shioaji.py` 宣告清單（`infra/gcp-runtime-identities.json` 的子集合）。
  - live 多出的 secret env 僅列出名稱，deploy 時以 `--remove-secrets=<env>` 卸除；缺少宣告的 secret env 或 secret 名稱／版本不符時直接 fail-closed。
  - **禁止**使用 `--update-secrets`、`--set-secrets`、`--set-env-vars`、`--clear-*`；plain env、scaling、SA、ingress、timeout 皆沿用現行 template。
- **交易時段 Submit Window Guard**：
  - 週一至週五 **08:30–13:31 台灣時間**（對齊 `realtime-runtime-min-0-trading-close`），**同時阻擋** `shioaji-proxy` 與 `shioaji-research`。
  - 盤中 push 到 `main` 時，`shioaji-plan` 直接輸出 `false`，不產生 `production` approval 請求；收盤後下一次 push 或手動 dispatch 會接手。

## 2. 啟用步驟（首次上線，限非交易日）

1. **前置 IAM（由 M1-c 完成並取得 Wei go）**：
   - CD deployer SA 於 `shioaji-proxy` 與 `shioaji-research` 取得 `roles/run.developer` 與 `roles/run.invoker`。
   - CD deployer SA 於兩服務之 runtime SA 取得 `roles/iam.serviceAccountUser`。
   - CD deployer SA 於 `stockvision-shioaji-proxy-service-token` 取得 `roles/secretmanager.secretAccessor`。
   - 同步更新 IaC（`service_invokers` 包含 CD deployer SA），避免後續 cutover 收回權限。
2. **開啟開關**：設定 GitHub repository variable `CD_SHIOAJI_ENABLED=true`。
3. **非交易日乾跑與首次部署**：
   - 於 `deploy-controller.yml` 手動執行 `workflow_dispatch`：`units=shioaji`、`mode=dry-run`，核准後確認 `Decide shioaji` 讀回正常。
   - 再執行 `workflow_dispatch`：`units=shioaji`、`mode=deploy`，Wei 核准 `production` environment。
4. **上線後讀回驗證**：
   - 兩服務 100% traffic 均位於 `<service>-cd-<sha12>-<MMDDHHMMSS>`。
   - 帶雙 Header 讀取 `/health`：`provenance.sourceSha == <deployed-sha>`、`provenance.schema == "v1"`；`shioaji-proxy` 確認 `process_poisoned=false`、`auth_configured=true`、`bar_store.enabled=true`；`shioaji-research` 確認 `connected=true`。
   - 確認 secret env 名稱集合與宣告清單一致。

## 3. 手動觸發（`workflow_dispatch`）與 Override

- **一般手動部署**（非交易時段）：
  - Workflow：`deploy-controller.yml`
  - `units`：`shioaji`（或 `changed`）
  - `mode`：`dry-run` 或 `deploy`
- **交易時段 Override**（週一至週五 08:30–13:31 TW，僅限取得 Wei 明確核准時）：
  - 在 `workflow_dispatch` 填入 `shioaji_override`：格式必須為 `wei-go-YYYYMMDD-<slug>`（`YYYYMMDD` 必須為當天台灣日期，`<slug>` 為 2–41 字元小寫英數與 `-`）。
  - `decide` 與 `deploy` 前皆會驗證格式與當天日期；不符立即 fail-closed。

## 4. 人工 Rollback 指令

`Deploy shioaji` 成功切流量前會在 job summary 印出對應的人工 rollback 指令（僅含上一支 100% serving revision 名稱）：

```bash
gcloud run services update-traffic shioaji-proxy --region=asia-east1 --to-revisions=<previous-revision>=100
gcloud run services update-traffic shioaji-research --region=asia-east1 --to-revisions=<previous-revision>=100
```

> 若要永久保留退版狀態，請在 `main` 上 revert 對應 commit；僅切回 Cloud Run traffic 而不 revert `main` 時，下一次觸發該服務 CD 的 run 仍會將 `main` 重新部署上去。

## 5. 手動部署 Fallback（僅在 CD 失敗且取得 Wei go 時使用）

平時所有變更一律走 `deploy-controller.yml` 的 `shioaji` CD。**僅在 CD 基礎設施故障且取得 Wei 明確核准（Wei go）時**，才可從乾淨的 `main` checkout 執行手動 fallback：

1. 使用對應 recipe 建置 commit-tagged image（禁止 `gcloud run deploy --source`）：
   ```bash
   SHA="$(git rev-parse HEAD)"
   gcloud builds submit --config=cloudbuild.shioaji-proxy.yaml \
     --substitutions="_SOURCE_SHA=${SHA}" \
     --region=asia-east1 \
     --gcs-source-staging-dir="gs://<project>-cb-staging-ae1/source"
   ```
   （`shioaji-research` 改用 `cloudbuild.shioaji-research.yaml`。）
2. 取得建置完成後的不可變 digest（`<repo>@sha256:<digest>`），以 `--no-traffic` 建立 revision（**禁止** `--update-secrets`、`--set-secrets`、`--set-env-vars`、`--clear-*`）：
   ```bash
   gcloud run services update shioaji-proxy \
     --region=asia-east1 \
     --image="<repo>@sha256:<digest>" \
     --revision-suffix="manual-${SHA:0:12}-$(date -u +%m%d%H%M%S)" \
     --no-traffic \
     --update-labels="stockvision-source-sha=${SHA},stockvision-provenance-schema=v1"
   ```
3. 以 `--update-tags=cd-verify=<new-revision>` 掛上 tag，帶 `Authorization: Bearer <PROXY_SERVICE_TOKEN>` 與 `X-Serverless-Authorization: Bearer <ID token>` 讀回 tag URL `/health`，確認 `provenance.sourceSha == ${SHA}` 且服務健康欄位正常。
4. 確認無誤後再以 `gcloud run services update-traffic <service> --region=asia-east1 --to-revisions=<new-revision>=100` 切換流量。

## 6. `/health` 專用 Read Token 與 `PROXY_SERVICE_TOKEN` 輪替（board#836）

### 6.1 權限分離契約
- **`PROXY_SERVICE_TOKEN`**（Secret Manager：`stockvision-shioaji-proxy-service-token`）：全權服務金鑰，僅供主 Worker、`ml-controller`／pipeline、`execution-gateway` 與 CD `/health` 讀回使用。
- **`PROXY_HEALTH_READ_TOKEN`**（Secret Manager：`stockvision-shioaji-proxy-health-read-token`）：**僅限 `shioaji-proxy` 的 `GET /health` 唯讀監控用**（對應監控 Worker secret `SHIOAJI_PROXY_HEALTH_TOKEN`）。`shioaji-research` 不需此 secret。
  - `GET /health` 接受 `PROXY_SERVICE_TOKEN` 或 `PROXY_HEALTH_READ_TOKEN`（皆為 constant-time 比對），回傳完整健康欄位；未授權或無效 Bearer 僅回最小 payload。
  - 其他所有受保護 route（含 `POST /execution/stop-watches`、`/orderbook/watchlist` 等）收到 `PROXY_HEALTH_READ_TOKEN` 一律回 **HTTP 401**（不回 403，避免洩漏有效 token）。
  - 啟動防呆：在 `ENVIRONMENT=production` 或 Cloud Run 環境下，若 `PROXY_HEALTH_READ_TOKEN == PROXY_SERVICE_TOKEN`，行程啟動即 `raise RuntimeError`（fail-closed）。
- **`STOP_BREACH_WEBHOOK_TOKEN`**：不再預設沿用 `PROXY_SERVICE_TOKEN`；若設定了 `STOP_BREACH_WEBHOOK_URL` 但未設 `STOP_BREACH_WEBHOOK_TOKEN`，推播直接 fail-closed（不發送請求、記錄 `stop_breach_webhook_token_missing` 且不印 URL／token），並在授權 `/health` 回報 `stop_breach_webhook: "token_missing"`。
  - **重新啟用前置（CD Secret 宣告契約）**：`STOP_BREACH_WEBHOOK_TOKEN` 目前未宣告於 `tools/deploy_shioaji.py`（`SERVICES["proxy"].declared_secrets`）與 `infra/gcp-runtime-identities.json`；若僅手動綁定 secret env 而未同步宣告，下一次 `cd-shioaji` 會將其視為未宣告 secret 並以 `--remove-secrets=STOP_BREACH_WEBHOOK_TOKEN` 卸除。未來若要重新啟用 stop-breach webhook，**必須先在 `tools/deploy_shioaji.py`（`declared_secrets`）與 `infra/gcp-runtime-identities.json` 宣告 `STOP_BREACH_WEBHOOK_TOKEN`**（並確認主 Worker receiver route 存在），再進行綁定與部署。

### 6.2 首次啟用 Read Token（由 M1-c 執行，每步皆需 Wei go，收盤後 13:31 TW 後進行）
1. **T0（唯讀前置 — 已於 2026-12-22 讀回）**：檢查 `shioaji-proxy` 現行 env 是否存在 `STOP_BREACH_WEBHOOK_URL`／`STOP_BREACH_WEBHOOK_TOKEN`（只列名稱，不印值）。
   - **12/22 prod 實測讀回**：`shioaji-proxy` **已有 `STOP_BREACH_WEBHOOK_URL`**（指向主 Worker `/internal/execution/stop-breach`，該 route 目前不存在、repo 無呼叫端、近 30 天無 `[StopBreach]` log），**沒有 `STOP_BREACH_WEBHOOK_TOKEN`**。
   - **分支處理**：
     - **prod 已有 `STOP_BREACH_WEBHOOK_URL`、沒有 `STOP_BREACH_WEBHOOK_TOKEN`（現行 prod 狀態；Wei 12/22 AQ 拍板「拿掉」／修法 A）**：於下方 **T4 同一步移除 `STOP_BREACH_WEBHOOK_URL`**（prod 動作，須 Wei go 並於 #773 上線當日收盤後 13:31 TW 後執行），避免部署後 `/health` 長期停留在 `stop_breach_webhook: "token_missing"`；T5 讀回確認 `stop_breach_webhook: "disabled"`。
     - **兩者皆未設定**：無需移除，T5 直接讀回 `stop_breach_webhook: "disabled"`。
     - **若未來需要保留／重新啟用 webhook**：不得僅靠手動補綁 token，必須先依 §6.1 於 `tools/deploy_shioaji.py`（`declared_secrets`）與 `infra/gcp-runtime-identities.json` 宣告 `STOP_BREACH_WEBHOOK_TOKEN`。
2. **T4（建 Secret + IAM + 綁定 env／移除殘留 URL）**：
   - 產生高熵隨機 read token，透過 stdin 寫入 Secret Manager `stockvision-shioaji-proxy-health-read-token`（只讀回長度 > 0，不印值）。
   - 授權 `stockvision-shioaji-proxy@gen-lang-client-0602998820.iam.gserviceaccount.com` 取得 `roles/secretmanager.secretAccessor`（與 `infra/gcp-runtime-identities.json` 一致）。
   - 於本變更合入 `main` 後、核准 `cd-shioaji` **之前**（收盤後 13:31 TW 後；切勿在 merge 前綁定，否則舊宣告清單的 CD 會將其卸除），將 `PROXY_HEALTH_READ_TOKEN=stockvision-shioaji-proxy-health-read-token:latest` 綁定至 `shioaji-proxy` Cloud Run service，並**同一步移除 `STOP_BREACH_WEBHOOK_URL`**（`--remove-env-vars=STOP_BREACH_WEBHOOK_URL`；因 `tools/deploy_shioaji.py` 的 `reconcile_secrets` 對宣告清單為 fail-closed 且禁止 CD 自行執行 `--update-secrets`，且 Cloud Run 流量為 pinned，本步驟不會切流量）。
3. **T5（收盤後部署 proxy）**：透過 `deploy-controller.yml`（`cd-shioaji`，非 08:30–13:31 TW 且避開月訓凍結期與其他 proxy 同日部署）部署 `shioaji-proxy`；讀回 `/health` 確認 `provenance.sourceSha == <merge-sha>`、`health_read_token_configured: true` 與 `stop_breach_webhook: "disabled"`。
4. **T6（監控 Worker 切換 secret）**：
   - 將相同 read token 透過 stdin 寫入監控 Worker `SHIOAJI_PROXY_HEALTH_TOKEN`（`wrangler secret put --config worker/wrangler.monitoring.toml SHIOAJI_PROXY_HEALTH_TOKEN`，只驗長度）。
   - 若監控 Worker 存在舊 secret `SHIOAJI_PROXY_SERVICE_TOKEN`，一併刪除（`wrangler secret delete --config worker/wrangler.monitoring.toml SHIOAJI_PROXY_SERVICE_TOKEN`）。
   - 讀回監控 Worker `/v1/trading/channel-health?probe=1` 確認回傳完整欄位，且 `wrangler secret list` 只剩 `SHIOAJI_PROXY_HEALTH_TOKEN`。

### 6.3 `PROXY_SERVICE_TOKEN` 輪替步驟（T7，需 Wei go，建議排在非交易日並避開盤後鏈）
> 監控 Worker 改用 read token 且移除舊 secret 後，輪替 `PROXY_SERVICE_TOKEN` 確保舊金鑰失效。因 `shioaji-proxy` 不支援新舊 token 並存，新版本寫入 Secret Manager 後，綁定 `latest` 的 Cloud Run Job 一啟動即會使用新 token，在 `shioaji-proxy` 尚未刷新前會收到 401；**建議排在非交易日並避開盤後鏈執行**。
1. **盤點持有者**：以唯讀腳本 `scripts/broker_secret_binding_readback.py` 與 `scripts/audit_cloudrun_secret_bindings.ps1` 列出所有持有 `PROXY_SERVICE_TOKEN` 的服務／Worker／CD 端點（主 Worker、`ml-controller`／pipeline、`execution-gateway`、`shioaji-proxy`、`shioaji-research`、`deploy-controller.yml`）。
2. **寫入新版本**：產生新隨機 token，透過 stdin 新增 Secret Manager `stockvision-shioaji-proxy-service-token` 新版本（先不刪除舊版本）。
3. **同步呼叫端**：依序更新主 Worker 等非 Secret Manager 自動拉取的持有者；Cloud Run 服務／Job 依 `latest` 版本於收盤後建立新 revision 生效。
4. **收盤後重部署／刷新並讀回**：收盤後（13:31 TW 後）觸發 `shioaji-proxy` 與 `shioaji-research` 刷新 revision，逐一驗證每個持有者呼叫回傳 HTTP 200（含 CD `/health` 讀回）。
5. **停用舊版本**：確認所有持有者 200 且無異常 401 後，於 Secret Manager disable 舊版 `stockvision-shioaji-proxy-service-token`。
6. **次一交易日讀回（T8）**：於上線後第一個交易日 09:00–09:30 台灣時間讀回監控 Worker 交易通道健康條正常、且 `shioaji-proxy` 401 計數無異常增加。
