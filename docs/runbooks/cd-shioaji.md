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
