# Controller＋Modal CD 回滾與 Reconcile 操作 Runbook

適用：`.github/workflows/deploy-controller.yml`（controller＋Cloud Run jobs＋Modal `stockvision-ml`）與 `.github/workflows/deploy-cloudflare.yml`（Worker／Pages／monitoring Worker）。本文件以現行 CD 程式為唯一準則，取代過時的「Modal 用上一版 SHA 重新 deploy」說法。

> **安全邊界**：本 runbook 內的所有人工操作指令（`wrangler rollback`、`gcloud run ...`、`workflow_dispatch`）皆屬 production 寫入或核准流程，未經 Wei 明確核准（`production` environment 或對應授權）不得執行。

## 1. 部署單位與回滾方式總表

| 部署單位 | CD 自動回滾行為 | 人工回滾／收尾方式與注意事項 | 程式依據（`path:line`） |
|---|---|---|---|
| **Worker**（`stockvision-worker`） | 無自動回滾；僅於部署後驗證 `/api/health` 與 `riskConfigNeedsRepair` | 以 `wrangler rollback <version>` 退回上一版 version ID。**注意**：(1) 會將 `worker/wrangler.toml` 的 `[vars]` 一併退回（部署未使用 `keep_vars`），live 會變回舊的 version ID，綁在目前 version 上的狀態不會跟過去；(2) 若未在 `main` 上 revert，下次檢查 Worker 的 CD run 會因 `live..HEAD` 有差異而覆蓋回 `main` HEAD；(3) Live Worker 落後於 release commit 時會擋住 controller rollout | `.github/workflows/deploy-cloudflare.yml:166-205`、`scripts/deploy_worker_with_provenance.mjs:109-113`、`worker/wrangler.toml:105-142`、`tools/deploy_units.py:8-9,33-36`、`tools/release/release_rollout.py:192-219` |
| **Pages**（`stockvision-frontend`） | 無自動回滾；僅驗證 `production-provenance.json` 的 `sourceSha` | 於 Cloudflare Pages 退回上一個 deployment，或在 `main` 上 revert 後由 `deploy-cloudflare.yml` 重新部署。僅在 Cloudflare 退版而未 revert `main` 時，下一次偵測到 `live..HEAD` 變更 Pages 輸入的 CD run 會覆蓋回 `main` HEAD | `.github/workflows/deploy-cloudflare.yml:217-243`、`scripts/deploy_pages_with_provenance.mjs:78-103`、`tools/deploy_units.py:8-9,33-36,114-119` |
| **Monitoring Worker**（`stockvision-monitoring`） | 無自動回滾；Decide 失敗不擋 Worker／Pages，最後於 `Verify monitoring Worker` 變紅 | 於 `worker/` 執行 `wrangler rollback <version> --config wrangler.monitoring.toml`，或在 `main` 上 revert。**注意**：CD 不會固定 rollback，任何 Worker 或 Pages 部署都會檢查 monitoring 並覆蓋回 `main` HEAD；永久退版請在 `main` revert | `.github/workflows/deploy-cloudflare.yml:134-147,206-216,316-333`、`scripts/deploy_monitoring_worker_with_provenance.mjs:40-50,102`、`docs/runbooks/cd-monitoring-worker.md:19-23` |
| **Controller Cloud Run service**（`ml-controller`） | `rollout()` 失敗時自動：(1) 將 100% traffic 切回 `rollback['service_revision']`；(2) 以 `source_restore_flags()` 建立 `<suffix>-rb` revision 還原 template（原 digest image、source env 與 labels）；(3) 透過 `serve_restored_revision()` 將 100% traffic 導向 `-rb` 使 `latestReadyRevisionName` 與 serving revision 一致並驗證 `/health`；(4) 移除本次 attempt 的臨時 `--tag` | 若自動回滾中途受阻，先確認無併行變更後以 `gcloud run services update-traffic ml-controller --region=asia-east1 --to-revisions=<previous-revision>=100` 切回流量，並確保 service template 與 `latestReadyRevisionName` 皆與 serving revision 一致（避免 Retired `-rb` 擋下一次 admission 或 `reconcile`） | `tools/release/release_rollout.py:326-344,352-364,395-400,986-1006,1043-1080`、`tools/release/release_admission.py:119-139` |
| **Cloud Run application jobs**（10 個共映像 job） | `rollout()` 失敗時反向遍歷 `attempted_jobs`，以 `source_restore_flags()` 呼叫 `gcloud run jobs update <job> --region=asia-east1` 還原回上一版不可變 image digest、`SOURCE_KEYS` env 與 `SOURCE_LABELS` 並驗證設定一致 | 若個別 job 回滾失敗導致 `post_rollback_state.status == "mismatch"`，依 `rollout/rollback.json` 記錄的原 digest 與 source env 逐一補回，再執行 `mode=reconcile` | `tools/application_job_inventory.py:8-19`、`tools/release/release_rollout.py:326-344,410-425,820-826,1007-1020` |
| **Modal `stockvision-ml`** | **無法自動回滾（現行方案不支援）**：程式仍會嘗試 `modal app rollback`，失敗後記入 `rollback_errors` 並使 `rollback_status=requires_reconciliation` | **不可用舊 SHA 重跑 `modal deploy`**（見 §2、§3）。正確流程：確認 controller 與 10 個 jobs 已對齊 → 執行 `deploy-controller.yml` `workflow_dispatch`（`mode=reconcile`）→ 再跑一次成功的 `main` controller CD 部署對齊 SHA | `tools/release/release_rollout.py:429-436,1021-1042,1082-1091`、`tools/release/release_receipts.py:189-195`、`tools/release/release.py:361-365,487-524`、`.github/workflows/deploy-controller.yml:17-18,30-46,255-290` |
| **Execution Gateway**（`stockvision-execution-gateway`） | `deploy-controller.yml` 失敗／取消時自動執行 `tools/deploy_gateway.py rollback --to <previous>`，將 100% traffic 切回上一支 revision（僅於流量位於 `previous` 或本次 CD revision 時執行） | 人工退版：`gcloud run services update-traffic stockvision-execution-gateway --region=asia-east1 --to-revisions=<previous-revision>=100` | `.github/workflows/deploy-controller.yml:480-485`、`tools/deploy_gateway.py:391-396,441-451` |
| **Shioaji**（`shioaji-proxy`／`shioaji-research`） | `deploy-controller.yml` 失敗／取消時自動執行 `tools/deploy_shioaji.py rollback --service <service> --to <previous>` | 依 job summary 印出之 `gcloud run services update-traffic` 指令退回上一支 100% serving revision；永久退版請在 `main` revert | `.github/workflows/deploy-controller.yml:695-700`、`tools/deploy_shioaji.py:582-591,633-646`、`docs/runbooks/cd-shioaji.md:46-55` |

> **附註 — Modal `stockvision-strategy-mining`（research-only）**：於 `ml-controller` rollout 驗證完成後才部署；部署失敗**不會**回滾已驗證的 controller，也不會觸發 `requires_reconciliation`，只會在 `Strategy-mining app readback` 讓 workflow job 變紅（`.github/workflows/deploy-controller.yml:244-247`、`tools/release/release.py:373-384,576-603`、`tools/release/release_rollout.py:1094-1122`）。

---

## 2. Modal `stockvision-ml` 失敗行為、後果與 Reconcile 收尾程序

### 2.1 為什麼會進入 `requires_reconciliation`

1. controller rollout 順序為：`ml-controller` no-traffic revision → candidate paper admission → **Modal `stockvision-ml` deploy** → 10 個 Cloud Run application jobs → `ml-controller` 100% traffic 切換（`.github/workflows/deploy-controller.yml:206`、`tools/release/release_rollout.py:904-985`）。
2. 若在 Modal deploy **之後**的步驟失敗（例如某個 Cloud Run job 更新失敗、traffic 切換失敗或 live `/health`／paper 驗證失敗），`except` 區塊會依序回滾 service traffic、application jobs、Modal 與 service template（`tools/release/release_rollout.py:986-1080`）。
3. 對 Modal 而言，程式會檢查 provenance 與 idle gate 後嘗試執行：
   ```text
   python -m modal app rollback stockvision-ml <previous-version>
   ```
   （`tools/release/release_rollout.py:1021-1040`）。
4. **目前 Modal 方案不支援 `modal app rollback`**（`tools/release/release_receipts.py:189-195`、`tools/release/release.py:516`），因此上述指令必然失敗並被攔截為 `rollback_errors` 中的 `component='modal/stockvision-ml'`（`tools/release/release_rollout.py:1041-1042`）。
5. 進入 `close_failed_rollout()` 時，唯有 `errors` 為空**且** `post_rollback_state.status == 'aligned'` 才會將 `rollback_status` 標記為 `verified`；只要 `errors` 非空（包含 Modal 回滾失敗），即使 Cloud Run controller 與 10 個 jobs 全數還原成功，`rollback_status` 仍會停在 **`requires_reconciliation`**（`tools/release/release_rollout.py:429-436,1082-1091`）。

### 2.2 進入 `requires_reconciliation` 後的兩大後果

1. **後續所有 controller rollout 都會被擋下**：
   - 每次 CD `rollout --publish` 啟動前，`cmd_rollout()` 會掃描 receipt store 的 `unreconciled_anywhere()`（`tools/release/release.py:354-365`、`tools/release/release_receipts.py:148-177`）。
   - 只要存在任何 `status == 'staging'` 或 `status == 'failed' && rollback_status != 'verified'` 且尚未有 `reconcile/reconciliation.json` 的 attempt（且未被更晚的非 seeded 已驗證 `current.json` 覆蓋），rollout 會立即中止並報錯：`previous_rollout_attempt_unreconciled:<sha>/<attempt>`（`tools/release/release.py:364-365`、`tools/release/release_receipts.py:131-136,148-177`）。
2. **Modal 與 controller SHA 不一致期間，`verify_pipeline_runtime` 會失敗**：
   - 此時 `ml-controller` 與 10 個 jobs 已退回舊 SHA，但 Modal `stockvision-ml` 仍停留在失敗 rollout 的新 SHA。
   - pipeline 執行前 `daily_pipeline_v2.py` 會呼叫 `verify_pipeline_runtime()`（`ml-controller/graphs/daily_pipeline_v2.py:5819-5825,5858-5859`），讀取 `STOCKVISION_SOURCE_SHA` 與 Modal `deployment_provenance` 比對；兩者不一致時 `validate_modal_provenance()` 直接 fail-closed 拋出 `pipeline_modal_source_sha_mismatch:expected=<controller_sha>:actual=<modal_sha>`（`ml-controller/services/pipeline_runtime_preflight.py:13-39`）。

### 2.3 收尾步驟（先 Reconcile，再部署對齊 SHA）

#### 步驟 A：確認 `ml-controller` 與 10 個 application jobs 已對齊

`mode=reconcile` 在 GCP 上是**唯讀檢查**，不會幫你改任何 Cloud Run 資源（`.github/workflows/deploy-controller.yml:17-18`、`tools/release/release.py:487-524`）。它會透過 `live_source_state()` 讀取 live `ml-controller` template、100% serving revision、`latestReadyRevisionName` 與 10 個 application jobs（`tools/release/release.py:500`、`tools/release/release_rollout.py:367-426`），並要求符合下列條件之一才放行（`tools/release/release.py:503-513`）：

- `live['status'] == 'aligned'`：所有 controller 與 jobs 均已回到 `rollout/rollback.json` 記錄的原 SHA（`basis='rollback_restored_every_component'`）；或
- 所有觀察到的 controller 與 jobs 一致指向同一個具備非 seeded 已驗證 `current.json` 的 SHA，且 `latestReadyRevisionName` 等於 serving revision（`basis='all_on_verified_release:<sha>'`）。

若 §5 查到的 `post_rollback_state.status` 為 `mismatch`（或 `unknown`），須先取得 Wei 核准後人工將落差的 Cloud Run service／jobs 還原對齊；否則 `reconcile` 會以 `reconcile_live_state_not_coherent` 拒絕（`tools/release/release.py:512-513`）。`reconcile` **不會**要求 Modal 退回舊 SHA（`tools/release/release.py:516`）。

#### 步驟 B：執行 `deploy-controller` `workflow_dispatch`（`mode=reconcile`）

在 GitHub Actions 觸發 `.github/workflows/deploy-controller.yml`（分支選 `main`），對應執行 `reverify` job（`.github/workflows/deploy-controller.yml:255-290`）：

| `workflow_dispatch` 欄位 | 填法 | 說明與程式依據 |
|---|---|---|
| `mode` | `reconcile` | 跳過 `plan`／`gateway-plan`／`shioaji-plan`，直接執行 `reverify` job（`.github/workflows/deploy-controller.yml:30-32,76,256,308,497`） |
| `sha` | `<40-hex commit SHA>` | 失敗／未 reconcile attempt 的完整 40 碼 release commit SHA（留空預設取當前 `main` HEAD，若 `main` 已前進務必填寫；`tools/release/release.py:744-745` 強制 40 碼 hex；`.github/workflows/deploy-controller.yml:39-42,290`） |
| `attempt` | `gh-<run-id>-<run-attempt>`（手動 release 為 `local-<UTC 時間>`） | 失敗 run 的 attempt ID（可從失敗 job 的 `Alert on an unreconciled rollout` summary 或 receipt 路徑取得；手動 release 產生的 attempt 格式為 `local-<UTC 時間>` 且沒有 `Alert on an unreconciled rollout` 步驟，只能直接查 receipt；同 SHA 若有多個 attempt 必填，否則 `fetch_attempt()` 報 `rollout_attempt_ambiguous_pass_--attempt`；`.github/workflows/deploy-controller.yml:43-46`、`tools/release/release.py:219-229,393-397`） |
| `units` | 維持預設 `changed` | `reverify` job 不讀 `units`（`.github/workflows/deploy-controller.yml:256`） |

- **必要核准**：`reverify` job 綁定 GitHub **`production` environment**，需 Wei 核准後才會執行（`.github/workflows/deploy-controller.yml:258`）。
- **執行指令**：`python tools/release/release.py verify --from-receipts --sha "${SHA:-$GITHUB_SHA}" [--attempt "$ATTEMPT"] --reconcile --out "$RUNNER_TEMP/reverify" --publish`（`.github/workflows/deploy-controller.yml:288-290`）。
- **成功結果**：寫入並讀回 `gs://<receipt bucket>/release-receipts/<sha>/<attempt>/reconcile/reconciliation.json`（`status: "reconciled"`），解除 `previous_rollout_attempt_unreconciled` 封鎖（`tools/release/release_receipts.py:35,144-145,163-167`、`tools/release/release.py:514-524`）。

#### 步驟 C：再跑一次成功的部署把 controller／jobs 與 Modal 對齊到同一個 SHA

1. `reconcile` 只解除封鎖，**不會**消除 controller 與 Modal 的 SHA 落差（`verify_pipeline_runtime` 仍會失敗）。
2. 先排除原本導致 rollout 失敗的根因（在 `main` 上 fix-forward 或 revert 問題 PR；若是短暫性錯誤則確認條件已恢復）。
3. 依改動類型觸發一次完整的 controller 部署（經 Wei 核准 `production` environment；注意晚間約 22:00 TW 後送出可能被 submit window 擋下，須等 00:10 TW 後再送）：
   - **fix-forward（`main` 有新 commit 觸及 controller 輸入且屬 `reuse`）**：push 至 `main` 時 `deploy-controller.yml` 會自動觸發（`tools/release/release.py:200-216`）。
   - **revert，或 `main` 未前進**：controller 已退回舊 SHA，revert 後 `live..HEAD` 淨 diff 不含 controller 輸入，`plan()` 預設 `units=changed` 會輸出 `controller=false` 而跳過部署；必須手動觸發 `deploy-controller.yml` `workflow_dispatch`，填 **`mode=deploy`、`units=controller`**（`tools/release/release.py:213-216`）。
   - **含 `new-grant`（identity 變更）**：CD `plan` job 會直接拒絕（`.github/workflows/deploy-controller.yml:111-121`），必須走手動 release 流程。
4. 這次 rollout 讀取前次 Modal prior 時，因失敗 SHA 沒有 `current.json`，`rollout_prior()` 會自動走 `receipts.unreleased_modal(tag)` 抓回該失敗 attempt 已驗證的 `modal-release.json` 與 `bootstrap-verification.json`，並經 `prior_bootstrap()` 與 `trust_anchors.json` 交叉驗證（`tools/release/release.py:330-334`、`tools/release/release_receipts.py:189-208`、`tools/release/release_rollout.py:458-474,784-794`）。若前次 rollout 在 Modal deploy 之後、`modal-release.json` 寫入之前即被中斷，`unreleased_modal()` 會回傳空值並使下次 rollout 停在 `previous_modal_and_bootstrap_receipts_required_seed_receipt_store`（`tools/release/release_rollout.py:458-462`）；遇到此錯誤請立刻停手並通知 owner 處理，不要手動重跑 `modal deploy`。
5. 部署並通過 `Verify` 後，`ml-controller`、10 個 jobs 與 Modal `stockvision-ml` 全數對齊至同一個新 SHA，並寫入 `<new-sha>/current.json`（`tools/release/release.py:422-484`），`verify_pipeline_runtime` 恢復通過。

---

## 3. 禁止做法：不要用「上一版 SHA 重新 `modal deploy`」來回滾

過去設計草稿曾寫「Modal 用上一版 SHA 重新 deploy」，**這不是現行 CD 行為，請不要使用**。以現行程式為準，原因有三：

1. **CD 沒有這條路徑**：現行 rollout 回滾程式只呼叫 `modal app rollback`（`tools/release/release_rollout.py:1037-1038`），不會也不曾以舊 SHA 重跑 `modal deploy`。
2. **會直接破壞下一次 rollout 的 `prior_bootstrap` 時間綁定**：下一次 controller rollout 的 `rollout_prior()` 會讀 `modal app history stockvision-ml --json` 最新一筆的 `Tag` 與 `Time deployed`，並要求其與 receipt store 內該 SHA 的 `modal-release.json` `completed_at` 差距在 **300 秒以內**（`tools/release/release.py:330-337`、`tools/release/release_rollout.py:467-470`）。若在 CD 外手動用舊 SHA 重跑 `modal deploy`，Modal 的 `Time deployed` 會變成當下時間，而舊 SHA 的 `modal-release.json` 仍保留舊的 `completed_at`，兩者相差超過 300 秒，導致下一次 CD rollout 必定 fail-closed（`bootstrap_receipt_deployment_time_mismatch`，`tools/release/release_rollout.py:469-470`）。
3. **違背 `main` HEAD 單向推進契約**：`deploy-controller.yml` 與 `release.py` 僅允許部署 `origin/main` tip（`.github/workflows/deploy-controller.yml:152-159,216`、`tools/release/release.py:201-205`）。要退回舊邏輯，應在 `main` 上 `git revert` 產生新 commit，再依 §2.3 完成 `reconcile` 並以手動 `workflow_dispatch`（`mode=deploy`、`units=controller`）執行正向部署（若含 `new-grant` 則走手動 release）。

---

## 4. PIT 特徵定義檔與契約回滾限制（永久規則，KD-15）

1. **永久規則**：**不可回滾到沒有 `data/feature_registry/pit_feature_definitions_v1.json` 的 commit**。2026-11-02 起訓練的模型（綁定 `pit-availability-contract-v1`）皆依此定義檔計算 `tech_gap_down`、`tech_gap_up`、`vola_cv_90d`，退回不含該檔的 commit 會破壞訓練與 serving 特徵一致性（`ml-service/app/pit_contract.py:27-31`、`ml-service/app/features/__init__.py:214-219,883-921`）。
2. **會看到的 fail-closed 錯誤碼**（`ml-service/app/pit_contract.py:141-162`）：
   - 缺少定義檔：`pit_feature_definitions_missing`（`ml-service/app/pit_contract.py:145,154`）。
   - 內容被修改但未升版號：`pit_feature_definitions_changed_without_new_version`（`ml-service/app/pit_contract.py:161`）。
   - 同組 PIT 契約檔 `pit_availability_contract_v1.json` 與 `pit_feature_windows_v1.json` 亦於 `ml-service/app/pit_contract.py:18-26,65-74,105-137` 採相同 sha 釘選與 fail-closed 檢查。
3. **回滾前先查（須貼上完整輸出並確認三組 blob SHA 兩兩相同，才可以往下）**：
   ```bash
   set -e
   # 三個檔都要在，而且和現在線上的內容相同
   for f in pit_availability_contract_v1 pit_feature_definitions_v1 pit_feature_windows_v1; do
     git rev-parse "$TARGET_SHA:data/feature_registry/$f.json" "$LIVE_SHA:data/feature_registry/$f.json"
   done
   ```
   - `TARGET_SHA` 為目標回滾 commit、`LIVE_SHA` 為目前線上 commit；任一檔不存在時 `git rev-parse` 會直接以非零退出碼中止。
4. **controller 與 Modal 必須是同一個 commit**：兩者 SHA 不一致時 `verify_pipeline_runtime()` 會 fail-closed（`ml-controller/services/pipeline_runtime_preflight.py:13-39`）；Modal 無法自動回滾，須照 §2 完成 `reconcile` 與正向部署收尾。
5. **三個檔有任何一個缺失或內容不同：不要回滾，改用往前修（fix-forward）**。

---

## 5. 如何判斷要不要 Reconcile

可從下列任一來源判斷（兩者讀的是同一份 receipt 結構）：

1. **最快入口 — 失敗 CD run 的 `Alert on an unreconciled rollout` 步驟**：
   - `.github/workflows/deploy-controller.yml:248-253` 在 job 失敗或取消時自動執行 `tools/release/release.py alert`（`tools/release/release.py:539-573`）。
   - 若該次 rollout 需要 reconcile，step summary 會出現 `## Controller rollout needs reconciliation`，直接列出 `<sha>`、`attempt`、`status`、`rollback`（即 `rollback_status`）、`post_rollback_state`、`rollback_errors` 元件與 `mismatches`（`tools/release/release.py:552-572`）。
2. **Receipt store 實值（唯讀檢查）**：
   - 路徑（`tools/release/release_receipts.py:1,43-48,79-83,118-128,159-162`）：
     - 階段收據：`gs://<receipt bucket>/release-receipts/<sha>/<attempt>/rollout/controller-release.json`
     - 即時進度複本（每次 `save(..., durable=True)` 立刻寫入，即使 runner 被 kill 也留存）：`gs://<receipt bucket>/release-receipts/<sha>/<attempt>/rollout/progress/*-controller-release.json`（`tools/release/release_rollout.py:99-110,886,991,1082-1083`）
   - 判讀欄位（以最新一份 `controller-release.json` 為準，對應 `tools/release/release_receipts.py:118-136`）：
     - `status == "staging"`（runner 在切完流量後、寫入 `verified` 之前被取消或逾時）→ **先查 live 狀態再分流，切勿未查即退版**：
       1. `ml-controller`、10 個 jobs 與 Modal `stockvision-ml` 全已在新 SHA → **不應退版也不應跑 `reconcile`**（`reconcile` 會報 `reconcile_live_state_not_coherent`），改執行 `deploy-controller.yml` `workflow_dispatch` 選 **`mode=verify`** 並填同一組 `sha`／`attempt`（`.github/workflows/deploy-controller.yml:15-16`、`tools/release/release.py:433-434,503-513`），補驗並寫入 `current.json`。
       2. `ml-controller` 與 10 個 jobs 全在舊 SHA → 執行 **`mode=reconcile`**（§2.3 步驟 B）。
       3. 部分在新、部分在舊（混合狀態）→ 經 Wei 核准後先人工對齊至舊 SHA，再執行 **`mode=reconcile`**。
     - `status == "failed"` 且 `rollback_status != "verified"`（典型值為 `rollback_status == "requires_reconciliation"`）→ **需要 reconcile**。
     - `status == "failed"` 且 `rollback_status == "verified"`（例如失敗發生在 Modal deploy 之前，且 Cloud Run 全部回滾驗證通過）→ **不需要 reconcile**。
     - `status == "verified"` → **不需要 reconcile**（若 `Verify` 步驟在寫入 `current.json` 前失敗，改用同一組 `sha`／`attempt` 執行 **`mode=verify`** 補寫 `current.json`；`.github/workflows/deploy-controller.yml:15-16`、`tools/release/release.py:433-434`）。
   - 同時確認是否已存在 reconcile 結案收據：`gs://<receipt bucket>/release-receipts/<sha>/<attempt>/reconcile/reconciliation.json` 且其中 `status == "reconciled"`（`tools/release/release_receipts.py:35,144-145,163-167`）。若已存在，代表該 attempt 已完成 reconcile，不需重複執行。
   - 若要決定是否需先人工修 Cloud Run 再跑 `reconcile`，同時查看同份 `controller-release.json` 的 `post_rollback_state.status`（`aligned` 可直接跑 `reconcile`；`mismatch`／`unknown` 需先依 `mismatches`／`read_errors` 處理）與 `rollback_errors`（`tools/release/release_rollout.py:425,433-436`）。
