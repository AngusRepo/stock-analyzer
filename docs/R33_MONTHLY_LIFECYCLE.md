# R33 Monthly Lifecycle — External Ops Boundaries & Runbook

實作邏輯以 `ml-controller/services/pit_certification.py`、`tools/r33_monthly_capture_chain.py` 與 `ml-service/modal_app.py` 為準；本文件僅保留外部部署邊界、陷阱與不可重試操作順序。

## Deploy & Kill-Switch Boundaries

- **Worker (`worker/wrangler.toml`)**：`R33_MONTHLY_PROFILE = "1"` 必須寫在 `[vars]`（Worker deploy 無 `keep_vars`）。
- **Scheduler (`infra/gcp-scheduler-jobs.json`)**：`active8-oof-weekly` 維持 `"desiredState": "PAUSED"`。
- **Challenger kill switch**：停用所有 challenger 必須在 controller 設 `R33_OOF_CHALLENGERS_DISABLED=1`（把 `R33_OOF_CHALLENGER_MODELS` 設成空字串**不會**停用，會 fallback 回預設 slots）。
- **Family Disable Switch（`R33_FAMILY_DISABLED`，board `#723` / `#865` TY-11 / Wei 12/20 & 12/21 AQ）**：
  - 接受全部 10 個 `R33_MODELS` 基礎家族的任意子集（逗號分隔，空值為全開；只能減成員，**至少須保留 `R33_MIN_ACTIVE_FAMILIES = 1` 個活躍家族**，清空全部家族、未知／大小寫不符／退役／challenger 名稱或空逗號項目一律 HTTP 422 fail-closed）。被排除的基礎家族不進 `manifest.model_set` 與 RW 族群（`m = 30 − k`）。
  - **只關本體語意（Wei 12/20 AQ；配對 6–8 一起停，不單獨訓 O）**：`R33_FAMILY_DISABLED` **只停用基礎家族本體**，不會自動排除變體（`ModernNCA_MKT16O`、`MASTER_RESID3`、`MASTER_MKT16O`、`MASTER_RESID3_MKT16O`）。若 12/28 拍板任一家族或兩者皆 no-go，**必須同時設定** `R33_OOF_CHALLENGER_MODELS` 扣掉對應變體（依 `R33_CHALLENGER_SLOTS` 推算，禁止單獨訓練對應 O 臂）：
    - **`R33_FAMILY_DISABLED=ModernNCA`**（扣掉 `modernnca_mkt16o`，保留 19 個）：
      `lgbm_mkt0,et_mkt0,et_mkt9,et_mkt16,tabm_mkt9,et_mkt18,et_mkt16o,et_mkt18o,lgbm_noetf,lgbm_notech,lgbm_chipfund,lgbm_h20,master_resid3,lgbm_notech_mkt16o,lgbm_chipfund_mkt16o,lgbm_h20_mkt16o,master_mkt16o,master_resid3_mkt16o,lgbm_noetf_crash`
    - **`R33_FAMILY_DISABLED=MASTER`**（扣掉 `master_resid3`、`master_mkt16o`、`master_resid3_mkt16o`，保留 17 個）：
      `lgbm_mkt0,et_mkt0,et_mkt9,et_mkt16,tabm_mkt9,et_mkt18,et_mkt16o,et_mkt18o,lgbm_noetf,lgbm_notech,lgbm_chipfund,lgbm_h20,lgbm_notech_mkt16o,lgbm_chipfund_mkt16o,lgbm_h20_mkt16o,modernnca_mkt16o,lgbm_noetf_crash`
    - **`R33_FAMILY_DISABLED=ModernNCA,MASTER`**（兩者皆 no-go，扣掉以上 4 個，保留 16 個）：
      `lgbm_mkt0,et_mkt0,et_mkt9,et_mkt16,tabm_mkt9,et_mkt18,et_mkt16o,et_mkt18o,lgbm_noetf,lgbm_notech,lgbm_chipfund,lgbm_h20,lgbm_notech_mkt16o,lgbm_chipfund_mkt16o,lgbm_h20_mkt16o,lgbm_noetf_crash`
  - **禁止在 cohort 執行中途切換 env**：`cohort_id` 每次非 continuation 呼叫都依當下 `R33_FAMILY_DISABLED` 重算 tag；中途修改會產生新的 `cohort_id` 並重新派訓。依 SPEC §8，僅允許於 1 月月訓 trigger 之前修改（進行中的 `continuation_only` 輪詢固定沿用 parent cohort，不受 env 影響）。
- **現行名單比較對象排除清單（`R33_SELECTION_EXCLUDED`，board `#968` Part A）**：
  - 逗號分隔之 30 個 `R33_CANDIDATE_MODELS` canonical 名稱子集（預設空）。被列入的現行成員本月照常訓練並產出 OOF 分數供整組比較，但在呼叫 `select_roster` 前扣掉（不進單模型關卡、RW 族群 `m = 30 − k`、dedup、stepwise 或新名單）；收據記錄 `selection_excluded` 與 `screened_out_comparator_only`，重讀已封存收據時只用收據清單、不重讀 env。
  - **開訓前檢查（4 條規則，任一不符在訓練前 fail-closed）**：名稱必在 30 個內、只准放現行名單成員、必須真的有訓練（不得同時在停訓／漏列清單）、扣掉後候選不得為空。`r33-readiness` 另檢核現行名單每個成員皆在本月訓練計畫內（缺誰會列出 `missing_serving_models`）。新名單切換成功後，次月開訓前必須清空 `R33_SELECTION_EXCLUDED`（否則 `not_in_serving` 會擋開訓）。
- **Controller Service 與 `active8-oof-materialize` Job 四個 R33 Env 雙邊同步邊界（board `#968` F1）**：
  - 下列 **4 個 env** 必須**同時設定於 controller service 與 `active8-oof-materialize` Cloud Run Job**，並於執行 `r33-readiness` 前雙邊讀回核對完全一致：`R33_SELECTION_EXCLUDED`、`R33_FAMILY_DISABLED`、`R33_OOF_CHALLENGER_MODELS`、`R33_OOF_CHALLENGERS_DISABLED`。
  - controller service 啟動 monthly + R33 Job 時會注入 `OOF_MATERIALIZE_EXPECTED_R33_ENV`（4 個 env 正規化 JSON）；Job 在 prep 與派訓**之前**比對自身環境變數，任一不符即以 `r33_env_mismatch:<ENV>` fail-closed 停機（絕不覆寫 Job env；手動直接啟動 Job 未帶該變數時跳過比對）。
  - **`R33_RESEARCH_ARMS_DISABLED` 僅由 Job 讀取**，不屬於上述 4-env 比對範圍（controller service 未設屬預期行為）。
- **每月現行名單體檢（`incumbent_health.json`，board `#968` Part B，只報告不改選名單／切換判定）**：
  - 選名單完成後一律產出 `r33/monthly_candidates/<cohort>/incumbent_health.json`（單模型關卡重用 gate 收據、同一支 `_composite`、現行過關成員起步 stepwise、三組配對 HAC90、5 分鐘 `300s` 時間上限；逾時或暫時性錯誤記 `status=unavailable`／`incumbent_healthy=null` 並回報至 Job summary 與 callback metadata，不永久寫死 GCS 收據、不擋 full-fit）。
  - **操作者判讀規則（Claude SA 補遺）**：月訓比較規則 v2 在封存後才手動執行，無論新名單因**任何原因**被擋（包含封存後比較 v2 擋下、此時檔案 `status` 仍為 `new_ok`），都必須檢視 `incumbent_health.json` 的 **`incumbent_healthy`** 欄位（不要只看 `status`）；只要 `incumbent_healthy=false`（或 `unavailable`），必須立即通知 Wei。
  - **`MASTER` `mkt16` 覆蓋率早報與 11/29 規則（Wei 12/20 AQ2）**：N13 precheck 會直接驗證 `MASTER` 與 `MASTER_RESID3` 的完整 prep 區間 `[signal_date_min, signal_date_max]`（不拿 `ExtraTrees_MKT16` 的 `[start, through]` 代理）。
    - **執行者與時點**：由 **M1-c** 在 **(1) 1 月 pre-monthly capture chain S4 封存 prep 之後、S6 月訓 trigger 之前**，以及 **(2) 12/30 C11 go／no-go** 執行；`--prep-prefix` 與 `--manifest-checksum` 帶入 S5 readiness（`check_prep_reuse`）實際綁定給本次月訓 trigger 使用的那份 sealed prep。
    - **唯讀執行指令（僅讀 GCS、不寫任何雲端物件、不呼叫 Modal）**：
      ```bash
      GCS_BUCKET_NAME="<bucket>" "$PY" tools/r33_master_mkt16_report.py \
        --prep-prefix "<prep_prefix>" --manifest-checksum "<manifest_checksum_sha256>"
      ```
    - **判讀與處置**：exit code `0` 代表 `master_would_fail_closed=false`（覆蓋完整）；exit code `2` 代表 `master_would_fail_closed=true`（stderr 會印 `WARN`）；exit code `1` 代表讀取／傳輸異常（`status=unavailable`）。依 11/29 規則，若 `mkt16` 有缺口，precheck 不會靜默移除 `MASTER` 基礎家族，整個 release 維持 fail-closed。因 block 由 prep 綁定的不可變 sealed capture（`CAPTURE_KEYS`）建構且 selection 封存後綁定同一份 prep，**無法透過補舊 capture 原地重跑同一個 cohort**：若為 capture 本身缺資料，須修正 capture 後重開新 cohort（重訓 OOF）；若為 builder 缺陷則修 code 後重跑。處置期間 serving 維持 12 月 cohort（SPEC §8），不影響交易。
- **Controller + Modal 同 SHA 同步部署**：兩者都從 `data/feature_registry/` 讀 PIT contract，必須同一個 source SHA 且避開 evening chain（TW 21:00–23:50）與重試時段部署；SHA 不同時 Modal 會 `pipeline_modal_source_sha_mismatch` 拒單。
- **Cloud Run vs Modal 邊界**：Cloud Run `ml-service` image 未掛載 `data/feature_registry`（帶 PIT version 會 fail-closed `pit_contract_missing`）；只有 Modal image 有掛載。
- **Modal warmup 陷阱**：warmup payload 不含 `per_stock_ts`，v1 冠軍升格後 warmup 回 `pit_lagged_history_missing` 屬預期，非故障。

## OOF Orchestrator 8 小時上限恢復（board `#186` 更正版）

- **上限**：`walk_forward_orchestrator` timeout 為 28800 s（`ml-service/modal_app.py`）。R33 月訓走 `concurrent_windows=7`（`ml-controller/routers/walk_forward.py:4621`），7 個 fold 並行仍可能因長尾或 GPU 排隊撞上限。
- **撞上限後的狀態**：Modal probe 判 `failed` → `walk_forward/oof_cohorts/<cohort>/dispatch.json` 轉 `terminal_failed`（`terminal_probe.error_type=FunctionTimeoutError`）；後續 `continuation_only` poll 不會重新 dispatch，達上限後 ticket `active8-oof-monthly` 轉 `error`（summary 含 `oof_cohort_continuation_exhausted`）。
- **手動重跑（需 Wei go、由 M1-c 執行；同 business date 內、ticket attempt < 3，改走 Worker admin trigger，不用 PowerShell／`gcloud scheduler jobs run`）**：
  ```bash
  curl -sS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
    "<worker-url>/api/admin/trigger/active8-oof-monthly?sync=1&date=<YYYY-MM-DD>"
  ```
  非 continuation 的 run 會沿用同一個 cohort 重新 dispatch。
- **Fold recover 與衝突陷阱**：7 個 family 皆有完整 R33 attestation（同 producer source SHA／feature semantic、label-known max < `test_start`、purge、NF complete-horizon accounting）的 window 會自動 recover，其餘整窗重跑。**⚠️ 陷阱**：撞上限當下還在跑的 window 若已寫出部分 family 的 immutable artifact，重跑時同路徑須 bit-identical，否則會報 `oof_prediction_artifact_immutable_conflict` 需人工處理。

## PIT Vintage Certification (`C28-02`)

- **單一真相**：`data/feature_registry/pit_availability_contract_v1.json`（由 `ml-controller/services/pit_certification.py` 推導旗標）。
- **Contract 核准邊界**：改任何欄位（含 T1/T2/T4/T5 測試檔或 case 數）都會改變 `contract_content_sha256`，須 Wei 重新核准。改 `feature_lags` **必須開新 contract version**（同 version 改 lag 會被 ml-service 以 `pit_contract_feature_lags_changed_without_new_version` 拒絕）。
- **本機產收據指令**（在 Mac、具備 `polars`/`pytest`/`torch`/`neuralforecast` 的 FireCuda venv 執行；**禁 `-k`**，case 數不符會 `test_not_pinned`）：
  ```bash
  export PYTHONPATH="$PWD:$PWD/ml-controller:$PWD/ml-service"
  (cd ml-controller && "$PY" -m pytest tests/test_pit_truncation_equivalence.py tests/test_pit_revision_fixture.py --junitxml=/tmp/pit_ctl.xml)
  (cd ml-service && "$PY" -m pytest tests/test_pit_lag_contract.py tests/test_sequence_scale_invariance.py --junitxml=/tmp/pit_svc.xml)
  (cd ml-controller && "$PY" -m services.pit_certification --sequence-prefix universal/sequence_long/runs/<sequence_run_id> \
    --run-date <YYYY-MM-DD> --junit /tmp/pit_ctl.xml --junit /tmp/pit_svc.xml --output /tmp/pit_certification.json)
  ```
- **上傳邊界**：收據上傳至 `gs://<models-bucket>/<capture_run_root>/pit_certification.json`（與 `raw/` 同層，非 sequence run id），採 `if_generation_match=0` write-once；首次上傳需 Wei go。
- **Known cross-service gaps**：`/feature-drift` 與 `/factor-ic-audit` 不帶 version（margin/short 4 欄差 1 session lag，僅作人工參考）；EPS 訓練遮罩重編值而 serving 用 append-only（影響 `l1_eps`，見 `eps_revision_mask_current_quarter_stocks`）。

## Cutover Non-Regression Receipt (`l3_monthly_nonregression`, v2)

門檻單一 owner 為 `ml-controller/services/r33_auto_promotion_policy.json`（Wei 12/21 Q3 與 12/22 AQ 定案；`r33_switch.py` 不寫死任何門檻，缺 `recipe_bh_q` 或 `recipe_net_excess_insufficient` 一律 fail-closed）。

### 環境變數與輸入邊界

- `GCS_BUCKET_NAME`：目標 models bucket（未傳 `--bucket` 時必填）。
- `GOOGLE_CLOUD_PROJECT`：GCS client 執行專案（未設或 ADC 未綁定預設專案時須顯式匯出；**不得**寫入 `provenance.json`）。
- `STOCKVISION_SOURCE_SHA`：40-hex commit SHA（無 `.git` 環境如容器／tarball 時必填，供 `provenance.json` 記錄程式版本）。
- `--pool-json <path>`：本機已驗證之 L2 pool 快照 JSON（`{date: [symbols...]}`，0 D1 讀取，並核對封存 `membership_sha256`）。**若不給 `--pool-json`，程式會直接連 ops D1 查詢 L2 pool**。

### 操作順序（嚴格依序）

1. 確認新 cohort 已封存 `r33/monthly_candidates/<new_cohort>/{bundle.json,oof_checks.json,roster_selection.json}`。
2. **不帶 `--upload` 產生序列**（唯讀 GCS，本機輸出 `series.json`、`diagnostics.json`、`provenance.json`）：
   ```bash
   export GCS_BUCKET_NAME="<bucket>"
   export GOOGLE_CLOUD_PROJECT="<gcp-project>"
   export STOCKVISION_SOURCE_SHA="$(git rev-parse HEAD)"
   "$PY" ml-controller/scripts/build_l3_nonregression_series.py \
     --new-cohort "<new_cohort>" --prev-cohort "<prev_cohort>" \
     --serving-model-order-source "prev-bundle" \
     --policy ml-controller/services/r33_auto_promotion_policy.json \
     --pool-json "<local-pool.json>" \
     --out /tmp/l3-nonregression-<new_cohort>
   ```
   - **CLI 結束碼**：`0` 可切換；`3` 被擋（`would_block_cutover=true`）；`4` 天數不足而拒絕（composition 或 recipe `residual_ic` 不足 `min_paired_days`）。不論結束碼為何，三個檔案皆照常寫出，摘要必印 `blocking`、`undetermined`、`insufficient_days`。**結束碼非 `0` 時，就算帶 `--upload` 也不上傳**。
3. **檢視診斷**：確認 `diagnostics.json`（含 `blocking`、`undetermined`、`raw_upper_below_zero`、`bh`、`hac_parity`）與 `provenance.json`（核對 `prev_cohort_id`、`serving_models`、各 cohort `adj_close` capture sha）。
4. **經 Wei 核准後加 `--upload` 上傳**（write-once `if_generation_match=0`；**先傳** `r33/auto_promotion/<new_cohort>/nonregression_provenance.json`，**再傳** `r33/auto_promotion/<new_cohort>/nonregression_series.json`。若 series 上傳失敗重跑，內容相同（忽略 `generated_at`）之既有 provenance 視為成功，不同則 fail-closed 拒絕）：
   ```bash
   "$PY" ml-controller/scripts/build_l3_nonregression_series.py \
     --new-cohort "<new_cohort>" --prev-cohort "<prev_cohort>" \
     --serving-model-order-source "prev-bundle" \
     --policy ml-controller/services/r33_auto_promotion_policy.json \
     --pool-json "<local-pool.json>" \
     --out /tmp/l3-nonregression-<new_cohort>-upload --upload
   ```
5. **`prepare`（Paper cutover 封包）**：`tools/r33_cutover_switch.py prepare` 會讀 `nonregression_series.json` 與 `nonregression_provenance.json`，核對三件事（任一不符即 fail-closed 拒絕）：(1) `outputs.series_sha256` 等於該 series 的 sha256；(2) `prev_cohort_id` 等於 live pointer 的 cohort；(3) `serving_models` 等於 live bundle 的名單。`packet.json` 保存 series 與 provenance 原文。
   ```bash
   "$PY" tools/r33_cutover_switch.py prepare \
     --bundle-path "r33/monthly_candidates/<new_cohort>/bundle.json" \
     --nonregression-sha256 "<series_sha256>" \
     --policy ml-controller/services/r33_auto_promotion_policy.json \
     --out /tmp/cutover-<new_cohort> ...
   ```
6. **`d12_receipt.py build-l3`（在 `live/r17-r21` 分支執行）**：`docs/live/r4_gate_policy_v2.json` 與 `tools/live/d12_receipt.py` 僅存在於 `live/r17-r21`（不在 `main`）；以步驟 4 之 `series.json`（4 個頂層 key 不變）組裝實盤 R4 gate D-12 收據。
7. **`activate`**：逐一執行 `tools/r33_cutover_switch.py activate --step <step>`；每個 forward step 均透過 `validate_packet` 以 `--policy` 重驗 series 與 provenance 原文（rollback 略過此檢查以相容舊封包）。

### 判定規則（v2，producer 與 verifier 共用同一評估函式）

1. **組成（composition，2 條：`net_excess`、`residual_ic`）**：任一條 `n < min_paired_days`（20）→ 拒絕（`nonregression_insufficient_days`，CLI 結束碼 `4`）；任一條 HAC90 上界 `< min_upper_bound`（`0.0`）→ 擋（不受 BH 影響）。
2. **配方殘差 IC（recipe `residual_ic`）**：`n < 20` → 拒絕（`nonregression_insufficient_days`，CLI 結束碼 `4`）。殘差 IC 的三個中性化因子為 `return_5d`、`l1_return20d`（取自該 cohort 封存 prep）與 **`beta_mkt_60d`**（以該 cohort 封存 `daily_price` capture 的 `adj_close.parquet` 計算：每檔日報酬對當日全市場等權平均日報酬之最近 60 個有價交易日 `cov/var`，`ddof=0`，至少 40 筆，不足補空值並於 z 化後補 0；本月與上月各自使用自己 cohort 的 capture）。
3. **配方淨超額（recipe `net_excess`）**：`n < 20`（包含 `0` 或 `1` 天）→ 不拒絕，記進 `undetermined`，**不進入** BH family，由該成員的殘差 IC 決定。
4. **其餘已測配方序列（同一 BH family）**：以 `r33_paired_stats.hac_t_one_sided_p(alternative="less")` 算單尾 p 值，全部放進同一個 `benjamini_hochberg(q=recipe_bh_q)`（`0.10`）；任一條 `bh_rejected=true` → 擋。單條 HAC90 上界 `< 0` 但未被 BH reject 者列於 `raw_upper_below_zero`（僅供參考，不擋切換）。
5. **缺資料與全體新成員（Wei 12/05 #15）**：上月 OOF 缺或 serving 成員本月未訓一律 fail-closed；若所有新 roster 成員均無上月 OOF（recipe 0 條），記 `no_prior_oof` 並免測 recipe（`recipe_status="exempt_no_prior_oof"`），但 composition 兩條仍強制把關。沒有 override／bypass 旗標。

## Pre-Monthly Capture Chain (`tools/r33_monthly_capture_chain.py`, board `#113`)

於乾淨 detached `origin/main` worktree（HEAD == live controller `provenance.sourceSha`）執行：

```bash
"$PY" tools/r33_monthly_capture_chain.py plan --state-dir <dir>
"$PY" tools/r33_monthly_capture_chain.py run --rehearsal --state-dir <dir>
"$PY" tools/r33_monthly_capture_chain.py run --state-dir <dir> --authorization "<Wei go>"
"$PY" tools/r33_monthly_capture_chain.py run --resume --state-dir <dir> --authorization "<Wei go>"
```

- **步驟**：`S0` preflight（唯讀）→ `S1` Modal 3y capture（spawn 後立刻記 `function_call_id`）→ `S2` GCS 驗證（`sessions ≥ 1532`）→ `S3` sequence-refresh（POST 一次、輪詢上限 45m）→ `S4` PIT 收據（T1/T2/T4/T5 + write-once 上傳）→ `S5` readiness（`verdict=ready`）→ `S6` monthly trigger（僅帶 `--through-trigger` 時執行；觸發後**凍結 controller/Modal deploy 直到 bundle 封存讀回**）。
- **Exit code**：`0` 通過；`2` 參數錯誤；`10+n`（`10`–`16`）停於 `S<n>`（無 `--skip`、無 `--force`）。
- **重試邊界**：僅唯讀呼叫對 transport/5xx 重試最多 2 次（間隔 30s）；寫入/計費呼叫（`S1` spawn、`S3` POST、`S4` 上傳、`S6` trigger）**一律不重試**。`--resume` 在 `S1` 走 `FunctionCall.from_id`、`S3` 只輪詢 manifest、`S6` 不自動重送；若 `S1` 失敗佔住 claim，須換新 `run_id` 並向 Wei 取得新 `--authorization`。
