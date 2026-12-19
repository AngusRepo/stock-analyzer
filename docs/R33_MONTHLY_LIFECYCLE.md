# R33 Monthly Lifecycle — External Ops Boundaries & Runbook

實作邏輯以 `ml-controller/services/pit_certification.py`、`tools/r33_monthly_capture_chain.py` 與 `ml-service/modal_app.py` 為準；本文件僅保留外部部署邊界、陷阱與不可重試操作順序。

## Deploy & Kill-Switch Boundaries

- **Worker (`worker/wrangler.toml`)**：`R33_MONTHLY_PROFILE = "1"` 必須寫在 `[vars]`（Worker deploy 無 `keep_vars`）。
- **Scheduler (`infra/gcp-scheduler-jobs.json`)**：`active8-oof-weekly` 維持 `"desiredState": "PAUSED"`。
- **Challenger kill switch**：停用所有 challenger 必須在 controller 設 `R33_OOF_CHALLENGERS_DISABLED=1`（把 `R33_OOF_CHALLENGER_MODELS` 設成空字串**不會**停用，會 fallback 回預設 slots）。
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

## Cutover Non-Regression Receipt (`l3_monthly_nonregression`)

在執行 `tools/r33_cutover_switch.py` 前必跑：

1. 確認新 cohort 已封存 `r33/monthly_candidates/<new_cohort>/{bundle.json,oof_checks.json,roster_selection.json}`。
2. 產生配對序列（預設只寫本機 `--out`；經 Wei 核准正式執行才加 `--upload` 做 write-once 上傳）：
   ```bash
   export GCS_BUCKET_NAME="<bucket>"
   "$PY" ml-controller/scripts/build_l3_nonregression_series.py \
     --new-cohort "<new_cohort>" --prev-cohort "<prev_cohort>" \
     --serving-model-order-source "prev-bundle" \
     --policy docs/live/r4_gate_policy_v2.json \
     --out /tmp/l3-nonregression-<new_cohort> [--upload]
   ```
3. 組裝並驗證 D-12 收據：
   ```bash
   "$PY" tools/live/d12_receipt.py build-l3 \
     --series-input /tmp/l3-nonregression-<new_cohort>/series.json \
     --from-identity <from_identity.json> --to-identity <to_identity.json> \
     --grant-key <grant_key> --main-sha <main_sha> --effective-paper-day <YYYY-MM-DD> \
     --policy docs/live/r4_gate_policy_v2.json \
     --out /tmp/l3-nonregression-<new_cohort>/d12_receipt_draft.json
   ```
4. **阻斷規則**：`diagnostics.json` 的 `would_block_cutover=true` 或 `verify_d12_receipt` 失敗時**禁止切換**，不得覆寫門檻或跳過，將診斷交 Wei 決定。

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
