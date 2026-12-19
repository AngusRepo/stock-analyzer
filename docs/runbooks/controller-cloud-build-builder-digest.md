# Controller Cloud Build Builder Image Digest 更新程序

適用：`tools/release/release_build.py` 的 `CLOUD_BUILD_DOCKER_BUILDER` 常數（controller Cloud Build 的 step 0 `docker build` 與 step 1 `docker run` probe 共用此常數，對應看板 `#737`／`#612`）。

## 背景與不變量

- `#612` 在 controller Cloud Build step 0 啟用了 `DOCKER_BUILDKIT=1`、`--cache-from <live digest>` 與 `--build-arg BUILDKIT_INLINE_CACHE=1`。
- 若 builder image 使用浮動 tag（`gcr.io/cloud-builders/docker` 或 `:latest`），上游映像更新（例如移除 `buildx`、預設改為 containerd image store 導致產出 OCI index／attestation，或變更 `--cache-from` 缺失時的退出碼）可能使 controller build 失敗。失敗雖發生在任何 prod 寫入之前、不會碰到線上服務，但會浪費一班 release。
- **單一真相**：step 0 與 step 1 必須共用 `tools/release/release_build.py` 的 `CLOUD_BUILD_DOCKER_BUILDER`，格式鎖定為 `^gcr\.io/cloud-builders/docker@sha256:[0-9a-f]{64}$`，由 `ml-controller/tests/test_release_tools.py` 的 `PINNED_CLOUD_BUILD_DOCKER_BUILDER` 精確鎖定。
- **硬限制**：更新 builder digest 時，**不得**改動 `#612` 的 step 0 `env`／`args`、step 1 probe `args`、`options`、`timeout` 或 `submit()` 形狀 guard。

## 1. 查詢新候選 Digest（唯讀）

透過公開 GCR Registry v2 API 查詢目標 tag（預設 `latest`，或指定 Docker 版本 tag 如 `20.10.24`）的不可變 digest 與 manifest 類型：

```bash
# 1) 取得不可變 digest 與 mediaType（檢查 docker-content-digest 與 content-type）
curl -sS -D - -o /dev/null \
  -H "Accept: application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json" \
  https://gcr.io/v2/cloud-builders/docker/manifests/latest

# 2) 驗證候選 manifest 與 config（確認 os=linux、architecture=amd64、entrypoint=['/usr/bin/docker']）
DIGEST="sha256:<candidate-64-hex>"
CONFIG_DIGEST=$(curl -sS \
  -H "Accept: application/vnd.docker.distribution.manifest.v2+json" \
  "https://gcr.io/v2/cloud-builders/docker/manifests/${DIGEST}" \
  | python3 -c "import sys,json; m=json.load(sys.stdin); assert m['mediaType']=='application/vnd.docker.distribution.manifest.v2+json'; print(m['config']['digest'])")

curl -sSL "https://gcr.io/v2/cloud-builders/docker/blobs/${CONFIG_DIGEST}" \
  | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('os'), d.get('architecture'), d.get('created'), d.get('config',{}).get('Entrypoint'))"
```

（選用）可讀 `https://gcr.io/v2/cloud-builders/docker/tags/list` 對照該 digest 所掛的版本 tag 與 `timeUploadedMs`，記錄於更新 PR。

- **實跑 digest 以 Cloud Build 讀回為準（重要）**：要確認線上 prod build 實際使用的 builder digest 時，**必須**從 Cloud Build `gcloud builds describe <id> --region=asia-east1 --format=json`（或 `gcloud builds list --region=asia-east1`）讀回 `results.buildStepImages`，不可僅憑 registry `latest` 推斷（Cloud Build worker 對浮動 tag 有快取延遲，registry `latest` 可能已超前 prod 實跑版本）。
- **淘汰標記觸發輪替**：若在 `tags/list` 看到現行已 pin digest 被掛上 `deprecated-public-image-<digest>` 標記（Google 公開映像生命週期標籤），應主動依 §2 執行新候選 digest 驗證並輪替 pin，避免舊映像被下架。

## 2. 換 Pin 前驗證（`#612` §1 量測 Packet）

**未通過本節全部門檻前，禁止更換 `CLOUD_BUILD_DOCKER_BUILDER`。**
量測 build 由 M1-c 執行且需先取得 Wei go；量測 config **不得**包含 `images` 欄位或任何 `push` 指令（不推 AR、不碰 prod）。

### 2.1 準備量測 Packet

沿用 `#612` §1 量測 packet 的三份 config 形狀（參考 `output/controller-buildkit-layer-cache-20261211/measure/` 與 `output/slim-controller-image-worker-deps-20261210/measure/build_context.py`，均在 repo 外執行，不呼叫 `release_build.prepare()`）：

- 以當前 `<live_sha>` 產生 build context，三份 config 均設定 `timeout: "2400s"`、`options: {logging: "CLOUD_LOGGING_ONLY", machineType: "E2_HIGHCPU_8", diskSizeGb: 100}`，且**移除 `images` 欄位**。
- 將三份 config 中**每一個 step 的 `name`** 全部設為候選 digest：`gcr.io/cloud-builders/docker@sha256:<candidate-64-hex>`：
  1. **`(a)` baseline + 環境探測**：
     - Step 0（`entrypoint: "bash"`）：執行 `docker version && (docker buildx version || echo 'NO_BUILDX') && (docker buildx ls || true) && docker info --format '{{.ServerVersion}} {{.Driver}} {{json .DriverStatus}}'`。
     - Step 1：`docker build --pull -t controller-measure:a-baseline context`（不開 `DOCKER_BUILDKIT`）。
     - Step 2（probe-lite）：以與正式 probe 相同隔離參數（`--network none --read-only --cap-drop ALL --security-opt no-new-privileges --cpus 4 --memory 4g`）印出 `services.native_paper_sandbox.native_execution_identity()`。
  2. **`(b-buildarg)` BuildKit + live digest inline cache**：
     - Step 0：`env: ["DOCKER_BUILDKIT=1"]`，`args: ["build", "--pull", "--cache-from", "$_CACHE_FROM", "--build-arg", "BUILDKIT_INLINE_CACHE=1", "-t", "controller-measure:b-buildarg", "context"]`（`$_CACHE_FROM` 由 M1-c 於送出時以 shell 變數帶入當前 live controller digest）。
     - Step 1（`entrypoint: "bash"`）：`docker image inspect controller-measure:b-buildarg --format '{{json .Descriptor}}' || echo CLASSIC_STORE`（驗證為 classic image store，不會輸出 OCI Descriptor／index）。
     - Step 2（probe-lite）：印出 `native_execution_identity()`。
  3. **`(c)` 缺失 cache 冷建置驗證**：
     - 與 `(b-buildarg)` 相同，但 `$_CACHE_FROM` 改為同 AR repo 內不存在的 `sha256:0000...0000`（64 個 `0`），驗證 cache 不存在時能非致命退回並完成冷建置；同樣接 Descriptor 檢查與 probe-lite。

送出前必檢：三份 config 皆無 `images` 鍵、無 `push` 參數，使用 `BUILD_REGION`（`asia-east1`）與對應 staging bucket，並以 `--async` 送出、輸出導向暫存檔。

### 2.2 通過門檻（四項全過才可換 Pin）

| # | 驗收項目 | 通過條件 |
|---|---|---|
| 1 | Build 狀態與隔離 | `(a)`、`(b-buildarg)`、`(c)` 均為 `SUCCESS`，且 `results.images` 為空（確認未推 AR）。 |
| 2 | `buildx` 與 classic store | `(a)` 確認 `buildx` 可用（非 `NO_BUILDX`）、storage driver 為 `overlay2`（classic store，非 containerd snapshotter）；`(b-buildarg)` 與 `(c)` 的 `docker image inspect` 均顯示 classic store（無 Descriptor／OCI index／attestation）。 |
| 3 | 無 cache 冷建置退回 | `(c)` 在 `--cache-from` 指向不存在 digest 時仍成功完成冷建置（不因 cache import 失敗而中止）。 |
| 4 | Native identity 一致 | 三份 probe-lite 印出的 `native_execution_identity()` 彼此完全一致，且等於當前 live controller 的 native owner。 |

任一項未通過（缺 `buildx`、unknown flag、切換為 containerd snapshotter、`(c)` 失敗或 identity 不符）時，**立即中止更新並維持舊 pin**，不得繞過檢查或放寬 `#612` step 0 args。

## 3. 更新 Pin 與測試驗證

通過 §2 全部門檻後，開 PR 進行以下更新：

1. 更新 `tools/release/release_build.py` 的 `CLOUD_BUILD_DOCKER_BUILDER`（以及上方註解的版本 tag、上傳時間與量測紀錄）。確認 `cloudbuild_config()` 兩步皆直接引用此常數，且 step 0 `env`／`args` 與 step 1 `args` 零改動。
2. 同步更新 `ml-controller/tests/test_release_tools.py` 中的 `PINNED_CLOUD_BUILD_DOCKER_BUILDER` 為同一個新 digest。
3. 執行本地驗證：
   ```bash
   PYTHONPATH=ml-controller PYTHONDONTWRITEBYTECODE=1 python -B -m pytest ml-controller/tests/test_release_tools.py -q
   pwsh -NoProfile -File scripts/p12_secret_scan.ps1 -Root "$PWD"
   ```
4. 確認 `release_admission.classify()` 對當前 live SHA 為 `mode='reuse'`、`reasons=[]`（更新 `tools/release/release_build.py` 會觸發 controller CD，但不得影響 native identity）。
5. 確認 PR CI 全綠（含 `controller image / build`、`controller image / native-identity`、`ci / gate`）並通過 CR 後合併。
6. 合併後首次 controller CD build 完成時，唯讀檢視 `gcloud builds describe <id> --region=asia-east1 --format=json` 的 `results.buildStepImages`，確認與 `CLOUD_BUILD_DOCKER_BUILDER` 一致，且 rollout 無 `pinned_build_steps_or_linux_probe_mismatch`。

## 4. 失敗處理

- 本變更只影響 Cloud Build 建置環境，任何失敗都會在第一個 prod mutation 之前被擋下（build、probe 或 `release_rollout` 的 step 比對），不會影響線上服務。
- 若上線班次因新 builder image 出現異常，直接在 `main` 上 revert 該 pin 更新 PR 即可恢復上一版已驗證的 digest；不得手動改用 `--no-cache` 或跳過 probe 硬上。
