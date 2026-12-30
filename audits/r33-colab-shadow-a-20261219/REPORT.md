# Shadow-A（`#663-C8` / Card `#702`）＋ `#696` C2 Shim 實機 Smoke 結案報告

**一句結論**：Colab L4 在固定 lock（`a9057a1a...`）下完成 12 月正式 cohort 的全部 7 fold OOF（`15 × 7 = 105` npz）與全部 9 支 12 月 prod-serving S 模型 full-fit，**G-A0、G-A1（12 月 S 9 支 `0 D`）、G-A2（雙軌選出完全相同 9 支 S）、G-C1（9/9 支全 `E`，`max|Δ| = 0.0`，0 語意 metadata 差異）與 `#696` tree full-fit smoke 全部通過**，Shadow-A 累計實耗 **`58.53 CU`（usage delta；上限 `100.00 CU`）**，全程 **0 次 GCS 寫入**，所有 Colab VM 均已乾淨關機（`Active assignments: 0`）。【已證實】

---

## 1. 驗收總覽（【已證實】）

| Gate / 項目 | 規格目標（SPEC §5.1 / §5.3 / 12/23 附錄） | 實測結果 | 判定 |
|---|---|---|---|
| **G-A0**（Env Probe vs Lock） | 3 台獨立 Colab L4 VM 逐套件比對 `modal_lock.txt`（`a9057a1a...`） | `s3a2`、`s3b`、`s3c4-r2b` 皆 `ok=True`，`NVIDIA L4`，Python `3.12.10`，CUDA `13.0`，driver `580.82.07`，lock 逐行一致 | **PASS** |
| **G-A1**（7-fold OOF `15 × 7 = 105`） | 12 月 S（9×7=63）與非 GNN（14×7=98）皆為 E 或 N；7 fold FS 清單比對 | 全 105：`66 E + 35 N + 4 D`；**12 月 S：`28 E + 35 N + 0 D`**；非 GNN：`63 E + 35 N + 0 D`；僅非 S 的 `GNN` 於 `w0/w3/w5/w6` 為 `D`；**7/7 fold FS 特徵清單 `exact_match`（131/131，序同，`jaccard=1.0`）** | **PASS**（依 12/23 附錄，GNN 填 `D`） |
| **G-A1b**（跨 VM 重跑 `w3`） | 兩台獨立 L4 VM（`s3a2` vs `s3b`）重跑 `w3` | 10 支（含 `TimeXer`, `LightGBM*`, `TabM*`, `ALSTM`, `PatchTST`, `iTransformer`, `GNN`）全 **`E`**（`bytes_identical=True`）；5 支 `ExtraTrees*` 為 **`N`**（1 ULP `max|Δ| = 2.220e-16`, `Spearman=1.0`, `rank_diff=0`） | **PASS（附 ExtraTrees 1 ULP 透明備註）** |
| **G-A2**（`select_roster` 重算） | 封存 `seed` + 126 天 L2 pool 重算；E/N 模型 `|ΔIC| ≤ 0.001`；用 Colab GNN 與 Modal GNN 各算一次皆須等於 12 月 S | 兩次皆選出**完全相同 9 支 12 月 S（順序亦完全一致）**；14 支 E/N 模型 **`max|ΔIC| = 0.000000`**；`GNN`（另列）`ΔIC = -0.000163`（`0.051299` vs `0.051462`） | **PASS** |
| **G-C1**（9 支 S Full-Fit 等價） | 固定真實 serving fixture forward 比 Modal 封存 bundle（E/N）；metadata 排除 runtime/時間後一致 | **9/9 全為 `E`**（`max|Δ| = 0.0`, `Spearman=1.0`, `rank_diff=0`）；**7/7 tree `.joblib` 檔案 SHA-256 逐位元組完全相同**；**2/2 neural `.pt` 全部 tensor 權重 `max|Δ| = 0.0`**；**9/9 metadata 0 語意差異**；`validate_release_artifact_receipts` 通過、`artifacts_missing_pit_binding = []` | **PASS** |
| **`#696` C2 Shim Smoke** | OOF `w3` + tree full-fit 實機驗證、0 外部寫入、0 憑證洩漏 | `s3a2` 驗過 OOF `w3`；`s3c3` 實機攔截主線 C2 shim `default_writable_prefixes` 漏開 full-fit tree `universal/<slug>/` 的 P0 缺陷，促成 `PR #894` 合併；`s3c4-r2b` 在合併後 SHA `d40cdee35` 實跑完成 9/9 模型、`blocked_writes = 0`（【推論】，由 fail-closed `exit_code=0` 與 9/9 完整產物推出）、`excluded_outbox_paths = 0` | **PASS** |
| **`#700` 等價表 PR** | 填入 15 支最差等級（`GNN: "D"`）並過 CI | `PR #875`（`ml-controller/services/r33_colab_equivalence_v1.json` + 測試）已合併進 `main` | **DONE** |

---

## 2. 執行基準與凍結雜湊（【已證實】）

- **OOF cohort（`s3a2` / `s3b`）**：
  - Cohort ID：`active8-oof-v9-feature-semantic-source-attested-v7-r33-exo131-r0fb3ec7a-2026-01-19-2026-11-27-tr60-te21`
  - Producer SHA：`4b3e61329a60f842f1c1c49de214003d807c8a9f`
  - Runner/Shim Main SHA：`1f00f1fdd978a7196a1dffcf71dafd897cc53b4d`（`shim_tree_sha256=9f265733e1ee0f1d15cb0780f19c20b1f1180da72ae6e22850b80958229fc456`）
- **Full-fit cohort（`s3c4-r2b`）**：
  - Cohort ID：`active8-oof-v9-feature-semantic-source-attested-v7-r33-exo131-r0fb3ec7a-2026-01-19-2026-11-27-tr60-te21-e1a904f976cfd`
  - Run ID / Version：`universal-20261206T205156-27a61aa7` / `v20261206125447`
  - Producer SHA：`7591361fed556a3cf5b8a11d99277283cee13176`
  - Runner/Shim Main SHA：`d40cdee35de35b0f9c41a9fce06bbce9079bc5f1`（含 `PR #894`；`shim_tree_sha256=65e62be400645fc56449ac53c614633bb36f56296a255e66629c1eaec3132b57`、`env_tree_sha256=0641cdb4a385ca8e1ec68b09a38eb15f816643119ff80a10921ab63842b2d3fd`）
- **共用 Pinned Lock（全階段不變）**：
  - `modal_lock.txt` SHA-256：`a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628`
  - Modal Image ID：`im-TzzLE4tqxokGP5VGtiiDC8`
- **G-A0 三台獨立 L4 VM 探針**：
  - `s3a2`：`GPU-9ca91a1c-0d93-75cd-ba12-9fde2eb66ddf` / `boot_id=e9d1c3af-7d83-45aa-893c-c9addf96521e` / `ok=True`
  - `s3b`：`GPU-2dec9258-2dd4-37a4-d592-41fc9213178b` / `boot_id=be30ef91-647d-4b34-baba-0f3d5223b968` / `ok=True`
  - `s3c4-r2b`：`GPU-6f220b27-3b8a-c304-007c-b3fc0918fadb` / `boot_id=a9c4c57b-0f92-476a-a687-dcea75517607` / `ok=True`

---

## 3. G-A1：7-Fold OOF 等價性（`15 × 7 = 105` npz）與 FS 清單（【已證實】）

來源：`s3b_oof7_results.json`（`shadow-a-primary-e1-oof7-20261222-s3b`，`435` 檔下載、`0` 排除）。

| 模型（Canonical） | 12 月 S | w0 | w1 | w2 | w3 | w4 | w5 | w6 | 7-Fold 最差等級 | Max `|Δ|` | Min Spearman | Max Rank Diff |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|---:|---:|---:|
| `ALSTM` | ✅ | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `LightGBM` | — | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `LightGBM_MKT0` | ✅ | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `LightGBM_NOETF` | ✅ | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `PatchTST` | — | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `TabM` | — | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `TabM_MKT9` | ✅ | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `TimeXer` | — | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `iTransformer` | — | E | E | E | E | E | E | E | **E** | `0.0` | `1.000000` | `0` |
| `ExtraTrees` | ✅ | N | N | N | N | N | N | N | **N** | `3.33e-16` | `1.000000` | `0` |
| `ExtraTrees_MKT0` | ✅ | N | N | N | N | N | N | N | **N** | `4.44e-16` | `1.000000` | `0` |
| `ExtraTrees_MKT9` | ✅ | N | N | N | N | N | N | N | **N** | `3.33e-16` | `1.000000` | `0` |
| `ExtraTrees_MKT16` | ✅ | N | N | N | N | N | N | N | **N** | `3.33e-16` | `1.000000` | `0` |
| `ExtraTrees_MKT18` | ✅ | N | N | N | N | N | N | N | **N** | `3.33e-16` | `1.000000` | `0` |
| `GNN` | — | D | E | E | D | E | D | D | **D** | `0.829146` | `0.938059` | `42460` |

- **7-Fold FS 特徵清單（`w0`–`w6`）**：7/7 fold 皆為 **`exact_match`**（`131/131`、`exact_order_match=True`、`jaccard=1.0`）。【已證實】
- **GNN 漂移說明**：在 188/188 套件版本完全一致的 L4 環境下，`GNN` 仍在 `w0/w3/w5/w6` 出現跨環境漂移（`w1/w2/w4` 為 `E`，且兩台獨立 Colab VM 之間 `s3a2` vs `s3b` 的 `GNN w3` 亦為 `E` 逐位元組一致）；【推論】可能來自 PyTorch Geometric / scatter-add 在不同底層 GPU/host 硬體批次排程的非確定性。依 12/23 SA 附錄，等價表已將 `GNN` 鎖定為 `"D"`（若未來入選 S 將由 C6 guard 自動 fail-closed 攔截）。

---

## 4. G-A1b：跨獨立 Colab L4 VM 的 `w3` 重現性（`s3a2` vs `s3b`）（【已證實】）

- **10 支 `E`（`bytes_identical=True`, `max|Δ| = 0.0`, `rank_diff = 0`）**：`ALSTM`, `GNN`, `LightGBM`, `LightGBM_MKT0`, `LightGBM_NOETF`, `PatchTST`, `TabM`, `TabM_MKT9`, `TimeXer`, `iTransformer`。
- **5 支 `N`（1 ULP `max|Δ| = 2.220446e-16`, `Spearman = 1.0`, `rank_diff = 0`）**：`ExtraTrees`, `ExtraTrees_MKT0`, `ExtraTrees_MKT9`, `ExtraTrees_MKT16`, `ExtraTrees_MKT18`。【推論】係 scikit-learn `ExtraTreesRegressor` 多執行緒預測（`n_jobs=-1`）加總浮點結合律造成的 1 ULP 差異，零排序變動。

---

## 5. G-A2：`select_roster` 雙軌驗證（【已證實】）

使用正式 `select_roster`（`seed=6061390028976737822`、`round_trip_cost=0.00585`、封存 126 天 L2 pool `membership_sha256=c6f7a1757eb5a001124bf3927028027373e87b941194dea4658ce7e8b0c4b5c8`）：

- **`modal_ref_repro`**：選出 9 支 12 月 S（順序 100% 一致）。
- **`colab_with_colab_gnn`**：選出**完全相同 9 支 12 月 S（順序 100% 一致）**。
- **`colab_with_modal_gnn`**：選出**完全相同 9 支 12 月 S（順序 100% 一致）**。
- **14 支 E/N 模型 Pool Mean IC**：全部 **`|ΔIC| = 0.000000 ≤ 0.001`**。
- **`GNN`（另列）**：Modal 封存 `0.051462` vs Colab `0.051299`（`ΔIC = -0.000163`）。

---

## 6. G-C1：9 支 12 月 S Full-Fit 等價與 `#696` Tree Full-Fit Smoke（【已證實】）

來源：`s3c_fullfit_results.json`（`shadow-a-primary-e1-fullfit-20261225-s3c4-r2b`，`42` 檔下載、`0` 排除、`_verify_full_fit_outputs` 通過且 `blocked_writes = 0`【推論，由 fail-closed `exit_code=0` 與 9/9 產物完整推出】、`terminal.status = "completed"`、`models_completed = 9/9`）。

固定真實 serving fixture：`signal_date = 2026-11-27`（tabular 全部 `2,041` 檔真實台股特徵列 + production `market_conditioner_release.build_blocks` / `apply_block`；ALSTM 全部 `2,365` 檔真實 60 日 Alpha360 實價捕獲視窗）。

| 模型（12 月 S） | Artifact 型別 | Fixture 列數 | Forward 等級 | Max `|Δ|` | Spearman | Rank Diff | 權重 / 檔案精確度 | Metadata 語意差異 | Expected Runtime/TS 差異 |
|---|---|---:|:-:|---:|---:|---:|---|---:|---:|
| `ExtraTrees` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `ExtraTrees_MKT0` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `ExtraTrees_MKT9` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `ExtraTrees_MKT16` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `ExtraTrees_MKT18` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `LightGBM_MKT0` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `LightGBM_NOETF` | `.joblib` | 2,041 | **E** | `0.0` | `1.0` | `0` | **`.joblib` SHA-256 逐位元組完全相同** | **0** | 27 |
| `ALSTM` | `.pt` | 2,365 | **E** | `0.0` | `1.0` | `0` | **15/15 tensor 權重 `max|Δ| = 0.0`**（僅 `.pt` zip 內嵌 `trained_at` 異） | **0** | 53 |
| `TabM_MKT9` | `.pt` | 2,041 | **E** | `0.0` | `1.0` | `0` | **14/14 tensor 權重 `max|Δ| = 0.0`**（僅 `.pt` zip 內嵌 `trained_at` 異） | **0** | 53 |

- **Controller 契約與 PIT 綁定檢查（實跑 `ml-controller/services/` 驗證器）**：
  - `terminal.json` canonical 序列化（`json.dumps(payload, sort_keys=True)`）：**`True`**
  - `validate_release_artifact_receipts`：**PASS**（`contract_checksum=a45750b68303dfe664acf029bd4d0e0939e7dbeac20329c760b2c338c669ad01`）
  - `artifacts_missing_pit_binding`：**`[]`（0 缺漏）**
- **Peak RSS 觀測（`s3c4-r2b` `execution_receipt.json`）**：
  - `train_tree_market_challenger_release` max peak RSS `13,209.73 MB`、`train_tree_model` `11,296.88 MB`、`train_tabm_market_challenger_release` `10,826.33 MB`、`train_tree_variant_challenger_release` `10,005.15 MB`、`train_alstm_universal` `3,225.30 MB`（全程 0 OOM）。
- **實機發現並已修補的主線缺陷（`#696` smoke 價值）**：
  1. `s3a` / `s3b` 發現之 3 項 runner 小修（`CYTHON_FORCE_REGEN=1`、上傳期間 keepalive、full-fit request 路徑對齊）已透過 `PR #844` 合併。
  2. `s3c3` 實機攔截 C2 shim `default_writable_prefixes` 在 `run_mode="full_fit"` 漏放行 tree 模型 `universal/<slug>/` 的 P0 缺陷，已透過 `PR #894`（含 fail-fast 與 fail-closed `_verify_full_fit_outputs`）合併至 `d40cdee35`，並由 `s3c4-r2b` 實機跑過全部 9 支模型驗證生效。

---

## 7. Shadow-A 完整 CU 帳本與 VM 清理確認（【已證實】）

| 階段 / Run Key | 目的 / 結果 | Usage Delta CU | Wall CU | 備註 |
|---|---|---:|---:|---|
| `s1` (`...-oof-20261219`) + `s2` (`...-oof-20261221-s2`) | 前期 staging / smoke 排錯 | `3.10` | `3.08` | 既有記錄 |
| `s3a` + `s3a2` (`...-w3-20261222/23`) | G-A0 + `w3` gate + `#696` OOF smoke + G-A1b Run #1 | `10.81` | `11.42` | `s3a2` 產出全部 15 支 `w3` npz |
| `s3b` (`...-oof7-20261222-s3b`) | 7-fold 全量 `15 × 7 = 105` npz + G-A1/A1b/A2 | `33.44` | `33.58` | 435 檔、0 排除、~12.3h |
| `s3c` (`...-fullfit-20261222-s3c`) | 首跑 full-fit（產出 `ALSTM` & `TabM_MKT9`；定位缺 `generation_mode`） | `3.50` | `3.55` | 2 支 neural 已證實 `E` |
| `s3c2` (`...-fullfit-20261224-s3c2`) | `setup_venv_launch.py` WebSocket 瞬斷 | `0.35` | `0.51` | 已加 3x 瞬斷重試 |
| `s3c3` (`...-fullfit-20261225-s3c3`) | 實機抓到主線 P0 `default_writable_prefixes` 缺陷後立即停機止損 | `2.81` | `2.74` | 促成 `PR #894` 合併 |
| `s3c4` + `s3c4-r2` | 與 `#942` 同分鐘撞機安全退出 / 6h D9 503 | `0.00` | `0.00` | 0 CU 消耗 |
| `s3c4-r2b` (`...-fullfit-20261225-s3c4-r2b`) | 主線 `d40cdee35`（含 `PR #894`）完整 9/9 S full-fit + G-C1 + `#696` smoke | `4.52` | `4.71` | 42 檔、0 排除、9/9 全 `E` |
| **Shadow-A 合計** | **上限 `100.00 CU`（Wei 12/22 核准）** | **`58.53 CU`** | **`59.59 CU`** | **餘額 `41.47 CU`（usage delta），未超標** |

- **最終 VM 清理讀回（`2026-12-26 04:54 TW`）**：`Active assignments: 0`、`No active sessions found on server.`、`Usage rate: 0.00/hr`、帳號餘額 `2279.90 CU`。
- **寫入邊界確認**：全程 `gcs_bucket=None`，**ZERO GCS writes**；所有證據與產物僅存於本地 FireCuda 與 `audits/r33-colab-shadow-a-20261219/`（`REPORT.md`、`s3a2_w3_results.json`、`s3b_oof7_results.json`、`s3c_fullfit_results.json`）。
