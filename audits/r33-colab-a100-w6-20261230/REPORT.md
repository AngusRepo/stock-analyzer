# R33 Colab A100 Equivalence Evidence — 30 Models (`fold: w6`, Card `#726` + Card `#1062`)

## 1. Scope & Frozen Digests

- **GPU Type**: `A100`
- **Equivalence Table Key**: `a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628|A100`
- **Evaluated Fold**: `w6` only (all 30 of 30 `R33_CANDIDATE_MODELS`: Card `#726` `old9` + `new15` = 24 models + `trees6` = 6 tree models; `GNN` 3-seed updated to `R` by Card `#1062`)
- **Pinned `lock_sha256`**: `a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628`（註：此 lock 僅涵蓋 Card `#726` 之其餘 29 支模型，**不涵蓋** Card `#1062` GNN 兩次互比這筆；GNN 版本差異與 12/31 正式環境演練補比對詳見第 6 節）
- **24-Model `grades.json` SHA-256** (`old9` + `new15`, Card `#726`): `22c94ce1bd1d725bb6f9a3696cc6efb29d5b6d69eb1df2b9dc56bb0e714fdb44` ([grades.json](grades.json))
- **24-Model `source_equivalence_sha256`**: `a31a4e18a8a9896f81228cbbaecb4a37fb89013ffb37d4a71d1783d252b69852`
- **6-Model `grades-trees6.json` SHA-256** (`trees6`, Card `#726`): `3ada174200f06ca492975478fa627a102ccbf8f36610dddd080362ac7ea517f5` ([grades-trees6.json](grades-trees6.json))
- **6-Model `source_equivalence_sha256`** (`trees6`): `caca3d8e9a7aaee533e5a1ccd0b4b068b1b116edcf81a0867711ac8eabd1dce2`
- **GNN（3-seed）等級 `R` 依據（Card `#1062`）**：**A100 訓練兩次互比**（依 Wei 2026-12-31 核准規則，互斥三種子獨立訓練兩次、21 交易日每日排名 Spearman 中位數 `>= 0.80` 合格；**非與 Modal 比對**），比較收據 SHA-256：`edfc167d999ee81c1bb14c9012248db85962e18c4b7b228e8c1fa42ca6e51f3c`（開頭 `edfc167d999e`）；正式版 vs 研究版 Mac CPU 同三種子逐位元比對收據 SHA-256：`87d00f7a79a40275e3d8854ded9828f1329475af75e340910b4db671f69e319c`
- **L4 Table Row**: Untouched (`a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628`)

## 2. Grade Summary (30 Models, `fold: w6`)

| Grade | Count | Gate Policy (A100 OOF + A100 Full-Fit + Matching Lock) | Models |
|---|---:|---|---|
| `E` | 10 | Eligible | `LightGBM`, `LightGBM_CHIPFUND`, `LightGBM_CHIPFUND_MKT16O`, `LightGBM_H20`, `LightGBM_H20_MKT16O`, `LightGBM_MKT0`, `LightGBM_NOETF`, `LightGBM_NOETF_CRASH`, `LightGBM_NOTECH`, `LightGBM_NOTECH_MKT16O` |
| `N` | 7 | Eligible | `ExtraTrees`, `ExtraTrees_MKT0`, `ExtraTrees_MKT9`, `ExtraTrees_MKT16`, `ExtraTrees_MKT16O`, `ExtraTrees_MKT18`, `ExtraTrees_MKT18O` |
| `R` | 10 | Eligible (A100 OOF + A100 full-fit + matching lock only; blocked on Modal full-fit) | `ALSTM`, `GNN`（Card `#1062`：A100 訓練兩次互比，收據 `edfc167d999e`）, `MASTER`, `MASTER_MKT16O`, `MASTER_RESID3`, `MASTER_RESID3_MKT16O`, `ModernNCA`, `ModernNCA_MKT16O`, `TabM`, `TabM_MKT9` |
| `D` | 3 | **Blocked** (`r33_cross_env_full_fit_blocked`) | `PatchTST`, `TimeXer`, `iTransformer` |
| **Total Populated** | **30** | **27 Eligible (`E`/`N`/`R`) + 3 Blocked (`D`)** | **100% of `R33_CANDIDATE_MODELS`** |

## 3. `trees6` Batch Grades (`fold: w6`, Completed 2026-12-30)

Source: `grades-trees6.json` (`schema: card726-a100-grades-v1`, SHA-256 `3ada174200f06ca492975478fa627a102ccbf8f36610dddd080362ac7ea517f5`, `source_equivalence_sha256: caca3d8e9a7aaee533e5a1ccd0b4b068b1b116edcf81a0867711ac8eabd1dce2`). Environmental control `LightGBM` also passed as `E`.

| Run Batch / Model | Canonical Model | Grade (`w6`) |
|---|---|:-:|
| `trees6/ExtraTrees_MKT0` | `ExtraTrees_MKT0` | `N` |
| `trees6/ExtraTrees_MKT9` | `ExtraTrees_MKT9` | `N` |
| `trees6/ExtraTrees_MKT16` | `ExtraTrees_MKT16` | `N` |
| `trees6/ExtraTrees_MKT18` | `ExtraTrees_MKT18` | `N` |
| `trees6/LightGBM_MKT0` | `LightGBM_MKT0` | `E` |
| `trees6/LightGBM_NOETF` | `LightGBM_NOETF` | `E` |

## 4. Per-Model Grades & Artifact SHA-256 Digests (`fold: w6`)

Source: `grades.json` (`schema: card726-a100-grades-v1`). `LightGBM` was included in both the `old9` and `new15` runs (25 artifact pairs across 24 unique models).

| Run Batch / Model | Canonical Model | Grade (`w6`) | `modal_sha256` | `a100_sha256` |
|---|---|:-:|---|---|
| `old9/ALSTM` | `ALSTM` | `R` | `d3d709c16d8ee9cb06f345b2f60e8267c838a0f7730f0308a6dbb26025c6af67` | `1ab4f289269ab2e1637737512aee4250ed24dc9dc110e3abaebc8ef63bc8e886` |
| `old9/ExtraTrees` | `ExtraTrees` | `N` | `fa45c9f1516385a16433c0139891cd11480aec531e1b93bbc07278ed699f8ca6` | `2dd8025d4e7daf4b315cbc7cb411b4d724713239762a98ebdad309f6d41428cd` |
| `old9/GNN` | `GNN` | `D` | `7cebac78d49dc95a0b6ccfbd39bbb927ccd08283389bd849a28c5ca8ff11946c` | `c6d8f696300374c2573d6f7f37b9a095930ddb7db69c5e7c4fc51412da6ad155` |
| `old9/LightGBM` | `LightGBM` | `E` | `42ab61d8ebc3a51ed3d109a4153193e0515c0bcf385c4ef5f45786427569aefa` | `42ab61d8ebc3a51ed3d109a4153193e0515c0bcf385c4ef5f45786427569aefa` |
| `old9/PatchTST` | `PatchTST` | `D` | `712ed371f5269eb910feb08ff2fdcfe3e3782d64f4f3548f2c04b829c82f17ca` | `2c45860e10e96b346e2914e28e1368f6c2577a57a3c53544fc234bab896cc105` |
| `old9/TabM` | `TabM` | `R` | `45c5d543ec5c13a71e2749539c09f0862908c9eb79f477f09720d764cccabe3f` | `9207dba7357d480a1be2304d5db981647c9ba004b38a979eaeef0c4de43a465f` |
| `old9/TabM_MKT9` | `TabM_MKT9` | `R` | `14f50dce88eea3a448255736d7219f3790603d42b4d086a08dfb314f07d7171e` | `031bc31ce682d83f882a2b8cd2d9a4ee6beec6416ff4eb7e25752ab93b20bbbb` |
| `old9/TimeXer` | `TimeXer` | `D` | `5c889c70c331c284cd6263ebf04ce95821a9aa547e79aaf7bed4a8c528897076` | `73c3cf5d2b503791e3967399fe99b67f1efb75583df52f7302544133d61d4b8a` |
| `old9/iTransformer` | `iTransformer` | `D` | `38d4c9dd3d3a1bcf466c27875e2e08378ac37110d6f0f778f57caeff0f60914a` | `ea1526ce5156f977573ff14de2ecb3364b55cc4acf2af4c470a216dc57d8e40b` |
| `new15/ExtraTrees_MKT16O` | `ExtraTrees_MKT16O` | `N` | `7aaad6d7ff27f039762daed98d61f2001edf7b13adced05a36267cef43f80668` | `af5b970dcaf848924c9ce4fa9fe9b45301102271f18307e1a6413264a10d880b` |
| `new15/ExtraTrees_MKT18O` | `ExtraTrees_MKT18O` | `N` | `b774fbf44d2653811c0431f52f6b3edfd4c370ecde61efe0dc6a50c55187189f` | `a93a28a4dd388f5468f89c23a81208cf2530269faf5394053ae50b9fce3f54ec` |
| `new15/LightGBM` | `LightGBM` | `E` | `54f51923a14e26274e9e90d6e6abcc11efbd62ce567d0c6c936f8f4dc6b50d26` | `54f51923a14e26274e9e90d6e6abcc11efbd62ce567d0c6c936f8f4dc6b50d26` |
| `new15/LightGBM_CHIPFUND` | `LightGBM_CHIPFUND` | `E` | `e3a522dce3251679904ce7d8d7a1b9015c4699805ef11b0f3c765a0f80a6e98f` | `33f2982fd658f64016b5d7bb178f9c3d17d8938c7c8869f6e6c3ca6585e2b4e4` |
| `new15/LightGBM_CHIPFUND_MKT16O` | `LightGBM_CHIPFUND_MKT16O` | `E` | `f604abf24957aad60f3df0f83f328dee646181f42febc7cdab8f127822915b6d` | `f1307ce1ee5f096e993987b7e7cec92c61439405f23b5ead61bdc6d46e350f94` |
| `new15/LightGBM_H20` | `LightGBM_H20` | `E` | `9b37fd83930945654fc4d6283b97b236b79464839544746e30a312520e7e6555` | `9b37fd83930945654fc4d6283b97b236b79464839544746e30a312520e7e6555` |
| `new15/LightGBM_H20_MKT16O` | `LightGBM_H20_MKT16O` | `E` | `7c263a963b52d08f277e100f3a260442bd46a33f2bcf0f8746b6e5fa2ae58b09` | `7c263a963b52d08f277e100f3a260442bd46a33f2bcf0f8746b6e5fa2ae58b09` |
| `new15/LightGBM_NOETF_CRASH` | `LightGBM_NOETF_CRASH` | `E` | `76d279b8469f4b16f2941c2a8729e376724a892ed0f352a0dc0db46938068c3d` | `0cf65b6094f1a885c5b8c5d95e637643fcbf7dfa2b118271ca1cce483d152df5` |
| `new15/LightGBM_NOTECH` | `LightGBM_NOTECH` | `E` | `74e616619dae9d80950ea2bda6412a6fbd0deb99fe6cf3d972632478c36eb1d4` | `75348204375cecdfbb62bc01974b8134a4ecc4627402e778e1cf91ff6d1cdb99` |
| `new15/LightGBM_NOTECH_MKT16O` | `LightGBM_NOTECH_MKT16O` | `E` | `c83cf7e726391cacaece9728dd817cfd3964130873cbf9177965c21c4236b6fa` | `1c3c064958c87031efd4bc883804ab2987825e76fd943d87f919a805a9b7ac3f` |
| `new15/MASTER` | `MASTER` | `R` | `9d0b20545c629ea12ed7b884eadb956bd06df52d5eb688768d61bf59a5068a45` | `fd83da080f3e6be5800a39bc79510b09c9af993adb6195b2f0fc6122cd3871b8` |
| `new15/MASTER_MKT16O` | `MASTER_MKT16O` | `R` | `bf194985d5d3519f55221e730e599b5f8e8154e4730b4863c89d3183e51a46e6` | `294baad316b5364870e868a8007ccdacaad1a19292b7069fb5ff23130544d49b` |
| `new15/MASTER_RESID3` | `MASTER_RESID3` | `R` | `0341763f43478da7f5adeae4a860998c1f273e1318504bb509ed2caeff7df281` | `068d61cfbb80fd26dba0dac3a0a918de01041d7c8e0fa9ad1ed0a646e87d663d` |
| `new15/MASTER_RESID3_MKT16O` | `MASTER_RESID3_MKT16O` | `R` | `0e8d11f58fe822e6960efb5e6087de952a3e04912ccf966f53bf486766f2dd64` | `0b92269edb4db7bff5a3fd837a11d88bca1e6830ead9e4555d2014a1523cab08` |
| `new15/ModernNCA` | `ModernNCA` | `R` | `de736a98f884e43add764726b2980f8f2f4d5a72c4244e89cd906550cf126247` | `a2994fa1e32eb390123f877d59a087af34023108be5ac20fa7e180f9fd244271` |
| `new15/ModernNCA_MKT16O` | `ModernNCA_MKT16O` | `R` | `645a3c763da84467054056428d074d5dbab875f5382be4cf591b4bf3cdf8af81` | `139f18048b923df6efb55195aa718e7d4d4850ce1589272bf1daa0a993d1508b` |

## 5. CU Ledger

| Batch | CU Total | Cap |
|---|---:|---:|
| `old9` | `24.17 CU` | — |
| `new15` | `18.69 CU` | — |
| `trees6` | `8.14 CU` | — |
| **Cumulative** | **`51.00 CU`** | **`70 CU`** |

## 6. Card `#1062` GNN（3-Seed）等級 `R` 依據：A100 訓練兩次互比

- **依據類型**：**A100 訓練兩次互比**（依 Wei 2026-12-31 核准規則，同模型在 NVIDIA A100 上以互斥種子獨立訓練兩次，比較每日股票排名相似度；**非與 Modal 比對**）。
- **環境版本說明（非正式 lock 環境）**：GNN 兩次 A100 獨立互比**不是在正式環境（lock `a9057a1a…`）跑的**（詳見下表套件版本對照）；**正式環境的比對由 2026-12-31 月訓演練補上**（以正式環境 A100 三種子訓練前三折，與卡 `#1051` A100 三種子相同 63 交易日 `2026-04-27`～`2026-07-27` 直接互比每日排名相似度，中位數須 `>= 0.80` 才保留 `R`，否則改回 `D`）。

| 套件 | lock（月訓會用的正式環境） | 第二次訓練（收據 `edfc167d999e`） |
|---|---|---|
| Python | `3.12.10` | `3.13.18` |
| `torch` | `2.14.0` | `2.14.1` |
| `numpy` | `1.26.4` | `2.4.6` |
| `scipy` | `1.17.1` | `1.16.3` |
| `torch-geometric`、`neuralforecast`、`polars` | 相同 | 相同 |

（第一次訓練的 `torch` 亦為 `2.14.1`；原收據未記錄第一次之 Python 與 `numpy` 版本。）
- **比較收據 SHA-256**：`edfc167d999ee81c1bb14c9012248db85962e18c4b7b228e8c1fa42ca6e51f3c`（開頭 `edfc167d999e`；schema `card1062-a100-retrain2-receipt-v1`）。
- **正式版 vs 研究版逐位元一致比對**：Card `#1062` 第 2 項（CR APPROVE）已驗證正式版（PR `#1021` / `main` `d39f8843f`）與研究版在 Mac CPU 同三種子分數逐位元相同（`max_abs_diff = 0.0`），比對收據 SHA-256：`87d00f7a79a40275e3d8854ded9828f1329475af75e340910b4db671f69e319c`。
- **歷史紀錄註記**：第 4 節 `grades.json` 之 `old9/GNN = D` 為 Card `#726` 舊單種子 Modal vs A100 歷史紀錄（保留不改）；`ml-controller/services/r33_colab_equivalence_v1.json` 僅將 `<lock_sha256>|A100` 的 `GNN` 更新為 `R`，`PatchTST`、`TimeXer`、`iTransformer` 維持 `D`，其餘 29 支 A100 模型與 L4 列逐位元不變。

| 項目 | 數值 |
|---|---|
| Canonical Model | `GNN`（3-seed ensemble，`mean_raw`） |
| Fold / 交易日數 | `w6`（`2026-10-30`～`2026-11-27`，`21 / 21` 天完整） |
| Run 1 種子 / 檔案 SHA-256 | `(48, 1048, 2048)` / `dadb1357831e80f98adc745cdebab609fd0a055b9770a6bb64cee45bd1adf2cf` |
| Run 2 種子 / 檔案 SHA-256 | `(7048, 8048, 9048)` / `f97aa1376d2b48015476ec901539ef0864dff11eb48edc7d985a64cd73567a3a`（互斥） |
| 每日排名 Spearman（中位數 / 最低 / 最高） | `0.866918` / `0.717136` / `0.928978`（僅兩次排名相似度，非績效） |
| 合格門檻 / 判定 / 寫入等級 | `median >= 0.80` / `ELIGIBLE` / **`R`** |
