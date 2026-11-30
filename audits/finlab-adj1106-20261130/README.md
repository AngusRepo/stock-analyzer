# FINLAB-ADJ1106：FinLab adj 缺現增除權還原（2026-11-30）

一句話結論：FinLab `etl:adj_close`／`etl:adj_open` **從不**還原現金增資除權，不是只有 11 檔。11/5 月訓 capture 期間內有 645 件現增除權（447 檔）缺還原。修正放在 capture 層（K15 與每日 capture 共用的 `tools/finlab_v4_remote_backfill.py`）。D1 歷史另用一次性 SQL 補，由 M1-c 執行。

Wei 11/30 決定：全部改成含現增的標準還原（AskUserQuestion 回覆「改：全部含現增還原」）。

## 1. 資料流（已證實，讀過 code）

| 段 | 位置 |
| --- | --- |
| 進來 | FinLab `etl:adj_close`／`etl:adj_open`。`tools/finlab_v4_remote_backfill.py` 的 daily_price lane 寫出：<br>• lane parquet，供 D1 每日 upsert<br>• `raw/daily_price_full_vintage/*.parquet`，即 K15 capture，上傳 GCS `finlab/v4/backfill/<run_id>/` |
| 訓練讀 | GCS capture，不讀 D1：<br>• `training_price_capture.load_training_price_capture`<br>• `long_history_sequence_prep`（sha 檢查）<br>• label：`canonical_adjusted_prep.build_adjusted_target_lookup`，算法是 adj_close[d+5] ÷ adj_open[d+1] − 1 |
| D1 | MARKET_DB `canonical_market_daily.adj_*`（source `finlab.price`）與 legacy `stock_prices.adj_close`。讀者是 L4 forward label、risk history、serving，R33 訓練不讀 |
| D1 自動修補 | 每日跑 `plan_adjusted_rebase_repair`。它拿 20 個 anchor 日比對 vintage，不一致就把該股在 capture 期間內的歷史整段改寫，上限 50,000 列 |

## 2. 修正方案

- **哪一層**：capture 層。在 `materialize_specs` daily_price lane 抓 adj_* 的當下就修正，lane parquet 和 vintage 都用修正後的值，checksum 也是對修正後的值算。
  - 新 K15 capture 和每日 capture 會一起變對。D1 每日 window 與 rebase 機制都吃到同一套值，不會出現兩種還原基準混在一起。
  - 不改 read 端，因此 sha 鏈不用動。
- **來源**：FinLab `dividend_announcement`，與 Paper 公司行動用的是同一個 dataset。用到的欄位：`現金增資認股比率(%)`、`現金增資認購價`、同日現金股利／配股。
  - 參考價：ref = (前收 − 現金 + 比率 × 認購價) ÷ (1 + 配股 + 比率)。
  - ex-date 之前的 adj 全部乘上 m = (ref ÷ 前收) ÷ FinLab 當日 factor 比。做法是往回調整，最新價維持等於 FinLab。
- **Guard**：任何一條不成立就保留 FinLab 值，並在 plan 記下原因（見 `tools/finlab_rights_adjustment.py` docstring）。
  - FinLab factor 必須等於「只算現金／配股」的 factor。用意是 FinLab 哪天自己補上現增時，這邊不會重複套用。
  - 除權日的開盤價與收盤價都必須落在 ref ±10.5% 內，確認交易所當天確實用這個 ref。
  - 條件不能有歧義。
  - 前一個交易日必須有成交。
- **比率選擇（已證實，資料比對）**：比較兩種比率在除權日開盤、收盤違反 ref 漲跌停（tick 精度）的件數：
  - 原股東認股率：17 件。
  - 發行總股數比（`現金增資總股數 ÷ 參加分派總股數`）：19 件，開盤偏離也較大。
  - 所以採用認股率。
- **已知限制（推論）**：
  - 有幾件差距在一個 tick 以內（例：4130 收盤比推算跌停價低 1 tick），代表交易所實際比率與公告可能有 ≤0.5% 的差，m 會有同量級誤差。
  - 更準的來源是 FinLab `dividend_tse`／`dividend_otc`（交易所除權息計算結果，含「除權息參考價」，也涵蓋 TDR）。本 session 沒有 FinLab 登入、無法驗證，列為 follow-up；要用 Modal 抓取，屬觸發，交 M1-c。
- **Sealed raw source**：不含 dividend_announcement，所以不修正，manifest 會寫 `rights_adjustment.status = not_applied`。K15 不走 sealed，已查過 `ml-service/app/finlab_training_capture.py` 的 argv。
- **Fail-closed**：非 sealed 的 capture 如果抓不到 dividend_announcement，或 schema 不對，整個 daily_price lane 失敗，不會半修。

## 3. 影響面（已證實，本機 11/5 capture × 11/20 dividend_announcement 快照）

完整輸出在 `impact.txt`；逐事件明細在 `d1-dryrun/plan.csv`。

- capture：2020-05-04 到 2026-11-05，共 3,348,897 個 stock-day。期間內現增事件 807 件，各狀態件數：

  | 狀態 | 件數 | 說明 |
  | --- | ---: | --- |
  | applied | 645 件／447 檔 | 其中近 3 年 300 件 |
  | symbol_not_captured | 79 | 興櫃等不在 capture |
  | ex_date_not_traded | 61 | |
  | exchange_reference_mismatch | 12 | |
  | vendor_factor_unexpected | 4 | |
  | ambiguous_terms | 3 | |
  | negligible | 3 | |

- |m−1| 分布：中位 1.42%，P75 2.61%，P90 4.28%，最大 14.7%。分桶：

  | |m−1| | 件數 |
  | --- | ---: |
  | <1% | 214 |
  | 1–3% | 297 |
  | 3–5% | 89 |
  | ≥5% | 45 |

- **小規模現增漏抓**：N16 只看單日 |adj 報酬| >10.5%，645 件裡只抓到 11 件（1.7%），其餘 634 件跌幅都在門檻內。
  - 查法：每件現增事件比對 FinLab 當日 factor 比與理論 ref，見 `tools/finlab_rights_adjustment.py plan`。
- **label**（訊號日 d 滿足 d+1 < ex ≤ d+5）：改變 2,573 列，佔 0.077%。
- **特徵**：capture 的 131 個特徵裡，有 19 個用 adj_close（`audits/pit-cert-20261028/e5_lineage.csv`）。受影響列數依 lookback：

  | lookback | 列數 | 佔比 |
  | --- | ---: | ---: |
  | 5 | 3,220 | 0.096% |
  | 20 | 12,850 | 0.38% |
  | 90 | 55,790 | 1.67% |
  | 252 | 144,059 | 4.30% |

  - 用 252 日 lookback 的特徵：mom_12m_1m、mom_vol_adj_12m、vola_realized_12m。
  - 用 raw 價的特徵（多數技術指標）不受影響。

## 4. D1 dry-run（`d1-dryrun/`，**未寫 prod**）

- 檔案：`plan.csv`、`receipt.json`、`preview.sql`、`explain.sql`、`apply.sql`、`rollback.sql`。各 645 句，只含 `canonical_market_daily`。
- **每一句都有 guard**：apply 只在「該股 ex-date 前一日 ÷ ex-date 的 adj factor 比仍等於 FinLab 值（±1e-6）」時，把 `date < ex` 的 adj_* 乘上 m；rollback 只在該比值等於修正後值時除回去。兩列都在 ex-date 之前時，比值不受該事件影響，所以每句和順序無關、可以重跑。已被 rebase 修過的列會自動跳過。
- **本機重播**（SQLite，用 prod migration schema，載入 447 檔 × 673,962 列 × 2 表）：

  | 步驟 | 結果 |
  | --- | --- |
  | preview | 1,290 句全部 pending |
  | apply | 982,290 列 |
  | 再 apply 一次 | 0 列 |
  | 對修正後 capture | 最大相對差 0 |
  | rollback | 982,290 列；最大相對差 4.4e-16；key 全等；preview 回到全部 pending |
  | EXPLAIN | 全部是 `SEARCH … USING (COVERING) INDEX (stock_id=? AND date<?)`，沒有 SCAN |

- **legacy `stock_prices`**：stock_id 是 core `stocks.id`，跨 DB，所以要先由 M1-c 產生對照表，再重新產生 SQL（同一支工具加 `--stock-ids`）。

### M1-c 執行步驟（每步要 Wei go）

```bash
set -e
# 0) 用部署當下最新的 capture 與 dividend_announcement 重新產生（11/5 之後的新事件才會納入）
REPO=/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12
# 1) 唯讀：core stocks.id 對照（symbol 清單取自 plan.csv 的 applied 列），存成 ids.json {symbol: id}
# 2) 重新產生，含 stock_prices
python tools/finlab_rights_adjustment.py <capture>/raw/daily_price_full_vintage \
  --announcements <dividend_announcement.parquet> --out <OUT> --stock-ids ids.json --replay
# 3) 在 prod MARKET_DB 先跑 explain.sql 抽樣（每表 1 句），確認沒有 SCAN；再跑 preview.sql，記下 pending／applied／mismatch 件數
# 4) apply.sql → preview.sql（應全部 applied，mismatch 列出交 Wei）
# 5) 出事時跑 rollback.sql（逆序、有 guard）
```

- **順序限制（重要）**：Modal 部署 capture 修正，與 D1 apply，兩者之間**不能有任何一次每日 FinLab backfill run**。
  - 原因：部署後第一次每日 run 的 rebase，會把近期有現增的股票在 capture 期間內的歷史改成修正後的值。之後 D1 apply 對這些事件看到的是 applied，就會跳過，結果這幾檔在 capture 起點之前的舊列永遠停在 FinLab 基準。
  - 建議：同一個安靜時段內先部署，緊接著 apply。
- **長期限制（推論，與既有 rebase 機制相同）**：未來新的現增事件，每日 rebase 只改寫 capture 期間（約 3 年）內的列。D1 裡更早的列會停在舊基準，這和 FinLab 自己修訂歷史時的既有限制一樣（`build_adjusted_rebase_repair` docstring「rows older than the capture are out of reach」）。

## 5. 9105 2023-10-06

- **已證實**：
  - 9105 是泰金寶-DR（TDR，漲跌幅 ±10%）。raw 收盤 4.09 → 3.44（−15.9%），FinLab adj factor 當日不變。
  - 11/20 的 dividend_announcement 沒有 9105 的資料，表示 TDR 不在 MOPS 股利公告內。
- **已證實（外部資料）**：泰國母公司 Cal-Comp Electronics (Thailand) 2023-10-03 開臨時股東會，議案是發行最多 46 億股、每 1 股認 0.7863 股的原股東現增。認購價為會前 7 個交易日加權均價打 9 折，10/2 公告。
  - 來源：[MarketScreener 2023 EGM Invitation](https://m.marketscreener.com/quote/stock/CAL-COMP-ELECTRONICS-THAI-6492523/news/Cal-Comp-Electronics-Thailand-2023-EGM-Invitation-44752906/)
- **推論**：10/6 是 TDR 的現增除權日。假設認購價約為前收的 0.9 倍（約 3.5），ref ≈ (4.09 + 0.7863 × 3.5) ÷ 1.7863 ≈ 3.83，收盤 3.44 約等於 ref 的 −10%（觸及跌停），和交易所以 ref 計算漲跌幅一致。還沒查到 SET 的 XR 日與實際認購價。
- **處理**：dividend_announcement 不含 TDR，這次修正碰不到 9105，它仍會留在 N16 `other`。若改用 `dividend_tse`（交易所除權結果含 TDR），可以一併修正，列為 follow-up。

## 6. N16（`tools/price_jump_check.py`）

- 02 開頭 ETN 在 ±20.5% 內歸為 `etn_02`（只報告），超過仍算 `other`。其餘邏輯與 v7.4 inline 腳本相同，輸出最後一行是 `other_digest <n> <sha12> <keys>`。
- 對 11/5 capture（未修正）跑：`other_digest 12 176d33c4348a 2208:2021-02-26,…,9105:2023-10-06`（原本是 `54 de5f574ac677`，少的就是 42 列 ETN）。
- 套用修正後的 11/5 capture：`other_digest 1 d41ebafe4a7c 9105:2023-10-06`。
- 12/6 runbook 的 N16 判準要改成：
  - `other` 只能有 9105:2023-10-06，加上 11/5 之後的新列，新列逐筆檢查；
  - manifest 的 `rights_adjustment.applied` > 0；
  - `rights_adjustment.status_counts` 列給 Wei。

## 7. identity／re-pin

- **程式 identity（已證實）**：
  - 改動的檔案是 `tools/finlab_rights_adjustment.py`（新）、`tools/finlab_v4_remote_backfill.py`、`tools/price_jump_check.py`（新），另有 tests。
  - 用 `tools/release/release_admission.native_identity_inputs(HEAD)` 實算：bundle 有／無兩種情況，三個檔案都不在 inputs 內（66／239 個檔案）。
  - 也沒有動到兩份 release manifest，以及 allocator／L3 identity 的計算範圍（ml-controller/services）。
  - 結論：不需要 re-pin。
- **部署（推論）**：`tools/` 是 Modal `add_local_dir`，會觸發 controller／Modal CD，預期沿用現有 grant（reuse grant），不用開 new-grant。可以搭 12/4（五）controller＋Modal 班。
- **資料 identity**：
  - K15 manifest checksums、sequence manifest、prep receipt、PIT certification 都綁在單一 capture 上，12/6 的新 capture 本來就會產生新值，所以**不用改 repo 內的 pin**。
  - 要改的是 runbook 裡寫死的期望值（N16 pin），並在 manifest 多檢查 `rights_adjustment`。
  - `active8_*_sources.json` pin 的是 2026-10-08 的 serving 來源，與這次無關。
- **cutover（推論）**：部署後每日 vintage 就是修正值，但線上模型仍是用 11/5 未修正資料訓練的。12/6 月訓 cutover 之前，有現增的股票會有輕微的 train／serve 差異（只影響 lookback 跨過除權日的特徵，佔 ≤4.3% 列，中位幅度 1.4%）。12/6 cutover 後就一致了。
- **L4**：D1 修正後，L4 forward label（`forward_net_return` 讀 D1）在跨除權日的視窗會改變。L4 要不要重訓，另外決定。

## 8. 測試

- 新增：
  - `ml-controller/tests/test_price_jump_check.py`：5 個。
  - `ml-controller/tests/test_finlab_rights_adjustment.py`：13 個，涵蓋 guard、往回調整、同日現金、開盤價 guard、D1 重播冪等／rollback、capture hook、fail-closed。
- 改了兩個既有測試的 fake FinLab，補上 `dividend_announcement`。
- 跑 30 個引用 backfill tool 的既有測試檔加上 2 個新檔：554 passed、1 failed。
  - 失敗的是 `test_daily_auxiliary_output::test_actual_daily_materializer_seals_pe_pb_and_broker_without_expanding_fetch`，在未修改的 HEAD 上也一樣失敗（broker 斷言），是既有問題。
  - 本機要先編好 worker-dist 才跑得動 indicator 測試；CI 會自己編。
