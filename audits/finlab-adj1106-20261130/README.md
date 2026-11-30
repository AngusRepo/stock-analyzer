# FINLAB-ADJ1106：FinLab adj 缺現增除權還原（2026-11-30，v3 審查修正版）

一句話結論：FinLab `etl:adj_close`／`etl:adj_open` **從不**還原現金增資除權。11/5 月訓 capture 期間內，對得上交易所參考價、要修正的現增有 642 件（446 檔）。修正放在 capture 層（K15 與每日 capture 共用的 `tools/finlab_v4_remote_backfill.py`）。prod D1 只有近期的列受影響，另用一次性 SQL 補，由 M1-c 執行。

Wei 11/30 決定：
- 全部改成含現增的標準還原（AQ「改：全部含現增還原」）。
- 對齊交易所參考價（AQ「對齊交易所參考價」）。

v2 相對 v1（PR #368 第一個 commit）的變更，來自獨立審查：

| 項目 | v1 | v2 |
| --- | --- | --- |
| B1 比率 | 認股率 `現金增資認股比率(%)` | `現金增資總股數 ÷ 參加分派總股數` |
| B2 漲跌停 | ref ±10.5% 對稱 | 漲停 1.1 × 不含現增 ref；跌停 0.9 × 含現增 ref（各留 1 tick） |
| 新 guard | — | `share_counts_missing`、`share_counts_inconsistent`、`subscription_not_below_close` |
| B3 D1 dry-run | 用整份 capture 重播（982,290 列）；未含 stock_prices | 加 `no_rows`／`rebased` 狀態；含 stock_prices；在 prod 跑 EXPLAIN 和 preview，只套 pending |
| B4 rebase 寫一半 | 沒防 | 該股有 `$.adjusted_rebase_repair` lineage 就不套（`rebased`） |
| fail-closed | 抓不到 dividend_announcement 時整個 `materialize_specs` 中斷 | 只扣住 daily_price 的 adj_* 欄位，逐欄寫 source_key_report；其他欄位與 lane 照常；vintage 不封存 |
| sealed | 理由一律寫 sealed | 分 sealed／`adj_fields_not_in_key_scope`；`--sealed-raw-root` 與 `--apply-canonical-d1` 互斥 |

v3（第二輪審查）再改三項：

| 項目 | v2 | v3 |
| --- | --- | --- |
| D1 guard 比值 | adj factor 比（adj_close ÷ close），stock_prices 被除權前一日的錯 close 誤判成 mismatch | 只比 adj_close：stored adj(prev) ÷ adj(ex) 對 capture 的 FinLab 值 |
| B4 rebase 寫一半 | 只看 canonical lineage；stock_prices mirror 沒 lineage，看不到 | 加一致性 guard（`inconsistent`）：該股在 D1 的錨點列與每段事件邊界之間的 adj 比值都要等於 FinLab 值，見 §4 |
| adj 缺值的 upsert | `adj_close=excluded.adj_close` 會把 7 日視窗內正確的 adj_* 蓋成 NULL（既有路徑，v2 多一個觸發點） | canonical upsert 的 adj_open／high／low／close 改 `COALESCE(excluded.x, 舊值)` |

## 1. 資料流（已證實，讀過 code）

| 段 | 位置 |
| --- | --- |
| 進來 | FinLab `etl:adj_close`／`etl:adj_open`。`tools/finlab_v4_remote_backfill.py` 的 daily_price lane 寫出：<br>• lane parquet，供 D1 每日 upsert<br>• `raw/daily_price_full_vintage/*.parquet`，即 K15 capture，上傳 GCS `finlab/v4/backfill/<run_id>/` |
| 訓練讀 | GCS capture，不讀 D1：<br>• `training_price_capture.load_training_price_capture`<br>• `long_history_sequence_prep`（sha 檢查）<br>• label：`canonical_adjusted_prep.build_adjusted_target_lookup`，算法是 adj_close[d+5] ÷ adj_open[d+1] − 1 |
| D1 | MARKET_DB `canonical_market_daily.adj_*`（source `finlab.price`，prod 從 2026-04-27 起）與 legacy `stock_prices.adj_close`（prod 從 2024-12-31 起）。讀者是 L4 forward label／arm replay、risk history、serving；R33 訓練不讀 |
| D1 自動修補 | 每日跑 `plan_adjusted_rebase_repair`：拿 capture 最後 20 個 anchor 日比對 canonical，不一致就把該股 capture 期間內的列整段改寫。順序是先 stock_prices mirror，再 canonical（date 遞增，寫 `$.adjusted_rebase_repair` lineage）。上限 50,000 列 |

## 2. 修正方案

- **哪一層**：capture 層。在 `materialize_specs` daily_price lane 抓 adj_* 的當下修正，lane parquet 與 vintage 都是修正值，checksum 也是對修正值算。read 端不動，sha 鏈不用改。
- **來源**：FinLab `dividend_announcement`（與 Paper 公司行動同一個 dataset）。
  - 參考價：ref = (前收 − 現金 + 比率 × 認購價) ÷ (1 + 配股 + 比率)，比率 = `現金增資總股數 ÷ 參加分派總股數`。
  - ex-date 之前的 adj 全部乘上 m = (ref ÷ 前收) ÷ FinLab 當日 factor 比。往回調整，最新價維持等於 FinLab。
- **比率（B1，已證實，對照交易所官方資料）**：用 TWSE TWT49U 與 TPEx 除權息計算結果（2020–2026，公開資料，`official_ex.csv` 產法見 §8）逐件比對參考價：

  | 市場 | 件數 | 股數比 \|誤差\| 中位／最大 | 認股率 \|誤差\| 中位／最大 |
  | --- | ---: | --- | --- |
  | TWSE | 328 | 0.008%／0.30% | 0.34%／6.4% |
  | TPEx | 310 | 0.005%／0.09% | 0.43%／2.2% |

  - 審查者的 TWSE 2020–2024 233 件：232 件誤差 0，最大 0.31%，結果相同。
  - v1 README 用「違反漲跌停件數 17 對 19」選認股率，這個依據不成立：差距來自 B2 的對稱 band。
- **漲跌停（B2，已證實）**：現增除權日的漲停 = 1.1 × 不含現增的參考價（只減股利），跌停 = 0.9 × 含現增的參考價。
  - 官方表 638 件全部符合這個算法（`limit_up ≈ 1.1 × 減除股利參考價`、`limit_down ≈ 0.9 × 除權息參考價`）。
  - 程式 band = [0.9·ref − tick, 1.1·ref_no_rights + tick]，官方漲跌停 100% 落在 band 內；applied 事件的除權日收盤沒有一件超出官方漲跌停。
  - v1 排除的 12 件 `exchange_reference_mismatch`（1475、2429、3691、6225、7610、6224…）在 v2 全部落在 band 內。除 1475 外都已 applied；1475 改由 `share_counts_inconsistent` 排除，見下。
- **Guard**：任一條不成立就保留 FinLab 值，並在 plan 記下原因（完整清單在 `tools/finlab_rights_adjustment.py` docstring）。
  - `vendor_factor_unexpected`：FinLab factor 必須等於「只算現金／配股」的 factor，防止 FinLab 哪天自己補上現增時重複套用。
  - `exchange_reference_mismatch`：除權日開盤與收盤都要落在上面的不對稱 band 內。
  - `share_counts_missing`：股數缺或 ≤0。
  - `share_counts_inconsistent`（新，已證實）：股數比 ÷ 認股率必須在 [1.0, 1.6]。交易所有確認的事件都在 1.11–1.49（員工＋公開承銷保留 10–35%）。
    - 上界 1.6 離 applied 事件的實測最大值 1.577 很近。超出時判 `share_counts_inconsistent`，保留 FinLab 值（安全失敗，不會套錯）。
    - 排除 6 件：特別股 2887E／2887F／2888A／2897A／6592A（股數是普通股的），以及 1475 2021-04-15。1475 的股數比 0.62，TWSE 參考價反推約 0.18，誤差 10.7%。
  - `subscription_not_below_close`（新，已證實）：認購價不低於前收的 15 件。
    - 7 件交易所有除權列，參考價移動 0～+1.5%。
    - 8 件交易所沒有除權列或只有除息列，套用會讓歷史移動到 +11%（1522 2021-06-23）。
    - 保留 FinLab 值誤差較小。
    - **已知漏修**：1312 2026-06-11（認購價 14.0 ≥ 前收 13.20）交易所照算 ref，m 約 1.016，這件會留 FinLab 值。FINLAB-REFPRICE 改用官方參考價後一併修。
  - `ambiguous_terms`：同一 ex-date 有多組條件。
  - `gap_before_ex_date`：前一交易日沒有成交。
- **Sealed raw source**：不含 dividend_announcement，所以不修正，manifest 寫 `rights_adjustment.reason = sealed_raw_source_has_no_dividend_announcement`。K15 不走 sealed（已查 `ml-service/app/finlab_training_capture.py` argv）。`--sealed-raw-root` 搭 `--apply-canonical-d1` 會直接 `SystemExit`，避免把 D1 修正值寫回 FinLab 基準。
- **失敗範圍（v2）**：非 sealed 的 capture 如果 dividend_announcement 抓取失敗或 schema 不對：
  - daily_price 的 adj_open／adj_high／adj_low／adj_close **不寫**，每欄寫一筆 source_key_report（status `failed` 或 `schema_mismatch`，error 帶 `rights_adjustment_unavailable`）。
  - close／open／volume 等其他欄位，以及其他 lane，照常寫。
  - vintage 缺 adj，不封存 `daily_price_full_vintage/manifest.json`，K15／每日 rebase 會看到 `unverified_no_full_vintage`，不會出現一半修正、一半 FinLab 的 capture。
  - FinLab quota 錯誤照舊整批中斷（與其他欄位一致）。
  - **D1 不會被蓋成 NULL（v3，已證實）**：該次 run 的 canonical upsert 列 adj_* 是 NULL。原本 `adj_close=excluded.adj_close` 會把 7 日視窗內已存的正確值改成 NULL；v3 改成 `COALESCE(excluded.adj_x, canonical_market_daily.adj_x)`，保留舊值。新列（沒有舊值）照舊是 NULL。legacy stock_prices 的 Worker upsert 原本就是 COALESCE。
- **仍未證實（推論，殘餘風險）**：642 件 applied 中，有 4 件在官方表查不到除權列：5871 2020-08-13、6592 2022-08-26、6592 2023-08-04、8112 2022-02-10，|m−1| 在 0.4%～2.5%。
  - 目前沒有 capture 內可用的訊號能排除它們。
  - FINLAB-REFPRICE（改用 `dividend_tse`／`dividend_otc` 官方參考價）會一併處理，Wei 已排在 12/6 後。

## 3. 影響面（已證實，本機 11/5 capture × 11/20 dividend_announcement 快照）

完整輸出在 `impact.txt`；逐事件明細在 `d1-dryrun/plan.csv`。

- capture：2020-05-04 到 2026-11-05，共 3,348,897 個 stock-day。期間內現增事件 807 件：

  | 狀態 | 件數 | 說明 |
  | --- | ---: | --- |
  | applied | 642 件／446 檔 | 近 3 年 302 件；2026-04-27 之後 62 件 |
  | symbol_not_captured | 79 | 興櫃等不在 capture |
  | ex_date_not_traded | 61 | |
  | subscription_not_below_close | 15 | 新 guard |
  | share_counts_inconsistent | 6 | 新 guard |
  | ambiguous_terms | 3 | |
  | vendor_factor_unexpected | 1 | |

- |m−1|：中位 1.80%，P75 3.26%，P90 5.31%，最大 32.3%（6225 2026-08-18）。分桶：<1% 163、1–3% 299、3–5% 105、≥5% 75（其中 ≥10% 8 件）。
  - v2 比 v1 大，原因是股數比比認股率大約 1.25 倍，且 B2 讓 v1 排除的大 m 事件納入。
- **N16 漏抓**：N16 只看單日 |adj 報酬| >10.5%，對未修正 capture 只抓到 11 件。
- **label**（訊號日 d 滿足 d+1 < ex ≤ d+5）：改變 2,568 列，佔 0.077%。
- **特徵**：capture 的 131 個特徵中，有 19 個用 adj_close（`audits/pit-cert-20261028/e5_lineage.csv`）。受影響列數依 lookback：

  | lookback | 列數 | 佔比 |
  | --- | ---: | ---: |
  | 5 | 3,210 | 0.096% |
  | 20 | 12,799 | 0.38% |
  | 90 | 55,429 | 1.66% |
  | 252 | 143,184 | 4.28% |

  - 用 252 日 lookback 的特徵：mom_12m_1m、mom_vol_adj_12m、vola_realized_12m。用 raw 價的特徵（多數技術指標）不受影響。

## 4. D1 dry-run（`d1-dryrun/`，**未寫 prod**）

- 檔案：
  - `plan.csv`、`statements.csv`、`receipt.json`；
  - `preview.sql`、`explain.sql`、`apply.sql`、`rollback.sql`：各 1,284 句，含 canonical 與 stock_prices；
  - `first_stored.sql`（v3 新增，892 句）：每檔每表在 D1 的最早日期（`MIN(date)`，唯讀）；`first_stored_prod_20261130.json` 是 prod 實跑結果；
  - `preview_prod_20261130.json`：prod 實跑的 preview 結果（v3 guard）；
  - `apply_pending.sql`／`rollback_pending.sql`：只含 pending 的句子（句數見下）；
  - `run_preview.py`：在 prod 分批跑 SELECT 檔（preview 或 first_stored）的唯讀工具。
- **每句的 guard（v3）**：
  - **比值只用 adj_close**：apply 只在「D1 存的 adj_close(prev) ÷ adj_close(ex) 等於 capture 的 FinLab 值（±1e-6）」時，把 `date < ex` 的 adj 乘上 m；rollback 只在該比值等於 FinLab 值 × m 時除回去。
    - v2 用 adj factor（adj_close ÷ close），stock_prices 有些除權前一日的 close 被存成減過股利的值，所以被誤判成 mismatch（見下方 103 件）。adj_close 本身是 FinLab 值，不受影響。
  - 兩列都在 ex-date 之前時，比值不受該事件影響，所以每句和順序無關、可以重跑。
  - **B4-a lineage**：該股 canonical 只要有任何 `$.adjusted_rebase_repair` lineage（`--allow-rebase-runs` 列出的 run 除外），apply／rollback 都不動，preview 回報 `rebased` 並列出 run_id。stock_prices 用同一檔的 canonical lineage 判斷。
  - **B4-b 一致性（v3 新增，機械式）**：rebase 依日期遞增寫入，stock_prices mirror 沒有 lineage，Modal 被 kill／timeout 也不會留下 `repair_write_failed`。所以每句再加一條：該股在這張表裡，
    - 每個 applied 事件的 (prev, ex) 比值要等於 FinLab 值或 FinLab 值 × m；
    - 每段「錨點 → 第一個 prev」「ex_j → 下一個 prev」之間的 adj_close 比值要等於 FinLab 值。錨點是該股在這張表的**最早一列**（`first_stored.sql` 從 prod 讀，rebase 就是從這列開始寫）。
    - 本工具的 UPDATE 會把一整段一起乘，所以這些比值不會被自己改變；只有「寫到一半停在某一段中間」才會讓某段比值不對。這時 preview 回報 `inconsistent`，該股在這張表的 apply／rollback 全部不動。
    - 任一列沒存（NULL）也當不一致，fail-closed。
    - 測試涵蓋停在三個位置（錨點段、兩事件之間、第二事件 prev 之前），以及 rebase 寫完時讀成 `applied`。
- **preview 狀態**（依判斷順序）：
  - `rebased`：canonical 有 rebase lineage；
  - `no_rows`：prev 或 ex-date 那天沒有列，例如早於該股在這張表的第一列；
  - `mismatch`：比值既不是 FinLab 值也不是 FinLab 值 × m；
  - `inconsistent`：該股在這張表的錨點／事件邊界比值不一致（B4-b）；
  - `pending`：要套；
  - `applied`：已套。
  - 只有 `pending` 進 `apply_pending.sql`。preview 另回傳 `consistent` 欄。

### prod 實測（2026-11-30，唯讀）

- **EXPLAIN**（prod MARKET_DB）：
  - v3 apply 各表取最長的一句（一致性 guard 子查詢最多，31 行 plan）與 `first_stored.sql`：只有 `SEARCH … USING (COVERING) INDEX`、`SCAN CONSTANT ROW`，沒有任何表 SCAN。
- **first_stored**（892 句，rows_read 892）：每檔每表的最早日期。有些股票在 stock_prices 的第一列比表起日晚（例：1256、1316 從 2025-01-02，3260、6182 從 2025-03-27）。
  - 第一次 v3 preview 用表起日當錨點，這 4 檔判成 `inconsistent`；逐日比對 D1 與 capture 後，比值沒有任何斷點，原因只是錨點那天沒有列。所以錨點改用 first_stored。
- **preview**（1,284 句，20 句一批，用 `wrangler --command`；`--file` 會走 import、不回傳 SELECT 結果）。rows_read 419,208。

  | 表 | pending（列數） | no_rows | mismatch | inconsistent | rebased |
  | --- | --- | ---: | ---: | ---: | ---: |
  | canonical_market_daily | 62 件（4,200 列） | 580 | 0 | 0 | 0 |
  | stock_prices | 174 件（40,052 列） | 468 | 0 | 0 | 0 |

  - v2 的 stock_prices 是 71 pending＋103 mismatch，v3 這 174 件全部是 pending。
  - stock_prices 有 2 句 no_rows 的 `consistent` 是 0（1449：該股 stock_prices 缺 247 個交易日，ex-date 那對列不在）；它們本來就是 no_rows，不會套。
- **v2 的 103 件 mismatch（已證實，更正 v2 README）**：不是「2025-01～2026-03 整段 close 錯」，而是**除權息前一交易日**的 close 被存成減過現金股利的值；同一檔其他日期的 close 是原始價，adj_close 等於 FinLab 值。
  - 例：1256 2025-10-03（ex 10-07）存 172.58，原始 174.00；2027 2025-07-10（ex 07-11）存 32.30 = 33.40 − 現金股利 1.10。兩例 created_at 都是 2026-03-27 13:16–13:17 同一批。
  - v2 的 guard 用 adj_close ÷ close，被這個 close 帶偏；v3 只比 adj_close，所以這 103 件現在是 pending。
  - 這批 close 的來源和讀者另開卡 `SP-PREEX-CLOSE1130`（owner M1-c，lane todo）。
- **本機重播（依 prod 起日載入：canonical 2026-04-27、stock_prices 2024-12-31；錨點用 prod first_stored）**：

  | 步驟 | 結果 |
  | --- | --- |
  | preview | 239 pending，1,045 no_rows |
  | apply | 44,583 列 |
  | 再 apply 一次 | 0 列 |
  | 對修正後 capture | 最大相對差 0 |
  | rollback | 44,583 列；最大相對差 2.2e-16；key 全等；preview 回到原狀 |

  - 本機用整段 capture 載入，沒有 prod 的缺日，所以本機 pending 239 件，比 prod 的 236 件多 3 件。
- **寫入量（prod 實際）**：canonical 4,200 列（adj_open／high／low／close）＋ stock_prices 40,052 列（adj_close），共 236 句 UPDATE（`apply_pending.sql`）。

### M1-c 執行步驟（每步要 Wei go）

```bash
set -e
# 前提：12/4 Modal 部署之後、下一次每日 FinLab backfill 之前（見下面順序）
REPO=/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12
OUT=<新的輸出目錄>
# 1) 唯讀：core stocks.id 對照（symbol 取自新 plan.csv 的 applied 列），存成 ids.json {symbol: id}
#    SELECT id, symbol FROM stocks WHERE symbol IN (...)   -- stockvision-core-db，SEARCH symbol 索引
# 2) 用部署當下最新的 capture 與 dividend_announcement 重新產生（11/5 之後的新事件才會納入）
ARGS="<capture>/raw/daily_price_full_vintage --announcements <dividend_announcement.parquet> --out $OUT \
  --stock-ids ids.json --table-starts canonical_market_daily=2026-04-27,stock_prices=2024-12-31"
python tools/finlab_rights_adjustment.py $ARGS
# 3) prod 唯讀：每檔每表的最早日期（一致性 guard 的錨點），在 worker/ 下
python ../audits/finlab-adj1106-20261130/d1-dryrun/run_preview.py $OUT/first_stored.sql $OUT/first_stored_prod.json
# 4) 帶錨點重產＋本機重播
python tools/finlab_rights_adjustment.py $ARGS --first-stored $OUT/first_stored_prod.json --replay
# 5) prod EXPLAIN 抽樣（每表各 1 句 preview＋apply，用 wrangler --command），確認沒有表 SCAN
# 6) prod preview（唯讀）：在 worker/ 下
python ../audits/finlab-adj1106-20261130/d1-dryrun/run_preview.py $OUT/preview.sql $OUT/preview_prod.json
#    rebased > 0：先確認那些 run_id 是部署前的，再用 --allow-rebase-runs 重產；否則該股不套
#    inconsistent > 0：列給 Wei，不套
# 7) 篩 pending
python tools/finlab_rights_adjustment.py $ARGS --first-stored $OUT/first_stored_prod.json --preview-results $OUT/preview_prod.json
# 8) apply：$OUT/apply_pending.sql（wrangler --file 可，UPDATE 不需回傳）
# 9) 再跑一次 preview：原 pending 應全部變 applied，其餘狀態不變；有差異列給 Wei
# 10) 出事時跑 $OUT/rollback_pending.sql（逆序、有 guard）
```

- **順序限制（重要，理由已改）**：最好在部署後、第一次每日 FinLab backfill 之前 apply。
  - v1 寫的理由（capture 起點之前的列會漏）不成立：prod 兩張表的起日都晚於 capture 起點。
  - 真正的風險是 B4。部署後的每日 rebase 會改寫近期有現增的股票：先 stock_prices mirror，再 canonical。寫到一半失敗時：
    - canonical 部分：有 lineage，`rebased` guard 會擋。
    - stock_prices mirror：**沒有 lineage**，guard 看不到。
  - v3 加了機械式 guard（B4-b `inconsistent`），寫一半的 stock_prices 也擋得住。即使如此，執行前檢查仍是：**部署後到 apply 之間沒有任何每日 FinLab run**（與 Wei 定的「部署後、下一次 backfill 前」一致）。
    - 只看 `repair_write_failed` 不夠：Modal 被 kill 或 timeout 時不會留下紀錄。
    - 若已經有 run 跑過：不要直接 apply，重跑步驟 3–7，`rebased`／`inconsistent` 的股票列給 Wei。
- **長期限制（推論）**：未來的新現增事件，由每日 rebase 改寫 capture 期間內的列。prod 兩表起日都在 capture 期間內，所以目前不會漏。

## 5. 9105 2023-10-06

- **已證實**：
  - 9105 是泰金寶-DR（TDR，漲跌幅 ±10%）。raw 收盤 4.09 → 3.44（−15.9%），FinLab adj factor 當日不變。
  - 11/20 的 dividend_announcement 沒有 9105 的資料，表示 TDR 不在 MOPS 股利公告內。
- **已證實（外部資料）**：泰國母公司 Cal-Comp Electronics (Thailand) 2023-10-03 開臨時股東會，議案是發行最多 46 億股、每 1 股認 0.7863 股的原股東現增。認購價為會前 7 個交易日加權均價打 9 折，10/2 公告。
  - 來源：[MarketScreener 2023 EGM Invitation](https://m.marketscreener.com/quote/stock/CAL-COMP-ELECTRONICS-THAI-6492523/news/Cal-Comp-Electronics-Thailand-2023-EGM-Invitation-44752906/)
- **推論**：10/6 是 TDR 的現增除權日。假設認購價約為前收的 0.9 倍（約 3.5），ref ≈ (4.09 + 0.7863 × 3.5) ÷ 1.7863 ≈ 3.83，收盤 3.44 約等於 ref 的 −10%（觸及跌停）。還沒查到 SET 的 XR 日與實際認購價。
- **處理**：dividend_announcement 不含 TDR，這次修正碰不到 9105，它仍會留在 N16 `other`。FINLAB-REFPRICE 改用 `dividend_tse` 後可一併修正。

## 6. N16（`tools/price_jump_check.py`）

- kind：
  - `etn_02`：02 開頭、|報酬| ≤ 20.5%。**這是經驗門檻，不是交易所規則**：L／R 槓桿 ETN 限 ±20%，其他 02 ETN 看起來沒有漲跌幅限制；11/5 capture 的 02 列都在 20.5% 內。超過仍算 `other`。
  - `rights_ex_date`（v2 新增）：vintage 的 `rights_adjustment_plan.csv` 中 status applied 的 (symbol, ex_date)。
    - 修正後 ex-date 報酬是相對含現增 ref 計算，而交易所允許漲到 1.1 × 不含現增 ref，所以可以超過 10.5%（6225：+62%）。
    - plan 已經檢查過開盤與收盤落在兩個漲跌停之間。
- 對 11/5 capture（未修正）跑：`other_digest 12 176d33c4348a`（原本 inline 腳本是 `54 de5f574ac677`，差的 42 列是 ETN）。
- 套用 v2 修正後的 11/5 capture：`other 1`、`rights_ex_date 15`，`other_digest 1 d41ebafe4a7c 9105:2023-10-06`。
- 12/6 runbook 的 N16 判準要改成：
  - `other` 只能有 9105:2023-10-06，加上 11/5 之後的新列，新列逐筆檢查；
  - `rights_ex_date` 列出件數給 Wei（11/5 capture 是 15）；
  - manifest 的 `rights_adjustment.applied` > 0，`schema_version = finlab-rights-adjustment-v2`；
  - `rights_adjustment.status_counts` 列給 Wei。

## 7. identity／re-pin／L4

- **程式 identity（已證實）**：
  - 改動檔案：`tools/finlab_rights_adjustment.py`、`tools/finlab_v4_remote_backfill.py`、`tools/price_jump_check.py`、`ml-controller/services/finlab_canonical_materializer.py`（v3），另有 tests 與 audits。
  - 用 `tools/release/release_admission.native_identity_inputs(HEAD)` 實算：bundle 有／無兩種情況，這些檔案都不在 inputs 內（66／239 個）。
  - v3 另查 `strategy_nav_source_release.json`（allocator／L3 source identity）與 `native_execution_behavior_release.json`：都沒有這些檔案。
  - 結論：不需要 re-pin。
- **部署（推論）**：`tools/` 是 Modal `add_local_dir`，會觸發 controller／Modal CD，預期沿用現有 grant。目標仍是 12/4（五）controller＋Modal 班。
- **資料 identity**：K15 manifest checksums、sequence manifest、prep receipt、PIT certification 都綁單一 capture，12/6 新 capture 自然產生新值，不用改 repo 內的 pin。要改的是 runbook 的 N16 期望值與 manifest 檢查。
- **cutover（推論）**：部署後每日 vintage 就是修正值，但線上模型是用 11/5 未修正資料訓練。12/6 cutover 前，有現增的股票會有輕微 train／serve 差異（≤4.3% 列）。cutover 後一致。
- **L4（已證實，prod 唯讀查詢）**：
  - prod 的 L4 正式 plan（paper DB `l4_portfolio_plans_v1`）從 2026-09-21 才有。
  - 2026-09-22 之後的 10 件現增（含 3691 10/27、6834 10/02、2614 10/06、2025 10/28），ex-date 前 9 天內的 plan 都沒有持有該股（`$.weights.<symbol>` 皆 ≤0；rows_read 141）。
  - 6225（8/18）、7610（7/13）的 ex-date 在第一份 plan 之前。
  - arm replay（`l4_opb_arm_replay_v2`）沒有 signal_date 索引，要查得 SCAN，所以沒查。這張表有 no-update trigger，D1 修正不會改寫已存在的 replay 列，只影響之後新算的列。
  - 審查者的推論「L4 不需要重訓」與上面一致；是否重訓由 parent 問 Wei。

## 8. 測試與驗證

- 新增或改寫：
  - `ml-controller/tests/test_finlab_rights_adjustment.py`：34 個（v3 加 7 個）。涵蓋：
    - 股數比、往回調整、同日現金、同日配股；
    - 10 種 guard；
    - 不對稱 band（6225）與開盤價（3321）；
    - D1 重播冪等／rollback、`rebased`、`no_rows`、`select_pending`、`--table-starts`；
    - v3：兩事件任意順序 apply／rollback、stock_prices 除權前一日 close 減過股利仍判 pending、rebase 停在三個位置判 `inconsistent`、rebase 寫完判 `applied`、錨點取 first_stored；
    - capture hook；
    - `materialize_specs` 端到端修正與失敗範圍；
    - sealed 互斥。
  - `ml-controller/tests/test_price_jump_check.py`：6 個（含 `rights_ex_date`）。
  - `ml-controller/tests/test_finlab_canonical_materializer.py`：加 1 個，canonical upsert 遇 adj NULL 保留舊值。
- **mutation（審查要求，已重做）**：各自改壞後跑兩個測試檔，都有 1 個測試失敗，之後還原：

  | mutation | 抓到的測試 |
  | --- | --- |
  | 拿掉 `materialize_specs` 的 `rights.apply` | `test_materialize_entry_writes_corrected_adj_to_the_vintage` |
  | hook 失敗改 fail-open | `test_materialize_entry_withholds_only_adj_fields_when_the_source_fails` |
  | ref 分母拿掉配股 | `test_same_day_stock_dividend_is_part_of_the_reference_denominator` |
  | v3：拿掉一致性 guard | `test_d1_a_rebase_killed_part_way_without_lineage_blocks_the_stock`（3 個參數全失敗） |
  | v3：canonical upsert 不保留舊 adj | `test_canonical_upsert_keeps_stored_adjusted_prices_when_the_run_has_none` |

- 引用 backfill／新工具／canonical materializer 的 35 個測試檔（本機暫時編好 worker-dist 後跑，v3）：688 passed、1 failed。
  - 失敗的是 `test_daily_auxiliary_output::test_actual_daily_materializer_seals_pe_pb_and_broker_without_expanding_fetch`，在未修改的 HEAD 上一樣失敗（broker 斷言），是既有問題。
  - 沒編 worker-dist 時，indicator 相關的 7 個測試會因找不到 `technicalIndicators.js` 失敗，屬於本機環境；CI 會自己編。
- 官方對照資料：TWSE `https://www.twse.com.tw/rwd/zh/exRight/TWT49U?startDate=YYYY0101&endDate=YYYY1231&response=json` 與 TPEx `https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php?l=zh-tw&d=ROC/01/01&ed=ROC/12/31`，2020–2026 共 15,489 列。這份資料只拿來驗證，不進 repo。
