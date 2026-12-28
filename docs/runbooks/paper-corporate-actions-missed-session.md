# Paper 公司行動漏跑日遇見換股賣出之人工對帳 Runbook

適用：`worker/src/lib/paperCorporateActions.ts` 早上補跑漏掉的交易日時，若換股標的在漏跑日（含）之後已有成交紀錄，系統會刻意 fail-closed 停住，避免用錯股數或靜默少算。

> **原則：只走人工對帳、絕不自動修補。任何 D1 資料更動都必須先取得 Wei 明確核准。**

---

## 1. 怎麼看出是這種情況

早上 `settlePaperT2` → `processCorporateActionsFromSource` 失敗並拋出：

```text
paper_corporate_historical_capital_event_requires_reconciliation:<action_id>
```

代表以下兩件事同時成立：
1. 某個歷史交易日 `missed_date` 沒有 `paper_corporate_sessions_v1` 完成紀錄，且該日有未套用的 `exchange`（減資換股／面額變更／ETF 分割）。
2. 在 `missed_date` 當天或之後，`paper_orders` 中已存在該標的的委託／成交紀錄（例如漏跑日手動賣出部分或全部持股）。

影響範圍：
- 該錯誤只會擋住早上公司行動與當日新買單；既有持股的盤中／收盤出場照常。
- 若不處理，之後每個交易日早上都會持續報同一個錯誤，不會自動跳過。

---

## 2. 人工核對清單（動資料前必須逐項對齊）

以唯讀查詢核對以下 **4 項欄位**，並與官方公告（TWSE／TPEx 減資或面額變更公告＋MOPS 發放日公告）交叉確認：

| 核對項目 | 查證來源（唯讀） | 確認重點 |
|---|---|---|
| **賣出股數與成交價** | `paper_orders`、`paper_trades`、`paper_settlements`（`symbol = ? AND date >= missed_date`） | 賣單是在換股前股數還是換股後股數成交？全賣或部分賣？交割金額與手續費／證交稅是否已入帳或待交割？ |
| **換股比例** | KV `market:corporate_actions:v1:<missed_date>` 或官方公告（`stock_per_share`、`official_share_ratio`、`fractional_treatment`） | `shares_before` → `shares_after` 的精確整股數與畸零股處理（`book_entry_fee` 或現金給付）。 |
| **退還現金／畸零股款** | `paper_corporate_entitlements_v1` + 快照 companion `cash` 腿（`capital_return_per_share`、`exchange_fraction`） | 賣出發生在復牌日（含）之後，原持有人仍享有減資退還款與畸零股款；確認 `cash_due`、`payable_date` 是否漏建或重複。 |
| **已實現損益與成本基礎** | `paper_positions`（`shares`, `avg_cost`, `entry_price`, `initial_stop`, `trailing_stop`, `trade_lifecycle_json`）與 `paper_trades`（`pnl`） | 換股調整後的單位成本 `(avg_cost - cash_return) / ratio` 是否與實際賣出價對齊？已實現損益有無因未除權／未換股而虛增或虛減？ |

---

## 3. 核准門檻（必須 Wei 同意）

在執行任何 D1 `UPDATE`／`INSERT` 之前，整理一份對帳摘要給 Wei 確認，至少包含：
- 受影響 `account_id`、`symbol`、`missed_date`、`action_id`；
- 第 2 節四項欄位的「現行 D1 值 vs. 官方正確值 vs. 差額」對照表；
- 預計執行的單一原子 SQL 修正語句（涵蓋 `paper_positions`、`paper_accounts.cash`、`paper_corporate_entitlements_v1`、以及補記 `paper_execution_events` `event_type = 'corporate_share_conversion'` 內含正確 `action_id` 以防重跑重複換股）。

**未獲 Wei 明確核准前，禁止對 production D1 執行任何寫入。**

---

## 4. 修正完成後的重跑與驗收

1. 確認已完成對帳 SQL 寫入，且 `paper_execution_events` 已有對應 `action_id` 的 `corporate_share_conversion` 紀錄（如此補跑時 `appliedExchangeIds` 會識別為已處理，不會再對該筆換股觸發 `requires_reconciliation` 或重複調整股數）。
2. 在盤前窗口（09:00 TW 前）重新觸發早上的結算與公司行動流程（`settlePaperT2` → `processCorporateActionsFromSource`）。
3. 驗收四項指標皆通過：
   - `paper_corporate_sessions_v1` 已寫入當日 `session_date` 且 `source_checksum` 與 KV `market:corporate_actions:v1:<today>` 一致；
   - `paper_positions` 剩餘股數、成本與停損基準與核准表完全一致；
   - `paper_corporate_entitlements_v1` 退還款／畸零股款應收金額與 `payable_date` 正確且無重複；
   - `captureL4AccountContext` 回傳 `complete = true`，且總 NAV（現金＋持股＋未交割＋應收）與修正前核對值一致，無異常損益跳動。
