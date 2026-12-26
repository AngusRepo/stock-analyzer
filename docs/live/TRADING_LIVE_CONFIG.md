# KV `trading:live_config`（live-config-v1）

> 依據：plan §4.5、D-5（交易決策數值放 KV，一個概念只有一個 owner key）、Wei 10/29（納入 E-7 manifest，`mode` 是 runtime-owned）。
> 驗證程式：`ml-controller/services/live_config.py`。種子值：`docs/live/trading_live_config_v1.seed.json`。
> 寫入 KV 需要 Wei go。agent 不寫入。

## 1. 欄位與 owner
| 欄位 | 內容 | 誰用 |
|---|---|---|
| `schema_version` | 固定 `live-config-v1` | 全部 |
| `mode` | `paper`／`live`。Worker 鎖讀它；gateway 實送路徑也要求 `live`，否則擋下（`live_config_mode_not_live`） | Worker、gateway |
| `capital_source` | 只接受 `broker_nav_authoritative_marks`（3a：券商現金＋持股市值（權威報價）−未交割） | R21 換算 |
| `session.timezone` | 只接受 `Asia/Taipei` | 全部 |
| `session.continuous_open`／`continuous_close` | `HH:MM`，含兩端，須在安全防呆範圍 `09:00`–`13:30` 之內（非預設值，超出或缺失一律拒絕）。假日另由 packet 的 `trading_day_confirmed`（holiday KV）判斷 | contract、shadow |
| `session.deferred_sell_release` | `HH:MM`，必須在 `[open, close)` 之間。DEFERRED 賣單最早的重驗時間（3c） | R21 |
| `freshness.max_packet_age_seconds`／`max_broker_truth_age_seconds` | 正整數，安全防呆範圍皆為 `1`–`10` 秒（非預設值，超出或缺失一律拒絕）。實際使用值 ＝ min(KV, env)。env `LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS`／`LIVE_EXECUTION_MAX_BROKER_TRUTH_AGE_SECONDS` 只是絕對上限：沒設就用 KV；有設但不是正整數，一律擋下。報價時效不放這裡，單一 owner 為 `trading:config.position.executionQuoteMaxAgeMs`（Wei 12/22 決議，卡 #236） | contract、shadow |
| `pause.enabled` | 布林（種子值 `false`）。卡 #963 已實作實盤買單送出前停買檢查（與卡 #926 試單授權同位置），設 `true` 時須至少填寫 `daily_loss_pct` 或 `cumulative_drawdown_pct` 之一（皆為 `null` 一律拒絕 `live_config_pause_thresholds_missing`）；到線或前一個交易日快照缺失／過期／SHA 驗證失敗／讀不到時只擋買單，賣單與停損照常，並於首頁與 `/bot` 顯示原因碼 | R21、gateway、intake |
| `pause.daily_loss_pct`／`cumulative_drawdown_pct` | `null`，或 −1 到 0 之間（不含兩端）；不設程式預設門檻，正式數值待 Wei 檢視紙上淨值重播後決定 | R21、gateway、intake |
| `day_trade_eligible_account` | 選填布林（種子值 `false`；省略視同 `false`）。決定每日現金對帳是否套用現股當沖 `0.15%` 證交稅（僅限同日同標的整股 1,000 股倍數，零股一律 `0.3%`）。1/11 由 M1-c 向券商確認前一律維持 `false`（一般 `0.3%`），絕不猜測 | 每日帳本現金對帳（Card #963 F4） |

- 不接受未知欄位，也不補預設值。KV 缺值或格式錯時，loader 回 `None`，validator 回 `live_config_unavailable`，買賣一律停止並發告警（同原因每天一次，下一輪讀到即恢復，Wei 12/25 AQ）。
- 報價時效單一 owner：`trading:config.position.executionQuoteMaxAgeMs`（`book`、`l5Board`、`l5OddLot`、`signal`）。Live intake 與 Worker 皆由此讀取四個上限並簽進封包 `execution_quote_max_age_ms`，讀不到就不送單；gateway 環境變數 `LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS` 不得壓過封包簽入的上限。
- 現金緩衝不在這裡。買進所需現金 ＝ 金額＋整股、零股兩條 leg 各自的 max(leg 金額 × `trading:config.fees.commission`, `fees.minCommission`)，不低於 Worker 的逐 leg 手續費，取代原本寫死的 `1.005`。fees 的 owner 是 `trading:config`；Python 端**沒有**預設值，缺了就擋下（`trading_fees_unavailable`）。

## 2. 給 parent：E-7 manifest 要加的內容（manifest 檔本身先不改）
在 `config/kv/manifest.json` 的 `keys` 加一個 entry：
```json
"trading:live_config": {
  "digest": "<merge/deploy owner 上傳 GCS 後算出的 HMAC digest>",
  "runtime_owned": ["mode"]
}
```
- **受 manifest＋drift 管的欄位**：`schema_version`、`capital_source`、`session.*`、`freshness.*`、`pause.*`。
- **runtime-owned**：只有 `mode`，由 R17 的 pause／resume 和 Wei go 管。依 §4.7 啟用步驟，`mode` 會在 12/9 收盤後從 `paper` 改成 `live`，這是預期的變化，不算 drift。
- schema 檢查：manifest 的 drift task 只比 digest。欄位格式由 `validate_live_config` 負責；上傳前請用它驗過種子檔（指令見 §3）。
- digest 金鑰（KV `kv-config:digest-key`）由 merge/deploy owner 處理，不放進 repo，也不印到 log。

## 3. 寫入步驟（每一步都要 Wei go）
```sh
set -e
# 只驗本機種子檔，不連 KV
cd ml-controller && python -c 'import json; from services.live_config import validate_live_config; print(validate_live_config(json.load(open("../docs/live/trading_live_config_v1.seed.json")))["mode"])'
```
1. Wei go 後，把種子值寫入 KV `trading:live_config`（`mode='paper'`、`pause.enabled=false`）。
2. merge/deploy owner 把同一份值上傳 GCS，更新 manifest 的 digest。
3. 唯讀確認 KV `trading:config` 有 `fees.commission`、`fees.minCommission` 與 `position.executionQuoteMaxAgeMs`（見 R19 清單 §2）。
