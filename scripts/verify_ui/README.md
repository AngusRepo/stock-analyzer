# StockVision Mac Local UI Verify Harness (`#642`)

單一入口：`python3.12 scripts/verify_ui/verify_ui.py <subcommand>`（只用 Python 3.12 stdlib，暫存一律寫 `/Volumes/FireCuda/`）。

## 常用指令
```bash
# 1. 環境與隔離健檢（不啟動服務）
python3.12 scripts/verify_ui/verify_ui.py doctor

# 2. 啟動本機 Worker + Vite（預設 --no-auth-bypass，僅寫入本機 persist 目錄）
python3.12 scripts/verify_ui/verify_ui.py start --seed-stocks

# 3. 截圖與網路／console 檢查（預設 /,/bot,/obs @ 1440x900）
python3.12 scripts/verify_ui/verify_ui.py capture

# 4. 改到 frontend/ 時必跑 Worker 全套並產生 suite-receipt.json（skipped 必須為 0）
python3.12 scripts/verify_ui/verify_ui.py suite --nav-python /Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python
```

## Auth 模式與風險
- **預設 `--no-auth-bypass`**：`LOCAL_AUTH_BYPASS="0"`，`/bot`、`/obs` 必須顯示 Unauthorized，`/` 正常 render。
- **`--auth-bypass`（顯式開啟）**：`LOCAL_AUTH_BYPASS="1"` 會讓本機 `requireServiceToken` 與 `requireAdminJWT` 直接放行，完全仰賴子行程白名單 env、HOME 隔離、無 `[ai]` 與 `--local --persist-to` 防止外連。

## 禁止事項
- 嚴禁 `--remote`、`secret`、`kv key put`、`kv:key put`、`deploy`、`--test-scheduled`。
- 嚴禁呼叫 `worker/scripts/seed-holidays-2026.sh`、`npm run db:init` 或任何 `tools/*backfill*`。
- 嚴禁在根目錄 checkout 執行或將 `--state-dir` 指向 `/Volumes/FireCuda/` 以外路徑。

## 已知限制
- **首頁 `/` `GET /api/recommendations/daily` 回 500**：本機 KV 沒有 `trading:config`（依 E-7 只放 GCS，runtime defaults 已停用，`worker/src/lib/tradingConfig.ts:1336`）。此筆明列於 `verify_ui.py` 的 `KNOWN_LOCAL_LIMITS`，命中時移入 `known_limits` 並逐條列於 `report.md`；名單外 5xx 照常判 FAIL。
- **`/bot` `/api/paper/*` 在本機一律回 401**：`requirePaperOwner`（`worker/src/lib/auth.ts:157-179`）沒有本機 auth-bypass 分支；4xx 依 D12 只記錄、不判 FAIL。
- **本機 Worker 端公開行情抓取**：載入 `/` 時本機 Worker 會對外抓 TAIFEX／TWSE／RSS／cnyes 公開資料（`worker/src/routes/other.ts:2024`、`:2128`），不帶 secret、不寫 prod；D12 外部 host 計數僅量瀏覽器端。
- **`.claude/launch.json` Preview (`verify-ui`)**：僅限 worktree session 使用（在根目錄 checkout 執行會依 D1／D8 exit 2）。
