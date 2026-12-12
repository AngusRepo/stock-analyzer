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
