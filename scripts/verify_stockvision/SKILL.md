---
name: verify-stockvision
description: StockVision Mac 版唯讀 prod 驗證工具（#630、#206）：檢查 9 項線上狀態（source SHA、controller、application jobs、Modal、D1、KV、scheduler、CD、ensemble coverage），不讀出任何 secret。
---

# verify-stockvision（Mac 版 prod 唯讀讀回）

> 規範來源：Board `#630`（Wei 12/11 AQ W1–W4＋Claude 12/11 23:51 W1 路徑修正）。
> 舊版 Windows `verify-stockvision` skill（`847582da` checkout）已作廢，禁止使用。

## 何時使用（D5）
- 部署後讀回 live SHA（確認完畢後再移看板卡）。
- 每日線上健檢。
- Wei 詢問「prod 現在是哪一版」。

## 不適用場景
- **本機 UI 驗證 harness**（start／doctor／capture／d1／stop、`vite.verify.config.mts`）→ 另屬 `#642`（`scripts/verify_ui/`）。
- **事故調查** → 先回報初步發現再深入調查，不用本 skill 替代根因分析。
- **任何寫入／觸發／rollout** → 嚴禁（含 `post_deploy_smoke.ps1 -RunTriggers`、KV 寫入、migration apply）。

## 執行邊界（Wei 12/11 W3）
- **不需要 token 的純讀取**（`git ls-remote`、`gh run view`、`gcloud run services describe`、公開 `/api/health` 與 `/production-provenance.json`）：Claude 可在 session 內直接執行。
- **需要 token／登入權限的讀取**（監控 Worker `/v1/...`、Modal `deployment_provenance`、D1／KV wrangler 讀回）：**僅由 M1-c 執行**，Claude 只閱讀已遮罩的結果。
- **不包含 `verify_cloud_run_release.py paper` 模式**（Wei W2：該模式會讀取 secret 值）。

## 執行方式（單一入口，使用內含 `modal` 的 FireCuda venv Python）
```bash
# 建議於乾淨的 detached origin/main worktree 執行（絕不在髒根目錄 checkout 跑或 pull）
# 對照最新 origin/main（以 git ls-remote 取得，不依賴本機 checkout）
/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python scripts/verify_stockvision/readback.py --expect-main

# 指定 40-hex commit SHA 與子集合（例：無 token 純讀取）
/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python scripts/verify_stockvision/readback.py --expect-sha <40-hex> --checks source_sha,controller,cd

# 同時輸出遮罩後的 JSON（--out 僅允許 /Volumes/FireCuda/ 底下路徑）
/Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python scripts/verify_stockvision/readback.py --expect-main --out /Volumes/FireCuda/CloudCode/tmp/readback.json
```
- 註（S-d）：`--date YYYY-MM-DD` 僅控制 KV 假日查詢日期（`holiday:<date>` 與下個交易日）；D1 盤後鏈靜默時段（`>= 21:45 TW`）與 `ensemble_coverage` 靜默時段（交易日 `21:45–隔日 07:35 TW`、每日 learning D1 `01:00–07:00 TW`）永遠以當下 Asia/Taipei 實時時間判定，避免誤於盤後鏈或維護期間查詢 prod D1。

## 輸出格式與判讀（D4）
- 固定 6 欄表：`# | 檢查 | 結果 | 觀察值 | 預期 | 證據`。
- `證據` 僅限 `已證實`（實際讀回）或 `推論`（間接推斷）或 `—`（未執行／工具未上線）。
- 結論規則：任一 `FAIL`／`FAIL(scan)` → `FAIL`；無失敗但含 `unavailable`／`skipped`／`等待中` → `PARTIAL`（`等待中` 不算 FAIL 也不算 PASS）；全部 `PASS` → `PASS`。
- CD 網址固定取自 `gh run view <id> --repo AngusRepo/stock-analyzer --json url`。
- 詳見 `scripts/verify_stockvision/references/checks.md` 與 `scripts/verify_stockvision/references/d1-queries.sql`。

## 嚴格禁止事項（D3 秘密衛生）
1. **禁止讀取或印出任何 secret 值**；確認存在性僅允許長度摘要（`name=<ENV> present=true len=<n>`，shell 僅限 `${#VAR}`）。
2. **禁止將 token 放入 subprocess argv**（`ps` 可見）；HTTP token 僅限記憶體內透過 header 傳遞。
3. **禁止使用下列指令**：
   - `gcloud secrets versions access`（含 `verify_cloud_run_release.py paper`）
   - `wrangler secret list` 以外的任何 `wrangler secret` 子命令
   - `wrangler kv key get kv-config:digest-key` 或直接讀取 `trading:config`／`trading:risk_config` 的值（須走監控 Worker `/v1/kv-drift`）
   - 未過濾的 `env`／`printenv`
   - 使用 `2>&1` 合併子行程 stdout／stderr
4. **禁止在根目錄 checkout 執行 `git checkout` 或 `git pull`**（manifest 以 `git show <sha>:<path>` 讀取）。
5. **禁止在任何輸出印出真實 host、GCS bucket 名稱、GCP billing account 或 token**（輸出經 `redact()` 轉為 `<worker-host>`、`<monitoring-host>`、`<bucket>`、`<redacted:len=n>`）。
6. **禁止在系統碟寫出 `--out` 檔案**（僅接受 `/Volumes/FireCuda/`）。
