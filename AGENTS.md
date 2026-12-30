# StockVision Agent Router

繁體中文回覆（技術術語用 English）。程式行為、型別與 schema 以實碼與測試為準；以下僅列不可機械化的外部邊界、硬規則與 runbook 索引。

## External Boundaries & Safety Rules

- **No deploy / prod writes / real orders / retrain**: 未經 Wei 明確批准，禁 `wrangler deploy`、`gcloud run deploy`、`gcloud run jobs update`、`modal deploy`、寫 production KV/D1/GCS、使用 `ALLOW_NON_MAIN_PRODUCTION_DEPLOY=1`、真實下單或 retrain。
- **No secrets**: 絕不在程式碼、文件、留言、commit 或 wiki 寫入 secrets、tokens、credentials、private keys（送出前跑 `scripts/p12_secret_scan.ps1`）。
- **Branch / PR workflow**: commit／push 前先問 Wei go；只 push 自己的分支。一條分支只屬於一個 agent：不 push、不 rebase、不刪別人的分支；不 merge、不 push `main`、不 force push（merge 由 Wei 用 merge commit 保留 SHA）。開分支先 `git fetch origin main`，再用 `git worktree add` 從最新 `origin/main` 開 `claude/`、`codex/`、`cursor/`、`gemini/`、`grok/` 分支（**陷阱**：本機根目錄 checkout 可能落後上千 commit，絕不從本機 `main` 開）。PR 依 `.github/pull_request_template.md` 填寫含 head SHA。
- **CI gate (`ci/run_suite.sh`)**: Base-vs-head 差異比較；**既有失敗不用修，但不可以增加**，禁為過 gate 刪除或跳過測試。

## Trading KV / Optuna / Regime Hard Rules

- **No hardcoded trading constants**: 交易決策相關常數禁寫死於 `paper.ts`／`screener.ts`／`adaptive.py`／`adaptiveEngine.ts`，必須有 KV 入口。
- **Single-owner KV & delta semantics**: 同一概念只屬單一 KV owner；區分 `trading:config`（Optuna 月搜 baseline）與 `ml:adaptive_params`（T+1 daily delta），讀法為 `effective = clip(baseline + delta, KV range)`。
- **Single Regime source**: 全系統 regime 僅以 `ml-service` HMM 為唯一真相，禁止建立第二套 regime detector。
- **Deprecated (do not use)**: 禁用 `ml:regime_config` KV key 與已移除的 quantile-based `optuna_regime.py`。
- **Optuna script contract**: 禁只寫 local JSON 或寫死本機 CSV；須支援 `--db-url` 從 D1 REST API 取資料並經 Worker `/api/admin/optuna-push` 推 KV。

## Deterministic Helpers & Gotchas

- **Repo hygiene**: `python3 ci/check_repo_hygiene.py`（CI `hygiene` suite 檢查本 PR diff 新增／修改的檔案）。
- **One-off Modal scripts**: `modal run` 前必跑 `python3 tools/modal_adhoc_lint.py <script.py>`；避用 `--detach`（必用須 `modal app stop <app_id>`）。
- **Release manifests**: `ml-controller/services/native_execution_behavior_release.json`、`strategy_nav_source_release.json` 與 Paper admission 由 `tools/` 產生，不手改。
- **KV config**: 手動改 `trading:risk_config` 前跑 `python3 tools/risk_config_owned_fields.py check <file>`。
- **Tooling**: 遠端 D1 唯讀查詢用 `npx wrangler@4`；大型資料優先 Polars。

## Domain Runbooks & Skills (Read Only When Triggered)

| 觸發場景 | 文件 |
|---|---|
| R33 月訓 capture（S0–S6）、OOF 8h 恢復、PIT 認證、`l3_monthly_nonregression`、`R33_OOF_CHALLENGERS_DISABLED=1` | [docs/R33_MONTHLY_LIFECYCLE.md](docs/R33_MONTHLY_LIFECYCLE.md) |
| `stockvision-monitoring` CD 條件與 rollback 陷阱 | [docs/runbooks/cd-monitoring-worker.md](docs/runbooks/cd-monitoring-worker.md) |
| controller＋Modal CD 回滾表、Modal `requires_reconciliation` 與 `mode=reconcile` 收尾程序（`#61`） | [docs/runbooks/cd-controller-rollback.md](docs/runbooks/cd-controller-rollback.md) |
| `shioaji-proxy`／`shioaji-research` CD 切班與 rollback 規則 | [docs/runbooks/cd-shioaji.md](docs/runbooks/cd-shioaji.md) |
| NAV 冷儲存（GCS Object Hold + D1 熱釋放 rollback 陷阱） | [docs/runbooks/nav-cold-storage.md](docs/runbooks/nav-cold-storage.md) |
| W-REL release 排程與告警 runbook（`#566` 確認留存中） | [docs/runbooks/2026-10-31-wrel-release-operations.md](docs/runbooks/2026-10-31-wrel-release-operations.md) |
| controller Cloud Build builder image digest pin 更新程序（`#737`） | [docs/runbooks/controller-cloud-build-builder-digest.md](docs/runbooks/controller-cloud-build-builder-digest.md) |
| Paper 公司行動漏跑日的人工處理（`#208`） | [docs/runbooks/paper-corporate-actions-missed-session.md](docs/runbooks/paper-corporate-actions-missed-session.md) |
| Paper Cloud SQL 退回 D1 程序（`#953` P5＋`#965` 快照作廢與寫入權限回收前置檢查） | [docs/runbooks/paper-cloudsql-rollback-p5.md](docs/runbooks/paper-cloudsql-rollback-p5.md) |
| KV config as code、private GCS store、`activate_l4_policy` rollback | [config/kv/README.md](config/kv/README.md) |
| Grafana 儀表板建置（禁 UI 手改，改 `infra/grafana/build/`） | [infra/grafana/README.md](infra/grafana/README.md) |
| Execution Gateway Cloud Run singleton（`min=1/max=1/concurrency=1`） | [ml-controller/EXECUTION_GATEWAY_RUNTIME.md](ml-controller/EXECUTION_GATEWAY_RUNTIME.md) |
| Shioaji Proxy Cloud Run singleton（平日 08:30–13:31 `min=1`） | [shioaji-proxy/CLOUD_RUN_EXECUTION_RUNTIME.md](shioaji-proxy/CLOUD_RUN_EXECUTION_RUNTIME.md) |
| Cloud SQL S1 Stage 0a/0b 離線工具與 Mac PG16 | [scripts/cloudsql/README.md](scripts/cloudsql/README.md) |
| Mac 唯讀 prod 驗證（8 項 readback 與 FireCuda venv 路徑） | [scripts/verify_stockvision/SKILL.md](scripts/verify_stockvision/SKILL.md)、[scripts/verify_stockvision/references/checks.md](scripts/verify_stockvision/references/checks.md) |
| Mac 本機 UI 驗證 harness（`scripts/verify_ui/verify_ui.py`） | [scripts/verify_ui/README.md](scripts/verify_ui/README.md) |
