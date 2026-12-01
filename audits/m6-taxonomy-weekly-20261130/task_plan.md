# M6 taxonomy 每週排程 — task plan（11/30 一）

來源：看板 Q03 → Wei 11/30 定 Q03 不上 fallback，併入 Q01＋M6，本 session 接 M6。
目標：每週自動刷新 FinLab 產業 owner `finlab_taxonomy_tags`（market D1），跑完把 owner 投影到 core `stocks.sector`（`syncFinLabIndustryProjection`），讓新上市股（例：3718、7934）一週內拿到產業，不新增第二個 sector 來源。

## 範圍
- 只刷 `finlab_taxonomy_tags`：lanes `security_master,taxonomy_expansion`；canonical datasets 精確等於 `finlab_taxonomy_tags`（不含 `stocks`，stocks 走 MEM-M5 allowlist 分段流程）。
- 不碰 daily FinLab 鏈：自己的 callback_task、run_id 不含 `-3y-`／`-daily-`，不寫 daily KV head、不進 completion outbox。
- 不在範圍：Q01 一次性補跑（M1-c，Wei go）、O03 新鮮度 gate、Q03 fallback。

## 步驟
1. Worker：`buildFinLabTaxonomyRefreshRequestBody`＋`runFinLabTaxonomyRefresh`（controllerResearchWorkflows.ts），明確 body：`mode:'taxonomy_refresh'`、lanes／datasets 寫死於 code（非 env）、`callback_task:'finlab-taxonomy-refresh'`、run_id `finlab-v4-taxonomy-weekly-YYYYMMDD-<ms>`、`canonical_limit_per_dataset` 不帶（full_snapshot＝true，Q02 prune guard 生效）、`post_writebacks:false`。
2. Worker admin task `finlab-taxonomy-refresh`（adminTriggerGcpTasks.ts）：dispatch；`sync=1`。
3. Worker callback（adminControlRoutes.ts handleSchedulerCallback）：task `finlab-taxonomy-refresh` success → `syncFinLabIndustryProjection` → 記 scheduler log（updated／cleared／canonical_symbols）；error → 記 error，不投影。不碰 daily fence／outbox。
4. Modal（ml-service/modal_app.py）：payload `post_writebacks:false` 時跳過 macro context 與 external evidence 回寫（否則週日 run_date 會寫非交易日 external evidence，macro 失敗會把 run 判 error）。預設 true，daily 行為不變。
5. Scheduler 登記：`infra/gcp-scheduler-jobs.json` 週日 07:00 TW（`0 23 * * 6` UTC）；schedulerPolicy（research、holidayGated:false）、schedulerStatus JOB_DEF、schedulerRunLogger TASK_NAMES、SYNC_REQUIRED_TASKS；更新 manifest governance 計數。
6. 測試：request body（lanes／datasets／callback／無 limit／post_writebacks）、callback success 投影＋error 不投影、Modal 旗標（Python）、scheduler 契約。Worker 全套比對 main 基準（2787／0 fail）。
7. re-pin 判斷、與 paper-exec-fill-gap／risk-e 重疊檔案、PR 草稿。

## 部署（M1-c，各自 Wei go）
Worker＋Modal 部署 → scheduler sync 建 job（Q01 完成前先 paused）→ Q01 完成後啟用。

## 待 Wei 決定
見 AskUserQuestion（排程時間、Modal 回寫處理、scheduler 啟用時機）。
