# M6 findings（11/30 一）

## 已證實
- owner `finlab_taxonomy_tags` industry 停 2026-09-02（2330 對照，無 materialization_id）；GCS 最後一次 taxonomy capture `finlab-v4-taxonomy-cleanup-20260903-9ff14e31`。
- daily FinLab lanes（controllerResearchWorkflows.ts:1127）不含 security_master／taxonomy_expansion；無任何 scheduler job 跑 taxonomy 或 `sync-industries`。
- 11/21 capture security_categories 3,498 檔，含 3718＝光電業、7934＝綠能環保；模擬補跑後上市中 2,585 檔只剩 NVDA 無 owner；28 檔 ETF sector 其他證券→foreign_etf／fixed_income_etf 等。
- archive `finlab-v4-backfill`：lanes／datasets 只讀全域 env（:1229-1250），沒設 datasets 時 remote tool 預設清單含 `stocks`（finlab_v4_remote_backfill.py:342-356）；callback 共用 daily KV head／fence／outbox（adminControlRoutes.ts:1040-1075、:1407-1409）。
- `full_snapshot = not limit_per_dataset`（finlab_canonical_materializer.py:3238-3241），與 datasets 無關。
- Modal `write_d1` 後一律跑 macro context（:5131）與 external evidence（:4892，target_date＝run_date）。
- controller `FinLabBackfillRequest` 接受 lanes、canonical_datasets、callback_task（routers/finlab.py:36-60）→ controller 不用改。
- 候選檔案皆不在 native_identity_inputs（239）與 strategy_nav_source_release.json → 不需 re-pin。
- main 基準 Worker 全套（decd9bfb）：2787 tests、2731 pass、0 fail、56 skip；tsc 兩組乾淨。

## 推論
- Modal `max_containers=1`：週日早上沒有 daily run，不會互卡。
- weekly 下 prune skip escalate_after=3 約 3 週才升 error。
