# Card #955 Item B — `955-wait`, `955-tool`, and `955-D1only` Disposition Ledger

100% statement accounting across all 27 files (**198 inventory statements**):

| Batch | Files | Total Stmts | Migrated (PG-native + live PG16) | Non-SQL Regex | Deleted on `origin/main` (PR #888) | `local_sqlite_exempt` | `tool_retire_candidate` | `d1_only_retire_candidate` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `955-wait` | 5 | 68 | 63 | 0 | 5 | 0 | 0 | 0 |
| `955-tool` | 18 | 106 | 53 | 2 | 1 | 8 | 42 | 0 |
| `955-D1only` | 4 | 24 | 0 | 0 | 0 | 0 | 0 | 24 |
| **Total** | **27** | **198** | **116** | **2** | **6** | **8** | **42** | **24** |

## `955-wait`

| File | Stmts | Used After Cutover | Disposition | Callers / `origin/main` Evidence |
|---|---:|:---:|---|---|
| `worker/src/lib/updateOrchestrator.ts` | 48 | Yes | `migrated_pg_native` | active_no_sql_change (PR #888 removed retired meta_learning_shadow_closure block only; 0 SQL changed); Production Worker queue consumer (`worker/src/index.ts` -> `processUpdateBatch`, evening chain, FinLab canonical sync, finalize lock). |
| `ml-controller/services/payload_builder.py` | 14 | Yes | `migrated_pg_native` | active_no_sql_change (PR #910 refactored _normalize_market helper only; 0 SQL changed); Production Cloud Run controller daily batch prediction payload builder (`ml-controller/routers/predict.py`, `daily_pipeline_v2`). |
| `worker/src/lib/adaptiveMetaPolicyReplayRunner.ts` | 4 | No | `retired_deleted_on_main` | DELETED on origin/main in commit 38102f093 (PR #888, Card #830: remove retired meta-learning, linucb replay, and ipo_shadow dead code); 0 callers on origin/main; file removed by PR #888. Exists on branch base db44d7d77 only because cutover branch has not yet rebased past PR #888. |
| `ml-controller/services/ipo_shadow_collection.py` | 1 | No | `retired_deleted_on_main` | DELETED on origin/main in commit 38102f093 (PR #888, Card #830: remove retired meta-learning, linucb replay, and ipo_shadow dead code); 0 callers on origin/main; file removed by PR #888. Exists on branch base db44d7d77 only because cutover branch has not yet rebased past PR #888. |
| `worker/src/lib/schedulerPolicy.ts` | 1 | Yes | `migrated_pg_native` | active_no_sql_change (PR #733 added regime-shadow-v4-daily entry to TASK_POLICIES only; 0 SQL changed); Production Worker scheduler calendar & holiday gate (`nextTwTradingDate`, `shouldRunScheduledTask`). |

## `955-tool`

| File | Stmts | Used After Cutover | Disposition | Callers / `origin/main` Evidence |
|---|---:|:---:|---|---|
| `tools/finlab_v4_remote_backfill.py` | 44 | Yes | `migrated_pg_native` | active_unchanged; PRODUCTION ACTIVE: copied into Dockerfile:87; imported and invoked by ml-service/modal_app.py:5675,5889,5922,6058 for daily FinLab capture/backfill/apply. |
| `scripts/backfill.ts` | 9 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 callers in worker/, ml-controller/, ml-service/, infra/gcp-scheduler-jobs.json, Dockerfile, or .github/workflows/. Docstring: 'StockVision 首次上線一鍵歷史回填腳本' targeting legacy single D1 DB via Cloudflare REST API. |
| `scripts/deploy_worker_with_provenance.mjs` | 8 | Yes | `migrated_pg_native` | active_unchanged; CI/CD ACTIVE: invoked on every Worker deploy by .github/workflows/deploy-cloudflare.yml:176 and tools/deploy_units.py:39. |
| `tools/finlab_paper_benchmark_backfill.py` | 8 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 callers across entire repo (git grep hits=0 in worker/src, ml-controller, ml-service, scripts, tools, .github, infra, Dockerfile). |
| `tools/finlab_rights_adjustment.py` | 8 | Yes | `local_sqlite_exempt` | active_unchanged; Production caller tools/finlab_v4_remote_backfill.py:1658 only imports capture_rights() (pure in-memory pandas). CLI docstring: 'local files only, no network, no D1'. replay() executes strictly in sqlite3.connect(':memory:'); d1_statements()/first_stored_statements() only emit local .sql text files. |
| `tools/opb_v3_offline_replay.py` | 6 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 callers across repo/cron/Cloud Run/CI; operator-run offline read-only study using wrangler d1 execute --remote. |
| `ml-controller/scripts/audit_l3_production_ic.py` | 4 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 callers across repo/cron/Cloud Run/CI (git grep hits=0). |
| `tools/s12_state_space_pit_validation.py` | 3 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 prod/cron/Cloud Run/CI callers; only referenced by historical offline study scripts tools/*s12*post_exit_validation*.py. |
| `ml-controller/scripts/audit_ev_lineage_parity.py` | 2 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 callers across repo/cron/Cloud Run/CI (self-reference only). |
| `tools/pymoo_l0_l4_dry_run_compare.py` | 2 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 callers across repo/cron/Cloud Run/CI (self-reference only). |
| `ml-service/scripts/optuna_barrier.py` | 2 | No | `tool_retire_candidate` | unchanged_legacy_duplicate; 0 callers: ml-controller/routers/optuna.py:63,414 adds ml-controller/optuna_scripts to sys.path and imports ml-controller/optuna_scripts/optuna_barrier.py (covered in batch 955-b3), NEVER ml-service/scripts/optuna_barrier.py. |
| `tools/d12_allocator_replay.py` | 2 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 prod/cron/Cloud Run/CI callers (self-reference only). |
| `tools/finlab_macro_context_snapshot.py` | 2 | Yes | `migrated_pg_native` | active_unchanged; PRODUCTION ACTIVE: copied into Dockerfile:88; imported and invoked by ml-service/modal_app.py:5674-5680 for FinLab macro context ingestion. |
| `tools/r13_allocator_archive_replay.py` | 2 | No | `tool_retire_candidate` | unchanged_manual_cli; 0 prod/cron/Cloud Run/CI callers; only imported by offline study tools/d12_allocator_replay.py. |
| `ml-controller/scripts/repair_training_price_gaps.py` | 1 | No | `tool_retire_candidate` | unchanged_offline_sql_emitter; 0 callers across repo/cron/Cloud Run/CI (git grep hits=0). Docstring: 'Build insert-only SQL from reviewed archived OHLCV; never executes a database write.' Zero D1/PG/network imports. |
| `tools/finlab_revenue_monthly_release.py` | 1 | Yes | `migrated_pg_native` | active_unchanged; PRODUCTION ACTIVE: imported and invoked by ml-service/modal_app.py:5917-5919 (monthly_release_asof lane). |
| `tools/plan_l4_canonical_session_repair.py` | 1 | No | `tool_retire_candidate` | unchanged_offline_sql_emitter; 0 callers across repo/cron/Cloud Run/CI (git grep hits=0). Docstring: 'Offline-only repair planner. Emits bounded SQL; it has no D1/network/apply path.' Zero D1/PG/network imports. |
| `ml-service/scripts/adaptive_meta_policy_replay.py` | 1 | No | `retired_deleted_on_main` | DELETED on origin/main in commit 38102f093 (PR #888, Card #830); 0 callers on origin/main; file removed by PR #888. |

## `955-D1only`

| File | Stmts | Used After Cutover | Disposition | Callers / `origin/main` Evidence |
|---|---:|:---:|---|---|
| `tools/d1/mk4_large_trader_prune.py` | 14 | No | `d1_only_retire_candidate` | unchanged_d1_only; 0 prod/cron/Cloud Run/CI callers (git grep hits=0 outside self/tests). Specifically built for Cloudflare D1 10GB database capacity pruning (MK-4 D1-CAP-V2). |
| `tools/d1/backfill_us_session_date.py` | 5 | No | `d1_only_retire_candidate` | unchanged_d1_only; 0 prod/cron/Cloud Run/CI callers (git grep hits=0 outside self/tests). One-time D1 market migration 0014 backfill (US-DATE-ALIGN). |
| `tools/d1/backfill_momentum_pool_definition.py` | 4 | No | `d1_only_retire_candidate` | unchanged_d1_only; 0 prod/cron/Cloud Run/CI callers (git grep hits=0 outside self/tests). One-time D1 market migration 0015 backfill (MOMENTUM-POOL-DEF). |
| `worker/src/lib/dataDomainShadowManifest.ts` | 1 | No | `d1_only_retire_candidate` | unchanged_d1_only; 0 cron/scheduled callers (infra/gcp-scheduler-jobs.json hits=0). Only SQL caller boundedDataDomainTableManifest(db: D1Database) is invoked exclusively by D1-to-D1 domain-split migration helpers dataDomainControlTableParity.ts (956-D1only) and dataDomainShadowBackfill.ts (956-D1only), reachable only via admin read/backfill endpoints. |

