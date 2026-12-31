# Direct D1 URL & REST Caller Audit (W1 -> Card #1027 Full Repo Re-Scan)

> Updated: 2026-12-28 (Card #1027) | Base: `gemini/card-1010-w3-tx-pack-b` (`b31e14068`)
> Scope: **Full-repo re-scan** across `ml-controller/`, `tools/`, `worker/`, `scripts/`, `ml-service/`, `freqtrade/`, `infra/`, and `ci/` for ANY code constructing Cloudflare D1 REST URLs (`/d1/database/`), using `RestD1Database`, or calling D1 REST directly outside shared routing adapters.
> Cutover target: `2027-01-09` (`core`, `market`, `ops`, `execution`, `paper`, `research` -> Cloud SQL PG; `learning` stays `dual_write_read_d1`).
> Result: **27 non-test files** found in repo-wide scan; **6 active post-`2027-01-11` direct-D1 writers/callers identified and ALL 6 migrated in Card #1027** -> **0 remaining active post-`2027-01-11` direct-D1 writers** bypassing `d1_client` / `databaseForDataDomain`!

---

## 1. Active Post-`2027-01-11` Direct-D1 Callers — ALL 6 Migrated in Card #1027

| # | File | Schedule / Trigger | Read / Write | Domain(s) & Tables | Runs After `2027-01-11`? | Status After Card #1027 |
|---|---|---|---|---|---|---|
| 1 | `tools/materialize_external_evidence_once.py` | **Scheduled** (`external-evidence`, Mon–Fri TW 23:15 ENABLED via `ml-controller/routers/external_evidence.py`; evening FinLab follow-up `ml-service/modal_app.py:_write_external_evidence_to_d1` POSTs to the same controller route) | **Read + Write** | `core` (R: `daily_recommendations`); `market` (R: `finlab_taxonomy_tags`, `theme_signals`, `stock_theme_features`, `source_quality_metrics`, `external_evidence_items`; **W**: `external_evidence_items`, `theme_signals`, `stock_theme_features`, `source_quality_metrics`) | **Yes** | **MIGRATED (Card #1027)**: replaced direct `urllib` D1 URL with `client_for_domain` -> `d1_client` following `db:routing:v1:market` & `core` via `external_evidence_routing_scope` (fail-closed on unreadable KV or PG disconnect, 0 D1 calls on PG). `upsert_external` wrapped in bounded `with_domain_transaction("market", [advisory_lock("market", "market:external_evidence_items:upsert", hash_fn="hashtext")])` matching `tools/finlab_v4_remote_backfill.py` byte-for-byte. |
| 2 | `ml-controller/services/cost_tracker.py` | **Scheduled / Continuous** (invoked on every LLM & Modal call across daily/weekly controller jobs) | **Write** | `ops` (**W**: `cost_events`, `compute_profile_events`) | **Yes** | **MIGRATED (Card #1027)**: removed `_ops_d1_url()` and direct `httpx`/`requests` D1 POSTs; all 3 write paths (`_record`, `_record_compute_profile_event`, `record_llm_call_sync`) now route through `client_for_domain(D1DataDomain.OPS).execute(..., max_attempts=1)` -> PG/D1 adapter (0 D1 calls on PG, no PG->D1 fallback). |
| 3 | `ml-controller/services/modal_app_inventory.py` | **Scheduled** (`hmm-maintenance`, 2x daily TW 14:00 & 20:00 ENABLED) | **Write** | `ops` (**W**: `system_logs`) | **Yes** | **MIGRATED (Card #1027)**: removed direct `/d1/database/.../query` `httpx.post`; `_write_system_log` now routes through `client_for_domain(D1DataDomain.OPS).execute(..., timeout=10.0, max_attempts=1)` preserving single-attempt semantics on D1 and PG routing (0 D1 calls on PG). |
| 4 | `ml-controller/services/backtest_service.py` | **Scheduled** (`weekly-backtest`, Sun TW 06:00 ENABLED) | **Read + Write** | `market`/`learning`/`core` (R via `_d1_query`); `research` (**W**: `backtest_results` via `routed_async_execute_bool` + `_d1_exec`) | **Yes** | **MIGRATED (Card #1027)**: removed `_d1_api()` and direct `client.post`; `_d1_query` and `_d1_exec` now delegate via `asyncio.to_thread(client_for_domain(domain).query/execute, ...)` and fail closed on `DomainRoutingConfigError`/`PgExecutionError`/`PgSqlMissingError`. |
| 5 | `ml-controller/services/monte_carlo_service.py` | **Scheduled** (`weekly-backtest` chain, Sun TW 06:00 ENABLED) | **Read + Write** | `paper` (R: `paper_daily_snapshots`); `research` (R/W: `backtest_results`, `monte_carlo_results`) | **Yes** | **MIGRATED (Card #1027)**: removed `_d1_api()` and direct `client.post`; `_d1_query` and `_d1_exec` delegate to `client_for_domain(domain).query/execute` and fail closed on routing/PG errors. |
| 6 | `ml-controller/services/pbo_service.py` | **Scheduled** (`weekly-backtest` chain, Sun TW 06:00 ENABLED) | **Read + Write** | `paper` (R: `paper_orders`); `research` (R/W: `backtest_results`, `pbo_results`, `pbo_attempt_receipts`) | **Yes** | **MIGRATED (Card #1027)**: removed `_d1_api()` and direct `client.post`; `_d1_query` and `_d1_exec` delegate to `client_for_domain(domain).query/execute` and fail closed on routing/PG errors. |

---

## 2. Routing-Aware Shared Transports & Scheduled Entrypoints (Already Routed / Read-Only)

| # | File | Schedule / Trigger | Read / Write | Domain(s) | Runs After `2027-01-11`? | Disposition |
|---|---|---|---|---|---|---|
| 7 | `ml-controller/services/d1_client.py` | Shared Python transport | Read + Write | All 7 domains | **Yes** (D1 path only for domains routed to `d1`, e.g., `learning`) | **Shared canonical entry point**: checks `resolve_pg_domain_if_routed` on every `query`/`execute`/`batch_execute`/`atomic_batch_execute`/`read_raw_batch` call; 0 D1 HTTP requests when routed to PG. |
| 8 | `worker/src/node-runner/cloudflareRestBindings.ts` | Shared Node-runner `D1Database` transport | Read + Write | All 7 domains | **Yes** (D1 fallback behind `runWithDbRouting`) | **Shared Node-runner D1 binding**: wrapped by `databaseForDataDomain` + `runWithDbRouting`; 0 D1 HTTP requests when domain is routed to PG. |
| 9 | `worker/src/node-runner/screenerJobMain.ts` | **Scheduled** (`evening-chain` screener) | Read + Write | `core`, `market`, `ops`, `learning` | **Yes** | **Already routed**: wraps entire run in `runWithDbRouting(baseEnv, 'job:node-screener', ...)`; PG domains use Hyperdrive/PG adapter with 0 D1 calls. |
| 10 | `worker/src/node-runner/s12StructureBatchJobMain.ts` | **Scheduled** (S12 structure batch) | Read + Write | `core`, `market`, `ops`, `learning` | **Yes** | **Already routed**: wraps entire run in `runWithDbRouting(baseBindings, 'job:node-s12-structure', ...)`; PG domains use PG adapter with 0 D1 calls. |
| 11 | `worker/src/node-runner/atomicPopulationJobMain.ts` | **Scheduled** (Atomic replay kernel) | **Read-only** | `ops` (enforced `SELECT`-only guard; non-SELECT throws `atomic_population_read_only`) | **Yes** (read-only) | **Read-only**: zero writes; `ops` cutover read switch tracked separately. |
| 12 | `tools/finlab_v4_remote_backfill.py` (`L442`) | **Scheduled** (`evening-chain` FinLab V4 backfill via Modal) | Read + Write | `market`, `ops`, `core` | **Yes** | **Already routed in prod**: Modal sends all queries/batches via `controller_d1_request` / `controller_d1_batch_execute` to `ml-controller/routers/finlab.py` (which uses `client_for_domain` + `with_domain_transaction` + PG locks). `L442` direct URL is only the unproxied legacy `domain=None` fallback (not hit when `FINLAB_CONTROLLER_D1_*_URL` or `MULTI_D1_ACTIVE_DOMAINS` is set). |
| 13 | `ml-service/app/d1_client.py` + `ml-service/app/serving_resolver.py` | **Scheduled** (Modal inference fallback if frozen manifest omitted) | **Read-only** | `learning` (`r33_roster_selection_v1`, `model_champion_pointers`, `model_artifact_registry`) | **Yes** (`learning` stays `dual_write_read_d1` on 1/9) | **Modal MUST NEVER connect directly to PG.** Primary path uses controller-injected frozen manifest (0 DB calls on Modal); gate `SERVING_REQUIRE_FROZEN_MANIFEST=1` and retire `ml-service/app/d1_client.py` before `learning` PG cutover. |

---

## 3. Migration / Parity / Static-Scanner Infrastructure (Excluded by Design)

| # | File | Schedule / Trigger | Read / Write | Domain(s) | Runs After `2027-01-11`? | Disposition |
|---|---|---|---|---|---|---|
| 14 | `ml-controller/pg_mirror/d1_reader.py` | Scheduled (`pg-mirror-parity-*`, currently PAUSED; Stage-1 `learning` dual-write parity) | **Read-only** | `learning` | Only until `learning` cutover | Intentionally reads Cloudflare D1 REST for Stage-1 D1-vs-PG parity comparison; retire after `learning` cutover. |
| 15 | `scripts/cloudsql/export_d1_domain.py` | Manual / One-off cutover export CLI | **Read-only** | All 7 domains | **No** | Cutover data-export tool; intentionally reads D1 REST. |
| 16 | `scripts/cloudsql/gap_reload_learning.py` | Manual / One-off Stage-1 gap-reload CLI | **Read-only** (D1 side; writes PG) | `ops`, `learning` | **No** | Stage-1 backfill/gap-reload tool; intentionally reads D1 REST. |
| 17 | `scripts/cloudsql/scan_domain_writers.py` | CI / Static ratchet scanner | None (AST/regex scanner) | N/A | CI only | Contains `/d1/database/` literal only to detect rogue direct-D1 writers. |
| 18 | `scripts/cloudsql/scan_learning_writers.py` | CI / Static ratchet scanner | None (AST/regex scanner) | N/A | CI only | Contains `RestD1Database` pattern only to verify Stage-1 learning writer coverage. |
| 19 | `worker/src/lib/learningMirrorRecorder.ts` | Shared mirror recorder | None (comments only) | N/A | N/A | Mentions `RestD1Database` in comments only; does not construct D1 URLs. |

---

## 4. Manual / One-Off / Retired CLI Scripts (Will NOT Run After `2027-01-11`)

| # | File | Schedule / Trigger | Read / Write | Domain(s) | Runs After `2027-01-11`? | Disposition |
|---|---|---|---|---|---|---|
| 20 | `scripts/backfill.ts` | Manual / One-off (initial launch) | Read + Write | Legacy monolithic `CLOUDFLARE_D1_DATABASE_ID` | **No** | Superseded by FinLab V4 domain backfill; retire post-cutover. |
| 21 | `tools/finlab_paper_benchmark_backfill.py` | Manual / One-off (0 prod/cron/CI callers) | Read + Write | Legacy `CF_D1_DB_ID` (`stocks`, `stock_prices`) | **No** | `tool_retire_candidate` (`p2_market_core_item_b_dispositions.md`). |
| 22 | `tools/audit_strategy_health_pymoo.py` | Manual / One-off (local wrangler oauth token) | **Read-only** | `learning` | **No** | Offline manual Pareto health audit; never scheduled. |
| 23 | `tools/s12_state_space_pit_validation.py` | Manual / One-off (0 prod/cron callers) | **Read-only** | `learning`, `core`, `market` | **No** | Offline historical research validation; `tool_retire_candidate`. |
| 24 | `worker/scripts/dryrun-strategy-neutral-relabel.ts` | Manual / One-off (`npx tsx` CLI) | **Read-only** | `learning`, `ops`, `market` | **No** | Manual dry-run script; never scheduled. |
| 25 | `freqtrade/scripts/export_d1.py` | Manual / One-off legacy Freqtrade CLI | **Read-only** | Legacy `CF_D1_DB_ID` | **No** | Legacy Freqtrade export; superseded by `backtest_service.py`. |
| 26 | `freqtrade/scripts/import_results.py` | Manual / One-off legacy Freqtrade CLI | **Write** | Legacy `CF_D1_DB_ID` (`backtest_results`) | **No** | Legacy Freqtrade import (0 prod/cron/CI callers); retired. |
| 27 | `freqtrade/scripts/validate_vs_paper.py` | Manual / One-off legacy Freqtrade CLI | **Read-only** | Legacy `CF_D1_DB_ID` (`paper_orders`, `paper_daily_snapshots`) | **No** | Legacy Freqtrade validator; never scheduled. |

> Note: Non-D1 Cloudflare API callers (`ml-controller/services/kv_client.py`, `ml-controller/services/llm_debate_client.py`, `ci/repin_snapshot.py`, `tools/r33_cutover_switch.py`, `scripts/cloudsql/pg_mirror_activate.py`, `scripts/sync_cloudflare_worker_schedules.ps1`, `tools/activate_l4_policy.py`, `tools/deploy_controller_modal_release.py`, `tools/release/*`, `tools/run_s12_*`, `tools/seed_strategy_governance_kv.py`) target Cloudflare KV, R2, Workers AI, or Workers Schedules — **not D1**.
> Note: `ml-controller/services/obsidian_writer.py` already migrated in W1 (dead `D1_API` removed; all queries flow through `client_for_domain`).

## 4b. D1 callers the `/d1/database/` URL scan cannot see

| File | Trigger | Read / Write | Runs after `2027-01-11`? | Disposition |
|---|---|---|---|---|
| `ml-controller/pg_mirror/apply.py` `_ops_d1_post`; `worker/src/lib/learningMirrorRecorder.ts`, `learningMirrorNodeSpool.ts` (`OPS_DB`) | Every `learning` dual-write | **Write** (`ops` mirror queue) | **Yes, until `learning` stops dual-writing** | By design (SPEC 8.1 #6): the queue stays in D1 and never follows `db:routing:v1:ops`. |
| `scripts/d1/migrations.py` | `status`: every Cloudflare deploy; `apply`: manual | Read; **write** (schema) | **Yes** | wrangler CLI, D1 only. |
| `scripts/deploy_worker_with_provenance.mjs`, `scripts/deploy_monitoring_worker_with_provenance.mjs` | Every Worker deploy | Read-only (schema gates) | **Yes** | Checks the D1 schema even for a domain already on PG. |
| `tools/d1/*` | Manual | Read + write | **No** | Must not run on a domain already on PG: they would write the stale D1. |

## 4c. Modal (`ml-service/`) Direct-D1 Audit (Card #1027 SA #3)

Exhaustive AST + regex scan across every non-test file under `ml-service/` and every `tools.*` / `services.*` module imported by Modal (`ml-service/modal_app.py`, `ml-service/app/`, `ml-service/scripts/`):

| # | File (Modal / Imported Module) | Domain(s) & Table(s) | Read / Write | Schedule / Trigger | Post-`2027-01-09` Cutover Handling |
|---|---|---|---|---|---|
| 1 | `ml-service/modal_app.py:5690` (`_write_external_evidence_to_d1`) -> `tools/materialize_external_evidence_once.py` | `market` (**W**: `external_evidence_items`, `theme_signals`, `stock_theme_features`, `source_quality_metrics`); `core` (R: `daily_recommendations`) | **Read + Write** | Evening `finlab-v4-backfill` (Mon–Fri TW 18:10, ENABLED) | **FIXED (PR #1006 r2)**: POSTs to controller `POST /external-evidence/materialize` (single writer behind `db:routing:v1:*` + PG lock). Failure marks `finlab-v4-backfill` `status="error"` + forwards `error` for Worker operator alerting (SA #2). Modal deploys in `12/31` train. |
| 2 | `ml-service/modal_app.py:5666` (`_write_finlab_macro_context_to_d1`) -> `tools/finlab_macro_context_snapshot.py` | `market` (**W**: `canonical_regime_context_daily`, `source_quality_metrics`) | **Write** | Evening `finlab-v4-backfill` (Mon–Fri TW 18:10, ENABLED) | **Already proxied via controller**: calls `finlab_v4_remote_backfill.d1_batch_execute(..., domain=market)` -> POSTs to controller `POST /finlab/backfill/d1/batch` (`FINLAB_CONTROLLER_D1_BATCH_URL` always injected by `routers/finlab.py`). Failure already marks `status="error"` + alerts. |
| 3 | `ml-service/modal_app.py:5772` (`finlab_v4_backfill`) -> `tools/finlab_v4_remote_backfill.py` (+ `tools/finlab_revenue_monthly_release.py` read-only gate) | `market` (**W**: `canonical_*`, `finlab_taxonomy_tags`, `external_evidence_items`, `source_quality_metrics`, `stock_prices.adj_close`); `core` (**W**: `stocks`); `ops` (**W**: `finlab_backfill_runs`, `source_diff_report`, `gap_fill_candidates`, `source_key_attempts`, `source_key_report`, `system_logs`, `canonical_adjusted_rebase_repairs_v1`) | **Read + Write** | Evening `finlab-v4-backfill` (Mon–Fri TW 18:10), weekly `finlab-taxonomy-refresh` (Sun), monthly revenue release | **Already proxied via controller**: `modal_app.py:5806-5814` injects `FINLAB_CONTROLLER_D1_QUERY_URL`, `FINLAB_CONTROLLER_D1_BATCH_URL`, `FINLAB_CONTROLLER_TOKEN`, so all queries/batches hit `ml-controller/routers/finlab.py` (which enforces `db:routing:v1:*` + PG locks). `tools/finlab_v4_remote_backfill.py:442` direct URL is unproxied local CLI fallback only. |
| 4 | `ml-service/app/d1_client.py` + `ml-service/app/serving_resolver.py:1150` | `learning` (`r33_roster_selection_v1`, `model_champion_pointers`, `model_artifact_registry`) | **Read-only** (0 writes) | Modal inference fallback if controller-injected frozen manifest is absent | **Safe for `1/9` cutover**: read-only on `learning` (`learning` stays `dual_write_read_d1` on `1/9`); prod uses controller-injected frozen manifest (0 DB calls on Modal). Gate `SERVING_REQUIRE_FROZEN_MANIFEST=1` and retire `ml-service/app/d1_client.py` before `learning` PG cutover. |
| 5 | `ml-service/scripts/adaptive_meta_policy_replay.py`, `optuna_barrier.py`, `optuna_signal.py`, `optuna_sltp.py` | `predictions`, `stock_prices`, `stocks`, `paper_orders` | **Read-only** (0 writes) | **None** (manual offline CLI scripts, never called by Modal `@app.function` or cron) | Offline research CLIs only; not scheduled; do not point at stale D1 after cutover. |

> **Modal SA #3 Gate Verdict**: **0 remaining scheduled Modal direct-D1 writers.** All 3 active Modal write flows (`finlab_v4_backfill`, `_write_finlab_macro_context_to_d1`, `_write_external_evidence_to_d1`) route 100% through `ml-controller` HTTP endpoints (`12/31` deploy train). No Modal writer blocks the `2027-01-09` cutover.

---

## 5. `weekly-cleanup` (Sunday TW 04:00, ENABLED) — Complete Write & PG Lock Audit (Card #1027)

Call chain: `infra/gcp-scheduler-jobs.json:108` (`0 20 * * 6` UTC = Sun TW 04:00, ENABLED) -> `adminTriggerRoutes.ts` -> `durableSchedulerTask.ts:349` (`runWithMaintenanceLease` -> `runWeeklyCleanupClosure`) -> `runWeeklyCleanup` + `runWeeklyModelRegistryCheck` (read-only) + `runWeeklyLocalMaintenance` (`fetchWeeklyShareholding`, `runWeeklyICAudit`, `runWeeklyDriftCheck` [KV], `syncTimeverse`, `backupD1Snapshot` [KV]) + `refreshPaperKellyCalibration`.

| # | Handler / Function | Domain | Table(s) Written / Deleted | Operation | PG Transaction & Lock Status (Card #1027) |
|---|---|---|---|---|---|
| 1 | `durableSchedulerTask.ts:388` `updateSchedulerExecutionTicket` | `ops` | `scheduler_execution_tickets_v1` | UPDATE | **Wired (W3 #989)**: `withDomainTransaction` + `ops:scheduler_ticket:<ticket_id>` |
| 2 | `durableSchedulerTask.ts:348` `runWithMaintenanceLease` | `ops` | `maintenance_task_leases` | INSERT / UPDATE | **Wired (W3 #989)**: `withDomainTransaction` + `ops:maintenance_lease:<leaseGroup>` |
| 3 | `durableSchedulerTask.ts:155,212,240` recovery fence | `ops` | `scheduler_locks` | INSERT ON CONFLICT / DELETE | `single_row` atomic PK(`lock_key`) CAS/DELETE |
| 4 | `localMaintenance.ts:320` `runWeeklyCleanup` (`alert_notifications_ephemeral`) | `core` | `alert_notifications` | DELETE (`created_at < -1 year`) | **WIRED (Card #1027)**: `withDomainTransaction` + `core:alert_notifications:weekly_cleanup` (`5s` lock_timeout) |
| 5 | `localMaintenance.ts:325` `runWeeklyCleanup` (`intraday_minute_bar_continuity_90d`) | `market` | `intraday_minute_bars` | DELETE (`trade_date < -90 days`) | **WIRED (Card #1027)**: `withDomainTransaction` + `market:intraday_minute_bars:weekly_cleanup` (`5s` lock_timeout) |
| 6 | `localMaintenance.ts:209,333` `runOpsTicketTerminal45dCleanup` | `ops` | `scheduler_execution_tickets_v1` | Bounded 250-row subquery DELETE (`O4_TICKET_TERMINAL_45D_SQL`) | **WIRED (Card #1027)**: per-batch `withDomainTransaction` + `ops:scheduler_execution_tickets_cleanup` (`ops:localMaintenance:051`, `5s` lock_timeout) |
| 7 | `localMaintenance.ts:341` `runWeeklyCleanup` (`scheduler_execution_ticket_terminal_400d`) | `ops` | `scheduler_execution_tickets_v1` | DELETE (`expires_at < CURRENT_TIMESTAMP`) | **WIRED (Card #1027)**: `withDomainTransaction` + shared `ops:scheduler_execution_tickets_cleanup` (`ops:localMaintenance:051`, `5s` lock_timeout) |
| 8 | `localMaintenance.ts:233,353` `runOpsNoopRetentionCleanup` | `ops` | `data_retention_run_items`, `data_retention_runs` | Bounded 250-row SELECT-then-DELETE batch | **WIRED (Card #1027)**: per-batch SELECT+DELETE in ONE `withDomainTransaction` + `ops:data_retention_noop_cleanup` (`ops:localMaintenance:050`, `5s` lock_timeout) |
| 9 | `controllerResearchWorkflows.ts:1751` `runWeeklyModelRegistryCheck` | `learning` | *(None — GET promotion queue + POST weekly_eval `apply=false, confirm=false` dry-run)* | Read-only | N/A (read-only) |
| 10 | `localMaintenance.ts:424` `fetchWeeklyShareholding` | `market` | `shareholding` | `INSERT ... ON CONFLICT(stock_id, date) DO UPDATE` (50-row chunks) | `single_row` UNIQUE(`stock_id, date`) upsert; inspects no other rows |
| 11 | `localMaintenance.ts:70` `runWeeklyICAudit` | `market` | `factor_scores` | `INSERT OR REPLACE` (`feature`) | `single_row` PK(`feature`) upsert; Card #1027 prevents swallowing `PgD1AdapterError`/`PgSqlMissingError` |
| 12 | `timeverse.ts:143` `syncTimeverse` | `market` | `stock_profiles` | `INSERT ... ON CONFLICT(symbol) DO UPDATE` | `single_row` PK(`symbol`) upsert; Card #1027 prevents swallowing `PgD1AdapterError`/`PgSqlMissingError` |
| 13 | `paperKellyCalibration.ts:368` `refreshPaperKellyCalibration` | `paper` | `paper_kelly_calibration_runs_v1`, `paper_kelly_calibration_artifacts_v1`, `paper_kelly_calibration_head_v1` | Multi-table batch upsert + readback verification | **WIRED (Card #1027)**: `withDomainTransaction` wrapping `db.batch` + readback under `paper:kelly_calibration:refresh` (`5s` lock_timeout) |
