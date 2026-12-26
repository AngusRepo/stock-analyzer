# Card #955 Batch `955-b3` (`P2 market+core` Phase 1 Batch 3) — Parity, Concurrency & Timing Log

- **Card**: `AngusRepo/stockvision-board#955` (P2 `market` + `core` Phase 1 — additive PG-native SQL constants/builders alongside untouched D1 SQL; NOT wired into live execution)
- **Batch**: `955-b3` (`output/cloudsql-pg-native-cutover-20261225/batches.json`)
- **Base branch**: `origin/gemini/card-953-p0-pg-native-cutover` (`f42969f8d`)
- **Release identity**: **`identity=reuse`** (verified via `tools/release/release.py classify --live origin/gemini/card-953-p0-pg-native-cutover`)

## 1. Scope & `identity=reuse` Pre-Screen

Out of 25 files listed in `batches["955-b3"]`, **2 files** belong to `l3_inference_source_identity` in `ml-controller/services/strategy_nav_source_release.json` and would trigger `identity=new-grant`. Per the P2 batch split discipline (matching `955-b2`), those 2 files are untouched and cleanly deferred to `955-ng`:

| Excluded File (Deferred to `955-ng`) | Stmts | Writes | Identity Trigger |
|---|---:|---:|---|
| `ml-controller/services/pipeline_persona_context.py` | 2 | 0 | `strategy_nav_source_release.json` (`l3_inference_source_identity`) |
| `ml-controller/services/r33_serving_inputs.py` | 2 | 1 | `strategy_nav_source_release.json` (`l3_inference_source_identity`) |

**Included in `955-b3`**: **23 `identity=reuse` files** (8 Python + 15 TypeScript), zero edits or deletions to any existing D1 SQL.

## 2. 100% Inventory Accounting (`scripts/cloudsql/all_sql_inventory.json`)

| Category | Inventory `statement_key`s | Expanded Live Parity Pairs | Notes |
|---|---:|---:|---|
| Verifiable pending (`955-b3`) | **155** | **206** | 100% extracted directly from production files via `p2_market_core_b3_sql_catalog.py` (ZERO copy-pasted SQL) |
| Already P0-verified (`dashboardReadRoutes.ts` `research.*`) | **4** | — | Tracked in `ALREADY_VERIFIED_P0_STATEMENTS` |
| Design-change required (non-1:1 PG) | **3** | — | Tracked in `DESIGN_CHANGE_REQUIRED_STATEMENTS` (details below) |
| **Total across 23 included files** | **162 / 162 (100%)** | **206 / 206 (100%)** | Missing = 0, Extra = 0, Overlap = 0 |

### `DESIGN_CHANGE_REQUIRED_STATEMENTS` (3 statements, NOT counted as parity-verified)
1. `multi_domain:write:ee7ea6e0343c5085` (`worker/src/lib/auditJsonArchive.ts::scrubArchivedRows` — `UPDATE sqlite_sequence ...`): SQLite-only B-tree compaction (`rewrite_move_seq`). PG16 has no `sqlite_sequence`; MVCC reclaims space via `VACUUM` without rewriting PK `id`. `buildAuditJsonCompareAndSwapPgSql` explicitly throws `audit_json_pg_rewrite_move_seq_unsupported_use_in_place_cas` if `moveAutoincrementSeqOffset` is passed.
2. `multi_domain:read:5e7791e7b49c205e` (`worker/src/lib/auditJsonArchive.ts::scrubArchivedRows` — `SELECT (SELECT seq FROM sqlite_sequence ...)`): paired SQLite-only `sqlite_sequence` probe.
3. `market:write:cd033869041870eb` (`worker/src/lib/localMaintenance.ts::runWeeklyICAudit` — `INSERT OR REPLACE INTO factor_scores (feature, ic_mean, ...)`): dead legacy schema-mismatched write (`worker/domain-schemas/market.sql` defines `factor_scores(id, stock_id, date, momentum1m, ...)`, not `(feature, ic_mean, ...)`; fails silently via `.catch(() => {})` in D1 and cannot run on PG16).

## 3. Concurrency Locks (`scripts/cloudsql/sql_write_locks.json`) & 2-Connection Race Proofs

All **31 writes** across the 23 `identity=reuse` files have non-blank `lock` and `lock_rationale` (verified offline by `test_f6_declared_write_locks_exist_in_production_code` and `test_spec_concurrency_rule_5_zero_blank_locks_on_batch3_writes`):

| File | Writes Covered | PG Lock Strategy (1st Statement + Standalone Row Lock) | 2-Conn Race Proof (Both Orderings + Mutation RED) |
|---|---:|---|---|
| `worker/src/lib/auditJsonArchive.ts` | 1 (`UPDATE` CAS across 6 tables) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('audit_json_archive:' \|\| $1::text, 0))` + `buildAuditJsonCompareAndSwapRowLockPgSql` (`ORDER BY <pk> ASC FOR UPDATE`) | `test_09_concurrency_race_audit_json_cas_both_orderings_and_mutation`: PASS (A→B & B→A clean single CAS; unlocked concurrent `ref_v2_move` hits `UniqueViolation` RED). |
| `worker/src/lib/localMaintenance.ts` | 4 (`O4_TICKET_TERMINAL_45D/400D`, `O4_NOOP_ITEM/RUN_DELETE`) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('ops:scheduler_execution_tickets_cleanup', 0))` + `ORDER BY legacy_rowid ASC FOR UPDATE`; `pg_advisory_xact_lock(hashtextextended('ops:data_retention_noop_cleanup', 0))` + `FOR UPDATE` + `FOR SHARE` guard on `data_retention_run_items` | `test_10_concurrency_race_local_maint_tickets_and_noop_both_orderings_and_mutation`: PASS (cleanup vs status transition both orderings; noop run delete vs child update both orderings; unlocked delete hits `ForeignKeyViolation` RED). |
| `worker/src/lib/localMaintenance.ts` | 2 (`CHECK_ALERTS_DEACTIVATE` + `INSERT alert_notifications`) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' \|\| $1::text, 0))` (100% symmetric with `other.ts` in `955-b2`) + `CHECK_ALERTS_RULE_ROW_LOCK_PG_SQL` (`ORDER BY id ASC FOR UPDATE`) + `RETURNING id` | `test_11_concurrency_race_alert_rules_trigger_both_orderings_and_returning_id_mutation`: PASS (A→B & B→A emit single notification; cross-user non-blocking; unlocked double-notifies RED; stripped `RETURNING id` raises `ProgrammingError` RED). |
| `worker/src/lib/marketScreener.ts` | 5 (`PRUNE_SCREENER_SEED_*`, `SCREENER_WATCHLIST_*`) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' \|\| $1::text, 0))` + `ORDER BY id ASC FOR UPDATE`; `pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))` + `ORDER BY id ASC FOR UPDATE` | `test_12_concurrency_race_screener_prune_and_watchlist_both_orderings_and_mutation`: PASS (prune A→B & B→A; watchlist rotation rot1→rot2 & rot2→rot1 atomic; unlocked produces 3-symbol hybrid watchlist RED). |
| Remaining writes | 19 | `single_row` (explicit PK/UNIQUE/append-only/read-misclassified rationale in `sql_write_locks.json`) | Full-row all-column parity verified live on PG16. |

> **Note on `market:write:e20a27488ee2b721`**: `worker/src/lib/marketScreener.ts:2040` (`-- Daily sector evidence... SELECT ...`) is a pure read `SELECT` that `inventory_all_sql.py` classifies with `verb='--'` / `direction='write'` because it starts with a leading SQL comment. We keep `inventory_all_sql.py` untouched, register `single_row` with explicit read-only rationale in `sql_write_locks.json`, and verify it as a read in our catalog (`market.screener.strategy_raw_sector_flow_2`).

## 4. Key PG16 Rewrite Notes Caught & Verified Live

1. **Deterministic `ORDER BY` tie-breakers (Rule #3)**: Added explicit deterministic PK / `legacy_rowid` tie-breakers on every `LIMIT` / `ROW_NUMBER` / multi-row ordered query (`optuna_barrier`, `auditJsonArchive` `screener_funnel_runs` subquery, `localMaintenance` `O4_TICKET_TERMINAL_45D` & `O4_NOOP_ITEMS` & `O4_NOOP_RUNS`, `marketScreener` `previous_canonical_l15_slate`/`redundancy_matrix_run`/`top_taxonomy_tags`/`raw_fundamentals`, `pitFactorFlowMap`, `dataReadiness` `gdelt_latest_date`/`gdelt_quality`, `dashboardReadRoutes` `paper_preview_events`/`sector_flow_by_sector`/`decision_logs_by_date`). Verified invariant under `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off` after heap `ctid` movement via `UPDATE` + mutation RED proof in `test_08`.
2. **Real production injected fragment + fail-closed guard (Rule #5)**: `buildMatureStrategyOofReturnsPgSql` consumes the real `buildStrategyFormalMatureCompatibilitySql('mr')` fragment via `convertFormalMatureCompatibilityToPg` (NEVER fake `1=1`), converts SQLite `CROSS JOIN ... ON` -> `INNER JOIN ... ON` and `json_each(?)` -> `jsonb_each_text($4::text::jsonb)`, and throws `mature_strategy_oof_pg_compatibility_fragment_invalid` if empty/missing or containing `?`.
3. **Strict numeric/type parity & mixed-case aliases**: `market.chip_data.foreign_net` (`BIGINT`) casts `SUM(foreign_net)::bigint` (`screenerOverlayReads.ts`) so PG does not widen to `NUMERIC`/`Decimal`; `localMaintenance.ts` `IC_AUDIT_INDICATORS_PG_SQL` double-quotes camelCase aliases (`"macdHist"`, `"plusDi14"`, etc.); `dataset_snapshot_exporter.py` projects all 77 D1 columns of `canonical_fundamental_features` explicitly instead of `SELECT *` (excluding PG A10 `legacy_rowid`).
4. **SQLite JSON / `julianday` / `LIKE` / `ROUND` semantics (Rules #7–#9)**:
   - `julianday(x, '-N days')` -> `sv_compat.julianday($k) - N` (`newsThemeRiskOverlay.ts`, `screenerOverlayReads.ts`).
   - Case-insensitive `LIKE` / `NOT LIKE` -> `ILIKE` / `NOT ILIKE` (`auditJsonArchive.ts`, `newsThemeRiskOverlay.ts`).
   - Single JSON parse via `sv_compat.json_type` / `sv_compat.json_extract` (zero duplicate JSON parse on the same column; enforced offline by `test_all_206_pairs_pass_offline_structural_and_semantic_guards`).
   - `COALESCE(to_json(col)::text, 'null')` matches SQLite `json_quote(NULL) = 'null'` (4 bytes) in `auditJsonArchive.ts` byte-budget window.
   - Zero SQL `ROUND(...)` calls exist in any of the 23 files.
   - Zero `json_patch`, `PRAGMA`, or runtime DDL statements exist in any of the 23 files.
   - Note on `ref_v2_move`: `auditJsonArchive.ts` `ref_v2_move` updates `legacy_rowid = MAX(legacy_rowid) + 1 + ord`; in Phase 2 live cutover, any PG caller that ever invokes `ref_v2_move` must advance `pg_get_serial_sequence('learning.strategy_decision_log', 'legacy_rowid')` (or prefer standard in-place CAS + PG `VACUUM` since `ref_v2_move` exists purely for SQLite B-tree compaction).

## 5. Live Verification Timing & SHA-256 Lockfile Summary

- **Live PG16 parity + Seq Scan tie-breakers + 2-conn concurrency races + mutation RED** (`test_p2_market_core_b3_parity_live.py` on isolated PG16 `LC_COLLATE='C'` port `55473`): **13/13 PASSED in ~8.0s** (all 206/206 catalog pairs verified row-by-row & column-by-column).
- **SHA-256 lockfile**: `scripts/cloudsql/p2_market_core_b3_parity_sha_lock.json` locks all 206/206 `(d1_sql, pg_sql)` pairs (verified clean on re-run + drift mutation RED).
- **Offline coverage & guardrails** (`test_p2_market_core_b3_coverage_offline.py` + `test_p0_pilot_coverage_offline.py`): all tests PASS without PostgreSQL.
