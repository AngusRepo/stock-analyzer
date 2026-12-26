# Card #955 Batch `955-b2` (P2 `market+core` Phase 1 Batch 2) Timing Log & Parity Summary

- **Card**: `AngusRepo/stockvision-board#955` (Phase 1 — Additive PG SQL constants alongside untouched D1 SQL, NOT wired into live execution)
- **Base Branch**: `origin/gemini/card-953-p0-pg-native-cutover` (`0c7d6df4f`, PR #895 r6)
- **Measurement Date**: 2026-12-26 (verified live on local SQLite + PostgreSQL 16.16 `LC_COLLATE='C'` with Card #962 `sv_compat` precision migration)
- **Release Classification**: **`identity=reuse`** (`tools/release/release.py classify --live origin/gemini/card-953-p0-pg-native-cutover`)

## 1. Scope & `identity=reuse` Pre-Screen

| Status | Count | Details |
|---|---:|---|
| **Included (`identity=reuse`)** | **19 files** | 7 Controller Python files (`regime.py`, `backtest_service.py`, `l4_alpha_ev_artifact_builder.py`, `obsidian_position_valuation.py`, `paper_order_ab_service.py`, `r33_readiness.py`, `rfs_liquidity.py`) + 12 Worker TypeScript files (`canonicalSessionIntegrity.ts`, `chipInstitutionalReconcile.ts`, `historicalLearningLineageGuard.ts`, `newsBuzz.ts`, `paperEtfBenchmarks.ts`, `paperOrRangeAudit.ts`, `recommendationEvidenceLinks.ts`, `sectorCorrelation.ts`, `sectorCorrelationSource.ts`, `dataSources.ts`, `auth.ts`, `other.ts`) |
| **Excluded (`identity=new-grant` → deferred to `955-ng`)** | **4 files** (12 stmts / 1 write) | `ml-controller/services/forward_net_return.py` (2), `ml-controller/services/l4_risk_history.py` (1), `ml-controller/services/screener_seed_domain_shadow.py` (3), `ml-controller/services/sector_flow_pit_history.py` (6, 1 write) — `release.py classify` proved editing these 4 files alters `allocator_source_identity` and `l3_inference_source_identity` (causing Controller CD fail-closed `identity=new-grant`). Cleanly reverted and deferred to `955-ng`, matching approved Batch 1 precedent (`EXCLUDED_NEW_GRANT_FILES`). |

## 2. Complete Inventory Accounting (153/153 `statement_key`s across 19 `identity=reuse` files)

| Category | Count | Notes |
|---|---:|---|
| **Verified & SHA-256 locked (`p2_market_core_b2_parity_sha_lock.json`)** | **146 inventory keys → 162 concrete pairs** | 100% of verifiable pending reads (127) and writes (19), expanded across dynamic/branching templates (`dataSources.ts` ×5 tables, `other.ts` `chat_sessions`/`system_logs`/`daily_recommendations`/`sector_flow`/`sector_flow_stocks` branches). |
| **Already verified in P0 (PR #895)** | **1 inventory key** | `research:write:5b04eac93a890d4a` (`ml-controller/services/backtest_service.py` `upsert_result`). |
| **`DESIGN_CHANGE_REQUIRED_STATEMENTS` (NOT counted as parity-verified)** | **6 inventory keys** | 1 SQLite-only `dbstat` legacy DB size probe (`system_meta:read:4227f94d242638c1`) + 5 dead pre-canonical fallback probes in `other.ts` (`market_index_daily`, `finlab_tw_stock_market_ind`, `finlab_futures_price`, `futures_price` ×2) whose legacy tables do not exist in `worker/domain-schemas/market.sql` or Cloud SQL PG16 (primary canonical queries on `canonical_market_index_daily` and `canonical_futures_daily` are migrated & live-verified). |
| **Total Accounted** | **153 / 153 (100%, 0 missing, 0 overlap)** | Enforced offline in `scripts/cloudsql/tests/test_p2_market_core_b2_coverage_offline.py`. |

## 3. SPEC Concurrency Locks (`scripts/cloudsql/sql_write_locks.json`) & 2-Connection Race Proofs

All 20 writes across the 19 `identity=reuse` files (19 Batch 2 writes + 1 P0 write) have non-blank `lock` and `lock_rationale` (verified offline by `test_f6_declared_write_locks_exist_in_production_code` & `test_spec_concurrency_rule_5_zero_blank_locks_on_batch2_writes`):

| File | Writes Covered | PG Standalone 1st-Statement Lock | 2-Conn Race Proof (Both Orderings + Mutation RED) |
|---|---:|---|---|
| `worker/src/lib/sectorCorrelation.ts` | 2 (`DELETE` + `INSERT` `sector_leaders`) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('market:sector_leaders:' \|\| $1::text, 0))` | `test_04_concurrency_race_sector_leaders_both_orderings_and_mutation`: PASS (A→B & B→A clean single winner; unlocked mutation hits `UniqueViolation` RED). |
| `worker/src/routes/other.ts` | 1 (`INSERT INTO alert_rules` after `COUNT(*) < 20` check) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' \|\| $1::text, 0))` | `test_05_concurrency_race_alert_rules_quota_both_orderings_and_mutation`: PASS (same-user A→B & B→A cap at 20; cross-user non-blocking; unlocked mutation overflows to 21 RED). |
| `worker/src/routes/auth.ts` | 2 (`UPDATE users SET approval_status=? WHERE id=?`) | `SET LOCAL lock_timeout = '5s'` + `SELECT id, email, name, approval_status FROM core.users WHERE id = $1 FOR UPDATE` | `test_06_concurrency_race_auth_approval_both_orderings_and_mutation`: PASS (approve→reject & reject→approve yield single transition; cross-user non-blocking; unlocked mutation double-transitions RED). |
| Remaining Batch 2 writes | 14 | `single_row` (explicit PK/UNIQUE/FK/append-only rationale in `sql_write_locks.json`) | Full-row all-column parity verified (`ON CONFLICT` new/update/DO NOTHING branches tested). |

## 4. Key PG16 Rewrite Notes Caught & Verified Live

1. **Mixed-case column aliases (`other.ts`)**: Quoted PG aliases (`macd_hist AS "macdHist"`, `plus_di14 AS "plusDi14"`, etc.) prevent PostgreSQL lowercase identifier folding from breaking JS consumers.
2. **Strict numeric/Decimal parity**: Explicit `::bigint`, `::double precision`, and `ROUND((expr)::numeric, N)::double precision` across all `SUM()`/`AVG()`/`COUNT()`/`ROUND()` projections (zero `Decimal` leaks). Note: SQLite dynamic typing returns `int(0)` for `COALESCE(NULL_REAL, 0)` / empty `SUM(CASE ... ELSE 0 END)`, while PG returns `double precision` (`0.0`); both deserialize identically as IEEE-754 `number` `0` in Worker TypeScript/JSON.
3. **Nullable `ORDER BY` parity**: Explicit `NULLS LAST` (`DESC`) / `NULLS FIRST` (`ASC`) on nullable sort columns (`source_quality_metrics.latest_materialization`, `predictions.prediction_date`, `external_evidence_items.*`, `news.published_at`, `trade_performance.profit_factor`, `sector_flow.total_net`, `daily_recommendations.sector`).
4. **Zero bare SQLite `rowid` leakage**: Replaced SQLite `rowid` references in `dataSources.ts` (`finlab_backfill_runs`) and `other.ts` (`strategy_label_matrix_v4`) with PG's explicit A10 `legacy_rowid` column; replaced `sqlite_master` existence probe in `other.ts` with `pg_catalog.pg_tables`.
5. **SQLite JSON & boolean quirks**: `sv_compat.json_valid(col)` returns PG `boolean`; `sv_compat.json_extract` returns PG `text` (`'0'`/`'false'`/`'1'`/`'true'`), matched cleanly via `IN ('0', 'false')` / `IN ('1', 'true')`; `json_group_array` mapped to `COALESCE(json_agg(symbol)::text, '[]')`; `json_each(?)` mapped to `jsonb_array_elements_text($k::jsonb)`.
