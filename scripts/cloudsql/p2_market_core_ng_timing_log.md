# Card #955 Batch `955-ng` (`market+core` Phase 1 `new-grant` Batch) — Execution & Parity Timing Log

- **Branch**: `gemini/card-955-p2-market-core-ng` (base: `gemini/card-953-p0-pg-native-cutover`)
- **Scope**: 29 files total (25 manifest files in `batches.json["955-ng"]` + 4 `new-grant` files cleanly deferred from `955-b3` PR #936 and `955-b4` PR #945: `pipeline_persona_context.py`, `r33_serving_inputs.py`, `pit_sector_alpha.py`, `recommendation_service.py`).
- **Inventory Accounting**: **178/178** statements accounted (167 verifiable D1/PG statements across 28 D1-connected files expanded to **186** live parity pairs + 11 explicitly tracked `exempt_non_d1_local_sqlite` statements: 10 in `native_paper_state.py` + 1 in `native_paper_bootstrap.py`; missing=0, extra=0, overlap=0).
- **Zero D1 SQL Edits**: 28 D1-connected files purely additive (`0 deletions(-)` across all 29 production files); `native_paper_state.py` untouched.

## 1. Cross-Batch Lock Alignment & 2-Connection Concurrency Proofs (All 8 Non-`single_row` Families)

All 37 D1 write statements across the 28 D1-connected files have explicit `lock` + `lock_rationale` entries in `scripts/cloudsql/sql_write_locks.json` (0 blank). Every non-`single_row` lock sets `SET LOCAL lock_timeout = '5s'` and is verified live on PG16 in **BOTH orderings (`A->B` and `B->A`) + lock-drop RED** using REAL production SQL constants:

1. **`recommendation_service.py` ↔ `learning_write_outbox.py` (PR #946) & `retentionExactRows.ts` (PR #927)** (`learning.predictions`):
   - Byte-for-byte identical advisory lock: `pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))` with `('learning', 'predictions')` + `ORDER BY id ASC FOR UPDATE`.
2. **`recommendation_service.py` ↔ `marketScreener.ts` (PR #936)** (`core.daily_recommendations`):
   - Shared per-date advisory lock: `pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' || $1::text, 0))` + `ORDER BY id ASC FOR UPDATE`.
3. **`recommendation_service.py`** (`ops.screener_funnel_items`):
   - Per `(run_id, stage)` advisory lock: `pg_advisory_xact_lock(hashtextextended('ops:screener_funnel_items:' || $1::text || ':' || $2::text, 0))` + `ORDER BY id ASC FOR UPDATE`.
4. **`recommendation_service.py`** (`paper.premarket_serving_predictions_v1`):
   - Advisory lock: `pg_advisory_xact_lock(hashtextextended('paper:premarket_serving_predictions', 0))` + `ORDER BY prediction_date ASC, stock_id ASC FOR UPDATE`.
5. **`sector_flow_pit_history.py` ↔ `finlab_canonical_materializer.py` / `sector_flow_service.py` (955-b1 / 955-b4)** (`market.sector_flow_pit_generations_v1`):
   - Shared advisory lock: `pg_advisory_xact_lock(hashtext('market:finlab_taxonomy_owner:repair'))` + `FOR SHARE` on `market.sector_flow` & `market.sector_taxonomy_snapshot_runs_v1`.
6. **`tradingRestrictions.ts`** (`market.canonical_trading_restrictions`):
   - Per-source advisory lock: `pg_advisory_xact_lock(hashtextextended('market:canonical_trading_restrictions:' || $1::text, 0))` + `ORDER BY symbol ASC, restriction_type ASC, source_date ASC FOR UPDATE`.
7. **`marketRegimeState.ts`** (`market.market_regime_state_history_v1` + `revisions_v1`):
   - Per-`run_date` advisory lock: `pg_advisory_xact_lock(hashtextextended('market:market_regime_state:' || $1::text, 0))`.
8. **`paperMarketData.ts`** (`paper.paper_settlements` + `FOR SHARE` on `paper.paper_orders`):
   - Per-`account_id` row lock shared with PR #903 / #927 / #953: `SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE` + `FOR SHARE` on `paper.paper_orders`.

## 2. Real Bugs Caught & Fixed by Live PG16 Parity + Catalog Verifier

1. **PG16 `pg_trigger.tgattr` (`int2vector`) empty-check bug (`native_paper_bootstrap.py`)**:
   - Calling `array_length(tg.tgattr, 1) IS NULL` returned `FALSE` on unconditional whole-row triggers because PG16 `int2vector` returns `0` (not `NULL`) for empty vectors. Caught immediately by live PG16 test of `inspect_native_bootstrap_pg_catalog`; fixed to `COALESCE(array_length(tg.tgattr::int2[], 1), 0) = 0`. Live PG16 verified enabled unconditional whole-row triggers included while disabled (`tgenabled='D'`), conditional `WHEN` (`tgqual IS NOT NULL`), and column-specific `UPDATE OF` (`tgattr` non-empty) triggers are strictly excluded.
2. **PG-only `legacy_rowid` column leak on `SELECT *` (`marketRiskRuntime.ts`, `marketRegimeFactorPacket.ts`, `sector_flow_pit_history.py`, `native_paper_bootstrap.py`)**:
   - Tables without `INTEGER PRIMARY KEY` carry synthetic PG `legacy_rowid`; caught by strict `compare_result_sets` column parity and fixed to explicit column lists (and optional `columns` projection excluding `legacy_rowid` in `native_paper_bootstrap.py`), enforced offline by guard #8 + mutation RED #6.
3. **SQLite EQP tie-breaker alignment (`screener_seed_domain_shadow.py`)**:
   - Live tied-row parity + `EXPLAIN QUERY PLAN` revealed `candidate_seed` scans `idx_screener_funnel_items_run_symbol_stage (run_id, symbol, stage)`, breaking `(rank, score)` ties by `sfi.symbol ASC, sfi.id ASC`. Fixed and verified under Seq Scan + heap `ctid` perturbation + tie-breaker flip mutation RED.

## 3. Live Verification & Offline Guardrail Summary

- **Live PG16 parity + PG catalog verifier + 9x Seq Scan tie-breakers + 5x live SQL mutation RED + 8x 2-conn races (both orderings + lock-drop RED) + SHA-256 lockfile read-only verification** (`test_p2_market_core_ng_parity_live.py`, isolated PG16 `LC_COLLATE='C'` port `55514`, DB `sv_test_p2_ng`): **7/7 PASSED in 5.23s** (all **186/186** catalog pairs verified).
- **SHA-256 lockfile**: `scripts/cloudsql/p2_market_core_ng_parity_sha_lock.json` generated and verified read-only across all 186/186 `(d1_sql, pg_sql)` pairs (+ drift mutation RED).
- **Offline coverage & guardrails** (`test_p2_market_core_ng_coverage_offline.py` + `test_p0_pilot_coverage_offline.py` incl. `test_f6`): verified BOTH without and with `worker/node_modules`.
