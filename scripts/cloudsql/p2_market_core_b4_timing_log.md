# Card #955 Batch `955-b4` (`P2 market+core` Phase 1 Batch 4) — Parity, Concurrency & Timing Log

- **Card**: `AngusRepo/stockvision-board#955` (P2 `market` + `core` Phase 1 — additive PG-native SQL constants/builders alongside untouched D1 SQL; NOT wired into live execution)
- **Batch**: `955-b4` (`output/cloudsql-pg-native-cutover-20261225/batches.json`)
- **Base branch**: `origin/gemini/card-953-p0-pg-native-cutover` (`db44d7d77`)
- **Release identity**: **`identity=reuse`** (verified via `tools/release/release.py classify --live origin/gemini/card-953-p0-pg-native-cutover`)

## 1. Scope & `identity=reuse` Pre-Screen

Out of 26 files listed in `batches["955-b4"]` (163 inventory statements / 54 writes / 4 `needs_lock`), **2 files** belong to `strategy_nav_source_release.json` (`l3_inference_source_identity` / `allocator_source_identity`) and would trigger `identity=new-grant`. Per the P2 batch split discipline (matching `955-b2` & `955-b3`), those 2 files are untouched and cleanly deferred to `955-ng`:

| Excluded File (Deferred to `955-ng`) | Stmts | Writes | Identity Trigger |
|---|---:|---:|---|
| `ml-controller/services/pit_sector_alpha.py` | 3 | 0 | `strategy_nav_source_release.json` (`l3_inference_source_identity`) |
| `ml-controller/services/recommendation_service.py` | 29 | 17 | `strategy_nav_source_release.json` (`allocator_source_identity` + `l3_inference_source_identity`) |

**Included in `955-b4`**: **24 `identity=reuse` files** (13 Python + 11 TypeScript), zero edits or deletions to any existing D1 SQL:
- **23 D1-connected production files** (12 Python + 11 TypeScript): additive PG-native SQL constants/builders + concurrency lock helpers.
- **1 non-D1 local-SQLite-only exempt file** (`ml-controller/services/screener_core_replay.py`): untouched; strictly uses `sqlite3.connect(':memory:')` sandbox (already tagged `local_sqlite_memory_only` in `core_writer_inventory.json`).

## 2. 100% Inventory Accounting (`scripts/cloudsql/all_sql_inventory.json`)

| Category | Inventory `statement_key`s | Expanded Live Parity Pairs | Notes |
|---|---:|---:|---|
| Verifiable pending (`955-b4`, 23 D1-connected files) | **124** | **151** | 100% extracted directly from actual TS/Python production modules via `p2_market_core_b4_sql_catalog.py` (ZERO copy-pasted SQL) |
| Exempt non-D1 local SQLite (`screener_core_replay.py`) | **7** | — | Local `sqlite3.connect(':memory:')` sandbox (5 writes + 2 reads); tracked in `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS`; verified zero `_PG_SQL` symbols |
| **Total across 24 included `identity=reuse` files** | **131 / 131 (100%)** | **151 / 151 (100%)** | Missing = 0, Extra = 0, Overlap = 0 |

## 3. Cross-Batch Concurrency Locks (`scripts/cloudsql/sql_write_locks.json`) & 2-Connection Race Proofs

All **37 writes** across the 24 `identity=reuse` files have non-blank `lock` and `lock_rationale` (`0` blank locks; verified offline by `test_f6_declared_write_locks_exist_in_production_code` and `test_spec_concurrency_rule_5_zero_blank_locks_on_batch4_writes`):

| File | Writes Covered | PG Lock Strategy (1st Statement + Standalone Row Lock) | Cross-Batch Shared Writers | 2-Conn PG16 Race Proof (Both Orderings + Lock-Drop RED) |
|---|---:|---|---|---|
| `ml-controller/services/finlab_canonical_materializer.py` | 12 (`finlab_taxonomy_tags` prune/delete + canonical upserts + manifest) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtext('market:finlab_taxonomy_owner:repair'::text))` + `FOR SHARE` guard on `market.source_quality_metrics` + standalone `SELECT legacy_rowid FROM market.finlab_taxonomy_tags ... ORDER BY legacy_rowid ASC FOR UPDATE` | Shared verbatim with `tools/repair_finlab_taxonomy_owner.py` (`PR #902`) and `ml-controller/services/sector_flow_service.py` | `test_07(a)`: A->B & B->A serialize (`second` blocks until `first` commits); lock-drop RED diverges |
| `ml-controller/services/sector_flow_service.py` (taxonomy + slice replace) | 9 (`sector_taxonomy_*`, `sector_flow`, `sector_flow_stocks`) | Same shared `pg_advisory_xact_lock(hashtext('market:finlab_taxonomy_owner:repair'::text))` + standalone `ORDER BY ... FOR UPDATE` row locks (`sector_flow.id`, `sector_flow_stocks.legacy_rowid`, `sector_taxonomy_membership_snapshots_v1.legacy_rowid`) | Shared verbatim with `tools/repair_finlab_taxonomy_owner.py` (`PR #902`) and `finlab_canonical_materializer.py` | `test_07(b)`: A->B & B->A serialize `DELETE + INSERT` slice replacement; lock-drop RED causes concurrent overlap / duplicate failure |
| `ml-controller/services/sector_flow_service.py` (closure claim) | 3 (`ops.sector_flow_pit_rebuild_runs_v1` claim/release/insert) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('ops:sector_flow_closure:' \|\| $1::text, 0))` + `FOR SHARE` guard on active running claims | Sole owner (`sector_flow_service.py`) | `test_06`: A->B inserts strictly 1 claim, B->A inserts strictly 1 claim; lock-drop mutation RED inserts 2 duplicate concurrent claims |
| `worker/src/routes/stocks.ts` | 4 (`core.stocks` watchlist create/activate/deactivate + Yahoo price insert) | `SET LOCAL lock_timeout = '5s'` + `pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))` + standalone `SELECT id FROM core.stocks ... ORDER BY id ASC FOR UPDATE` | Shared verbatim with `worker/src/lib/marketScreener.ts` (`PR #936` CR r1 S4) | `test_07(c)`: A->B & B->A serialize concurrent watchlist updates; lock-drop RED runs unblocked |
| Other `single_row` idempotent upserts (`retrain_trigger.py`, `officialMarketSummaryRefresh.ts`, `pttBuzz.ts`, `timeverse.ts`, `v41DataRuntime.ts`, `screener_core_replay.py` local SQLite) | 9 | `single_row` (`ON CONFLICT DO UPDATE` / `DO NOTHING` or local in-memory SQLite) | — | Live parity verified in `test_01`–`test_04` |

## 4. Key PG16 Dialect, Tie-Breaker & Safety Proofs

1. **Deterministic Unique `ORDER BY` Tie-Breakers (`test_05` — Seq Scan + Heap `ctid` Perturbation + Mutation RED)**:
   - Empirically verified against SQLite `EXPLAIN QUERY PLAN` and live tied-row execution under `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;` after heap `UPDATE` perturbation:
     - `learning.retrain.timesfm_l175_history_2`: `ORDER BY stock_id ASC, prediction_date ASC, id ASC` (`idx_pred_stock`)
     - `market.active8_prep.official_index_sessions`: `ORDER BY trading_date ASC, symbol ASC, legacy_rowid ASC`
     - `market.finlab_mat.taxonomy_prune_receipt_query`: `ORDER BY id ASC LIMIT 50`
     - `market.sector_flow.canon_cash_flows_2`: `ORDER BY c.date DESC, c.market_segment ASC NULLS FIRST, c.stock_id ASC, c.legacy_rowid ASC` (`idx_canonical_chip_date_segment_stock`)
     - `core.state_space.daily_recommendations`: `ORDER BY rank ASC NULLS FIRST, score DESC NULLS LAST, id ASC` (`idx_rec_date_rank_score`)
     - `market.market_risk.twii_history`: `ORDER BY date DESC, symbol ASC, legacy_rowid ASC LIMIT 600`
     - `market.theme_evidence.runtime_signals_open` / `_cutoff`: `ORDER BY date DESC, score DESC NULLS LAST, id ASC LIMIT 500` (`idx_theme_signals_date_score`)
     - `market.ptt_buzz.load_keywords`: `ORDER BY tag ASC, weight DESC NULLS LAST, tag_type ASC, legacy_rowid ASC` (`idx_finlab_taxonomy_tags_tag`)
     - `ops.v41.status_finlab_backfill_latest`: `ORDER BY generated_at DESC NULLS LAST, legacy_rowid ASC LIMIT 1`
     - `market.stocks_route.card_broker_flow_latest`: `ORDER BY date DESC, legacy_rowid ASC LIMIT 1` (`idx_canonical_broker_flow_symbol`)
     - `market.stocks_route.card_broker_rank_day`: `ORDER BY rank_side ASC, rank_no ASC, legacy_rowid ASC` (`idx_canonical_broker_rank_symbol`)
   - Mutation RED in `test_05` drops tie-breakers under Seq Scan after heap perturbation and asserts strict divergence from SQLite!
2. **RFC 7396 `sv_compat.json_patch` (`scripts/cloudsql/pg_migrations/sv_compat/0002_add_sqlite_json_patch.sql`)**:
   - Added byte-identical to `PR #930` (`origin/gemini/card-954-p1-learning-b3`) for zero-conflict merge.
   - Live-verified in `test_02` on `ops.finlab_mat.upsert_manifest_json_patch` with nested object merge + `null` key deletion; mutation RED proves shallow PG `||` diverges (drops nested sibling keys and keeps `null` values).
3. **`RETURNING id` (`core.stocks_route.insert_returning_id`)**:
   - Replaces D1 `meta.last_row_id` with `RETURNING id`; live-verified in `test_04` and mutation RED in `test_05` proves dropping `RETURNING id` returns no cursor rows.
4. **Immutable `sv_compat.sqlite_datetime` UTC clock safety**:
   - Caught live on PG16 during `test_06`: `sv_compat.sqlite_datetime` is `IMMUTABLE` and returns `NULL` on literal `'now'`. All UTC clock expressions use `to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')` (and pass it as arg 1 when a SQLite modifier like `'-15 minutes'` / `'-3650 days'` is applied). Enforced offline by guard #9 + mutation RED #6 in `test_p2_market_core_b4_coverage_offline.py`.
5. **Single-parse JSON + SQLite dialect fidelity**:
   - Single-parse `LEFT JOIN LATERAL` / `WITH parsed AS MATERIALIZED` with `sv_compat.json_valid(...)` on untrusted JSON columns (`retention_market_history.py`, `retentionMarketReader.ts`, `finlab_canonical_materializer.py`) — zero duplicate JSON parsing (enforced offline + mutation RED #4).
   - 2-arg SQLite `MAX(retained_rows, baseline_rows)` translated with SQLite NULL propagation (`CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE GREATEST(a, b) END`).
   - `sqlite_master` table existence check (`stocks.ts`) -> `pg_catalog.pg_tables WHERE schemaname = 'market' AND tablename = 'canonical_broker_rank_daily' LIMIT 1`.
   - `SUM(bigint)::bigint` casts (`active8_prep_lifecycle.py`, `v41DataRuntime.ts`), `GLOB` -> POSIX regex `~` (`marketRisk.ts`), `INSTR` -> `strpos` (`officialMarketSummaryRefresh.ts`), `LIKE` -> `ILIKE` (`stocks.ts`), reserved identifier `"current_date"` double-quoted (`sector_flow_service.py`).
   - Local test DSN safety guard: `test_p2_market_core_b4_parity_live.py` enforces `pg_catalog_diff.assert_safe_local_test_dsn(dsn)` + `assert_safe_parity_test_database` (`sv_test_p2_b4`).

## 5. Live Verification Timing & SHA-256 Lockfile Summary

- **Live PG16 parity + Seq Scan tie-breakers + RFC 7396 `json_patch` + `RETURNING id` + 4x 2-conn concurrency races (both orderings + lock-drop RED) + mutation RED** (`test_p2_market_core_b4_parity_live.py` on isolated PG16 `LC_COLLATE='C'` port `55504`, DB `sv_test_p2_b4`): **8/8 PASSED in 3.23s** (all 151/151 catalog pairs verified row-by-row & column-by-column).
- **SHA-256 lockfile**: `scripts/cloudsql/p2_market_core_b4_parity_sha_lock.json` generated and verified read-only across all 151/151 `(d1_sql, pg_sql)` pairs (+ drift mutation RED).
- **Offline coverage & guardrails** (`test_p2_market_core_b4_coverage_offline.py` + `test_p0_pilot_coverage_offline.py` incl. `test_f6`): **16/16 PASSED in 0.86s** without PostgreSQL.
