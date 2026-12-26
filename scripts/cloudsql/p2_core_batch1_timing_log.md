# Card #955 (P2 `market+core` Phase 1 Batch 1) Timing Log & Parity Summary

- **Card**: `AngusRepo/stockvision-board#955` (Phase 1 — PG SQL constants alongside untouched D1 SQL, NOT wired into live execution)
- **Base Branch**: `gemini/card-953-p0-pg-native-cutover` (`427792b12`, PR #895 r3)
- **Measurement Date**: 2026-12-25 (real wall-clock execution verified on local SQLite + PostgreSQL 16.16 `LC_COLLATE='C'`)
- **Release Classification**: **`identity=reuse`** (100% reuse; 4 candidate files in Paper native-identity closure excluded cleanly before editing)

## 1. Scope & `identity=reuse` Pre-Screen

| Status | Count | Files |
|---|---:|---|
| **Included (`identity=reuse`)** | **12 files** | `worker/src/lib/screenerSeedQuality.ts`, `ml-controller/services/training_stock_roster.py`, `tools/finlab_canonical_apply_d1.py`, `tools/repair_finlab_taxonomy_owner.py`, `tools/materialize_external_evidence_once.py`, `worker/src/lib/marketRiskMaterialization.ts`, `ml-controller/services/hmm_market_inputs.py`, `worker/src/lib/finlabTaxonomy.ts`, `worker/src/lib/fundamentalData.ts`, `tools/canonical_adj_repair.py`, `ml-controller/services/domain_stock_read_models.py`, `worker/src/lib/screenerSeedPersistence.ts` |
| **Excluded (`new-grant` / `native_identity_inputs`)** | **4 files** | `worker/src/lib/twseApi.ts` (6 stmts), `worker/src/lib/paperMarketDomainData.ts` (4 stmts), `worker/src/lib/stockIdentityMarketBridge.ts` (4 stmts), `worker/src/lib/marketRiskRuntime.ts` (3 stmts) — deferred to a dedicated `new-grant` batch so Batch 1 remains 100% `identity=reuse` |

## 2. Measured Wall-Clock Timing

| Phase | Files | Inventory Stmts (`all_sql_inventory.json`) | Verified Catalog Pairs (incl. branches/helpers) | Prep + Coding Time | Catalog + Live PG16 Parity + Mutation Drills | Total End-to-End | Avg / Verified Inv. Stmt |
|---|---:|---:|---:|---:|---:|---:|---:|
| **P2 Phase 1 Batch 1 (`core` + `core/market`)** | **12** | **79 verified** (28 `core`, 51 `market`) + **2 `design_change_required`** (`system_meta`, Card #955 Batch 2) = **81/81** | **84** (SHA-locked in `p2_core_batch1_parity_sha_lock.json`) | **6.9 min** (`07:47:44Z–07:54:40Z`) | **6.6 min** (`07:54:40Z–08:01:15Z`) + **~7 min** r2 (F1–F3, full-row writes, 2-conn concurrency locks, SHA lockfile) | **20.5 min** (r1+r2) | **15.6 s** |

### Per-File Breakdown

| File | Domain(s) | Inv. Stmts | Catalog Pairs | Key PG16 Rewrite Notes |
|---|---|---:|---:|---|
| `worker/src/lib/screenerSeedQuality.ts` | `core` | 3 | 3 | Conditional `ON CONFLICT (date, stock_id) DO UPDATE` preserving ML-scored `rank`/`score`/`reason`/`watch_points`/`score_components`/`has_buy_signal`; parameterized `NOT IN ($2..$k)` builder |
| `ml-controller/services/training_stock_roster.py` | `core` | 1 | 1 | Dynamic `IN ($1..$k)` builder with `COALESCE(listing_market, market)` |
| `tools/finlab_canonical_apply_d1.py` | `core` | 1 | 1 | Dynamic `IN ($1..$k)` listing lookup builder |
| `tools/repair_finlab_taxonomy_owner.py` | `core`, `market` | 23 | 23 | **2 `rowid` deletes eliminated** (`DELETE FROM ... AS victim ... EXISTS (...)` + `sv_compat.sqlite_date`); **explicit `ORDER BY tag_type ASC NULLS FIRST, source ASC NULLS FIRST`** on nullable `stock_tags`; subquery alias `AS ranked` + `sv_compat.sqlite_date(as_of_date) DESC NULLS LAST`; UTC `to_char(statement_timestamp()...)` |
| `tools/materialize_external_evidence_once.py` | `core`, `market` | 12 | 13 | Explicit PG column casts inside CTE `WITH incoming (...) AS (VALUES ...)`; F3 tie-breaker `ORDER BY rank ASC, score DESC, id ASC`; SPEC rule #2/#6 `UPSERT_EXTERNAL_LOCK_PG_SQL` (`pg_advisory_xact_lock`, 2-conn race verified); multi-row `ON CONFLICT DO UPDATE` builders; static PG builders for `count_generated_rows` (`theme_signals`, `stock_theme_features`) |
| `worker/src/lib/marketRiskMaterialization.ts` | `core`, `market` | 10 | 10 | **A10 `legacy_rowid` excluded** via explicit column projections on `market_risk_quality_v1` and `market_risk_stress_v2`; **A3 `INSERT OR REPLACE` reset** (`margin_maintenance_rate = NULL`, UTC `calculated_at` refresh on `core.market_risk` conflict) |
| `ml-controller/services/hmm_market_inputs.py` | `core`, `market` | 6 | 6 | `sv_compat.sqlite_datetime(created_at) <= sv_compat.sqlite_datetime($2::text)` for Taiwan 08:00 premarket cutoff |
| `worker/src/lib/finlabTaxonomy.ts` | `core`, `market` | 6 | 6 | Subquery alias `AS ranked`, `sv_compat.sqlite_date(as_of_date) DESC NULLS LAST`, UTC `to_char` for `datetime('now')` |
| `worker/src/lib/fundamentalData.ts` | `core`, `market` | 6 | 8 | Both `asOf` and latest branches for `canonical_fundamental_features` & `canonical_revenue_monthly`; explicit 19-col projection on `market.financials` |
| `tools/canonical_adj_repair.py` | `core`, `market` | 5 | 5 | `json_set(COALESCE(lineage_json,'{}'),'$.adjusted_repair',json(?))` → `jsonb_set(COALESCE(lineage_json,'{}')::jsonb, '{adjusted_repair}', $5::jsonb, true)::text` (note: `jsonb` normalizes key order/whitespace; no consumer hashes raw text) |
| `ml-controller/services/domain_stock_read_models.py` | `core`, `market` | 4 | 6 | Static split for `tradable_only` (`WHERE delisted_date IS NULL`) and `limit_per_stock` (`LIMIT $2`); F3 tie-breaker `ORDER BY cnt DESC, stock_id ASC` (tied-count parity verified); allowlisted field projection builder for `market.stock_prices` |
| `worker/src/lib/screenerSeedPersistence.ts` | `core`, `system_meta` | 2 verified + 2 `design_change_required` | 2 | **CR r1 F2**: `sqlite_master` (`system_meta:read:afeeaf876fb8b6f8`) & `sqlite_sequence` (`system_meta:read:c09f27bbd268167c`) marked `design_change_required` (Card #955 Batch 2: redesign `screener_core_replay.py` to load `worker/domain-schemas/core.sql` & compare without surrogate `id`); explicit 33-col `core.daily_recommendations` + `core.stocks` reads verified |

## 3. Defects / Subtle Semantics Verified Live on PG 16.16

1. **Nullable `ORDER BY` on `market.stock_tags` (`tag_type`, `source`)**: Both columns are nullable in `market.sql`. Live mutation drill confirmed dropping `NULLS FIRST` fails BOTH live PG16 row-by-row parity AND offline CI guard RED.
2. **A3 `INSERT OR REPLACE` surrogate `id` vs business columns on `core.market_risk`**: SQLite `INSERT OR REPLACE` deletes and re-inserts (bumping `id` 1 → 2) while PG `ON CONFLICT (date) DO UPDATE` updates in place (keeping `id=1`). Omitted nullable column `margin_maintenance_rate` is explicitly reset to `NULL` and `calculated_at` refreshed to UTC on conflict; no caller relies on `market_risk.id` (logical key is `UNIQUE(date)`).
3. **A10 `legacy_rowid` on `SELECT *` tables**: `core.market_risk_quality_v1` and `core.market_risk_stress_v2` carry `legacy_rowid` in PG16 DDL; explicit column projections achieved exact schema & cell parity against SQLite `SELECT *`.
4. **CTE `VALUES` explicit casts**: `materialize_external_evidence_once.py`'s `WITH incoming (...) AS (VALUES ...)` requires explicit PG casts (`::text`, `::double precision`, `::bigint`) when nullable fields (`symbols_json`, `packet_checksum`, `raw_json`) bind `None`.
