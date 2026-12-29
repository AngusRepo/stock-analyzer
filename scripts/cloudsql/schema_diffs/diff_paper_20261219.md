# SQLite Schema Diff: `paper` (prod@2026-12-19 vs repo@PR-886)

- **Snapshot**: `.claude-scratch/cloudsql-s1/prod_schema_20261219/paper_sqlite_master.json` (captured `2026-12-19T01:41:26Z` / `2026-12-19 09:41:26 TW`, prod capture `rows_read=155`, `objects=125`, `sequences=14`)
- **Repo baseline**: `origin/main` (`aa26ca8c6`, includes PR #909 `paper/0017_paper_order_sizing.sql`) + PR #886 (`paper/0018_drop_debate_memory.sql`)
- **12/19 baseline cross-check**: `repo@8136599b` — **0** prod-only non-system, **0** repo-only, **0** table/index/trigger/view diffs (100% parity at capture time)
- **`schema_logical.py --diff --fail-on-diff` exit code**: `0`
- **Exclusions file**: `scripts/cloudsql/s1_exclusions.json`
- **Unclassified objects**: **0**

## Summary Counts

| Metric | Prod (2026-12-19) | Repo (`PR #886`) | Diff / Notes |
|---|---:|---:|---|
| Tables (non-system / total) | 39 / 41 | 41 | +3 repo-only (`0016`, `0017`), -1 prod-only excluded (`0018` drops `debate_memory`) |
| Indexes | 48 | 49 | +3 repo-only (`0016`), -2 prod-only excluded (`0018` drops `debate_memory` indexes) |
| Triggers | 5 | 7 | +2 repo-only (post-12/19 migration `0017`) |
| Views | 0 | 0 | 0 diff |
| Common table / index / trigger / trigger-order diffs | — | — | `0 / 0 / 0 / 0` |
| Prod-only objects | 7 | — | `allowed_system=4`, `excluded_by_policy=3`, `needs_sa_decision=0` |
| Repo-only objects | — | 8 | 8 objects from post-12/19 `0016_premarket_serving_authority.sql` (5) and `0017_paper_order_sizing.sql` (3) (NOT prod missing) |
| **Unclassified** | — | — | **0** |

## Post-12/19 Repo Migrations (Separated — NOT Prod Missing)

| Migration File | Commit / Merge on `main` | Schema Impact | Notes |
|---|---|---|---|
| `worker/domain-migrations/paper/0016_premarket_serving_authority.sql` | `25231c608` (merged 2026-12-23 via PR #842 `d4779e289`, Card #200 Phase A) | **+2 tables, +3 indexes** | Authored explicitly as PostgreSQL-compatible DDL (no `WITHOUT ROWID`, `STRICT`, or `AUTOINCREMENT`). |
| `worker/domain-migrations/paper/0017_paper_order_sizing.sql` | `00a1669e9` (merged via PR #909, Card #879 / 832-N PR-N) | **+1 table, +2 triggers** | PG-ready DDL (no `WITHOUT ROWID`, `STRICT`, `AUTOINCREMENT`, or SQLite-only `RAISE(IGNORE)` `BEFORE INSERT` trigger; duplicates handled via `ON CONFLICT(order_id) DO NOTHING`). |
| `worker/domain-migrations/paper/0018_drop_debate_memory.sql` | PR #886 (Card #756 PR-C) | **-1 table, -2 indexes** | Pure DROP of retired `debate_memory` and its 2 indexes; paired with `scripts/cloudsql/pg_migrations/paper/0018_drop_debate_memory.sql` and `scripts/cloudsql/s1_exclusions.json`. |

## Prod-Only Objects Disposition

| Type | Object Name | Table | `schema_logical` Class | 處置 (Disposition) | Rationale |
|---|---|---|---|---|---|
| `table` | `_cf_KV` | — | `allowed_system` | **排除** | Cloudflare D1 internal metadata table (`s1_exclusions.json` prefix `_cf_`). |
| `table` | `d1_migrations` | — | `allowed_system` | **排除** | D1 migration bookkeeping table (`s1_exclusions.json`); PG migrations tracked via #74. |
| `table` | `debate_memory` | — | `excluded_by_policy` | **排除** | Retired LLM debate table dropped in Card #756 PR-C (`paper/0018_drop_debate_memory.sql` & `s1_exclusions.json`). |
| `table` | `sqlite_sequence` | — | `allowed_system` | **排除** | SQLite AUTOINCREMENT metadata (`s1_exclusions.json`); sequence values consumed by `50_identity_setval.sql` (A10). |
| `index` | `idx_debate_memory_date` | `debate_memory` | `excluded_by_policy` | **排除** | Index on retired `paper.debate_memory` dropped in Card #756 PR-C (`s1_exclusions.json`). |
| `index` | `idx_debate_memory_sym_date` | `debate_memory` | `excluded_by_policy` | **排除** | Index on retired `paper.debate_memory` dropped in Card #756 PR-C (`s1_exclusions.json`). |
| `index` | `sqlite_autoindex_d1_migrations_1` | `d1_migrations` | `allowed_system` | **排除** | Autoindex belonging to excluded `d1_migrations` (`s1_exclusions.json` prefix `sqlite_autoindex_`). |

## Repo-Only Objects Disposition (Post-12/19 `0016_premarket_serving_authority.sql` & `0017_paper_order_sizing.sql`)

| Type | Object Name | Table | Origin | 處置 (Disposition) | Rationale |
|---|---|---|---|---|---|
| `table` | `allocation_context_manifests_v1` | — | Post-12/19 `paper/0016_premarket_serving_authority.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Active premarket serving authority table (#200 Phase A), NOT prod missing and NOT an exclusion. Recommend M1-c confirms `paper/0016` is applied on prod D1 and re-runs `capture_prod_schema.py --domains paper` (or applies S0-2 DDL from `main` per Stage 0 SPEC §5 #3) before X-5 export/load. |
| `table` | `premarket_serving_predictions_v1` | — | Post-12/19 `paper/0016_premarket_serving_authority.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Active premarket serving predictions table (#200 Phase A); same X-5 re-capture / DDL sync sequence as `allocation_context_manifests_v1`. |
| `index` | `idx_allocation_context_manifests_signal_date` | `allocation_context_manifests_v1` | Post-12/19 `paper/0016_premarket_serving_authority.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index on `allocation_context_manifests_v1(signal_date, source_run_id)`; migrates with parent table. |
| `index` | `idx_premarket_serving_predictions_run` | `premarket_serving_predictions_v1` | Post-12/19 `paper/0016_premarket_serving_authority.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index on `premarket_serving_predictions_v1(prediction_date, producer_run_id, stock_id)`; migrates with parent table. |
| `index` | `idx_premarket_serving_predictions_exec` | `premarket_serving_predictions_v1` | Post-12/19 `paper/0016_premarket_serving_authority.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index on `premarket_serving_predictions_v1(prediction_date, execution_checksum, stock_id)`; migrates with parent table. |
| `table` | `paper_order_sizing_v1` | — | Post-12/19 `paper/0017_paper_order_sizing.sql` | **跟著 main 的 DDL 搬到 PG，不排除**（Claude CR r2 決定） | Active Live intake sizing denominator table (#879 / 832-N PR-N), NOT prod missing and NOT an exclusion. M1-c applies `paper/0017` on prod D1 before 12/29 Worker CD and re-runs `capture_prod_schema.py --domains paper` (or applies S0-2 DDL from `main`) before X-5 export/load. |
| `trigger` | `paper_order_sizing_v1_no_update` | `paper_order_sizing_v1` | Post-12/19 `paper/0017_paper_order_sizing.sql` | **跟著 main 的 DDL 搬到 PG，不排除**（Claude CR r2 決定） | Append-only `BEFORE UPDATE` guard (`paper_order_sizing_v1_append_only`) on `paper_order_sizing_v1`; translates cleanly to PG16 via `translate_triggers.py` and migrates with parent table. |
| `trigger` | `paper_order_sizing_v1_no_delete` | `paper_order_sizing_v1` | Post-12/19 `paper/0017_paper_order_sizing.sql` | **跟著 main 的 DDL 搬到 PG，不排除**（Claude CR r2 決定） | Append-only `BEFORE DELETE` guard (`paper_order_sizing_v1_append_only`) on `paper_order_sizing_v1`; translates cleanly to PG16 via `translate_triggers.py` and migrates with parent table. |

## Common Table / Index / Trigger / View Diffs

- None (`0` table diffs, `0` index diffs, `0` trigger diffs, `0` trigger order diffs, `0` view diffs).
