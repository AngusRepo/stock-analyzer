# X-3 (Card #946): 6-Domain SQL Translator Coverage & Untranslatable Disposition Report

- **SPEC**: `output/cloudsql-stage2-3-plan-799-20261221/SPEC.md` (§3.1 X-3)
- **Parent**: `#799` | **Stacked on**: Card `#945` (X-2 7-domain writer inventory)
- **Guardrails respected**:
  - `learning` domain translation output is **100% unchanged** (byte-for-byte golden equivalence verified against `scripts/cloudsql/pg_mirror_golden_corpus.json`).
  - **Zero** new domain dual-write activation (`db:routing:v1:<domain>` untouched; 0 native-identity hits).
  - `scripts/cloudsql/s1_exclusions.json` enforced (`core.stock_analysis_reports` excluded from `core` whitelist).
  - **No security or F7–F13 parity boundary loosened** just to chase 90%.

## 1. Per-Domain Static SQL Translatability Summary

| Domain | Whitelist Tables | X-2 Active Static Writes | Extracted Pure Static | Translatable (`ok`) | Untranslatable (`unsupported`) | Translatable Rate | Unextracted Dynamic/Regex | Target ≥ 90% Status |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `market` | 51 | 106 | 93 | 84 | 9 | **90.32%** | 14 | ✅ ≥ 90% |
| `ops` | 64 | 326 | 296 | 258 | 38 | **87.16%** | 32 | ⚠️ 87.16% overall (**91.49%** excl. 14 self-referential `pg_mirror_outbox*` writes; see §2) |
| `core` | 14 | 49 | 43 | 40 | 3 | **93.02%** | 5 | ✅ ≥ 90% |
| `paper` | 41 | 140 | 128 | 108 | 20 | **84.38%** | 10 | ⚠️ 84.38% (F10/F11/F13/A10/§10-4 guardrails preserved; see §2) |
| `research` | 38 | 22 | 19 | 19 | 0 | **100.00%** | 3 | ✅ ≥ 90% |
| `execution` | 6 | 19 | 19 | 19 | 0 | **100.00%** | 0 | ✅ ≥ 90% |
| **6-Domain Total** | **214** | **662** | **598** | **528** | **70** | **88.29%** (90.41% excl. `pg_mirror_outbox*`) | **64** | 4/6 ≥ 90% (5/6 excl. `pg_mirror_outbox*`) |

## 2. Why `ops` (87.16%) and `paper` (84.38%) Are Below 90% (Zero Guardrail Relaxation)

### `ops` — 87.16% overall (258/296), 91.49% excluding self-referential `pg_mirror_outbox*` (258/282)
1. **14 / 38 failures (`exclude_self_referential_outbox`)**: Writes to `pg_mirror_outbox_v1` and `pg_mirror_outbox_parts_v1` hit `_FORBIDDEN_IDENT_PREFIXES = ('pg_', 'sqlite_', '_cf_')`. Weakening the `pg_` prefix guard would open a security hole toward `pg_*` system catalogs, AND mirroring the Stage 1 mirror outbox tables into themselves would cause infinite outbox recursion in X-4. These tables must be excluded from `ops` dual-write recording in X-4.
2. **16 / 38 failures (`catchup_only`)**: SQLite JSON mutation/extraction (`json_set`, `json_remove`, `json_object`, `json_patch`, `json_extract(table_col, ...)`, 2-arg `json_type(col, path)`), which S1-1 CR r6 F13 explicitly rejects fail-closed because SQLite JSON text serialization diverges from PG JSONB.
3. **8 / 38 remaining failures**: 3 dynamic bitshift backoff expressions (`1 << MIN(...)` in `artifactExpiry.ts` / `artifactLifecycle.ts`), 1 dynamic modifier concatenation (`'+' || ? || ' seconds'` in `premarketEventChain.ts:333`), 1 `rowid` DELETE (`localMaintenance.ts:172`), 1 `INSERT ... SELECT` from SQLite `VIEW workers_ai_debate_balances_v2`, 1 `INSERT ... SELECT` omitting rowid-alias PK (`observability_events`, A10), and 1 `changes()` outside retention receipt (`retentionColdRestamp.ts:331`).

### `paper` — 84.38% overall (108/128; 106/123 = 86.18% excluding 5 one-off `.sql` repair statements)
Every single one of the 20 untranslatable static statements in `paper` is blocked by an explicit S1-1 security or semantic-parity guardrail:
1. **10 / 20 (`catchup_only`)**: F13 JSON mutation/extraction on table columns (`json_set`, `json_object`, `json_extract(col, ...)`, 2-arg `json_type(col, path)`, `substr(json_extract(...))`).
2. **3 / 20 (`catchup_only`)**: F10 `SUM(REAL)` on `paper_settlements.amount` (Kahan vs IEEE float summation parity).
3. **3 / 20 (`catchup_only`)**: A10 `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias (`paper_settlements`, `pending_buy_runs`, `paper_execution_events`).
4. **4 / 20 (`rewrite_sql` / one-off `.sql`)**: 1 inline SQL `--` comment (`paperWorkerTasks.ts:252`, §10-4), 1 `last_insert_rowid()` (`paperSellTransaction.ts:19`), 1 bare `?` division (`paperCorporateActions.ts:416`, F11), and 1 float-literal division (`3787.0/31`) in historical one-off script `tools/repair_paper_3004_odd_lot_fee_20261007.sql:28` (F13).

## 3. Safe Translator Additions Made in X-3 (Zero `learning` Regression)

1. **Multi-domain schema catalog (`SUPPORTED_DOMAINS`, `load_domain_schema`, `default_domain_schema`)**: Loads `worker/domain-schemas/<domain>.sql` with automatic `s1_exclusions.json` enforcement (`core.stock_analysis_reports` excluded) and cross-domain isolation (`domain_schema_mismatch` when `schema.domain != target_schema`).
2. **Strictly validated bound-parameter fixed-unit datetime modifiers**: `datetime('now', ?)`, `datetime(x, ?)`, `date('now', ?)`, `date(x, ?)`, `strftime(fmt, 'now', ?)` validate the bound string against `_INTERVAL_MODIFIER_RE` (`seconds|minutes|hours|days` only; rejects `month`/`year`/`localtime`/SQLi/overflow fail-closed) and bind integer seconds as `($N::bigint * interval '1 second')` with zero SQL string interpolation (`NULL` -> `NULL::bigint` -> `NULL`, matching SQLite). Literal modifiers remain byte-for-byte unchanged.
3. **`INSTR(text, text)` -> `(STRPOS(a, b))::bigint`** and **`TRIM(text [, chars])` -> `BTRIM(a, ' ')` / `BTRIM(a, chars)`**: Strictly TEXT-only args, exact SQLite<->PG16 parity (1-arg `TRIM` strips ASCII space `0x20` only, never `\t`/`\n`).
4. **Per-domain retention release receipt guard**: `_is_receipt_changes_case_guard` checks `f"{self.target_schema}_retention_releases_v1"` instead of hardcoding `learning_retention_releases_v1`.

## 4. Sentence-by-Sentence Untranslatable Static SQL Dispositions

Disposition totals across all 6 domains:
- `catchup_only`: **42**
- `exclude_self_referential_outbox`: **14**
- `retire_dead_sql`: **3**
- `rewrite_sql`: **11**

### `market` (9 untranslatable static statements)

| # | File:Line | Table | Verb | Reason | Disposition | Rationale |
|---:|---|---|---|---|---|---|
| 1 | `ml-controller/services/finlab_canonical_materializer.py:3894` | `canonical_market_daily` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 2 | `scripts/backfill.ts:357` | `chip_data` | `INSERT OR REPLACE INTO` | `column_not_whitelisted` | **retire_dead_sql** | Legacy SQL references column(s) absent from current canonical schema; retire dead script or update column list before Stage 2/3. |
| 3 | `tools/canonical_adj_repair.py:96` | `canonical_market_daily` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 4 | `tools/finlab_v4_remote_backfill.py:4457` | `external_evidence_items` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |
| 5 | `tools/finlab_v4_remote_backfill.py:4504` | `external_evidence_items` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |
| 6 | `tools/repair_finlab_taxonomy_owner.py:236` | `sector_taxonomy_membership_snapshots_v1` | `DELETE FROM` | `forbidden_identifier` | **rewrite_sql** | Uses bare SQLite `rowid` (A10 / S0-4 `rowid_rewrite_plan.md`); rewrite to explicit PK predicate (or run catch-up in Stage 1). |
| 7 | `tools/repair_finlab_taxonomy_owner.py:458` | `finlab_taxonomy_tags` | `DELETE FROM` | `forbidden_identifier` | **rewrite_sql** | Uses bare SQLite `rowid` (A10 / S0-4 `rowid_rewrite_plan.md`); rewrite to explicit PK predicate (or run catch-up in Stage 1). |
| 8 | `worker/src/lib/localMaintenance.ts:110` | `factor_scores` | `INSERT OR REPLACE INTO` | `column_not_whitelisted` | **retire_dead_sql** | Legacy SQL references column(s) absent from current canonical schema; retire dead script or update column list before Stage 2/3. |
| 9 | `worker/src/lib/updateOrchestrator.ts:4100` | `financials` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |

### `ops` (38 untranslatable static statements)

| # | File:Line | Table | Verb | Reason | Disposition | Rationale |
|---:|---|---|---|---|---|---|
| 1 | `ml-controller/pg_mirror/apply.py:1170` | `pg_mirror_outbox_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 2 | `ml-controller/pg_mirror/apply.py:1191` | `pg_mirror_outbox_parts_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 3 | `ml-controller/pg_mirror/apply.py:1222` | `pg_mirror_outbox_v1` | `UPDATE` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 4 | `ml-controller/pg_mirror/outbox.py:642` | `pg_mirror_outbox_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 5 | `ml-controller/pg_mirror/outbox.py:672` | `pg_mirror_outbox_parts_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 6 | `ml-controller/pg_mirror/outbox.py:845` | `pg_mirror_outbox_parts_v1` | `DELETE FROM` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 7 | `ml-controller/pg_mirror/outbox.py:862` | `pg_mirror_outbox_parts_v1` | `DELETE FROM` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 8 | `ml-controller/pg_mirror/outbox.py:876` | `pg_mirror_outbox_parts_v1` | `DELETE FROM` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 9 | `ml-controller/pg_mirror/outbox.py:891` | `pg_mirror_outbox_v1` | `DELETE FROM` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 10 | `ml-controller/services/workers_ai_debate_budget.py:36` | `workers_ai_debate_calls_v2` | `INSERT INTO` | `table_not_whitelisted` | **catchup_only** | `INSERT ... SELECT` reads from SQLite `VIEW workers_ai_debate_balances_v2` (aggregating `SUM`/`MAX`); keep views fail-closed and use Stage 1 catch-up. |
| 11 | `worker/src/lib/active8PremarketWait.ts:10` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 12 | `worker/src/lib/active8PremarketWait.ts:47` | `scheduler_execution_tickets_v1` | `UPDATE` | `invalid_function_arity` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 13 | `worker/src/lib/active8PremarketWait.ts:54` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 14 | `worker/src/lib/artifactExpiry.ts:80` | `artifact_deletion_claims_v1` | `UPDATE` | `unexpected_expression_token` | **rewrite_sql** | Uses bitshift `<<` + dynamic modifier concatenation for exponential backoff; compute `next_attempt_at` ISO timestamp in TS and bind `?`. |
| 15 | `worker/src/lib/artifactLifecycle.ts:627` | `artifact_d1_scrub_queue` | `UPDATE` | `unexpected_expression_token` | **rewrite_sql** | Uses bitshift `<<` + dynamic modifier concatenation for exponential backoff; compute `next_attempt_at` ISO timestamp in TS and bind `?`. |
| 16 | `worker/src/lib/artifactLifecycle.ts:1004` | `artifact_cleanup_dlq` | `UPDATE` | `unexpected_expression_token` | **rewrite_sql** | Uses bitshift `<<` + dynamic modifier concatenation for exponential backoff; compute `next_attempt_at` ISO timestamp in TS and bind `?`. |
| 17 | `worker/src/lib/dataDomainShadowBackfill.ts:801` | `data_domain_parity_checks` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 18 | `worker/src/lib/dataDomainShadowBackfill.ts:1028` | `data_domain_parity_checks` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 19 | `worker/src/lib/dataDomainShadowBackfillDrain.ts:410` | `data_domain_parity_checks` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 20 | `worker/src/lib/finlabCompletionOutbox.ts:10` | `pipeline_stage_runs` | `INSERT INTO` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 21 | `worker/src/lib/finlabStageProgress.ts:35` | `pipeline_stage_runs` | `INSERT INTO` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 22 | `worker/src/lib/learningMirrorRecorder.ts:1224` | `pg_mirror_outbox_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 23 | `worker/src/lib/learningMirrorRecorder.ts:1244` | `pg_mirror_outbox_parts_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 24 | `worker/src/lib/learningMirrorRecorder.ts:1254` | `pg_mirror_outbox_parts_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 25 | `worker/src/lib/learningMirrorRecorder.ts:1323` | `pg_mirror_outbox_v1` | `UPDATE` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 26 | `worker/src/lib/localMaintenance.ts:172` | `scheduler_execution_tickets_v1` | `DELETE FROM` | `forbidden_identifier` | **rewrite_sql** | Uses bare SQLite `rowid` (A10 / S0-4 `rowid_rewrite_plan.md`); rewrite to explicit PK predicate (or run catch-up in Stage 1). |
| 27 | `worker/src/lib/maintenanceBacklogDrain.ts:423` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 28 | `worker/src/lib/maintenanceBacklogDrain.ts:438` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 29 | `worker/src/lib/pgMirrorTriggerTasks.ts:433` | `pg_mirror_outbox_v1` | `INSERT OR IGNORE INTO` | `forbidden_identifier` | **exclude_self_referential_outbox** | Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written (self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`. |
| 30 | `worker/src/lib/pipelineBatchProgress.ts:10` | `pipeline_stage_runs` | `INSERT INTO` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 31 | `worker/src/lib/pipelineProgress.ts:37` | `pipeline_stage_runs` | `INSERT INTO` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 32 | `worker/src/lib/premarketEventChain.ts:333` | `pipeline_stage_runs` | `UPDATE` | `unsupported_datetime_modifier` | **rewrite_sql** | Builds dynamic modifier via string concat `'+' || ? || ' seconds'`; bind pre-formatted `'+N seconds'` param or ISO timestamp. |
| 33 | `worker/src/lib/premarketReadinessTickets.ts:6` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 34 | `worker/src/lib/retentionColdRestamp.ts:323` | `run_artifacts` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 35 | `worker/src/lib/retentionColdRestamp.ts:331` | `run_artifacts` | `INSERT INTO` | `changes_outside_receipt_guard` | **catchup_only** | Uses SQLite `changes()` outside `<domain>_retention_releases_v1` receipt guard; fail closed and sync via Stage 1 catch-up. |
| 36 | `worker/src/lib/strategyMarginalEdgeV4.ts:1727` | `observability_events` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |
| 37 | `worker/src/lib/updateOrchestrator.ts:4433` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 38 | `worker/src/routes/adminControlRoutes.ts:1234` | `scheduler_execution_tickets_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |

### `core` (3 untranslatable static statements)

| # | File:Line | Table | Verb | Reason | Disposition | Rationale |
|---:|---|---|---|---|---|---|
| 1 | `ml-controller/services/recommendation_service.py:6225` | `daily_recommendations` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 2 | `scripts/backfill.ts:435` | `market_risk` | `INSERT OR REPLACE INTO` | `column_not_whitelisted` | **retire_dead_sql** | Legacy SQL references column(s) absent from current canonical schema; retire dead script or update column list before Stage 2/3. |
| 3 | `worker/src/lib/localMaintenance.ts:320` | `alert_notifications` | `DELETE FROM` | `unsupported_datetime_modifier` | **rewrite_sql** | Uses variable-length SQLite modifier (`-1 year`) blocked by F9 parity guard; rewrite to fixed `'-365 days'` (or catch-up). |

### `paper` (20 untranslatable static statements)

| # | File:Line | Table | Verb | Reason | Disposition | Rationale |
|---:|---|---|---|---|---|---|
| 1 | `tools/repair_paper_3004_odd_lot_fee_20261007.sql:3` | `paper_execution_events` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |
| 2 | `tools/repair_paper_3004_odd_lot_fee_20261007.sql:28` | `paper_positions` | `UPDATE` | `float_literal_arithmetic_unsupported` | **catchup_only** | F13: one-off historical `.sql` repair script with float literal division (`3787.0/31`); not an active runtime writer, catch-up only. |
| 3 | `tools/repair_paper_3004_odd_lot_fee_20261007.sql:38` | `paper_orders` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 4 | `worker/src/lib/l4PortfolioPlan.ts:341` | `l4_portfolio_head_v1` | `UPDATE` | `sum_non_bigint_unsupported` | **catchup_only** | F10: `SUM(REAL)` (Kahan vs IEEE float summation divergence); fail closed and sync affected table via Stage 1 catch-up. |
| 5 | `worker/src/lib/l4Replan.ts:63` | `l4_replan_outbox_v1` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 6 | `worker/src/lib/paperCorporateActions.ts:416` | `paper_positions` | `UPDATE` | `param_in_div_mod_unsupported` | **rewrite_sql** | F11: bare `?` in `/` division (`MAX(0, avg_cost - ?) / ?`); compute adjusted `avg_cost` in TS or cast explicitly, else Stage 1 catch-up. |
| 7 | `worker/src/lib/paperEntryTasks.ts:3040` | `paper_positions` | `INSERT INTO` | `invalid_function_arity` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 8 | `worker/src/lib/paperExitTasks.ts:464` | `paper_execution_events` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 9 | `worker/src/lib/paperExitTasks.ts:537` | `paper_execution_events` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 10 | `worker/src/lib/paperExitTasks.ts:563` | `paper_execution_events` | `UPDATE` | `function_not_whitelisted` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 11 | `worker/src/lib/paperOrderIntent.ts:136` | `paper_settlements` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |
| 12 | `worker/src/lib/paperOrderIntent.ts:142` | `paper_order_intents` | `UPDATE` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 13 | `worker/src/lib/paperSecondBreakoutState.ts:14` | `paper_second_breakout_state_v2` | `INSERT INTO` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 14 | `worker/src/lib/paperSecondBreakoutState.ts:44` | `paper_second_breakout_state_v2` | `UPDATE` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 15 | `worker/src/lib/paperSecondBreakoutState.ts:84` | `paper_second_breakout_state_v2` | `UPDATE` | `json_extract_table_column_unsupported` | **catchup_only** | F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG; never loosen whitelist — sync via Stage 1 catch-up (or read-modify-write JSON in TS for Stage 3). |
| 16 | `worker/src/lib/paperSellTransaction.ts:19` | `paper_settlements` | `INSERT INTO` | `function_not_whitelisted` | **rewrite_sql** | Uses SQLite `last_insert_rowid()` inside `INSERT` subquery; rewrite to pass explicit `order_id` or `RETURNING id` (Stage 1 catch-up until rewritten). |
| 17 | `worker/src/lib/paperSettlementTasks.ts:13` | `paper_accounts` | `UPDATE` | `sum_non_bigint_unsupported` | **catchup_only** | F10: `SUM(REAL)` (Kahan vs IEEE float summation divergence); fail closed and sync affected table via Stage 1 catch-up. |
| 18 | `worker/src/lib/paperWorkerTasks.ts:252` | `paper_daily_snapshots` | `INSERT INTO` | `comment_not_allowed` | **rewrite_sql** | Inline SQL `--` comment blocked by §10-4 security lexer; strip the 1-line comment from the TS template literal. |
| 19 | `worker/src/lib/premarketEventChain.ts:147` | `pending_buy_runs` | `INSERT INTO` | `insert_select_missing_identity` | **catchup_only** | A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`; use Stage 1 keyrange/append-only catch-up (or rewrite to `INSERT ... VALUES` with explicit PK in Stage 3). |
| 20 | `worker/src/lib/premarketInfraHaltRebuild.ts:351` | `l4_portfolio_head_v1` | `UPDATE` | `sum_non_bigint_unsupported` | **catchup_only** | F10: `SUM(REAL)` (Kahan vs IEEE float summation divergence); fail closed and sync affected table via Stage 1 catch-up. |

### `research` (0 untranslatable static statements)

None — 100% of extracted static DML statements translate cleanly (`ok`).

### `execution` (0 untranslatable static statements)

None — 100% of extracted static DML statements translate cleanly (`ok`).

## 5. Unextracted Dynamic / Interpolated Entries in X-2 `static_writers` (Full 662/662 Reconciliation)

X-2's `static_writers` (`writes_domain_db == True`) includes SQL statements assembled via runtime string interpolation (e.g. `IN (${placeholders})`, `f"... {where} ..."`, `"INSERT ... VALUES " + ...`). Those cannot be extracted as standalone pure static literals; at Stage 1 runtime the translator receives the concrete expanded SQL emitted by the caller (so plain `IN (?, ?)` translates `ok`, while interpolated complex fragments fall back to `catchup_only`). Every unextracted entry is listed below:

### `market` unextracted (14)

| # | File:Line | Table | Verb | Reason | Disposition |
|---:|---|---|---|---|---|
| 1 | `ml-controller/scripts/repair_training_price_gaps.py:45` | `stock_prices` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 2 | `ml-controller/services/finlab_canonical_materializer.py:2958` | `source_quality_metrics` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 3 | `ml-controller/services/finlab_canonical_materializer.py:3013` | `source_quality_metrics` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 4 | `ml-controller/services/finlab_canonical_materializer.py:3019` | `source_quality_metrics` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 5 | `tools/d1/backfill_momentum_pool_definition.py:25` | `screener_momentum_snapshots` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 6 | `tools/d1/backfill_momentum_pool_definition.py:84` | `screener_momentum_snapshots` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 7 | `tools/d1/backfill_us_session_date.py:123` | `us_market_signals` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 8 | `tools/finlab_paper_benchmark_backfill.py:160` | `stock_prices` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 9 | `tools/finlab_paper_benchmark_backfill.py:169` | `canonical_market_daily` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 10 | `tools/finlab_paper_benchmark_backfill.py:207` | `stock_prices` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 11 | `tools/finlab_paper_benchmark_backfill.py:232` | `canonical_market_daily` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 12 | `tools/materialize_external_evidence_once.py:648` | `external_evidence_items` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 13 | `tools/materialize_external_evidence_once.py:685` | `theme_signals` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 14 | `tools/materialize_external_evidence_once.py:718` | `stock_theme_features` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |

### `ops` unextracted (32)

| # | File:Line | Table | Verb | Reason | Disposition |
|---:|---|---|---|---|---|
| 1 | `ml-controller/pg_mirror/outbox.py:833` | `pg_mirror_outbox_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 2 | `ml-controller/scripts/ops_ledger_retention.py:71` | `data_retention_run_items` | `DELETE FROM` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 3 | `ml-controller/scripts/ops_ledger_retention.py:73` | `data_retention_runs` | `DELETE FROM` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 4 | `ml-controller/scripts/plan_future_scheduler_ticket_repair.py:50` | `scheduler_execution_tickets_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 5 | `tools/screener_funnel_universe_backfill.ts:181` | `screener_funnel_items` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 6 | `tools/screener_funnel_universe_backfill.ts:232` | `screener_funnel_items` | `DELETE FROM` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 7 | `tools/screener_funnel_universe_backfill.ts:343` | `screener_funnel_items` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 8 | `tools/screener_l05_receipt_backfill.ts:184` | `screener_funnel_items` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 9 | `tools/screener_l05_receipt_backfill.ts:194` | `screener_funnel_items` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 10 | `tools/screener_l05_receipt_backfill.ts:400` | `screener_funnel_items` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 11 | `tools/screener_l05_receipt_backfill.ts:401` | `screener_funnel_items` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 12 | `tools/screener_l05_receipt_backfill.ts:402` | `screener_funnel_items` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 13 | `worker/src/lib/dataDomainWriterEpoch.ts:41` | `data_domain_writer_epochs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 14 | `worker/src/lib/dataDomainWriterEpoch.ts:44` | `data_domain_table_writer_epochs` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 15 | `worker/src/lib/pipelineL3SealAcceptance.ts:43` | `scheduler_execution_tickets_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 16 | `worker/src/lib/pipelineStageLease.ts:432` | `pipeline_stage_runs` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 17 | `worker/src/lib/pipelineStageLease.ts:452` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 18 | `worker/src/lib/pipelineStageLease.ts:484` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 19 | `worker/src/lib/pipelineStageLease.ts:502` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 20 | `worker/src/lib/pipelineStageLease.ts:620` | `pipeline_stage_runs` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 21 | `worker/src/lib/pipelineStageLease.ts:640` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 22 | `worker/src/lib/pitResidualFunnelEnrichment.ts:274` | `screener_funnel_items` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 23 | `worker/src/lib/postScreenerContinuation.ts:335` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 24 | `worker/src/lib/postScreenerContinuation.ts:381` | `pipeline_stage_runs` | `INSERT OR IGNORE INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 25 | `worker/src/lib/postVerifyTaskCheckpoint.ts:191` | `post_verify_task_receipts_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 26 | `worker/src/lib/postVerifyTaskCheckpoint.ts:235` | `post_verify_task_receipts_v1` | `INSERT OR IGNORE INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 27 | `worker/src/lib/postVerifyTaskCheckpoint.ts:237` | `post_verify_task_receipts_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 28 | `worker/src/lib/premarketEventChain.ts:247` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 29 | `worker/src/lib/schedulerExecutionTickets.ts:430` | `scheduler_execution_tickets_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 30 | `worker/src/lib/strategyLearningRunState.ts:677` | `pipeline_stage_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 31 | `worker/src/lib/weeklyResearchRunFence.ts:52` | `scheduler_locks` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 32 | `worker/src/routes/adminControlRoutes.ts:1135` | `scheduler_execution_tickets_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |

### `core` unextracted (5)

| # | File:Line | Table | Verb | Reason | Disposition |
|---:|---|---|---|---|---|
| 1 | `ml-controller/services/recommendation_service.py:5949` | `daily_recommendations` | `DELETE FROM` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 2 | `tools/finlab_paper_benchmark_backfill.py:151` | `stocks` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 3 | `tools/finlab_v4_remote_backfill.py:5053` | `stocks` | `INSERT INTO` | `non_sql_regex_pattern` | `non_sql_regex_filter` |
| 4 | `tools/finlab_v4_remote_backfill.py:5054` | `stocks` | `INSERT INTO` | `non_sql_regex_pattern` | `non_sql_regex_filter` |
| 5 | `worker/src/lib/marketScreener.ts:5457` | `stocks` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |

### `paper` unextracted (10)

| # | File:Line | Table | Verb | Reason | Disposition |
|---:|---|---|---|---|---|
| 1 | `worker/src/lib/p5Recovery.ts:106` | `paper_p5_rearms_v1` | `INSERT INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 2 | `worker/src/lib/paperOrderIntent.ts:80` | `paper_order_intents` | `INSERT OR IGNORE INTO` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 3 | `worker/src/lib/paperOrderIntent.ts:96` | `paper_order_intents` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 4 | `worker/src/lib/premarketInfraHaltRebuild.ts:529` | `l4_portfolio_head_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 5 | `worker/src/lib/premarketInfraHaltRebuild.ts:535` | `l4_portfolio_plans_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 6 | `worker/src/lib/premarketInfraHaltRebuild.ts:541` | `l4_portfolio_plans_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 7 | `worker/src/lib/premarketInfraHaltRebuild.ts:547` | `paper_daily_plan_reviews_v1` | `DELETE FROM` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 8 | `worker/src/lib/premarketInfraHaltRebuild.ts:553` | `l4_replan_outbox_v1` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 9 | `worker/src/lib/premarketInfraHaltRebuild.ts:564` | `pending_buy_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 10 | `worker/src/lib/premarketInfraHaltRebuild.ts:570` | `pending_buy_runs` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |

### `research` unextracted (3)

| # | File:Line | Table | Verb | Reason | Disposition |
|---:|---|---|---|---|---|
| 1 | `ml-controller/strategy_mining_job_main.py:1488` | `strategy_mining_candidates` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 2 | `ml-controller/strategy_mining_job_main.py:1494` | `strategy_backtest_results` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |
| 3 | `ml-controller/strategy_mining_job_main.py:1500` | `strategy_promotion_ledger` | `UPDATE` | `dynamic_interpolated_sql_template` | `catchup_only` |

### `execution` unextracted (0)

None — 100% of X-2 `static_writers` extracted as pure static literals.

## 6. Golden Corpus Summary

- **File**: `scripts/cloudsql/pg_mirror_6domain_golden_corpus.json` (`stockvision-pg-mirror-6domain-corpus-v1`)
- **Total cases**: `62`
- **By status**: `ok=26`, `unsupported=36`
- **By domain**: `market=14`, `ops=17`, `core=9`, `paper=11`, `research=5`, `execution=6`
- **By category**: `a10_identity=4`, `a3_or_ignore=2`, `a3_or_replace=1`, `a8_types=1`, `a9_clock_tz=4`, `domain_dml=7`, `glob_like=1`, `injection_reject=30`, `retention_batch_companion=6`, `unsupported_syntax=6`
