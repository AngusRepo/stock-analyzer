# Cloud SQL S1 Stage 0 Tooling (`scripts/cloudsql/`)

Offline migration tooling, schema verification, dialect audit, and formal Cloud SQL runbooks for the D1 -> Cloud SQL PostgreSQL 16 migration (SPEC: `output/cloudsql-s1-stage0-20261214/SPEC.md`, Guardrails: `output/eval-learning-db-cloudsql-20261210/migration-guardrails.md`).

> **Why `scripts/cloudsql/`?**
> Placed outside `worker/` and `tools/` so Stage 0a PRs trigger **0** Worker/Pages/monitoring/controller/Modal CD pipelines and **0** native identity hits (`release_admission.classify` -> `reuse`). Do NOT add `__init__.py` or a shared `conftest.py`; each test inserts `scripts/cloudsql` into `sys.path` directly.

---

## Stage 0a -> Stage 0b Execution Order

### Stage 0a (Offline Tooling, 0 Cloud Cost, 0 Prod Writes)
1. **S0-1 (Schema Capture + Logical Schema + SQLite Diff)**:
   - Generate repo logical schemas for all 7 domains (`--source repo --rev c655b4b6`) so S0-2, S0-3, and S0-5 can build against real data.
   - After S0-1 CR passes, M1-c runs `capture_prod_schema.py --apply` inside the Saturday 09:30-13:30 TW whitelist window (sharing `.export_d1.lock`) to capture prod `sqlite_master` + `sqlite_sequence` across all 7 domains.
   - Run `schema_logical.py --diff` (prod vs repo) and resolve any `needs_sa_decision` prod-only objects with SA before Stage 0b.
2. **S0-2 (PG DDL Builder + PG Catalog Diff)**:
   - Compile logical schema JSON into per-domain PostgreSQL 16 DDL bundles (`00_schema_compat.sql`, `10_tables.sql`, `20_indexes.sql`, `30_foreign_keys.sql`, `50_identity_setval.sql`) using `LC_COLLATE='C'` / `LC_CTYPE='C'`.
   - Verify 0 diff via `pg_catalog_diff.py` on local PG 16 (`CLOUDSQL_TEST_PG_DSN`).
3. **S0-3 (Trigger Translator + Error Contract)**:
   - Translate all SQLite triggers into `40_triggers.sql`, verify `P0001` error contract (`trigger_error_contract.json`) and `pg_error_normalizer.py`.
4. **S0-4 (SQLite Dialect Audit — Read-Only Plan)**:
   - Inventory `rowid`, `last_row_id`, `SELECT *` on `legacy_rowid` tables, and A3 dialect counts (`--baseline` ratchet) with 0 production code edits.
5. **S0-5 (7-Domain Export/Load + A8 Type Scan + Catch-Up Classification)**:
   - Verify keyset exporter (`--local`), PG loader (`00 -> 10 -> COPY -> 20 -> 30 -> 40 -> 50`), A8 type anomaly scan, and `catchup_class.json`.
6. **S0-6 (Formal Cloud SQL Runbook + Roles + Maint Scan + Working Set)**:
   - Verify formal instance runbook (`plan`/`create`/`readback`/`create-db`/`update-deny-period`), `NOLOGIN` roles (`roles.sql`), C3b maintenance collision scan, and working-set threshold evaluator.

### Stage 0b (M1-c Executed, Wei Go Required)
1. Provision formal Cloud SQL PG 16 instance (`cloudsql_formal_runbook.sh create` + `readback` + `create-db` with `LC_COLLATE='C'` + apply `roles.sql`).
2. Run weekend-whitelisted keyset export (`export_d1_domain.py`, order: `learning` -> `market` -> `ops`/`core`/`paper`/`research`/`execution`), offline `scan_types.py` (G4), and `load_pg_domain.py` (G5/G8).
   - **PG-only performance indexes (`PG_ONLY_INDEXES`)**: `build_pg_ddl.py` automatically appends PG-only indexes (such as Card #979 `learning.idx_pred_p7_r33_valid_pg` on `learning.predictions`) into `20_indexes.sql`, so every `load_pg_domain.py` load/reload installs them automatically. For online zero-downtime apply on an already-loaded instance without reloading, run ONLY via `psql -v ON_ERROR_STOP=1 -f scripts/cloudsql/pg_migrations/pg_only/0001_learning_p7_r33_partial_index.sql` (without `-1` / `--single-transaction`), which drops any leftover `NOT indisvalid` index before running `CREATE INDEX CONCURRENTLY` and readback-verifies `indisvalid = true` plus exact key columns, sort/NULLS direction, `INCLUDE` columns, and `WHERE` predicate.
3. Run `pg_catalog_diff.py` (G1 — verifies every `PG_ONLY_INDEXES` entry's table, key columns, sort/NULLS direction, `INCLUDE` columns, `WHERE` predicate, and `pg_index.indisvalid = true`), trigger & constraint live tests (G2/G3), and `measure_working_set.py` (G10) -> submit 2c8g vs 4c16g AQ to Wei.

---

## CLI Summary (S0-1 .. S0-6)

| Sub-card | Script / File | Purpose & Typical Invocation |
|---|---|---|
| **S0-1** | `capture_prod_schema.py` | Read-only prod D1 `sqlite_master` + `sqlite_sequence` capture (`--plan` default, 0 remote calls; `--apply` weekend-gated with `.export_d1.lock`, EXPLAIN + `MAX(rowid) <= 1000`, `DEFAULT_ROWS_READ_BUDGET = 3000` with `2x` circuit breaker = `6000`). |
| **S0-1** | `schema_logical.py` | Extract SPEC §3 #3 v2 logical schema JSON (incl. `autoincrement`, `strict`, `collate`, FK `deferrable`/`initially_deferred`, trigger `creation_order`) and run item-by-item prod-vs-repo `--diff` (`--fail-on-diff` gate). |
| **S0-1** | `s1_exclusions.json` | Committed S1 exclusion & system-object whitelist (`core.stock_analysis_reports`, `idx_strategy_decision_log_ref_v2_pending`, `d1_migrations`, `_cf_*`, `sqlite_*`, `legacy_rowid`, NaN CHECK). |
| **S0-2** | `build_pg_ddl.py`, `sqlite_expr_to_pg.py`, `pg_catalog_diff.py` | Generate PG 16 DDL bundles per domain + translate SQLite CHECK/WHERE/expression syntax + verify PG catalog parity (including `datcollate = 'C'`). |
| **S0-3** | `translate_triggers.py`, `trigger_error_contract.json`, `pg_error_normalizer.py` | Translate SQLite triggers to `40_triggers.sql` + committed `RAISE(ABORT)` error string contract + `P0001` reference normalizer. |
| **S0-4** | `scan_sqlite_dialect.py` | Static `rowid` / `last_row_id` / `SELECT *` / A3 dialect audit & `--baseline` ratchet (0 prod code edits). |
| **S0-5** | `export_d1_domain.py`, `load_pg_domain.py`, `scan_types.py` | Domain-agnostic keyset D1 exporter (rowid + WITHOUT ROWID PK keyset), PG loader with `setval` + `nextval` readback, and A8 offline JSONL type anomaly scanner. |
| **S0-6** | `cloudsql_formal_runbook.sh`, `roles.sql`, `maint_window_scan.py`, `measure_working_set.py` | Formal Cloud SQL lifecycle runbook (never auto-deletes on failure), 4 `NOLOGIN` roles, C3b Saturday maintenance collision scan, and working-set sizing report. |

---

## Output Directory & Committed File Policy (E1, E3)

- **Generated artifacts** (prod captures, logical schemas, diffs, DDL bundles, JSONL exports, type reports, rewrite plans) MUST be written to FireCuda:
  `/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/`
  and MUST **NOT** be committed to git.
- **Committed JSON config/contract/inventory & curated X-1 diff files under `scripts/cloudsql/`**:
  1. `scripts/cloudsql/s1_exclusions.json` (S0-1)
  2. `scripts/cloudsql/trigger_error_contract.json` (S0-3)
  3. `scripts/cloudsql/learning_writer_inventory.json` (S1-0 writer ratchet inventory & per-process table lists)
  4. `scripts/cloudsql/learning_pg_migration_manifest.json` (S1-0 Q4 learning D1→PG migration baseline manifest)
  5. `scripts/cloudsql/s1_0_verification_evidence.json` (S1-0 path:line verification evidence)
  6. `scripts/cloudsql/catchup_keyrange_overrides.json` (S1-0 draft bounded catch-up windows for `full` tables)
  7. `scripts/cloudsql/schema_diffs/diff_{ops,core,paper,research,execution}_20261219.md` (Card #944 / X-1 sanitized 5-domain prod-vs-repo disposition reports; raw `*.json` diffs remain on FireCuda)
- **Capture Rows-Read Budget Derivation (Card #944 / #799 12/22 #4)**:
  - 2026-12-19 prod capture actual across 7 domains: `1,491` rows_read (`1,331` `sqlite_master` objects + `73` `sqlite_sequence` rows + `87` EXPLAIN/estimate/scan overhead) vs old `1,500` budget (only 9 rows left).
  - Current `origin/main` (`d1e77e7e8`) projected 7-domain `sqlite_master`: `1,351` rows (`+20` net objects from post-12/19 migrations `ops/0036`, `paper/0016`, `learning/0086`) -> projected `1,511` rows_read.
  - Formula: `ceil(max(1491, 1511) * 1.5 / 1000) * 1000 = 3000` (`DEFAULT_ROWS_READ_BUDGET = 3000`, `1.99x` baseline, `+1,489` rows headroom; `2x` circuit breaker = `6,000`). Per-domain `MAX(rowid)` gate remains `1,000` (largest domain `learning` observed `674`, 67.4%).
- **Public Repo Hygiene (E1)**: NEVER commit real GCS bucket names, GCP project IDs/numbers, IP addresses, Cloudflare account IDs, D1 UUIDs, or live connection strings.

---

## Local PostgreSQL 16 Setup (macOS / FireCuda)

Stage 0 live PG tests (`S0-2`, `S0-3`, `S0-5`, `S0-6`) use Homebrew `postgresql@16` with data stored on FireCuda and `C` collation matching production:

```bash
brew install postgresql@16
/opt/homebrew/opt/postgresql@16/bin/initdb \
  -D /Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/pgdata \
  --locale=C --encoding=UTF8

/opt/homebrew/opt/postgresql@16/bin/pg_ctl \
  -D /Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/pgdata \
  -o "-h localhost -p 54329" \
  -l /Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/pg.log start
```

- Live PG test suites read `CLOUDSQL_TEST_PG_DSN` from the environment and **fail closed (never silently skip)** if unset.
- Pure offline unit tests (such as `test_capture_prod_schema.py` and `test_schema_logical.py`) require no running database:

```bash
/Volumes/FireCuda/CloudCode/venv-eval-581-pg/bin/python -B -m pytest \
  -p no:cacheprovider \
  scripts/cloudsql/tests/test_capture_prod_schema.py \
  scripts/cloudsql/tests/test_schema_logical.py -v
```

Offline unit tests under `scripts/cloudsql/tests/test_*.py` (excluding `*_live.py` and `-m "not live_pg and not local_wrangler"`) also run automatically in GitHub CI (`ci/run_suite.sh`, `controller-1` shard).

---

## Per-Statement Write Lock Auditor (Card #1028)

- **Auditor**: `scripts/cloudsql/audit_per_statement_write_locks.py` (regenerate committed JSON/MD snapshots with `--write`).
- **Ratchet & Exemptions**: `scripts/cloudsql/tests/test_per_statement_write_lock_ratchet.py` + `scripts/cloudsql/per_statement_write_lock_exemptions.json` (one entry per unverified daily statement with `owner` + `reason`, plus tracked `pg_native_writes_not_audited`; ceilings may only shrink).
- **Live PG16 Runtime Evidence**: `scripts/cloudsql/pg16_runtime_lock_evidence.json` (bound by `lock_code_fingerprints`; stale evidence automatically expires to `unproven` when locking code changes).
- **Known Static-Analysis False-Positive Boundaries (fail-strict, no prod workaround required)**:
  1. **Aliased imports** — importing transaction/lock helpers under an alias (e.g., `with_domain_transaction as tx` or `import { withDomainTransaction as tx }`) is not recognized by the static AST/regex matcher; keep canonical helper names (`with_domain_transaction`, `run_in_domain_transaction`, `advisory_lock`, `withDomainTransaction`, `advisoryLock`).
  2. **Helper-generated lock specs/keys** — returning lock lists or lock keys from a helper function instead of writing inline `advisory_lock(...)` / `advisoryLock(...)` calls at the transaction site is conservatively flagged as unverified/missing lock; construct lock specs inline at the transaction boundary (or prove via live PG16 runtime evidence).
