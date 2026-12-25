# Card #953 (P0) Pilot Migration Timing Log & P1–P4 Schedule Recalculation

- **Spec**: `output/cloudsql-pg-native-cutover-20261225/SPEC.md`
- **Pilot Domains**: `execution` (5 files, 29 SQL statements) + `research` (15 files, 52 SQL statements incl. `sqlite_master` trigger check) = **81 SQL statements across 20 files**
- **Measurement Date**: 2026-12-25 (real wall-clock execution during Card #953 P0, verified on local SQLite + PostgreSQL 16.16 `LC_COLLATE='C'`)

## 1. Honest Measured Pilot Timing (`execution` + `research`)

| Phase / Domain | Files | Total Stmts | Auto-Draft (`yes`) | Manual (`no`) | Code Migration Time | Parity Test & Debug Time | Total End-to-End | Avg / Stmt |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `execution` (5 files) | 5 | 29 | 28 | 1 | 2.0 min | 4.5 min | 6.5 min | 13.4 s |
| `research` (15 files) | 15 | 52 | 41 | 11 | 3.7 min | 6.5 min | 10.2 min | 11.8 s |
| **Pilot Total** | **20** | **81** | **69 (85.2%)** | **12 (14.8%)** | **5.7 min** | **11.0 min** | **16.7 min** | **12.4 s** |

### Per-File Breakdown

| Domain | File | Reads | Writes | Auto | Manual | Key PG16 Rewrite Notes |
|---|---|---:|---:|---:|---:|---|
| `execution` | `ml-controller/services/broker_execution_repository.py` | 11 | 12 | 22 | 1 | Explicit column projection (A10 `legacy_rowid` caught live!), `$1::text IS NOT NULL` casts (`42P18`), `MAX()`→`GREATEST()`, `CURRENT_TIMESTAMP`→UTC `to_char`, static split of dynamic `unmatched_only` branch |
| `execution` | `worker/src/lib/dailyExecutionPaperLineage.ts` | 2 | 0 | 2 | 0 | `sv_compat.sqlite_date(...)` for `date(event_time)=date(?)` |
| `execution` | `worker/src/lib/riskAudit.ts` | 0 | 2 | 2 | 0 | `datetime('now','-90 days')`→UTC `to_char(statement_timestamp()...)` |
| `execution` | `worker/src/lib/shadowEvidenceClocks.ts` | 1 | 0 | 1 | 0 | `date('now','-30 days')`→UTC `to_char` |
| `execution` | `worker/src/monitoring/evidenceClocks.ts` | 1 | 0 | 1 | 0 | Simple parameterized `SELECT`, preserves `monitoring_isolated()` |
| `research` | `ml-controller/graphs/weekly_audit_graph.py` | 2 | 0 | 2 | 0 | Async `routed_async_query` |
| `research` | `ml-controller/routers/backtest.py` | 3 | 0 | 3 | 0 | Async `routed_async_query` |
| `research` | `ml-controller/scripts/backfill_research_trial_ledger.py` | 0 | 1 | 0 | 1 | Added `--dialect pg` emitting `research.<table>` |
| `research` | `ml-controller/services/backtest_result_store.py` | 1 | 1 | 2 | 0 | `INSERT OR IGNORE`→`ON CONFLICT DO NOTHING` |
| `research` | `ml-controller/services/backtest_service.py` | 0 | 1 | 1 | 0 | `INSERT OR REPLACE`→`ON CONFLICT (run_date, strategy, timerange) DO UPDATE` (A3) |
| `research` | `ml-controller/services/monte_carlo_service.py` | 2 | 1 | 3 | 0 | `INSERT OR IGNORE`→`ON CONFLICT DO NOTHING` |
| `research` | `ml-controller/services/pbo_audit_store.py` | 0 | 1 | 1 | 0 | `INSERT OR REPLACE`→`ON CONFLICT (run_date, source) DO UPDATE` (A3) |
| `research` | `ml-controller/services/pbo_service.py` | 4 | 2 | 6 | 0 | `INSERT OR IGNORE`→`ON CONFLICT DO NOTHING` |
| `research` | `ml-controller/services/promotion_service.py` | 3 | 0 | 3 | 0 | Standard `routed_query` |
| `research` | `ml-controller/services/research_trial_ledger.py` | 3 | 1 | 0 | 4 | Manual `pg_trigger`/`pg_get_triggerdef`/`pg_get_functiondef` for `sqlite_master` trigger check + 3-table allowlist static SQL |
| `research` | `ml-controller/strategy_mining_job_main.py` | 7 | 11 | 12 | 6 | Preserved Board #636 static-SQL AST contract via `try_routed_pg_query`; A3 `INSERT OR REPLACE` resets omitted nullable cols; dynamic `IN ($1..$k)` chunks |
| `research` | `worker/src/lib/observabilityEvents.ts` | 1 | 0 | 1 | 0 | Standard `routedQueryFirst` |
| `research` | `worker/src/lib/paperDrawdownCheck.ts` | 2 | 0 | 2 | 0 | CTE + `sv_compat.json_valid` / `sv_compat.json_extract` |
| `research` | `worker/src/lib/strategyPortfolioMetrics.ts` | 1 | 0 | 1 | 0 | Standard `routedQueryAll` |
| `research` | `worker/src/routes/dashboardReadRoutes.ts` | 4 | 0 | 4 | 0 | `LEFT JOIN pbo_results` + 3 latest reads |

### Real Defects Caught During Live PG16 Parity Verification (Why Verification Took 2x Coding Time)
1. **A10 `legacy_rowid` column leakage on `SELECT *` / `RETURNING *`**: Live PG16 immediately flagged `column_schema_mismatch` on `broker_execution_intents`/`legs`/`events` because `TEXT PK` tables carry `legacy_rowid` in PG16 DDL. Fixed by explicit column lists in PG-native SQL.
2. **PG `42P18` (`indeterminate_datatype`) on nullable `$N IS NOT NULL`**: `WHERE (? IS NOT NULL AND broker_order_id=?)` requires explicit `::text` casts (`$1::text IS NOT NULL`) when bound params can be `None`.
3. **Board #636 static-SQL AST contract**: `test_strategy_mining_canary_mode.py` requires every `d1_client.query(...)` to take a static `SELECT` literal directly — solved cleanly via `try_routed_pg_query(...)` without touching the contract test.
4. **X-2 writer ratchet context window**: Shifting lines near `backfill_research_trial_ledger.py` changed `sql_features` detection; keeping `main()` compact preserved 100% X-2 ratchet parity.

## 2. Empirical Rate Model & P1–P4 Recalculation (For 12/27–12/28 Review)

From the pilot (plus complexity multiplier for heavier domains containing `json_each`, `rowid`, `INDEXED BY`, multi-table atomic transactions, and `new-grant` gates):
- **Effective pilot rate (coding + local PG16 parity, excluding CR/prod replay)**:
  - Auto-drafted (`yes`): ~0.15 min/stmt (~9 s)
  - Manual rewrite (`no`): ~0.50 min/stmt (~30 s) for simple dynamic SQL; **~1.5–2.5 min/stmt** for complex `json_each` / `rowid` / `INDEXED BY` / multi-statement CAS transactions (`paper`, `learning`).
- **Critical caveat**: The pilot domains (`execution` + `research`) had **0 `json_each`**, **0 `INDEXED BY`**, **0 `rowid`**, and **0 atomic multi-table CAS**, yet `execution` STILL triggered **`identity=new-grant`** (`worker/src/lib/dailyExecutionPaperLineage.ts`, `worker/src/lib/riskAudit.ts`, `worker/src/lib/pgNativeRouting.ts` are in Paper native-identity closure!). P1 (`learning`) and P4 (`paper`) have ALL of those plus additional `new-grant` / R4 gates.

| Stage | Domain(s) | Files | Reads | Writes | Total Stmts | Auto (`yes`) | Manual (`no`) | Est. Agent Coding + Local PG16 Parity | Est. CR + Fix Rounds + Tests | Key Risk Drivers |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| P0 (Done) | `execution` + `research` | 20 | 47 | 33 | 80 (+1 meta) | 69 | 12 | **16.7 min (actual)** | 1 CR round | Pilot baseline (**`identity=new-grant`**: `dailyExecutionPaperLineage.ts`, `riskAudit.ts`, `pgNativeRouting.ts`) |
| P1 | `learning` | 249 | 776 | 302 | 1,078 | 795 (73.7%) | 283 | ~6–9 hr (split into 4–5 PRs) | 1.5–2 days | Largest volume; `json_each`, `INDEXED BY`, `rowid`, 12/30 dual-write coexistence |
| P2 | `market` + `core` | 242 | 610 | 144 | 754 | 529 (70.2%) | 225 | ~4.5–7 hr (split into 3–4 PRs) | 1–1.5 days | `finlab` proxy/direct REST paths, `canonical_*` dynamic materializer |
| P3 | `ops` | 178 | 401 | 324 | 725 | 577 (79.6%) | 148 | ~3.5–5.5 hr (split into 2–3 PRs) | 1 day | `opsChainStageState`, retention ledgers, `artifactLifecycle` dynamic scrub |
| P4 | `paper` | 113 | 304 | 131 | 435 | 374 (86.0%) | 61 | ~3.5–5 hr (split into 2–3 PRs) | 1.5–2 days | **Highest risk**: live orders/positions/settlement, #524 atomic CAS (`BEGIN..COMMIT` + `FOR UPDATE`), **`new-grant` + R4 receipt** |
| Shared | `multi_domain` + `system_meta` | 73* | 124 | 14 | 138 | 0 (0%) | 138 | ~3–4 hr | Included above | Retention engines, `sqlite_master` introspection, cross-domain helpers |
| **Remaining Total** | **P1–P4 + Shared** | **~530 unique** | **2,215** | **915** | **3,130** | **2,275 (72.7%)** | **855 (27.3%)** | **~21–31 agent-hours** | **~5–6 calendar days** | **Schedule tightness is CR + 3-day prod replay + 1/3 freeze, NOT raw SQL typing speed** |

### Schedule Feasibility Signal for 12/28 Report to Wei
- **Code + local PG16 parity by 12/31 12:00**: **Achievable if parallelized** (3–4 parallel PR streams per stage, splitting P1 `learning` into 4–5 sub-PRs and P2/P3/P4 into 2–3 sub-PRs each) AND if CR turnaround stays under ~4–6 hours per PR.
- **Highest schedule risks for 1/9 cutover**:
  1. **`paper` (P4)**: touches native-identity / allocator / L3 closure (`new-grant` + R4 receipt) and trading-path atomic CAS — any defect discovered after the **1/3 02:00 controller freeze** cannot deploy until after monthly training completes!
  2. **`learning` (P1)**: 1,078 statements across 249 files; coexists with 12/30 Stage 1 dual-write activation.
  3. **Low-risk fast-cutover candidates** (if partial cutover is evaluated on 1/6): `execution`, `research`, `ops`, `core`, `market` can cut independently per domain (`db:routing:v1:<domain>`) without forcing all 7 domains into one big-bang weekend if `paper` or `learning` misses any gate!
