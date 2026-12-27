# P5 Operator Runbook: Weekend Cloud SQL Cutover, PG→D1 Backfill & 30-Minute Rollback (Card #958 r2)

> **Audience**: M1-c operator (with explicit **Wei go** required before every production mutation step).
> **Cutover Import Order (SPEC §8 #2)**: `core → market → research → execution → ops → paper`.
> **Rollback Write-Back Order (SA #2)**: `execution → paper → core → research → market → ops`.
> **Single Consolidated Switch Tool (SA #5)**: `scripts/cloudsql/pg_native_routing_switch.py` (`p5_switch_routing.py` deleted).
> **Runtime KV Registry (SA #8)**: All 7 `db:routing:v1:<domain>` keys + `db:routing:strict` are registered in `scripts/cloudsql/kv_routing_runtime_registry.json` (`runtime_owned`, drift alert-only, never auto-writeback).
>
> **Hygiene Invariant**: Never log or paste raw DSNs, passwords, GCP project IDs, service account emails, IPv4 addresses, account IDs, or financial amounts. Every tool enforces automatic redaction before writing receipts.
>
> **Global Failure Rule (SA #10 / CR #26)**: On ANY failure, keep ALL writers & schedulers paused, do NOT re-run with any skip flag, save the partial receipt (`FREEZE_INCOMPLETE` / `SWITCH_INCOMPLETE` / `ROLLED_BACK_SLA_MISSED`), and escalate to M1-c / Wei. Partial cutover failure **NEVER auto-rolls back**.

---

## 0. Pre-Cutover Prerequisites (Complete Before 1/9 Cutover Window)

| # | Requirement | Owner | Exact Command & Verification |
|---|---|---|---|
| **P0.1** | **1/2 (Sat) Trial Import to `sv_trial_20270102` (SA #7, CR #20, #21)**: Run the full 6-domain ordered trial import into dedicated DB **`sv_trial_20270102`** (NEVER prod DB `stockvision` which runs `learning` dual-write from 12/30!). Record per-domain export/import/verify timing & working set. Use `sv_trial_20270102` for 1/4–1/8 replay, deletion drill, and 08:45 latency checks. **Dropping `sv_trial_20270102` later requires explicit `Wei go`.** | M1-c (`Wei go`) | 1) Capture prod D1 schemas (Sat 09:30–13:30 TW whitelist; Sunday requires `--allow-sunday --sunday-drain-proof <file>` per CR #22):<br>`python3 scripts/cloudsql/capture_prod_schema.py --domains core,market,research,execution,ops,paper --apply --out-dir <SCRATCH>/prod_schema_20270102`<br>2) Create DB `sv_trial_20270102` (`LC_COLLATE=C`), then run trial import (`--trial` enforces `sv_trial_20270102`):<br>`python3 scripts/cloudsql/p5_export_import.py --mode prod --trial --apply --go --formal-db sv_trial_20270102 --formal-proxy-port <PORT> --prod-schema-dir <SCRATCH>/prod_schema_20270102 --work-dir <SCRATCH>/p5-trial --deny-periods-json <SCRATCH>/deny_periods.json --out <SCRATCH>/p5-trial/receipt.json` |
| **P0.2** | **Extend Cloud SQL Maintenance Deny Period (before 1/8)** (`#798` §9, CR #19): `2027-01-09 12:00 TW` (`04:00 UTC`) is the weekly Cloud SQL maintenance window. Extend deny period to cover `2027-01-09..2027-01-11` (`Wei go` required). Advance to cover `2027-02-06` in a separate post-cutover patch (Section 4). | M1-c (`Wei go`) | `gcloud sql instances patch stockvision-pg-formal --deny-maintenance-period-start-date=2027-01-02 --deny-maintenance-period-end-date=2027-01-11 --deny-maintenance-period-time=00:00:00`<br>Readback: `gcloud sql instances describe stockvision-pg-formal --format='json(settings.denyMaintenancePeriods)' > <SCRATCH>/deny_periods.json` |
| **P0.3** | **PR #976 Roles, W4 Least-Privilege Grants & Hyperdrive (CR #23)**: Apply `roles_w4.sql` and `grants_w4.sql` on `stockvision` (single `sv_trade` Worker role + single Hyperdrive binding on both Main Worker and Monitoring Worker; Controller & Jobs deployed with `DB_ROUTING_STRICT=true`; `pg_migrate.py check-ci` & live ledger clean). | M1-c (`Wei go`) | Apply `scripts/cloudsql/roles_w4.sql` & `scripts/cloudsql/grants_w4.sql` via Auth Proxy (`apply_formal_sql.py`), verify `sv_trade` / `sv_controller` / `sv_readonly` grants, and save `<SCRATCH>/receipts/infra_prereqs_receipt.json`. |
| **P0.4** | **Pre-Seed 6 Routing Keys as `d1_only` + Wait KV TTL (SA #11, CR #15)**: Create all 6 `db:routing:v1:<domain>` keys as `d1_only` if missing, verify readback with retry (`> 60s`), and wait `>= 65s` KV edge cache TTL BEFORE Phase 3 Gate 8! | M1-c (`Wei go`) | `python3 scripts/cloudsql/pg_native_routing_switch.py preseed --target prod --apply --go --domains core,market,research,execution,ops,paper --out <SCRATCH>/receipts/strict_precheck_receipt.json` |
| **P0.5** | **Realistic 1-Trading-Day Rollback Drill (SA #4)**: Rehearse full 6-domain rollback with realistic 1-trading-day change volume (counted by M1-c from real D1 snapshots, NOT 10 toy rows!) and confirm `< 1800s` (30 min) + `diff == 0`. | M1-c | Save `<SCRATCH>/receipts/rollback_drill_receipt.json` (`status == "PASS"`, `rollback_wall_clock_sec < 1800`, `extrapolated_full_day_sec < 1800`). |

---

## 1. Execution Table (1/9–1/10 Weekend Cutover)

> **D1 Export Window Guard (CR #22)**: `capture_prod_schema.py` and `export_d1_domain.py` allow **Saturday 09:30–13:30 TW** by default. Running on **Sunday 09:30–13:30 TW** requires `--allow-sunday --sunday-drain-proof <drain_paused_proof.txt>` with a fresh (`<= 30 min`) Cloud Scheduler drain `PAUSED` readback.

Every production mutation step requires **explicit Wei go** (`--apply --go`). Run `--plan` first before every `--apply --go`.

| Phase | Action | Wei Go? | Exact Command | Mandatory Readback & Failure Handling |
|---|---|---|---|---|
| **Phase 1: Full Write Freeze & State Snapshot (SA #3, #9, CR #18)** | Query live Cloud Scheduler states and save `original_job_states` BEFORE pausing; pause ONLY currently-`ENABLED` write schedulers & 10 active retention jobs (skip already-paused jobs like `pg-mirror-catchup`); verify Cloud Run Jobs, Cloudflare Queues, Modal callbacks & Admin write-freeze APIs are all `0` / frozen (fail closed on unknown!); record quiescent `t0_utc`. | **YES (`Wei go`)** | `python3 scripts/cloudsql/p5_freeze_writes.py --target prod --apply --go --out <SCRATCH>/p5_freeze_receipt.json` | **Readback**: `status == "FROZEN_OK"`, `in_flight_drained == true`, `original_job_states` non-empty, `t0_utc` recorded.<br>**On Failure**: If `FREEZE_INCOMPLETE` or `WriteFreezeProbeUnknownError`, STOP immediately — do NOT export! Investigate active writers / unreadable probe; keep paused jobs paused and ask Wei. |
| **Phase 2: Prod Schema Capture, Fresh DDL+Triggers, Ordered Import & Changelog Triggers (SA #1, CR #1–#3, Card #991)** | Capture fresh prod D1 schemas (`capture_prod_schema.py`, NEVER `repo@`!), rebuild DDL + `40_triggers.sql` for all 6 domains (always including `ops` & `paper`), verify `1/9..1/11` deny period, run adaptive auto-page-shrink D1 REST export (`l4_portfolio_plans_v1`=8, `daily_recommendations`=200, auto-halving on >50 MB) + formal PG import via `cloud-sql-proxy` in order `core → market → research → execution → ops → paper`, verify catalog/triggers/rows/sequences, measure working set, and apply `sv_compat/0003_p5_cutover_changelog_triggers.sql` (`baseline=run`) installing statement-level transition-table triggers + `BEFORE TRUNCATE` guard! | **YES (`Wei go`)** | 1) `python3 scripts/cloudsql/capture_prod_schema.py --domains core,market,research,execution,ops,paper --apply --out-dir <SCRATCH>/prod_schema_20270109`<br>2) `python3 scripts/cloudsql/p5_export_import.py --mode prod --apply --go --formal-db stockvision --formal-proxy-port <PORT> --prod-schema-dir <SCRATCH>/prod_schema_20270109 --work-dir <SCRATCH>/p5_import --deny-periods-json <SCRATCH>/deny_periods.json --out <SCRATCH>/receipts/export_import_receipt.json` | **Readback**: `status == "EXPORT_IMPORT_OK"`, `stale_ddl_reused == false`, every domain `verify_ok == true`, `catalog_diff_count == 0`, `data_mismatch_count == 0`, `sequences_behind == []`, `changelog_triggers.ok == true`, `working_set.total_bytes > 0`.<br>**On Failure**: Keep writers paused; inspect failed domain/table; never switch KV on partial import! Clean/retry only after M1-c/Wei review (note `load_pg_domain.py` refuses non-empty tables; re-running requires explicit `Wei go` cleanup & re-granting `grants_w4.sql`). |
| **Phase 3: Raw-Receipt Pre-Cutover Go/No-Go Gate (SA #11, #12)** | Read all 8 raw receipts directly from `<SCRATCH>/receipts/` (never hand-filled!): `table_parity`, `db_routing_scope_missing`, `registry_missing`, `w5_e2e_parity_3day`, `rollback_drill_receipt`, `prior_trading_day_clean`, `premarket_latency_budget`, `db_routing_strict_precheck` (strict-enableable + grants + Hyperdrive + Controller strict + migrations). | Read-only check | `python3 scripts/cloudsql/p5_verify_cutover.py --receipts-dir <SCRATCH>/receipts --out <SCRATCH>/p5_verify_receipt.json` | **Readback**: Exit code `0`, `verdict == "GO"`, `failing_gate_count == 0`, `raw_receipts_mode == true`.<br>**On Failure**: Exit `2` (`NO_GO`). Do NOT proceed to Phase 4! Fix exact `failing_gates` or keep system on D1 and restore writers via Phase 5 unfreeze. |
| **Phase 4: Atomic Single-Owner Routing Switch (SA #5, #6, #10, #11)** | Enable `db:routing:strict=true` + readback retry (`> 60s`), keep hardcoded D1-only `learning` mirror outbox tables (`pg_mirror_outbox_v1`, `pg_mirror_outbox_parts_v1` — NO KV key per SA #6!), flip all 6 `db:routing:v1:<domain>` keys to `pg_only` with readback retry, and wait `>= 65s` KV edge cache TTL before resuming writers! | **YES (`Wei go`)** | `python3 scripts/cloudsql/pg_native_routing_switch.py cutover --target prod --apply --go --domains core,market,research,execution,ops,paper --mode pg_only --set-strict true --require-strict-true --verify-receipt <SCRATCH>/p5_verify_receipt.json --out <SCRATCH>/p5_switch_receipt.json` | **Readback**: `status == "SWITCHED_OK"`, `strict_readback.after == "true"`, all 6 domains `readback_ok == true`, `post_switch_ttl_waited_sec >= 65`.<br>**On Failure (`SWITCH_INCOMPLETE`, SA #10)**: Tool NEVER auto-rolls back. Keep ALL writers paused, inspect `switched_domains` vs `unknown_or_not_switched_domains` in `<SCRATCH>/p5_switch_receipt.json`, and let M1-c / Wei decide whether to finish remaining domains or execute Section 3 rollback. |
| **Phase 5: Autovacuum, Smoke Batch & State-Preserving Restore (SA #9, CR #17, #25)** | 1) Apply autovacuum tuning (`sv_compat/0002_retention_autovacuum_tuning.sql` from PR #978) & verify `pg_retention_check.py`.<br>2) Execute bounded `market.theme_signals` smoke batch (`<= 250` rows) & verify archive checksum.<br>3) Restore **ONLY originally-`ENABLED`** write schedulers + the **8 resumable retention jobs** from `<SCRATCH>/p5_freeze_receipt.json` with live readback — **BEFORE 2027-01-10 20:00 TW**! Keep `r2-retention-sweep`, `orphan-reachability-gc`, the 8 dormant retention jobs, and originally-paused jobs (e.g. `pg-mirror-catchup`) **PAUSED**! | **YES (`Wei go`)** | 1) `python3 scripts/cloudsql/pg_migrate.py apply --formal-proxy-port <PORT>` (applies `0002_retention_autovacuum_tuning.sql` + `0003_p5_cutover_changelog_triggers.sql`)<br>2) `npx tsx scripts/cloudsql/pg_retention_rehearse.ts --table theme_signals --max-rows 250 --apply`<br>3) `python3 scripts/cloudsql/pg_retention_check.py --formal-proxy-port <PORT>`<br>4) `python3 scripts/cloudsql/p5_freeze_writes.py --restore-from-receipt <SCRATCH>/p5_freeze_receipt.json --target prod --apply --go --out <SCRATCH>/p5_unfreeze_receipt.json` | **Readback**: `status == "UNFROZEN_OK"`, `completed_before_deadline == true` (`<= 2027-01-10 20:00 TW`), `r2-retention-sweep` & `orphan-reachability-gc` + originally-paused jobs verified `PAUSED`.<br>**On Failure**: If smoke batch or readback fails, keep schedulers paused and evaluate Section 3 rollback. |

---

## 2. Hard No-Go Conditions (Any Single Hit = Stop & Ask Wei)

Verified directly from raw receipts by `scripts/cloudsql/p5_verify_cutover.py`:
1. **`table_parity`**: Raw `export_import_receipt.json` (`status == "EXPORT_IMPORT_OK"`, `is_trial == false`, 0 catalog diffs, 0 data mismatches, 0 sequences behind) or live SQLite vs PG16 parity.
2. **`db_routing_scope_missing`**: Raw scope audit receipt `== 0`.
3. **`registry_missing`**: Raw PG SQL registry receipt per-domain missing `== 0`.
4. **`w5_e2e_parity_3day`**: Raw 3-day W5 E2E parity receipt (`>= 3` recent trading weekdays, `unexplained_diffs == 0` globally & per-domain).
5. **`rollback_drill_receipt`**: Raw `p5_rollback_to_d1.py --apply` receipt (`PASS`, `diff == 0`, `< 1800s`, `extrapolated_full_day_sec < 1800s`).
6. **`prior_trading_day_clean`**: Raw prior trading weekday pipeline receipt (`failures == 0`).
7. **`premarket_latency_budget`**: Raw pre-market latency receipt (`projected_finish_tw <= "08:45"`, `deadline_met == true`).
8. **`db_routing_strict_precheck`**: Raw `preseed` receipt (`all_domain_keys_present == true`, `strict_enableable == true`) + `infra_prereqs_receipt` (`role_grants_verified`, `controller_strict_env_enabled`, `main_worker_hyperdrive_bound`, `monitoring_worker_hyperdrive_bound`, `pg_migrations_clean`) + valid `kv_routing_runtime_registry.json`.

---

## 3. Emergency 30-Minute Rollback Procedure (`PG → D1`)

> **SLA**: Wall-clock from Step 1 through routing flip back to `d1_only` MUST be **`< 1800s` (30 minutes)**.
> **Mandatory Invariants (SA #1–#6, CR #24, `#798` §6)**:
> 1. **Freeze ALL writers FIRST (SA #3 / CR #11)**: schedulers, 10 retention jobs, Cloud Run Jobs, Cloudflare Queues, Modal callbacks, Admin APIs (fail closed on unknown!). Disable PG retention + readback verify.
> 2. **Paper Rollback Guard BEFORE flipping `paper` KV (CR #24 / PR #919)**:
>    - Invalidate today's `paper.paper_kv_outage_snapshots_v1` row (`p5_paper_rollback_guard.py plan --trade-date YYYY-MM-DD`).
>    - `REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA paper FROM sv_trade, sv_worker_bg;`
>    - `REVOKE USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA paper FROM sv_trade, sv_worker_bg;`
>    - Capture readback JSON via `p5_paper_rollback_guard.py check-json --input <paper_guard_readback.json>`.
> 3. **Changelog-Driven Parameterized D1 REST Batch Backfill (SA #1, SA #2, SA #6)**:
>    - Fixed 6-domain order: **`execution → paper → core → research → market → ops`**.
>    - Processes ONLY changed keys recorded in `sv_compat.p5_cutover_changelog_v1` (NEVER loads multi-GB tables into RAM).
>    - Sends `<= 100` parameterized statements/batch via Cloudflare D1 REST API, checkpointed by `(domain, table, pk)` for idempotent resume!
>    - PG present -> upsert to D1 (preserving D1 full JSON when PG has R2 pointer; skipping archive-class `ops.run_artifacts`).
>    - PG absent -> if in verified post-T0 R2 retention archive (`#798` §6), NEVER delete from D1 (`d1_retention_deleted_rows == 0`) and restore if absent from D1 too (Rule 5); if NOT a retention delete and recorded as `DELETE` in changelog (business delete like `paper_positions` sell-out), replay DELETE to D1 (`d1_business_deleted_rows`).
>    - Excludes `pg_mirror_outbox_v1` & `pg_mirror_outbox_parts_v1` (SA #6) and all `#798` §6 retention tables.
>    - Aborts fail-closed on ANY unrecorded diff OR post-T0 D1 leaked-writer drift (`D1PostT0DriftError`).
> 4. **Flip KV to `d1_only` ONLY after ALL 6 domains finish & verify** via `pg_native_routing_switch.py`, wait `>= 65s` KV TTL, verify `pg_retention_disabled == true` & `hold_paused_verified == true` via live readback!
> 5. **Post-reconcile (outside 30-min SLA)**: Restore ONLY originally-enabled non-hold jobs via `p5_freeze_writes.py --restore-from-receipt`, keeping `r2-retention-sweep`, `orphan-reachability-gc`, and `DORMANT_RETENTION_JOBS_8` PAUSED.

### Execute Rollback (`Wei go` / Emergency Auth)
```bash
# 1) Plan first (0 mutations)
python3 scripts/cloudsql/p5_rollback_to_d1.py \
  --plan --target prod \
  --domains execution,paper,core,research,market,ops \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --formal-proxy-port <PORT> \
  --r2-archive-dir <VERIFIED_R2_MIRROR_DIR> \
  --freeze-receipt <SCRATCH>/p5_freeze_receipt.json \
  --paper-rollback-readback-json <SCRATCH>/paper_guard_readback.json \
  --trade-date <YYYY-MM-DD> \
  --out <SCRATCH>/p5_rollback_plan.json

# 2) Execute rollback (checkpointed for idempotent resume on network interruption)
python3 scripts/cloudsql/p5_rollback_to_d1.py \
  --apply --go --target prod \
  --domains execution,paper,core,research,market,ops \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --formal-proxy-port <PORT> \
  --r2-archive-dir <VERIFIED_R2_MIRROR_DIR> \
  --freeze-receipt <SCRATCH>/p5_freeze_receipt.json \
  --checkpoint-file <SCRATCH>/p5_rollback_checkpoint.json \
  --paper-rollback-readback-json <SCRATCH>/paper_guard_readback.json \
  --trade-date <YYYY-MM-DD> \
  --out <SCRATCH>/p5_rollback_receipt.json
```

**On Rollback Failure**:
- If interrupted mid-batch during D1 REST write-back: fix network/auth and re-run with the **exact same `--checkpoint-file`** (idempotent resume!).
- If `ReconciliationMismatchError` or `D1PostT0DriftError`: DO NOT flip KV! Inspect listed tables/dates and escalate to Wei.
- If `ROLLED_BACK_SLA_MISSED`: KV has ALREADY flipped to `d1_only` — check `<SCRATCH>/p5_rollback_receipt.json`, do NOT re-flip, verify D1 health, and report timing breach to Wei.

---

## 4. Post-Cutover Closeout (Only After Rollback Window Permanently Closes)

1. **Advance Maintenance Deny Period (before 2027-02-06)** (SPEC §8 #6):
   ```bash
   gcloud sql instances patch stockvision-pg-formal \
     --deny-maintenance-period-start-date=2027-02-05 \
     --deny-maintenance-period-end-date=2027-02-08 \
     --deny-maintenance-period-time=00:00:00
   ```
2. **Remove Cutover Changelog Triggers & Table (SA #1 — Destructive Migration, Requires `Wei go`)**:
   Only AFTER the rollback window is permanently closed, open a `-- pg-migrate: kind=destructive` migration to drop `p5_chg_trg_*` triggers and `sv_compat.p5_cutover_changelog_v1` (NEVER remove while rollback is still possible!).
3. **Drop Trial DB `sv_trial_20270102` (SA #7 — Requires `Wei go`)**:
   Only after explicit `Wei go`, drop the separate `sv_trial_20270102` trial database.
4. **Resume `r2-retention-sweep` & `orphan-reachability-gc` (`#798` §6 #8 — Requires `Wei go`)**:
   Only after "no rollback" is formally declared.
