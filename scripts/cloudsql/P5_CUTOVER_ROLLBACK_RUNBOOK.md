# P5 Operator Runbook: Weekend Cloud SQL Cutover, PG→D1 Backfill & 30-Minute Rollback (Card #958)

> **Audience**: M1-c operator (with explicit **Wei go** required before every production mutation step).
> **Scope**: 6 non-learning domains in canonical order: `core → market → research → execution → ops → paper`.
> **SPECs**:
> - `output/cloudsql-wiring-20261227/SPEC.md` §8
> - `output/cloudsql-pg-native-cutover-20261225/SPEC.md` (#6, #7, 不切的條件, 規則)
> - `output/pg-retention-798-20261227/SPEC.md` §2, §6, §9
>
> **Hygiene Invariant**: Never log or paste raw DSNs, passwords, GCP project IDs, service account emails, IPv4 addresses, account IDs, or financial amounts. Every tool enforces automatic redaction before writing receipts.

---

## 0. Pre-Cutover Prerequisites (Complete Before 1/9 Cutover Window)

| # | Requirement | Owner | Verification / Command |
|---|---|---|---|
| P0.1 | **1/2 (Sat) Trial Import**: Run full 6-domain ordered trial import & record per-domain `export / import / verify` durations to size the 1/9 schedule. | M1-c | `python3 scripts/cloudsql/p5_export_import.py --mode prod --plan --work-dir <SCRATCH>/p5-trial --out <SCRATCH>/p5-trial/plan.json` |
| P0.2 | **Extend Cloud SQL Maintenance Deny Period (before 1/8)** (`#798` §9): `2027-01-09 12:00 TW` (`04:00 UTC`) is the weekly Cloud SQL maintenance window; the prior `1/2–1/4` deny window does **not** cover 1/9. Extend through `2027-01-11` (`Wei go` required), then advance before `2027-02-06` (first weekend of Feb, SPEC §8 #6). | M1-c (`Wei go`) | `gcloud sql instances patch stockvision-pg-formal --deny-maintenance-period-start-date=2027-01-02 --deny-maintenance-period-end-date=2027-01-11 --deny-maintenance-period-time=00:00:00` + readback via `gcloud sql instances describe stockvision-pg-formal --format='json(settings.denyMaintenancePeriods)'` |
| P0.3 | **W1–W5, `#74`, `#798` Deployed & Verified**: Controller & Jobs deployed with `DB_ROUTING_STRICT=true`, Hyperdrive bound on main + monitoring Workers, `pg_migrations` CD check live (`#74`), 3-day W5 E2E parity clean (`12/28–12/30`), local rollback drill receipt `< 30 min`. | Merge Owner / M1-c | Feed all receipts into `scripts/cloudsql/p5_verify_cutover.py` (Phase 3). |
| P0.4 | **Never Reuse Stale DDL (SPEC §8 #1)**: Always re-capture `ops` & `paper` schemas from current `main` and regenerate PG DDL via `scripts/cloudsql/build_pg_ddl.py` on cutover day so Card `#962` fixes are never overwritten. | M1-c | Automated inside `scripts/cloudsql/p5_export_import.py`. |

---

## 1. Execution Table (1/9–1/10 Weekend Cutover)

Every production mutation step requires **explicit Wei go** and passing `--apply --go`. Run `--plan` first and inspect stdout/receipt before every `--apply --go`.

| Phase | Action | Wei Go? | Exact Command | Mandatory Readback / Gate |
|---|---|---|---|---|
| **Phase 1: Freeze Writes & Retention** | Pause all write schedulers + all **10 active retention jobs** (`#798` §2 & §9), wait for in-flight batches to drain, record quiescent `t0_utc` and baseline row counts. Keep the 8 dormant retention jobs PAUSED. | **YES (`Wei go`)** | `python3 scripts/cloudsql/p5_freeze_writes.py --target prod --apply --go --out <SCRATCH>/p5_freeze_receipt.json` | Receipt `status == "FROZEN_OK"`, `len(paused_retention_jobs) == 10`, `in_flight_drained == true`, `t0_utc` recorded. |
| **Phase 2: Fresh Schema Capture, DDL Rebuild & 6-Domain Import** | Re-capture `ops` & `paper` (plus all 6 domains) from current `main`, rebuild fresh PG DDL via `scripts/cloudsql/build_pg_ddl.py`, verify maintenance deny-period covers `2027-01-09..2027-01-11` & `2027-02-06`, export & import in exact order **`core → market → research → execution → ops → paper`** via `scripts/cloudsql/export_d1_domain.py` & `scripts/cloudsql/load_pg_domain.py`, verify catalog & row counts, measure working set (`scripts/cloudsql/measure_working_set.py`). | **YES (`Wei go`)** | `python3 scripts/cloudsql/p5_export_import.py --mode prod --apply --go --work-dir <SCRATCH>/p5_import --deny-periods-json <SCRATCH>/deny_periods.json --out <SCRATCH>/p5_export_import_receipt.json` | `stale_ddl_reused == false`, `maintenance_deny_period_check.ok == true`, `catalog_diff_count == 0`, `data_mismatch_count == 0`, working-set GiB & buffer hit ratio logged. |
| **Phase 3: Pre-Cutover Go/No-Go Gate** | Enforce all 8 mandatory SPEC §8 #7 & 母 SPEC no-go gates. Any single failing gate exits `2` (`NO_GO`) and blocks cutover. | Read-only check | `python3 scripts/cloudsql/p5_verify_cutover.py --evidence-json <SCRATCH>/p5_gate_evidence.json --out <SCRATCH>/p5_verify_receipt.json` | Exit code `0`, `verdict == "GO"`, `failing_gate_count == 0`. |
| **Phase 4: Atomic Routing Switch** | Set `db:routing:strict=true` + readback, pin `db:routing:v1:ops:learning_mirror_outbox=d1_only` if `learning` is still `dual_write_read_d1` (SPEC §8 #3), and atomically flip `db:routing:v1:<domain>` to `pg_only` (single owner; read+write together) with immediate readback. | **YES (`Wei go`)** | `python3 scripts/cloudsql/p5_switch_routing.py --target prod --apply --go --domains core,market,research,execution,ops,paper --mode pg_only --set-strict true --require-strict-true --verify-receipt <SCRATCH>/p5_verify_receipt.json --out <SCRATCH>/p5_switch_receipt.json` | `status == "SWITCHED_OK"`, every domain `readback_ok == true`, `strict_readback.after == "true"`, `learning_mirror_queue_guard.mirror_outbox_pinned_d1 == true` (when learning dual-writes). |
| **Phase 5: Post-Cutover Retention Smoke & Resume 8 Jobs** | Apply autovacuum settings & read back indexes (`#798` §9), execute one bounded `market.theme_signals` delete batch (`<= 250` rows) and verify receipt/checksum, then resume **only the 8 resumable retention jobs**. Keep `r2-retention-sweep`, `orphan-reachability-gc`, and the 8 dormant retention jobs **PAUSED** until "no rollback" is declared! | **YES (`Wei go`)** | Resume the 8 jobs listed in `RESUMABLE_RETENTION_JOBS_8` (`scripts/cloudsql/p5_common.py`); verify `r2-retention-sweep` and `orphan-reachability-gc` state == `PAUSED`. | `theme_signals` smoke receipt `archived_rows == deleted_rows == row_count`, `r2-retention-sweep` & `orphan-reachability-gc` verified `PAUSED`. |

---

## 2. Hard No-Go Conditions (Any Single Hit = Stop & Ask Wei)

Verified programmatically by `scripts/cloudsql/p5_verify_cutover.py`:

1. **Table Parity (`table_parity`)**: Any row count or canonical content checksum mismatch between D1 and PG (`diff_count != 0`).
2. **Routing Scope Coverage (`db_routing_scope_missing`)**: `db_routing_scope_missing != 0`.
3. **PG SQL Registry Completeness (`registry_missing`)**: Any target domain has `missing > 0`.
4. **3-Day W5 E2E Parity (`w5_e2e_parity_3day`)**: Fewer than 3 real trading days or any `unexplained_diffs > 0`.
5. **Rollback Drill Receipt (`rollback_drill_receipt`)**: Missing, non-`PASS`, `reconciliation_diff_count != 0`, or `rollback_wall_clock_sec >= 1800s` (30 min).
6. **Prior Trading Day Health (`prior_trading_day_clean`)**: Prior trading day had any production pipeline failure (`failures > 0`).
7. **Pre-Market Latency Budget (`premarket_latency_budget`)**: Projected PG pre-market finish exceeds `08:45` TW.
8. **Strict Routing Readback (`db_routing_strict_readback`)**: `db:routing:strict` readback failed or not `"true"`.

---

## 3. Emergency 30-Minute Rollback Procedure (`PG → D1`)

> **SLA**: Total wall-clock time from Step 1 through routing flip back to `d1_only` MUST be **`< 1800s` (30 minutes)** (`output/cloudsql-pg-native-cutover-20261225/SPEC.md` #7).
> **Critical Safety Contract (`#798` SPEC §6)**:
> 1. **Stop all PG retention jobs first** and drain in-flight batches.
> 2. **NEVER replay PG retention deletes as D1 deletes** ("PG missing, D1 present" NEVER deletes D1 rows).
> 3. **NEVER backfill post-T0 retention artifacts**: skip `<domain>_retention_releases_v1` (incl. `released_before_date` floors), `prediction_cold_stats_v1`, `meta_shadow_cold_stats_v1`, `s12_replay_cold_*`, `data_retention_runs` / `_run_items` / `_cursors`, archive-class `ops.run_artifacts`, AND preserve D1's full original JSON whenever PG holds an R2 pointer (`archived_to_r2: true` or `strategy-decision-json-ref-v2`).
> 4. **Reconcile per `(table, date)`**: `keys_in_D1_not_in_PG == keys_in_post_T0_PG_R2_archive_receipts` (`diff == 0`). Any unexplained missing key aborts fail-closed as potential data loss — do NOT flip routing until investigated!
> 5. **Restore post-T0-written-then-PG-deleted rows** from verified R2 archives into D1.
> 6. **Never delete PG-era R2 archive files**; verify idempotent re-archive overwrite succeeds.
> 7. **Resume D1 retention (8 jobs) ONLY after reconciliation passes** (outside the 30-min SLA). Keep PG retention disabled.
> 8. **Keep `r2-retention-sweep` and `orphan-reachability-gc` PAUSED** until rollback is permanently closed.

### Dry-Run First (Zero Mutations)
```bash
python3 scripts/cloudsql/p5_rollback_to_d1.py \
  --plan --target prod \
  --domains core,market,research,execution,ops,paper \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --sqlite-dir <STAGING_D1_DIR> \
  --r2-archive-dir <VERIFIED_R2_MIRROR_DIR> \
  --out <SCRATCH>/p5_rollback_plan.json
```

### Execute Rollback (`Wei go` / Emergency Auth)
```bash
python3 scripts/cloudsql/p5_rollback_to_d1.py \
  --apply --go --target prod \
  --domains core,market,research,execution,ops,paper \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --sqlite-dir <STAGING_D1_DIR> \
  --r2-archive-dir <VERIFIED_R2_MIRROR_DIR> \
  --out <SCRATCH>/p5_rollback_receipt.json
```

### Mandatory Post-Rollback Readback
1. Verify receipt `status == "PASS"`, `reconciliation_diff_count == 0`, `rollback_wall_clock_sec < 1800`, `backfill_totals.d1_deleted_rows == 0`, `backfill_totals.r2_files_deleted == 0`, `backfill_totals.r2_idempotent_rearchive_ok == true`.
2. Verify every rolled-back `db:routing:v1:<domain>` reads back `mode == "d1_only"`.
3. Verify PG retention remains disabled and `r2-retention-sweep` & `orphan-reachability-gc` read back `PAUSED`.
4. Only after reconciliation is signed off, restore the 8 D1 retention jobs (pass `--resume-d1-retention` or resume individually) and update the GCS KV manifest (`config/kv/manifest.json`) same day to prevent `kv-config-drift` alerts.

---

## 4. Maintenance Deny-Period Schedule Checklist

- **Before 2027-01-08**: Extend Cloud SQL deny maintenance period to `2027-01-02 .. 2027-01-11` (`00:00:00 UTC`) so the `2027-01-09 12:00 TW` (`04:00 UTC`) maintenance window is blocked during cutover and the `1/11` model cutover buffer (`#798` §9).
- **Before 2027-02-06**: Advance Cloud SQL deny maintenance period to cover the first weekend of February 2027 (`2027-02-05 .. 2027-02-08`, SPEC §8 #6 & Card `#685`).
- Verify collision-free schedule anytime via `python3 scripts/cloudsql/maint_window_scan.py`.
