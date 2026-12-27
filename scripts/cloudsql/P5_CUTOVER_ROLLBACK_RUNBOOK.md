# P5 Operator Runbook: Weekend Cloud SQL Cutover, PG→D1 Backfill & 30-Minute Rollback (Card #958 r3)

> **Audience**: M1-c operator (with explicit **Wei go** required before every production mutation step).
> **Cutover Import Order (SPEC §8 #2)**: `core → market → research → execution → ops → paper`.
> **Rollback Write-Back Order (SA #2)**: `execution → paper → core → research → market → ops`.
> **Single Consolidated Switch Tool (SA #5)**: `scripts/cloudsql/pg_native_routing_switch.py` (`p5_switch_routing.py` deleted).
> **Runtime KV Registry (SA #8)**: All 7 `db:routing:v1:<domain>` keys + `db:routing:strict` are registered in `scripts/cloudsql/kv_routing_runtime_registry.json` (`runtime_owned`, drift alert-only, never auto-writeback).
>
> **Hygiene Invariant**: Never log or paste raw DSNs, passwords, GCP project IDs, service account emails, IPv4 addresses, account IDs, or financial amounts. Every tool enforces automatic redaction before writing receipts.
>
> **Global Failure Rule (SA #10 / CR #26)**: On ANY failure, keep ALL writers & schedulers paused, do NOT re-run with any skip flag, save the partial receipt (`FREEZE_INCOMPLETE` / `UNFREEZE_INCOMPLETE` / `SWITCH_INCOMPLETE` / `ROLLED_BACK_SLA_MISSED` / `UNFROZEN_DEADLINE_MISSED`), and escalate to M1-c / Wei. Partial cutover failure **NEVER auto-rolls back**.

---

## 0A. PR Dependencies & Merge Order (CR #19)

Several files invoked during cutover/rollback live in sibling PRs on the Cloud SQL wiring track and are NOT duplicated inside PR #981. **Merge in this exact order before running 1/2 trial import or 1/9 formal cutover:**

| Merge Order | PR / Card | Referenced Files / Capabilities Provided | Required Before |
|---|---|---|---|
| **1** | **PR #975** (Card #74 P1) | `scripts/cloudsql/pg_migrate.py` (migration engine, `check-ci`, `apply`) | P0.3, Phase 5 |
| **2** | **PR #976** (Card #990 W4) | `scripts/cloudsql/roles_w4.sql`, `scripts/cloudsql/grants_w4.sql`, `scripts/cloudsql/apply_formal_sql.py`, W4 scope audit receipt (`scope_audit_receipt.json`) | P0.3, Phase 3 Gate 2 |
| **3** | **PR #963 + PR #969 + PR #980 + PR #986** (Cards #988 / #1008) | W1 PG D1 adapter, W1b Node PG proxy, W2 PG SQL registry (`registry_receipt.json`), `DB_ROUTING_STRICT` runtime readers | P0.3, Phase 3 Gate 3 |
| **4** | **PR #983** (Card #989 W3) + **PR #919** (Card #965) | `scripts/cloudsql/p5_paper_rollback_guard.py` (snapshot invalidation + Worker privilege revocation readback), W3 transaction & sell retry locks | Section 3 Rollback |
| **5** | **PR #984** (Card #798 PR-B) + **PR #978** (Card #798 PR-C) | `scripts/cloudsql/pg_migrations/sv_compat/0004_retention_autovacuum_tuning.sql`, `scripts/cloudsql/pg_retention_check.py`, `scripts/cloudsql/pg_retention_rehearse.ts` | Phase 5 |
| **6** | **Card #1019** (Write-freeze readers, SPEC §8.2 #1) | Worker & Controller read `db:maintenance:write_freeze` KV flag and expose read-only freeze status (`frozen`, `version`) | Phase 1 Freeze |
| **7** | **PR #982** (Card #991 W5) | 3-day E2E parity (`w5_parity_receipt.json`), prior trading day (`prior_day_receipt.json`), 08:45 pre-market latency (`premarket_latency_receipt.json`) | Phase 3 Gates 4, 6, 7 |
| **8** | **PR #981** (Card #958 P5 — this PR) | `p5_freeze_writes.py`, `p5_export_import.py`, `p5_infra_prereqs_probe.py`, `p5_verify_cutover.py`, `pg_native_routing_switch.py`, `p5_pg_to_d1_backfill.py`, `p5_rollback_to_d1.py`, `p5_receipt_schemas.json`, `sv_compat/0005_p5_cutover_changelog_triggers.sql` | 1/2 trial & 1/9 cutover |

> **6 External Gate Receipt Contract (SPEC §8.2 #7)**: Machine-checkable schema lives in `scripts/cloudsql/p5_receipt_schemas.json`. Every one of the 6 external receipts MUST include `git_sha` (matching cutover HEAD), `started_at`, `finished_at` (not stale, `started_at <= finished_at`), `target` (`"formal"` for 1/9 GO; `"trial"` is rejected as `NO_GO`), and `raw_output_sha256` (`sha256:<64-hex>`). The raw tool output must sit next to the receipt as `<name>_raw.json` (`scope_audit_receipt.json` → `scope_audit_raw.json`); the verifier hashes that file and refuses a missing or different one.

---

## 0. Pre-Cutover Prerequisites (Complete Before 1/9 Cutover Window)

| # | Requirement | Owner | Exact Command & Verification |
|---|---|---|---|
| **P0.1** | **1/2 (Sat) Trial Import to `sv_trial_20270102` (SA #7, CR #20, #21)**: Run the full 6-domain ordered trial import into dedicated DB **`sv_trial_20270102`** (NEVER prod DB `stockvision` which runs `learning` dual-write from 12/30!). Enforces Sat 09:30–13:30 TW whitelist (Sunday requires `--allow-sunday --sunday-drain-proof <file>`). **Dropping `sv_trial_20270102` later requires explicit `Wei go`.** | M1-c (`Wei go`) | 1) Capture prod D1 schemas (Sat 09:30–13:30 TW):<br>`python3 scripts/cloudsql/capture_prod_schema.py --domains core,market,research,execution,ops,paper --apply --out-dir <SCRATCH>/prod_schema_20270102`<br>2) Create DB `sv_trial_20270102` (`LC_COLLATE=C`), then run trial import:<br>`python3 scripts/cloudsql/p5_export_import.py --mode prod --trial --apply --go --formal-db sv_trial_20270102 --formal-proxy-port <PORT> --prod-schema-dir <SCRATCH>/prod_schema_20270102 --work-dir <SCRATCH>/p5-trial --deny-periods-json <SCRATCH>/deny_periods.json --out <SCRATCH>/p5-trial/receipt.json` |
| **P0.2** | **Extend Cloud SQL Maintenance Deny Period (before 1/8)** (`#798` §9, CR #19): `2027-01-09 12:00 TW` (`04:00 UTC`) is the weekly Cloud SQL maintenance window. Extend deny period to cover `2027-01-09..2027-01-11` (`Wei go` required). Advance to cover `2027-02-06` in a separate post-cutover patch (Section 4). | M1-c (`Wei go`) | `gcloud sql instances patch stockvision-pg-formal --deny-maintenance-period-start-date=2027-01-02 --deny-maintenance-period-end-date=2027-01-11 --deny-maintenance-period-time=00:00:00`<br>Readback: `gcloud sql instances describe stockvision-pg-formal --format='json(settings.denyMaintenancePeriods)' > <SCRATCH>/deny_periods.json` |
| **P0.3** | **PR #976 Roles, W4 Least-Privilege Grants, Hyperdrive & Read-Only Infra Probe (SPEC §8.2 #7)**: Apply `roles_w4.sql` and `grants_w4.sql` on `stockvision` via `apply_formal_sql.py`, confirm Controller `DB_ROUTING_STRICT=true` & both Workers Hyperdrive bindings. **Run command 2) after Phase 2 and before Phase 3**: it needs the changelog triggers on every table, so before the import it always reports FAIL. | M1-c (`Wei go` for grants; read-only for probe) | 1) Apply W4 grants (`PR #976`): `python3 scripts/cloudsql/apply_formal_sql.py --formal-proxy-port <PORT> --sql scripts/cloudsql/roles_w4.sql --sql scripts/cloudsql/grants_w4.sql`<br>2) Generate read-only infra receipt (SPEC §8.2 #7):<br>`python3 scripts/cloudsql/p5_infra_prereqs_probe.py --target formal --formal-proxy-port <PORT> --raw-out <SCRATCH>/receipts/infra_prereqs_raw.json --out <SCRATCH>/receipts/infra_prereqs_receipt.json` |
| **P0.4** | **Pre-Seed 6 Routing Keys as `d1_only` + Wait KV TTL (SA #11, CR #15)**: Create all 6 `db:routing:v1:<domain>` keys as `d1_only` if missing, verify readback with retry (`> 60s`), and wait `>= 65s` KV edge cache TTL BEFORE Phase 3 Gate 8! | M1-c (`Wei go`) | `python3 scripts/cloudsql/pg_native_routing_switch.py preseed --target prod --apply --go --domains core,market,research,execution,ops,paper --out <SCRATCH>/receipts/strict_precheck_receipt.json` |
| **P0.5** | **Realistic 1-Trading-Day Rollback Drill + Non-Prod D1 Latency Measurement (SA #4, SPEC §8.2 #6)**: On 1/2 (ask Wei before creating non-prod D1 DB), M1-c measures real D1 REST batch latency on a non-prod D1 DB and feeds it via `--measured-d1-batch-latency-sec <SEC>` together with `--extrapolate-full-day-rows <REAL_DAILY_ROWS>` (from the exact cutover commit). If extrapolated duration `>= 1800s`, escalate to Wei — NEVER lower the assumption! | M1-c | `python3 scripts/cloudsql/p5_rollback_to_d1.py --apply --target local --t0-utc <T0> --sqlite-dir <DRILL_D1> --pg-dsn <TEST_PG_DSN> --kv-store-file <DRILL_KV> --scheduler-state-file <DRILL_SCHED> --extrapolate-full-day-rows <REAL_DAILY_ROWS> --measured-d1-batch-latency-sec <MEASURED_SEC> --out <SCRATCH>/receipts/rollback_drill_receipt.json` |

---

## 1. Execution Table (1/9–1/10 Weekend Cutover)

> **D1 Export Window Guard (CR #21 / #22)**: `capture_prod_schema.py`, `export_d1_domain.py`, AND `p5_export_import.py --mode prod --apply` all enforce **Saturday 09:30–13:30 TW** by default. Running on **Sunday 09:30–13:30 TW** requires `--allow-sunday --sunday-drain-proof <drain_paused_proof.json>` with a fresh (`<= 30 min`) Cloud Scheduler drain `PAUSED` JSON readback.

> **Not covered by the freeze flag — do not run from Phase 1 until `UNFROZEN_OK`** (cutover day, and during a rollback): any manual Mac tool that writes D1 / Cloud SQL / KV, any merge or CD deploy, and any CD or manual migration other than the ones in this table. These paths never read `db:maintenance:write_freeze`. The rollback commands in Section 3 need the same status-URL settings: `STOCKVISION_MODAL_STATUS_URL`, `STOCKVISION_WORKER_FREEZE_STATUS_URL`, `STOCKVISION_CONTROLLER_FREEZE_STATUS_URL`, `STOCKVISION_GATEWAY_FREEZE_STATUS_URL`.

Every production mutation step requires **explicit Wei go** (`--apply --go`). Run `--plan` first before every `--apply --go`.

| Phase | Action | Wei Go? | Exact Command | Mandatory Readback & Failure Handling |
|---|---|---|---|---|
| **Phase 1: Full Write Freeze & State Snapshot (SA #3, #9, SPEC §8.2 #1–#3)** | 1) Snapshot live Cloud Scheduler states & write `FREEZE_INCOMPLETE` to `--out` BEFORE first mutation.<br>2) Write `db:maintenance:write_freeze` KV flag FIRST (do NOT require it to already be true beforehand!).<br>3) Pause ONLY currently-`ENABLED` write schedulers & 10 active retention jobs (skip already-paused jobs like `pg-mirror-catchup`).<br>4) Wait `>= 120s` for KV write-freeze propagation.<br>5) Read back scheduler states AND verify every service (Worker + Controller) reports frozen status, Cloud Run Jobs == 0, Cloudflare Queues `/metrics` `backlog_count` == 0, and Modal active calls == 0 (fail closed if unreadable!). Record quiescent `t0_utc`. | **YES (`Wei go`)** | `python3 scripts/cloudsql/p5_freeze_writes.py --target prod --apply --go --write-freeze-wait-sec 120 --modal-status-url <MODAL_STATUS_URL> --worker-freeze-status-url <WORKER_FREEZE_URL> --controller-freeze-status-url <CTRL_FREEZE_URL> --gateway-freeze-status-url <GATEWAY_FREEZE_URL> --out <SCRATCH>/p5_freeze_receipt.json`<br>URLs (PR #988): Worker `<WORKER>/api/admin/trigger-health?fresh=1`, Controller `<CONTROLLER>/model-status?fresh=1`, execution gateway `<GATEWAY>/v1/write-freeze`; all three are mandatory. Tokens come from env: `STOCKVISION_ADMIN_API_TOKEN` (Worker service token), `STOCKVISION_CONTROLLER_TOKEN` (`X-Controller-Token`), `STOCKVISION_GATEWAY_TOKEN`. | **Readback**: `status == "FROZEN_OK"`, `write_freeze_flag_written_before_probe == true`, `write_freeze_propagation_wait_sec >= 120`, `in_flight_drained == true`, `original_job_states` non-empty, `t0_utc` recorded.<br>**On Failure**: If `FREEZE_INCOMPLETE` or `WriteFreezeProbeUnknownError`, STOP immediately — do NOT export! Re-run with the **same `--out`** (it holds `original_job_states`), or abort and restore via `--restore-from-receipt <SCRATCH>/p5_freeze_receipt.json`. |
| **Phase 2: Prod Schema Capture, Fresh DDL+Triggers, Ordered Import & Changelog Triggers (SA #1, CR #1–#3, #21)** | Capture fresh prod D1 schemas (NEVER `repo@`!), rebuild DDL + `40_triggers.sql` for all 6 domains (always including `ops` & `paper`), verify Sat 09:30–13:30 TW window & `1/9..1/11` deny period, run adaptive auto-page-shrink D1 REST export + formal PG import via `cloud-sql-proxy` in order `core → market → research → execution → ops → paper`, verify catalog/triggers/rows/sequences, measure working set, and apply `sv_compat/0005_p5_cutover_changelog_triggers.sql` (`baseline=run`). | **YES (`Wei go`)** | 1) `python3 scripts/cloudsql/capture_prod_schema.py --domains core,market,research,execution,ops,paper --apply --out-dir <SCRATCH>/prod_schema_20270109`<br>2) `python3 scripts/cloudsql/p5_export_import.py --mode prod --apply --go --formal-db stockvision --formal-proxy-port <PORT> --prod-schema-dir <SCRATCH>/prod_schema_20270109 --work-dir <SCRATCH>/p5_import --deny-periods-json <SCRATCH>/deny_periods.json --freeze-receipt <SCRATCH>/p5_freeze_receipt.json --out <SCRATCH>/receipts/export_import_receipt.json` | **Readback**: `status == "EXPORT_IMPORT_OK"`, `export_window_check.ok == true`, `stale_ddl_reused == false`, every domain `verify_ok == true`, `catalog_diff_count == 0`, `data_mismatch_count == 0`, `sequences_behind == []`, `changelog_triggers.ok == true`, `working_set.total_bytes > 0`.<br>**On Mid-Way Failure**: See **Section 3B (Mid-Way Import Cleanup Commands)** below. Never switch KV on partial import! |
| **Phase 3: Raw-Receipt Pre-Cutover Go/No-Go Gate (SA #11, #12, SPEC §8.2 #7)** | Read all 8 raw receipts directly from `<SCRATCH>/receipts/` (never hand-filled!). Strictly validates SPEC §8.2 #7 provenance (`git_sha == HEAD`, `started_at <= finished_at`, not stale, `target == "formal"`, valid `raw_output_sha256`) on all 6 external receipts plus formal import, rollback drill, and strict precheck. | Read-only check | `python3 scripts/cloudsql/p5_verify_cutover.py --receipts-dir <SCRATCH>/receipts --out <SCRATCH>/p5_verify_receipt.json` | **Readback**: Exit code `0`, `verdict == "GO"`, `failing_gate_count == 0`, `raw_receipts_mode == true`.<br>**On Failure**: Exit `2` (`NO_GO`). Do NOT proceed to Phase 4! Fix exact `failing_gates` or keep system on D1 and restore writers via Phase 5 unfreeze. |
| **Phase 4: Atomic Single-Owner Routing Switch (SA #5, #6, #10, #11)** | Enable `db:routing:strict=true` (bare `"true"`) + readback retry (`> 60s`), keep hardcoded D1-only `learning` mirror outbox tables (`pg_mirror_outbox_v1`, `pg_mirror_outbox_parts_v1`), flip all 6 `db:routing:v1:<domain>` keys to `pg_only` with readback retry, and wait `>= 65s` KV edge cache TTL before resuming writers! | **YES (`Wei go`)** | `python3 scripts/cloudsql/pg_native_routing_switch.py cutover --target prod --apply --go --domains core,market,research,execution,ops,paper --mode pg_only --set-strict true --require-strict-true --verify-receipt <SCRATCH>/p5_verify_receipt.json --out <SCRATCH>/p5_switch_receipt.json` | **Readback**: `status == "SWITCHED_OK"`, `strict_readback.after == "true"`, all 6 domains `readback_ok == true`, `post_switch_ttl_waited_sec >= 65`.<br>**On Failure (`SWITCH_INCOMPLETE`, SA #10)**: Tool NEVER auto-rolls back. Keep ALL writers paused, inspect `switched_domains` vs `unknown_or_not_switched_domains`, and let M1-c / Wei decide whether to finish or roll back. |
| **Phase 5: Autovacuum, Smoke Batch & State-Preserving Restore (SA #9, CR #17, #22, #25)** | 1) Apply autovacuum tuning (`sv_compat/0004_retention_autovacuum_tuning.sql` from PR #978) & verify `pg_retention_check.py`.<br>2) Execute bounded `market.theme_signals` smoke batch (`<= 250` rows) & verify archive checksum.<br>3) Restore **ONLY originally-`ENABLED`** write schedulers + the **8 resumable retention jobs** from `<SCRATCH>/p5_freeze_receipt.json` with live readback — **BEFORE 2027-01-10 20:00 TW**! Keep `r2-retention-sweep`, `orphan-reachability-gc`, the 8 dormant retention jobs, and originally-paused jobs **PAUSED**! | **YES (`Wei go`)** | 1) `python3 scripts/cloudsql/pg_migrate.py apply --formal-proxy-port <PORT>` (applies `0004_retention_autovacuum_tuning.sql` + `0005_p5_cutover_changelog_triggers.sql`; `0003` belongs to PR #978, and `pg_migrate.py` refuses two files with one number)<br>2) `npx tsx scripts/cloudsql/pg_retention_rehearse.ts --table theme_signals --max-rows 250 --apply`<br>3) `python3 scripts/cloudsql/pg_retention_check.py --formal-proxy-port <PORT>`<br>4) `python3 scripts/cloudsql/p5_freeze_writes.py --restore-from-receipt <SCRATCH>/p5_freeze_receipt.json --target prod --apply --go --out <SCRATCH>/p5_unfreeze_receipt.json` | **Readback**: Exit `0`, `status == "UNFROZEN_OK"`, `completed_before_deadline == true` (`<= 2027-01-10 20:00 TW`), `r2-retention-sweep` & `orphan-reachability-gc` + originally-paused jobs verified `PAUSED`.<br>**On Failure (CR #22)**: Mid-way failure writes `status == "UNFREEZE_INCOMPLETE"` with `resumed_before_failure` / `remaining_to_restore` and exits `2`. Completing after `2027-01-10 20:00 TW` writes `status == "UNFROZEN_DEADLINE_MISSED"` and exits `2` — escalate to Wei before 1/11 pre-market! |

---

## 2. Hard No-Go Conditions & Daily Changelog Health Monitoring (SPEC §8.2 #7–#8)

Verified directly from raw receipts by `scripts/cloudsql/p5_verify_cutover.py` (all 6 external receipts must satisfy `p5_receipt_schemas.json`):
1. **`table_parity`**: Raw `export_import_receipt.json` (`status == "EXPORT_IMPORT_OK"`, `mode == "prod"`, `formal_db == "stockvision"`, `is_trial == false`, `changelog_triggers.ok == true`, 0 catalog diffs, 0 data mismatches, 0 sequences behind).
2. **`db_routing_scope_missing`**: Raw Card #990 `scope_audit_receipt.json` (`target == "formal"`, `db_routing_scope_missing == 0`).
3. **`registry_missing`**: Raw Card #988/#1008 `registry_receipt.json` (`target == "formal"`, per-domain missing `== 0`).
4. **`w5_e2e_parity_3day`**: Raw Card #991 `w5_parity_receipt.json` (`target == "formal"`, `>= 3` recent trading weekdays, `unexplained_diffs == 0` globally & per-domain).
5. **`rollback_drill_receipt`**: Raw `p5_rollback_to_d1.py --apply` receipt (`PASS`, `diff == 0`, `< 1800s`, `extrapolated_full_day_sec < 1800s`, current HEAD).
6. **`prior_trading_day_clean`**: Raw Card #991 `prior_day_receipt.json` (`target == "formal"`, recent weekday, `failures == 0`).
7. **`premarket_latency_budget`**: Raw Card #991 `premarket_latency_receipt.json` (`target == "formal"`, `projected_finish_tw <= "08:45"`, `deadline_met == true`).
8. **`db_routing_strict_precheck`**: Raw `preseed` receipt (`target == "prod"`, `action == "apply"`, `strict_enableable == true`) + raw `p5_infra_prereqs_probe.py` `infra_prereqs_receipt.json` (`target == "formal"`, `cloudsql_instance_ready`, `cloudsql_deny_period_ok`, `role_grants_verified`, `controller_strict_env_enabled`, `main_worker_hyperdrive_bound`, `monitoring_worker_hyperdrive_bound`, `pg_migrations_clean`) + valid `kv_routing_runtime_registry.json`.

### Daily Changelog Table Monitoring & Failure Alerting (SPEC §8.2 #8)
- **Accepted Fail-Closed Behavior**: If `sv_compat.p5_cutover_changelog_v1` becomes unavailable or corrupted, domain writes fail closed (so no unrecorded mutation can slip through). **Configure immediate alert** on any Worker/Controller error containing `p5_cutover_changelog_v1` or `p5_cutover_truncate_forbidden`.
- **Daily Row-Count & Size Check** (run daily during the rollback window via read-only probe):
  ```bash
  python3 scripts/cloudsql/p5_infra_prereqs_probe.py \
    --changelog-health --formal-proxy-port <PORT> \
    --out <SCRATCH>/daily_changelog_health.json
  ```
  Exits `0` (`status == "OK"`) when triggers are active and table size/rows are below thresholds (`512 MiB` / `500,000` batches); exits `2` (`status == "ALERT"`) and triggers operator alert otherwise.

---

## 3. Emergency 30-Minute Rollback Procedure (`PG → D1`)

> **SLA**: Wall-clock from Step 1 through routing flip back to `d1_only` MUST be **`< 1800s` (30 minutes)**.
> **Mandatory Invariants (SA #1–#6, SPEC §8.2 #4–#6, CR #24, `#798` §6)**:
> 1. **Freeze ALL writers FIRST (SA #3 / SPEC §8.2 #2–#3)**: Write `db:maintenance:write_freeze` -> pause schedulers & 10 active retention jobs -> wait `>= 120s` -> verify services frozen, Cloud Run Jobs == 0, Queues `/metrics` == 0, Modal active calls == 0 (fail closed on unknown!). Verify all 18 retention jobs `PAUSED`.
> 2. **Paper Rollback Guard BEFORE flipping `paper` KV (CR #24 / PR #919)**:
>    - Invalidate today's `paper.paper_kv_outage_snapshots_v1` row (`p5_paper_rollback_guard.py plan --trade-date YYYY-MM-DD`).
>    - `REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA paper FROM sv_trade, sv_worker_bg;`
>    - `REVOKE USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA paper FROM sv_trade, sv_worker_bg;`
>    - Capture readback JSON via `p5_paper_rollback_guard.py check-json --input <paper_guard_readback.json>`.
> 3. **Two-Phase Unrecorded-Diff Check + Current-State D1 Write-Back (SPEC §8.2 #4–#5)**:
>    - Fixed 6-domain order: **`execution → paper → core → research → market → ops`**.
>    - **Pre-flip check (before KV flip, ABORT on any diff)**:
>      - `execution`, `paper`: **full-table compare** (`full_table_pre_flip`).
>      - `core`, `research`, `market`, `ops`: **row count + recent 5 trading days canonical content hash** (`count_and_recent_5_trading_days_hash_pre_flip`; small undated tables get full hash).
>      - Receipt explicitly lists every table's verification mode in `unrecorded_diff_verification_modes`.
>    - **Write-back (SPEC §8.2 #5)**: Always re-reads D1 current state in batches (`<= 100` keys/req, paced at `<= 4 req/s`), writes ONLY rows that still differ (FK-ordered, parameterized, `<= 100` stmts/batch & `<= 8 MiB`), and reads back EVERY written row row-by-row from D1 before flipping KV! `--checkpoint-file` is a **progress log only** (never skips keys that changed again).
>    - Handles `#798` §6 retention rules (`d1_retention_deleted_rows == 0`, Rule 5 R2 restore, R2 JSON pointer preservation, archive-class `ops.run_artifacts` exclusion) and SA #6 hardcoded D1-only `learning` mirror outbox exclusion.
> 4. **Flip KV to `d1_only` ONLY after ALL 6 domains finish & readback-verify** via `pg_native_routing_switch.py`, wait `>= 65s` KV TTL, verify `pg_retention_disabled == true` & `hold_paused_verified == true` via live readback!
> 5. **Post-Flip Phase 2 Full-Table Audit (within 24h, outside 30-min SLA — SPEC §8.2 #4)**:
>    - Run full-table compare across `core,research,market,ops` after rollback completes; does NOT block rollback, alerts if any diff is found or if 24h SLA is missed!
> 6. **Post-reconcile**: Restore ONLY originally-enabled non-hold jobs via `p5_freeze_writes.py --restore-from-receipt <SCRATCH>/p5_rollback_receipt.freeze.json`, keeping `r2-retention-sweep`, `orphan-reachability-gc`, and `DORMANT_RETENTION_JOBS_8` PAUSED.

### 3A. Obtain `<VERIFIED_R2_MIRROR_DIR>` Before Rollback (CR #20)
If any post-T0 PG retention receipts exist in `*_retention_releases_v1`, sync the corresponding R2 archive objects to FireCuda (mode `700`, never inside the repo!) before running rollback:
```bash
mkdir -p -m 700 /Volumes/FireCuda/CloudCode/.m1c-scratch/r2-mirror-20270111
# Option 1 (recommended): sync retention/ prefix via rclone using read-only R2 credentials
rclone copy --readonly r2:stockvision-archive/retention \
  /Volumes/FireCuda/CloudCode/.m1c-scratch/r2-mirror-20270111/retention
# Option 2 (single artifact fallback via wrangler):
# npx --prefix worker wrangler r2 object get stockvision-archive/<r2_key> \
#   --file /Volumes/FireCuda/CloudCode/.m1c-scratch/r2-mirror-20270111/<r2_key> --remote
# Note: p5_pg_to_d1_backfill.py verifies exact SHA-256 checksum & row_count of every referenced file against *_retention_releases_v1.
```

### Execute Rollback (`Wei go` / Emergency Auth)
```bash
# 1) Plan first (0 mutations)
python3 scripts/cloudsql/p5_rollback_to_d1.py \
  --plan --target prod \
  --domains execution,paper,core,research,market,ops \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --formal-proxy-port <PORT> \
  --r2-archive-dir /Volumes/FireCuda/CloudCode/.m1c-scratch/r2-mirror-20270111 \
  --freeze-receipt <SCRATCH>/p5_freeze_receipt.json \
  --paper-rollback-readback-json <SCRATCH>/paper_guard_readback.json \
  --trade-date <YYYY-MM-DD> \
  --out <SCRATCH>/p5_rollback_plan.json

# 2) Execute rollback (re-reads D1 current state on resume; --checkpoint-file is log-only)
python3 scripts/cloudsql/p5_rollback_to_d1.py \
  --apply --go --target prod \
  --domains execution,paper,core,research,market,ops \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --formal-proxy-port <PORT> \
  --r2-archive-dir /Volumes/FireCuda/CloudCode/.m1c-scratch/r2-mirror-20270111 \
  --freeze-receipt <SCRATCH>/p5_freeze_receipt.json \
  --checkpoint-file <SCRATCH>/p5_rollback_checkpoint.json \
  --paper-rollback-readback-json <SCRATCH>/paper_guard_readback.json \
  --trade-date <YYYY-MM-DD> \
  --measured-d1-batch-latency-sec <MEASURED_SEC> \
  --out <SCRATCH>/p5_rollback_receipt.json

# 3) Phase 2 Post-Flip Full-Table Audit (SPEC §8.2 #4 — run within 24h; alerts on any diff, never blocks rollback)
python3 scripts/cloudsql/p5_pg_to_d1_backfill.py \
  --post-flip-audit --target prod \
  --domains core,research,market,ops \
  --t0-utc <T0_UTC_FROM_FREEZE_RECEIPT> \
  --formal-proxy-port <PORT> \
  --r2-archive-dir /Volumes/FireCuda/CloudCode/.m1c-scratch/r2-mirror-20270111 \
  --rollback-completed-at-utc <COMPLETED_AT_UTC_FROM_ROLLBACK_RECEIPT> \
  --out <SCRATCH>/p5_post_flip_full_audit.json
```

### 3B. Mid-Way Failed Import Cleanup Commands (CR #20 — Requires Explicit `Wei go`)
`load_pg_domain.py` refuses to load into non-empty schemas. If Phase 2 fails mid-way on `<FAILED_DOMAIN>`:
1. **Keep all writers & schedulers PAUSED** (do NOT switch KV!).
2. **Trial DB (`sv_trial_20270102`)** or **Formal DB (`stockvision`, ONLY on non-learning cutover schemas while routing is still `d1_only`!)**, after explicit **`Wei go`**:
   ```bash
   # Connect via local cloud-sql-proxy as admin user (NEVER touch schema `learning`!)
   psql "host=127.0.0.1 port=<PORT> user=postgres dbname=<TARGET_DB>" -v ON_ERROR_STOP=1 -c "
     DROP SCHEMA IF EXISTS <FAILED_DOMAIN> CASCADE;
   "
   # Re-run p5_export_import.py for the remaining/cleaned domains (with --allow-custom-order ONLY if resuming
   # from <FAILED_DOMAIN> forward in canonical order), then re-apply W4 grants (PR #976):
   python3 scripts/cloudsql/apply_formal_sql.py \
     --formal-proxy-port <PORT> \
     --sql scripts/cloudsql/grants_w4.sql
   ```
   > Note: `sv_compat/0005_p5_cutover_changelog_triggers.sql` runs ONLY after all requested domains pass verify; if re-importing a domain after triggers were installed, also `TRUNCATE TABLE sv_compat.p5_cutover_changelog_v1;` (with `Wei go`) before starting the fresh import.

### 3C. Restoring `paper` PG Write Privileges After Rollback (CR #20)
- **While remaining on D1 (`db:routing:v1:paper = d1_only`)**: Keep `paper` write privileges **REVOKED** from `sv_trade` and `sv_worker_bg` — this prevents any stale Worker isolate from writing to PG `paper`!
- **ONLY when re-attempting PG cutover on a future weekend (requires explicit `Wei go`, while writers are frozen)**:
  ```bash
  # Restore least-privilege W4 grants via PR #976 (preferred over ad-hoc GRANT ALL):
  python3 scripts/cloudsql/apply_formal_sql.py \
    --formal-proxy-port <PORT> \
    --sql scripts/cloudsql/grants_w4.sql

  # Readback verify privileges restored before re-running Gate 8:
  psql "host=127.0.0.1 port=<PORT> user=postgres dbname=stockvision" -c "
    SELECT grantee, table_name, string_agg(privilege_type, ',' ORDER BY privilege_type) AS privs
      FROM information_schema.role_table_grants
     WHERE table_schema = 'paper' AND grantee IN ('sv_trade', 'sv_worker_bg')
     GROUP BY grantee, table_name
     ORDER BY grantee, table_name;
  "
  ```

**On Rollback Failure**:
- If interrupted mid-batch during D1 REST write-back: fix network/auth and re-run the same command. The plan is rebuilt from what D1 holds now, so finished keys are not written twice; `--checkpoint-file` is only a progress log.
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
