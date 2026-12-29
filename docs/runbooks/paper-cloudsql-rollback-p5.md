# Paper Cloud SQL -> D1 Rollback Procedure (Card #953 P5 + Card #965 Guard)

> Mandatory pre-switch invariants per Card #965 SPEC §7(3) (2026-12-26 01:09 TW SA correction).
> Applies whenever `db:routing:v1:paper` is rolled back from Cloud SQL (`pg_native` / `pg_only`) to D1 (`d1_only`).

## Why This Order Is Mandatory

During a total Cloudflare KV outage, cold-start Workers read `paper.paper_kv_outage_snapshots_v1` directly from Cloud SQL so Paper stop-loss, de-risk, and EOD exits continue running. If `db:routing:v1:paper` were switched back to D1 **without** invalidating today's Cloud SQL snapshot and revoking Worker Cloud SQL write privileges, a subsequent KV outage could cause a Worker to accept the old Cloud SQL snapshot and sell stale Cloud SQL positions.

## Pre-Cutover Guard: D1 -> Cloud SQL (`paper` -> `pg`)

Per Card #965 SPEC 2026-12-26 更正 #5: **DO NOT switch `db:routing:v1:paper` to `pg` / `pg_native` / `pg_only` before Card #953 migrates paper exit SQL (`paperExitTasks.ts`, `paperSellTransaction.ts`, `paperWorkerTasks.ts`, `paperEntryTasks.ts`) onto Cloud SQL PostgreSQL.** `scripts/cloudsql/pg_native_routing_switch.py` enforces this fail-closed by checking `scripts/cloudsql/all_sql_inventory.json` (`by_domain.paper.pg_native_pending == 0` and zero pending paper-exit SQL statements) before allowing any `paper` -> PG switch (even in dry-run).

## Mandatory Rollback Sequence (Fail-Closed)

1. **Stop Paper writes**: enter maintenance window / pause paper writers and confirm in-flight cron ticks have drained.
2. **Invalidate today's Cloud SQL snapshot**:
   Run the parameterized SQL printed by:
   ```bash
   python3 scripts/cloudsql/p5_paper_rollback_guard.py plan --trade-date YYYY-MM-DD
   ```
   This sets `invalidated_at` and `invalidated_reason = 'p5_rollback_to_d1'` on `paper.paper_kv_outage_snapshots_v1` for `trade_date`.
3. **Revoke Worker Cloud SQL write privileges on schema `paper`**:
   ```sql
   REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA paper FROM sv_trade, sv_worker_bg;
   REVOKE USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA paper FROM sv_trade, sv_worker_bg;
   ```
   (Prevent any Worker instance with a warm/stale KV read from writing a fresh snapshot or mutating Cloud SQL paper tables during rollback.)
4. **Verify readback BEFORE touching KV**:
   Execute the readback queries from `p5_paper_rollback_guard.py plan` (which check `has_table_privilege` across recursive role memberships for fixed canonical roles `sv_trade` and `sv_worker_bg`) and pass the captured JSON to:
   ```bash
   python3 scripts/cloudsql/p5_paper_rollback_guard.py check-json --input <readback.json>
   ```
   Note: `trade_date` MUST match today's Taiwan date (future/past dates fail closed), and an empty `snapshot_rows: []` fails closed unless strict boolean `no_snapshot_row_for_today_verified: true` attests live readback confirmed 0 rows for today.
   (Or run live read-only PG 16 verification directly via `p5_paper_rollback_guard.py check-live --trade-date YYYY-MM-DD --writes-stopped-confirmed`.)
   **DO NOT proceed if exit code != 0.**
5. **Backfill PG deltas to D1 and switch `db:routing:v1:paper` back to `d1_only` via the guarded switcher** (per Card #953 P5 procedure):
   ```bash
   python3 scripts/cloudsql/pg_native_routing_switch.py switch \
     --domain paper --mode d1_only --release-ref <git_sha> \
     --trade-date YYYY-MM-DD --rollback-readback-json <readback.json> --execute
   ```
   (`pg_native_routing_switch.py` unconditionally enforces `p5_paper_rollback_guard` before mutating `db:routing:v1:paper`.)
