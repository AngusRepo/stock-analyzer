# Paper Cloud SQL -> D1 Rollback Procedure (Card #953 P5 + Card #965 Guard)

> Mandatory pre-switch invariants per Card #965 SPEC §7(3) (2026-12-26 01:09 TW SA correction).
> Applies whenever `db:routing:v1:paper` is rolled back from Cloud SQL (`pg_native` / `pg_only`) to D1 (`d1_only`).

## Why This Order Is Mandatory

During a total Cloudflare KV outage, cold-start Workers read `paper.paper_kv_outage_snapshots_v1` directly from Cloud SQL so Paper stop-loss, de-risk, and EOD exits continue running. If `db:routing:v1:paper` were switched back to D1 **without** invalidating today's Cloud SQL snapshot and revoking Worker Cloud SQL write privileges, a subsequent KV outage could cause a Worker to accept the old Cloud SQL snapshot and sell stale Cloud SQL positions.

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
   Execute the readback queries from `p5_paper_rollback_guard.py plan` and pass the captured JSON to:
   ```bash
   python3 scripts/cloudsql/p5_paper_rollback_guard.py check-json --input <readback.json>
   ```
   **DO NOT proceed if exit code != 0.**
5. **Backfill PG deltas to D1 and switch `db:routing:v1:paper` back to `d1_only`** (per Card #953 P5 procedure).
