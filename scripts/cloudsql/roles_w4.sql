-- ============================================================================
-- Card #990 (W4): Cloud SQL PostgreSQL 16 Least-Privilege Runtime Roles
-- Source SPEC: output/cloudsql-wiring-20261227/SPEC.md §5 & §5.1 (Card #990)
-- Inventory SHA-256: ddc55a6fee6de89d40616e55e2ca2f68c92a489ee84098661c7787dc31456a8a
--
-- Execution policy (#972 / #978 / SPEC §5.1 compatible):
--   - Canonical rollout order (SPEC §5.1 #4):
--       1. SHOW max_connections (verify >= 200)
--       2. scripts/cloudsql/roles_w4.sql (this file)
--       3. scripts/cloudsql/roles_cd_74.sql (Card #74: sv_owner + sv_cd_migrate + sv_cd_check)
--       4. scripts/cloudsql/grants_w4.sql (clears Stage 1 + sv_owner default privs, applies W4)
--       5. Per-login-role limits/timeouts (apply_formal_sql.py configure-w4-logins or
--          scripts/cloudsql/login_roles_w4_template.sql)
--   - 100% idempotent (safe to re-apply in a single transaction).
--   - Contains ZERO passwords, DSNs, GCP project IDs, or SA email literals.
--   - Roles are CREATED NOLOGIN. ALTER ROLE never touches LOGIN/PASSWORD: Card #978
--     `worker_path.py` enables LOGIN on `sv_trade` (and `sv_readonly` if Hyperdrive logs in
--     directly), so a re-run of this file must not lock the production Worker out.
--   - `sv_worker_bg` is DORMANT per SPEC §5.1 #1 (merged into `sv_trade`; NOLOGIN,
--     CONNECTION LIMIT 0, 0 grants).
--   - IAM logins receive membership and run SET ROLE. PostgreSQL applies ALTER ROLE ... SET
--     values and CONNECTION LIMIT ONLY on the authenticated LOGIN role at session start,
--     so M1-c MUST apply scripts/cloudsql/login_roles_w4_template.sql (or run
--     `apply_formal_sql.py configure-w4-logins`) onto every LOGIN user (SPEC §5.1 #3):
--     sv_trade=40, sv_readonly=5 (default_transaction_read_only=on), controller=22 +
--     pipeline=18 (sum=40 <= sv_controller), gateway=4, m1c_ops=6.
--   - Cloud SQL F1 compatibility: CREATE ROLE keeps NOSUPERUSER; ALTER ROLE
--     omits NOSUPERUSER because cloudsqlsuperuser is non-SUPERUSER in PG16.
--   - Card #74 division of responsibility: `sv_owner`, `sv_cd_migrate`, and
--     `sv_cd_check` are created by Card #74 (their 4 connections are reserved
--     in scripts/cloudsql/w4_connection_budget.json).
-- ============================================================================

-- sv_trade: stockvision-worker (Single HYPERDRIVE binding per SPEC §5.1 #1: union of foreground premarket/intraday trading, paper execution, risk audit, API/dashboard/auth routes + background evening chain, cron orchestrator, queue consumers, strategy-learning, admin config/write routes)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_trade') THEN
    CREATE ROLE sv_trade NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 40;
  END IF;
END
$$;

ALTER ROLE sv_trade NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 40;
ALTER ROLE sv_trade SET statement_timeout = '60s';
ALTER ROLE sv_trade SET lock_timeout = '5s';
ALTER ROLE sv_trade SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_trade SET default_transaction_read_only = off;

-- sv_worker_bg: DORMANT (SPEC §5.1 #1): privileges and 15-connection Worker budget folded into sv_trade; login disabled (NOLOGIN, CONNECTION LIMIT 0, 0 grants) until a future split card.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_worker_bg') THEN
    CREATE ROLE sv_worker_bg NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 0;
  END IF;
END
$$;

ALTER ROLE sv_worker_bg NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 0;
ALTER ROLE sv_worker_bg SET statement_timeout = '60s';
ALTER ROLE sv_worker_bg SET lock_timeout = '5s';
ALTER ROLE sv_worker_bg SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_worker_bg SET default_transaction_read_only = off;

-- sv_controller: ml-controller Cloud Run service (controller IAM identity, psycopg_pool max_size=4/process), 10 Cloud Run Jobs (pipeline IAM identity: pipeline-v2, verify-v2, screener-v2, s12-structure-batch, optuna-research-sweep, weekly-backtest-research, strategy-mining-research, active8-oof-materialize, l4-distribution-refresh, dataset-snapshot-export; each max_size=4/process)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller') THEN
    CREATE ROLE sv_controller NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 40;
  END IF;
END
$$;

ALTER ROLE sv_controller NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 40;
ALTER ROLE sv_controller SET statement_timeout = '120s';
ALTER ROLE sv_controller SET lock_timeout = '10s';
ALTER ROLE sv_controller SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_controller SET default_transaction_read_only = off;

-- sv_readonly: stockvision-monitoring Worker (dedicated read-only Hyperdrive binding: worker/src/monitoring/*, strictly SELECT-only), Grafana dashboards & ad-hoc read-only diagnostics
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_readonly') THEN
    CREATE ROLE sv_readonly NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 5;
  END IF;
END
$$;

ALTER ROLE sv_readonly NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 5;
ALTER ROLE sv_readonly SET statement_timeout = '10s';
ALTER ROLE sv_readonly SET lock_timeout = '2s';
ALTER ROLE sv_readonly SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE sv_readonly SET default_transaction_read_only = on;

-- sv_gateway: stockvision-execution-gateway Cloud Run service (execution_gateway IAM identity, max=1, concurrency=1, workers=1)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_gateway') THEN
    CREATE ROLE sv_gateway NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 4;
  END IF;
END
$$;

ALTER ROLE sv_gateway NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 4;
ALTER ROLE sv_gateway SET statement_timeout = '5s';
ALTER ROLE sv_gateway SET lock_timeout = '2s';
ALTER ROLE sv_gateway SET idle_in_transaction_session_timeout = '15s';
ALTER ROLE sv_gateway SET default_transaction_read_only = off;

-- sv_m1c_ops: M1-c operational backfill, parity verification, R4 gate / trial preflight read-only collection (tools/live/*), and repair scripts (tools/*, scripts/backfill.ts, ml-controller/scripts/*, worker/scripts/*)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_m1c_ops') THEN
    CREATE ROLE sv_m1c_ops NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 6;
  END IF;
END
$$;

ALTER ROLE sv_m1c_ops NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 6;
ALTER ROLE sv_m1c_ops SET statement_timeout = '300s';
ALTER ROLE sv_m1c_ops SET lock_timeout = '10s';
ALTER ROLE sv_m1c_ops SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_m1c_ops SET default_transaction_read_only = off;

-- Readback verification query (strictly read-only):
-- SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig
--   FROM pg_roles
--  WHERE rolname IN ('sv_trade', 'sv_worker_bg', 'sv_controller', 'sv_readonly', 'sv_gateway', 'sv_m1c_ops')
--  ORDER BY rolname;
