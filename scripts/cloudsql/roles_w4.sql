-- ============================================================================
-- Card #990 (W4): Cloud SQL PostgreSQL 16 Least-Privilege Runtime Roles
-- Source SPEC: output/cloudsql-wiring-20261227/SPEC.md §5 (Card #990)
-- Inventory SHA-256: 09bee8a8c3a02b6b4aea9c769d05078bc6d8c035972976b5a951171b725e48ca
--
-- Execution policy (#972 / #978 compatible):
--   - Applied by M1-c as admin (cloudsqlsuperuser / table owner) BEFORE grants_w4.sql.
--   - 100% idempotent (safe to re-apply in a single transaction).
--   - Contains ZERO passwords, DSNs, GCP project IDs, or SA email literals.
--   - ALL 6 roles remain NOLOGIN; IAM/Hyperdrive login users receive membership
--     via controlled M1-c `GRANT <sv_role> TO <login_user>` at cutover.
--   - PG16 CONNECTION LIMIT NOTE: PostgreSQL enforces `rolconnlimit` on the
--     authenticated LOGIN role (not on a NOLOGIN group entered via SET ROLE).
--     M1-c MUST mirror the role's CONNECTION LIMIT onto each LOGIN user at
--     cutover (e.g. controller + pipeline IAM logins sum <= 20; gateway IAM
--     login = 4; Hyperdrive logins = 25 / 15 / 5).
--   - Cloud SQL F1 compatibility: CREATE ROLE keeps NOSUPERUSER; ALTER ROLE
--     omits NOSUPERUSER because cloudsqlsuperuser is non-SUPERUSER in PG16.
--   - Card #74 division of responsibility: `sv_owner`, `sv_cd_migrate`, and
--     `sv_cd_check` are created by Card #74 (their 4 connections are reserved
--     in scripts/cloudsql/w4_connection_budget.json).
-- ============================================================================

-- sv_trade: stockvision-worker (Hyperdrive Config #1: premarket/intraday trading, paper execution, risk audit, API/dashboard/auth routes)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_trade') THEN
    CREATE ROLE sv_trade NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 25;
  END IF;
END
$$;

ALTER ROLE sv_trade NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 25;
ALTER ROLE sv_trade SET statement_timeout = '5s';
ALTER ROLE sv_trade SET lock_timeout = '2s';
ALTER ROLE sv_trade SET idle_in_transaction_session_timeout = '30s';
ALTER ROLE sv_trade SET default_transaction_read_only = off;

-- sv_worker_bg: stockvision-worker (Hyperdrive Config #2: evening chain, scheduled cron orchestrator, queue consumers, strategy-learning, admin config/write routes)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_worker_bg') THEN
    CREATE ROLE sv_worker_bg NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 15;
  END IF;
END
$$;

ALTER ROLE sv_worker_bg NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 15;
ALTER ROLE sv_worker_bg SET statement_timeout = '60s';
ALTER ROLE sv_worker_bg SET lock_timeout = '5s';
ALTER ROLE sv_worker_bg SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_worker_bg SET default_transaction_read_only = off;

-- sv_controller: ml-controller Cloud Run service (controller IAM identity, psycopg_pool max_size=4/process), 10 Cloud Run Jobs (pipeline IAM identity: pipeline-v2, verify-v2, screener-v2, s12-structure-batch, optuna-research-sweep, weekly-backtest-research, strategy-mining-research, active8-oof-materialize, l4-distribution-refresh, dataset-snapshot-export; each max_size=4/process)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller') THEN
    CREATE ROLE sv_controller NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 20;
  END IF;
END
$$;

ALTER ROLE sv_controller NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 20;
ALTER ROLE sv_controller SET statement_timeout = '120s';
ALTER ROLE sv_controller SET lock_timeout = '10s';
ALTER ROLE sv_controller SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_controller SET default_transaction_read_only = off;

-- sv_readonly: stockvision-monitoring Worker (Hyperdrive Config #3: worker/src/monitoring/*, strictly read-only), Grafana dashboards & ad-hoc read-only diagnostics
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_readonly') THEN
    CREATE ROLE sv_readonly NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 5;
  END IF;
END
$$;

ALTER ROLE sv_readonly NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 5;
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

ALTER ROLE sv_gateway NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 4;
ALTER ROLE sv_gateway SET statement_timeout = '5s';
ALTER ROLE sv_gateway SET lock_timeout = '2s';
ALTER ROLE sv_gateway SET idle_in_transaction_session_timeout = '15s';
ALTER ROLE sv_gateway SET default_transaction_read_only = off;

-- sv_m1c_ops: M1-c operational backfill, parity verification, and repair scripts (tools/*, scripts/backfill.ts, ml-controller/scripts/*, worker/scripts/*)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_m1c_ops') THEN
    CREATE ROLE sv_m1c_ops NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 6;
  END IF;
END
$$;

ALTER ROLE sv_m1c_ops NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT 6;
ALTER ROLE sv_m1c_ops SET statement_timeout = '300s';
ALTER ROLE sv_m1c_ops SET lock_timeout = '10s';
ALTER ROLE sv_m1c_ops SET idle_in_transaction_session_timeout = '60s';
ALTER ROLE sv_m1c_ops SET default_transaction_read_only = off;

-- Readback verification query (strictly read-only):
-- SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig
--   FROM pg_roles
--  WHERE rolname IN ('sv_trade', 'sv_worker_bg', 'sv_controller', 'sv_readonly', 'sv_gateway', 'sv_m1c_ops')
--  ORDER BY rolname;
