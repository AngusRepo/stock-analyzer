-- ============================================================================
-- Card #685 (S0-6): Formal Cloud SQL PostgreSQL 16 Least-Privilege Roles
-- Guardrails: B1 (Trading vs Research/BG Isolation), B2 (Read-Only Role)
-- Source spec: output/eval-learning-db-cloudsql-20261210/migration-design-and-guardrails.md §1.1
--
-- STAGE 0 INVARIANT:
--   ALL 4 roles MUST remain NOLOGIN throughout Stage 0 (0 application login
--   capability before cutover). ALTER ROLE ... LOGIN + per-schema GRANTs are
--   enabled strictly in Stage 1 via controlled M1-c rollout.
--
-- Connection quota & lock_timeout derivation (SA #2 / design §1.1 provisional
-- values, to be re-validated during 2026-12-17 Phase 2c #678 & Stage 0b):
--   Cloud SQL PG 16 Enterprise 2C/8G default max_connections = 200 (memory-scaled;
--   even under conservative 100 baseline, total app quota = 65 leaves >= 35 admin/
--   replication/superuser headroom; on 2C/8G default 200, leaves 135 headroom):
--   - sv_trade      : CONNECTION LIMIT 25 (Worker premarket/intraday Hyperdrive pool
--                     ~10-15 concurrent invocations + burst headroom; lock_timeout='2s'
--                     prevents intraday order/risk reads blocking behind DDL/maintenance)
--   - sv_worker_bg  : CONNECTION LIMIT 15 (evening chain + strategy-learning + scheduled
--                     cron fanout <= 10-12 parallel workers; lock_timeout='5s' allows brief
--                     upsert contention while failing before 60s statement_timeout)
--   - sv_controller : CONNECTION LIMIT 20 (Cloud Run asia-east1 ml-controller psycopg_pool
--                     max_size <= 20; lock_timeout='10s' for batch analytics/writes)
--   - sv_readonly   : CONNECTION LIMIT  5 (monitoring Worker + Grafana + ad-hoc subagent
--                     read-only queries; lock_timeout='2s' fails fast without holding locks)
--   Total app pool cap = 25 + 15 + 20 + 5 = 65 (<= 2C/8G max_connections).
--
-- Cloud SQL compatibility (F1):
--   Cloud SQL admin `postgres` is a member of `cloudsqlsuperuser` (CREATEROLE +
--   CREATEDB, NOT PostgreSQL SUPERUSER). PG16 forbids `ALTER ROLE ... NOSUPERUSER`
--   by non-superusers, so ALTER ROLE omits `NOSUPERUSER` while CREATE ROLE keeps it.
-- ============================================================================

-- 1. sv_trade: Worker premarket / intraday trading path (B1)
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
ALTER ROLE sv_trade SET default_transaction_read_only = off;

-- 2. sv_worker_bg: Worker evening chain / strategy-learning / scheduled jobs (B1)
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
ALTER ROLE sv_worker_bg SET default_transaction_read_only = off;

-- 3. sv_controller: Cloud Run asia-east1 same-region IAM service (B1, max_size <= 20)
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
ALTER ROLE sv_controller SET default_transaction_read_only = off;

-- 4. sv_readonly: monitoring Worker, Grafana, subagent / research read-only queries (B2)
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
ALTER ROLE sv_readonly SET default_transaction_read_only = on;

-- Readback verification query (run by Stage 0b readback / live PG16 test):
-- SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig
--   FROM pg_roles
--  WHERE rolname IN ('sv_trade', 'sv_worker_bg', 'sv_controller', 'sv_readonly')
--  ORDER BY rolname;
