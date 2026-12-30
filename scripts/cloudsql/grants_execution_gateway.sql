-- ============================================================================
-- Card #1057: Dedicated Execution Gateway Least-Privilege Cloud SQL Grants
-- Aligned with W4 role contract (roles_w4.sql / grants_w4.sql) & PR #1024 timeouts.
--
-- Exact table read/write inventory for `execution_gateway_app` (proven from
-- `ml-controller/services/broker_execution_repository.py`):
--   1. `execution.broker_execution_intents` : SELECT, INSERT, UPDATE (0 DELETE)
--   2. `execution.broker_execution_legs`    : SELECT, INSERT, UPDATE (0 DELETE)
--   3. `execution.broker_execution_events`  : SELECT, INSERT, UPDATE (0 DELETE)
--   4. `sv_compat` schema                   : USAGE + EXECUTE on compatibility functions
--
-- Explicitly DENIED (0 grants):
--   - `execution.risk_audit_log` and every other table in `execution`
--   - `core`, `market`, `learning`, `ops`, `paper`, `research`, `sv_mirror`, `public`
--   - DELETE, TRUNCATE, TRIGGER, REFERENCES, CREATE, ALTER, DROP on every object
--
-- Cloud SQL F1 compatible:
--   - 100% idempotent, zero hardcoded project IDs, SA emails, passwords, or DSNs.
--   - `CREATE ROLE` keeps `NOSUPERUSER`; `ALTER ROLE` omits `NOSUPERUSER`.
--   - Login role membership + per-login `CONNECTION LIMIT` / GUCs are applied by
--     M1-c using the IAM login role (never modified by AGY in production).
-- ============================================================================

BEGIN;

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
ALTER ROLE sv_gateway SET search_path = execution, sv_compat, pg_catalog;

DO $$
DECLARE
  v_db text := current_database();
  v_schema text;
BEGIN
  -- 1. Database CONNECT only
  EXECUTE format('REVOKE ALL ON DATABASE %I FROM sv_gateway', v_db);
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO sv_gateway', v_db);

  -- 2. Clean slate across all known application schemas (if present)
  FOREACH v_schema IN ARRAY ARRAY['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research', 'sv_mirror', 'sv_compat', 'public'] LOOP
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = v_schema) THEN
      EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM sv_gateway', v_schema);
      EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM sv_gateway', v_schema);
      EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA %I FROM sv_gateway', v_schema);
      EXECUTE format('REVOKE ALL ON SCHEMA %I FROM sv_gateway', v_schema);
    END IF;
  END LOOP;

  -- 3. sv_compat compatibility functions (read-only helper functions, zero CREATE)
  IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'sv_compat') THEN
    GRANT USAGE ON SCHEMA sv_compat TO sv_gateway;
    GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO sv_gateway;
  END IF;

  -- 4. Strictly the 3 broker execution ledger tables in `execution` (SELECT, INSERT, UPDATE only)
  IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'execution') THEN
    RAISE EXCEPTION 'grants_execution_gateway requires schema execution';
  END IF;

  GRANT USAGE ON SCHEMA execution TO sv_gateway;
  GRANT SELECT, INSERT, UPDATE ON TABLE execution.broker_execution_intents TO sv_gateway;
  GRANT SELECT, INSERT, UPDATE ON TABLE execution.broker_execution_legs TO sv_gateway;
  GRANT SELECT, INSERT, UPDATE ON TABLE execution.broker_execution_events TO sv_gateway;
END
$$;

COMMIT;

-- Readback verification query (M1-c read-only check):
-- SELECT table_schema, table_name, string_agg(privilege_type, ',' ORDER BY privilege_type) AS privs
--   FROM information_schema.role_table_grants
--  WHERE grantee = 'sv_gateway'
--  GROUP BY table_schema, table_name
--  ORDER BY table_schema, table_name;
-- Expected: ONLY execution.broker_execution_{events,intents,legs} with INSERT,SELECT,UPDATE.
