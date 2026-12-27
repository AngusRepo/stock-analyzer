-- ============================================================================
-- Card #74 (P1): Cloud SQL PG16 Schema Owner & CD Migration Roles
-- Source SPEC: output/pg-migrations-cd-74-20261227/SPEC.md §4
--
-- Roles defined (100% idempotent, Cloud SQL `cloudsqlsuperuser` compatible —
-- ALTER ROLE omits `NOSUPERUSER` per F1):
--   1. `sv_owner`       : NOLOGIN owner of all 7 domain schemas + sv_compat + sv_mirror
--                         tables, indexes, sequences, and functions. Used ONLY via
--                         `SET ROLE sv_owner` during schema migrations.
--   2. `sv_cd_migrate`  : CD migration group/role (CONNECTION LIMIT 2, NOCREATEDB,
--                         NOCREATEROLE, NOINHERIT, NOBYPASSRLS). Granted `sv_owner`
--                         with `INHERIT FALSE, SET TRUE` so it MUST explicitly call
--                         `SET ROLE sv_owner` to execute DDL.
--   3. `sv_cd_check`    : Read-only CD verification role (CONNECTION LIMIT 2,
--                         default_transaction_read_only = on). Granted ONLY USAGE on
--                         `sv_mirror` and SELECT on `sv_mirror.applied_sql_v1`.
--
-- Total connection quota after adding CD roles:
--   4 runtime roles (65) + sv_cd_migrate (2) + sv_cd_check (2) = 69 (SPEC §12 Q2).
--
-- Default privileges:
--   Configures `ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner` on all existing domain
--   schemas and `sv_mirror` so any new table created by `sv_cd_migrate` (`SET ROLE
--   sv_owner`) is immediately readable by runtime roles without manual GRANTs, while
--   never granting CREATE, DROP, ALTER, or TRUNCATE to runtime roles.
-- ============================================================================

-- 1. sv_owner (NOLOGIN schema/table owner)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_owner') THEN
    CREATE ROLE sv_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
  END IF;
END
$$;

ALTER ROLE sv_owner NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;

-- 2. sv_cd_migrate (CD migration role: CONNECTION LIMIT 2, SET ROLE sv_owner only)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_cd_migrate') THEN
    CREATE ROLE sv_cd_migrate NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS CONNECTION LIMIT 2;
  END IF;
END
$$;

ALTER ROLE sv_cd_migrate NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS CONNECTION LIMIT 2;
ALTER ROLE sv_cd_migrate SET default_transaction_read_only = off;

-- Enforce explicit `SET ROLE sv_owner` (PG16 INHERIT FALSE, SET TRUE)
GRANT sv_owner TO sv_cd_migrate WITH INHERIT FALSE, SET TRUE;

-- 3. sv_cd_check (CD read-only version-table check role: CONNECTION LIMIT 2)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_cd_check') THEN
    CREATE ROLE sv_cd_check NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS CONNECTION LIMIT 2;
  END IF;
END
$$;

ALTER ROLE sv_cd_check NOLOGIN NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS CONNECTION LIMIT 2;
ALTER ROLE sv_cd_check SET statement_timeout = '10s';
ALTER ROLE sv_cd_check SET lock_timeout = '2s';
ALTER ROLE sv_cd_check SET default_transaction_read_only = on;

-- 4. Database CONNECT, schema privileges, sv_cd_check SELECT-only on ledger,
--    and ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner across existing schemas.
DO $$
DECLARE
  v_db text := current_database();
  v_dom text;
  v_runtime_role text;
BEGIN
  -- Allow CD roles to connect to the current database
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO sv_cd_migrate, sv_cd_check', v_db);

  -- sv_owner needs CREATE + USAGE on all existing managed schemas
  FOREACH v_dom IN ARRAY ARRAY['sv_compat', 'sv_mirror', 'core', 'market', 'research', 'execution', 'ops', 'paper', 'learning'] LOOP
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = v_dom) THEN
      EXECUTE format('REVOKE CREATE ON SCHEMA %I FROM PUBLIC', v_dom);
      EXECUTE format('GRANT USAGE, CREATE ON SCHEMA %I TO sv_owner', v_dom);
      -- Ensure runtime roles NEVER receive CREATE on any schema
      FOREACH v_runtime_role IN ARRAY ARRAY['sv_trade', 'sv_worker_bg', 'sv_controller', 'sv_readonly'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_runtime_role) THEN
          EXECUTE format('REVOKE CREATE ON SCHEMA %I FROM %I', v_dom, v_runtime_role);
        END IF;
      END LOOP;
    END IF;
  END LOOP;

  -- sv_cd_check: strictly USAGE on sv_mirror and SELECT ONLY on sv_mirror.applied_sql_v1
  IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'sv_mirror') THEN
    REVOKE ALL ON SCHEMA sv_mirror FROM sv_cd_check;
    GRANT USAGE ON SCHEMA sv_mirror TO sv_cd_check;
    REVOKE ALL ON ALL TABLES IN SCHEMA sv_mirror FROM sv_cd_check;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA sv_mirror FROM sv_cd_check;
    IF EXISTS (
      SELECT 1 FROM information_schema.tables
       WHERE table_schema = 'sv_mirror' AND table_name = 'applied_sql_v1'
    ) THEN
      GRANT SELECT ON TABLE sv_mirror.applied_sql_v1 TO sv_cd_check;
    END IF;
  END IF;

  -- ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner on all 7 domain schemas
  FOREACH v_dom IN ARRAY ARRAY['core', 'market', 'research', 'execution', 'ops', 'paper', 'learning'] LOOP
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = v_dom) THEN
      EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I REVOKE ALL ON TABLES FROM PUBLIC', v_dom);
      EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I REVOKE ALL ON SEQUENCES FROM PUBLIC', v_dom);
      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_readonly') THEN
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I GRANT SELECT ON TABLES TO sv_readonly', v_dom);
      END IF;
      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_trade') THEN
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I GRANT SELECT ON TABLES TO sv_trade', v_dom);
      END IF;
      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_worker_bg') THEN
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I GRANT SELECT ON TABLES TO sv_worker_bg', v_dom);
      END IF;
      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller') THEN
        IF v_dom = 'learning' THEN
          EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I REVOKE ALL ON TABLES FROM sv_controller', v_dom);
          EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller', v_dom);
          EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I GRANT USAGE, SELECT ON SEQUENCES TO sv_controller', v_dom);
        ELSE
          EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA %I GRANT SELECT ON TABLES TO sv_controller', v_dom);
        END IF;
      END IF;
    END IF;
  END LOOP;

  -- sv_mirror default privileges for sv_owner (matching Stage 1 least privilege)
  IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'sv_mirror') THEN
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror REVOKE ALL ON TABLES FROM PUBLIC;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror REVOKE ALL ON SEQUENCES FROM PUBLIC;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller') THEN
      ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror REVOKE ALL ON TABLES FROM sv_controller;
      ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller;
      ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror GRANT USAGE, SELECT ON SEQUENCES TO sv_controller;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_readonly') THEN
      ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror GRANT SELECT ON TABLES TO sv_readonly;
    END IF;
  END IF;
END
$$;
