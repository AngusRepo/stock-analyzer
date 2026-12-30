-- ============================================================================
-- Card #787 (S1-3): Cloud SQL Stage 1 Least-Privilege GRANTs
-- Source SPEC: output/cloudsql-s1-stage1-20261219/SPEC.md §3.6, SECURITY_REVIEW S-D
--
-- Schema name note: PostgreSQL 16 reserves the `pg_` prefix (SQLSTATE 42939),
-- so the mirror control-plane schema is `sv_mirror` (aligned with `sv_compat`).
--
-- Execution policy:
--   - Applied by M1-c as admin (table/schema owner) AFTER roles.sql,
--     learning DDL, and pg_mirror_schema.sql.
--   - 100% idempotent (safe to re-apply multiple times).
--   - Contains zero project IDs, SA emails, or hardcoded database names.
--
-- Security invariants enforced (S-D):
--   1. REVOKE ALL ON DATABASE <current_database> FROM PUBLIC;
--      GRANT CONNECT only to sv_controller (sv_readonly waits for Stage 2).
--   2. REVOKE CREATE ON SCHEMA learning, sv_mirror, public FROM PUBLIC.
--   3. GRANT USAGE ON SCHEMA learning, sv_mirror TO sv_controller.
--   4. learning: strictly SELECT, INSERT, UPDATE, DELETE (NO TRUNCATE,
--      NO TRIGGER, NO REFERENCES).
--   5. sv_mirror: SELECT, INSERT, UPDATE, DELETE on tables + USAGE, SELECT on
--      identity sequences (DELETE needed for 45-day retention cleanup).
--   6. sv_controller owns 0 tables and 0 schemas (fail-closed assertion).
--   7. ALTER DEFAULT PRIVILEGES FOR ROLE <current_user> IN SCHEMA learning
--      (and sv_mirror) grants DML-only on future tables to sv_controller.
--   8. Non-learning domain schemas (market, core, ops, paper, execution,
--      research) have zero privileges granted to sv_controller in Stage 1.
--   9. Role-level search_path for sv_controller is fixed to learning, sv_mirror.
-- ============================================================================

DO $$
DECLARE
  v_db text := current_database();
  v_owner text := current_user;
  v_dom text;
  v_owned_schemas integer := 0;
  v_owned_tables integer := 0;
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller') THEN
    RAISE EXCEPTION 'grants_stage1 requires role sv_controller (apply scripts/cloudsql/roles.sql first)';
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'learning') THEN
    RAISE EXCEPTION 'grants_stage1 requires schema learning';
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'sv_mirror') THEN
    RAISE EXCEPTION 'grants_stage1 requires schema sv_mirror (apply scripts/cloudsql/pg_mirror_schema.sql first)';
  END IF;

  -- Card #990 (W4, SPEC §5.1 #4): Once W4 per-table grants are applied, re-running
  -- grants_stage1.sql would revoke sv_controller's non-learning schema privileges and
  -- re-introduce Stage 1 broad default privileges. Fail closed immediately.
  IF to_regclass('sv_mirror.applied_sql_v1') IS NOT NULL THEN
    IF EXISTS (
      SELECT 1 FROM sv_mirror.applied_sql_v1 WHERE filename = 'grants_w4.sql'
    ) THEN
      RAISE EXCEPTION 'REFUSED (W4 guard): grants_w4.sql is already recorded in sv_mirror.applied_sql_v1; re-running grants_stage1.sql is forbidden after W4';
    END IF;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_gateway')
     AND to_regclass('execution.broker_execution_intents') IS NOT NULL
     AND has_table_privilege('sv_gateway', 'execution.broker_execution_intents', 'INSERT') THEN
    RAISE EXCEPTION 'REFUSED (W4 guard): W4 grants are active (sv_gateway holds execution ledger grants); re-running grants_stage1.sql is forbidden after W4';
  END IF;

  -- 1. Database-level least privilege
  EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', v_db);
  EXECUTE format('REVOKE ALL ON DATABASE %I FROM sv_controller', v_db);
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO sv_controller', v_db);

  -- 2. Revoke PUBLIC schema creation & broad access
  REVOKE ALL ON SCHEMA learning FROM PUBLIC;
  REVOKE ALL ON SCHEMA sv_mirror FROM PUBLIC;
  REVOKE CREATE ON SCHEMA public FROM PUBLIC;

  -- 3. Schema USAGE for sv_controller (no CREATE)
  REVOKE ALL ON SCHEMA learning FROM sv_controller;
  REVOKE ALL ON SCHEMA sv_mirror FROM sv_controller;
  GRANT USAGE ON SCHEMA learning, sv_mirror TO sv_controller;

  -- 3b. sv_compat (S0-2 SQLite compatibility functions referenced by learning DEFAULT/CHECK/DML):
  --     Strictly USAGE + EXECUTE only (no CREATE, no table privileges).
  IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'sv_compat') THEN
    REVOKE CREATE ON SCHEMA sv_compat FROM PUBLIC;
    REVOKE ALL ON SCHEMA sv_compat FROM sv_controller;
    GRANT USAGE ON SCHEMA sv_compat TO sv_controller;
    GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO sv_controller;
  END IF;

  -- 4. learning: strictly DML (SELECT, INSERT, UPDATE, DELETE) + sequence USAGE/SELECT
  --    for IDENTITY / legacy_rowid sequences — NO TRUNCATE/TRIGGER/REFERENCES/DDL
  REVOKE ALL ON ALL TABLES IN SCHEMA learning FROM PUBLIC;
  REVOKE ALL ON ALL TABLES IN SCHEMA learning FROM sv_controller;
  GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA learning TO sv_controller;

  REVOKE ALL ON ALL SEQUENCES IN SCHEMA learning FROM PUBLIC;
  REVOKE ALL ON ALL SEQUENCES IN SCHEMA learning FROM sv_controller;
  GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA learning TO sv_controller;

  -- 5. sv_mirror: DML on tables + USAGE/SELECT on identity sequences
  REVOKE ALL ON ALL TABLES IN SCHEMA sv_mirror FROM PUBLIC;
  REVOKE ALL ON ALL TABLES IN SCHEMA sv_mirror FROM sv_controller;
  GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA sv_mirror TO sv_controller;

  REVOKE ALL ON ALL SEQUENCES IN SCHEMA sv_mirror FROM PUBLIC;
  REVOKE ALL ON ALL SEQUENCES IN SCHEMA sv_mirror FROM sv_controller;
  GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA sv_mirror TO sv_controller;

  -- 7. Default privileges for future tables created by admin (Q4 manual migrations)
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA learning REVOKE ALL ON TABLES FROM PUBLIC',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA learning REVOKE ALL ON TABLES FROM sv_controller',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA learning GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA learning REVOKE ALL ON SEQUENCES FROM PUBLIC',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA learning REVOKE ALL ON SEQUENCES FROM sv_controller',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA learning GRANT USAGE, SELECT ON SEQUENCES TO sv_controller',
    v_owner
  );

  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA sv_mirror REVOKE ALL ON TABLES FROM PUBLIC',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA sv_mirror REVOKE ALL ON TABLES FROM sv_controller',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA sv_mirror GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller',
    v_owner
  );
  EXECUTE format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA sv_mirror GRANT USAGE, SELECT ON SEQUENCES TO sv_controller',
    v_owner
  );

  -- 7b. Card #74 SPEC §4: When sv_owner exists, keep ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner
  --     in sync so tables created by CD (`SET ROLE sv_owner`) are immediately usable by runtime roles.
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_owner') THEN
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning REVOKE ALL ON TABLES FROM PUBLIC;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning REVOKE ALL ON TABLES FROM sv_controller;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning REVOKE ALL ON SEQUENCES FROM PUBLIC;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning REVOKE ALL ON SEQUENCES FROM sv_controller;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning GRANT USAGE, SELECT ON SEQUENCES TO sv_controller;

    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror REVOKE ALL ON TABLES FROM PUBLIC;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror REVOKE ALL ON TABLES FROM sv_controller;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller;
    ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA sv_mirror GRANT USAGE, SELECT ON SEQUENCES TO sv_controller;
  END IF;

  -- 8. Other domain schemas: ensure zero Stage 1 grants to sv_controller
  FOREACH v_dom IN ARRAY ARRAY['market', 'core', 'ops', 'paper', 'execution', 'research'] LOOP
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = v_dom) THEN
      EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM sv_controller', v_dom);
      EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM sv_controller', v_dom);
      EXECUTE format('REVOKE ALL ON SCHEMA %I FROM sv_controller', v_dom);
    END IF;
  END LOOP;

  -- 6. Fail-closed invariant: sv_controller MUST own 0 schemas and 0 tables
  SELECT count(*) INTO v_owned_schemas
    FROM pg_namespace n
    JOIN pg_roles r ON r.oid = n.nspowner
   WHERE r.rolname = 'sv_controller';
  IF v_owned_schemas > 0 THEN
    RAISE EXCEPTION 'SECURITY VIOLATION (S-D): sv_controller owns % schema(s)', v_owned_schemas;
  END IF;

  SELECT count(*) INTO v_owned_tables
    FROM pg_class c
    JOIN pg_roles r ON r.oid = c.relowner
   WHERE r.rolname = 'sv_controller'
     AND c.relkind IN ('r', 'p', 'v', 'm');
  IF v_owned_tables > 0 THEN
    RAISE EXCEPTION 'SECURITY VIOLATION (S-D): sv_controller owns % table/view(s)', v_owned_tables;
  END IF;
END
$$;

-- 9. Role-level search_path (SPEC §3.4)
ALTER ROLE sv_controller SET search_path = learning, sv_mirror;

-- Readback verification queries (M1-c pastes output to #581):
--   SELECT rolname, rolcanlogin, rolconnlimit, rolconfig FROM pg_roles WHERE rolname = 'sv_controller';
--   SELECT n.nspname, c.relname, pg_get_userbyid(c.relowner) AS owner
--     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
--    WHERE pg_get_userbyid(c.relowner) = 'sv_controller';
--   SELECT has_schema_privilege('sv_controller', 'learning', 'USAGE') AS learning_usage,
--          has_schema_privilege('sv_controller', 'learning', 'CREATE') AS learning_create,
--          has_schema_privilege('sv_controller', 'sv_mirror', 'USAGE') AS sv_mirror_usage,
--          has_schema_privilege('sv_controller', 'market', 'USAGE') AS market_usage;
