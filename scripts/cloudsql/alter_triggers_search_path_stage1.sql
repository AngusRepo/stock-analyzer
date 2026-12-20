-- ============================================================================
-- Card #787 (S1-3): Idempotent ALTER FUNCTION ... SET search_path for existing
-- PostgreSQL trigger functions in `learning` (SPEC §3.6 #9, SECURITY_REVIEW S-D).
--
-- Generated/aligned with `scripts/cloudsql/translate_triggers.py`
-- (`SET search_path = learning, pg_temp`; PG CVE-2018-1058 defense-in-depth).
--
-- Execution policy:
--   - Applied by M1-c as admin (function owner) over Auth Proxy.
--   - Dynamically alters every trigger function (`RETURNS trigger`) currently
--     installed in schema `learning`, so it stays idempotent and exact across
--     prod's 101 triggers as well as any future Stage 1 triggers.
--   - Contains zero project IDs, SA emails, or host identifiers.
-- ============================================================================

DO $$
DECLARE
  rec record;
  v_count integer := 0;
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'learning') THEN
    RAISE EXCEPTION 'alter_triggers_search_path_stage1 requires schema learning';
  END IF;

  FOR rec IN
    SELECT n.nspname,
           p.proname,
           pg_get_function_identity_arguments(p.oid) AS identity_args
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = 'learning'
       AND p.prorettype = 'trigger'::regtype
     ORDER BY p.proname
  LOOP
    EXECUTE format(
      'ALTER FUNCTION %I.%I(%s) SET search_path = %I, pg_temp',
      rec.nspname,
      rec.proname,
      rec.identity_args,
      rec.nspname
    );
    v_count := v_count + 1;
  END LOOP;

  RAISE NOTICE 'alter_triggers_search_path_stage1: updated % trigger function(s) in schema learning', v_count;
END
$$;

-- Readback verification query (M1-c pastes output to #581):
--   SELECT count(*) AS total_trigger_fns,
--          count(*) FILTER (
--            WHERE proconfig IS NOT NULL
--              AND 'search_path=learning, pg_temp' = ANY(proconfig)
--          ) AS pinned_search_path_fns
--     FROM pg_proc p
--     JOIN pg_namespace n ON n.oid = p.pronamespace
--    WHERE n.nspname = 'learning'
--      AND p.prorettype = 'trigger'::regtype;
