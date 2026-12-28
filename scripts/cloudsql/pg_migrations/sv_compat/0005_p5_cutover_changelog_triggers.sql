-- pg-migrate: kind=destructive
-- pg-migrate: tx=on
-- pg-migrate: baseline=run
-- ============================================================================
-- Card #958 (P5, Claude SA Decision #1): Low-Overhead Statement-Level
-- Transition-Table Cutover Changelog Triggers & TRUNCATE Guard across the
-- 6 Non-Learning Domains.
--
-- Purpose:
--   During the cutover rollback window, record ONLY changed keys
--   (domain, table_name, pk_cols, pk_rows, action, changed_at) on every
--   INSERT / UPDATE / DELETE in the 6 cutover schemas (core, market, research,
--   execution, ops, paper) and block TRUNCATE fail-closed
--   (`p5_cutover_truncate_forbidden`).
--
-- Performance Design (SA #5: <= 0.2 ms/stmt, <= 5.0 s max daily batch):
--   - Statement-level transition tables (`REFERENCING NEW TABLE AS new_rows` /
--     `OLD TABLE AS old_rows`) write ONE compact batch row per SQL statement
--     using `ARRAY(SELECT pk_col::text FROM new_rows)` (for single-column PKs)
--     or `ARRAY(SELECT json_build_array(...)::text FROM new_rows)` (for
--     composite PKs), avoiding per-row heap/WAL/index amplification and
--     avoiding `to_jsonb(r)` over wide JSON payloads.
--   - ZERO secondary indexes on `sv_compat.p5_cutover_changelog_v1` during
--     normal writes (append-only heap; emergency rollback scans sequentially).
--
-- Lifecycle (CR r3 D4 + SA #7):
--   - Declared `kind=destructive` (`baseline=run`) because dynamic EXECUTE/SELECT
--     DDL classification in PR #975 `pg_migrate.py check-ci` requires it; applied
--     manually by M1-c on 1/9 with explicit Wei approval (never auto-deployed).
--   - Removing these triggers / table after the rollback window permanently
--     closes is also a DESTRUCTIVE migration requiring explicit Wei approval.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS sv_compat;

CREATE TABLE IF NOT EXISTS sv_compat.p5_cutover_changelog_v1 (
    seq BIGSERIAL,
    domain TEXT NOT NULL,
    table_name TEXT NOT NULL,
    pk_cols TEXT[] NOT NULL,
    pk_format TEXT NOT NULL CHECK (pk_format IN ('single_text', 'json_array')),
    pk_rows TEXT[] NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('INSERT', 'UPDATE', 'DELETE')),
    changed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE OR REPLACE VIEW sv_compat.p5_cutover_changelog_expanded_v1 AS
SELECT c.seq,
       c.domain,
       c.table_name,
       CASE
           WHEN c.pk_format = 'single_text' THEN jsonb_build_object(c.pk_cols[1], elem.val)
           ELSE (
               SELECT jsonb_object_agg(c.pk_cols[ord.idx], ord.v)
                 FROM jsonb_array_elements(elem.val::jsonb) WITH ORDINALITY AS ord(v, idx)
           )
       END AS pk_json,
       c.action,
       c.changed_at
  FROM sv_compat.p5_cutover_changelog_v1 c
 CROSS JOIN LATERAL unnest(c.pk_rows) AS elem(val);

CREATE OR REPLACE FUNCTION sv_compat.p5_reject_truncate()
RETURNS TRIGGER
LANGUAGE plpgsql
SET search_path = sv_compat, pg_temp
AS $$
BEGIN
    RAISE EXCEPTION
        'p5_cutover_truncate_forbidden: TRUNCATE on %.% is blocked while cutover changelog is active',
        TG_TABLE_SCHEMA,
        TG_TABLE_NAME
        USING ERRCODE = '55000';
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.p5_install_table_changelog_triggers(
    p_schema TEXT,
    p_table TEXT
)
RETURNS BOOLEAN
LANGUAGE plpgsql
SET search_path = sv_compat, pg_temp
AS $$
DECLARE
    v_pk_cols TEXT[];
    v_pk_format TEXT;
    v_pk_expr TEXT;
    v_pk_expr_n TEXT;
    v_pk_expr_o TEXT;
    v_col TEXT;
    v_parts TEXT[] := ARRAY[]::TEXT[];
    v_parts_n TEXT[] := ARRAY[]::TEXT[];
    v_parts_o TEXT[] := ARRAY[]::TEXT[];
    v_cols_lit TEXT;
    v_fn_base TEXT;
    v_fn_ins TEXT;
    v_fn_upd TEXT;
    v_fn_del TEXT;
    v_tg_ins TEXT;
    v_tg_upd TEXT;
    v_tg_del TEXT;
    v_tg_trc TEXT;
    v_rel_oid OID;
BEGIN
    SELECT c.oid
      INTO v_rel_oid
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = p_schema
       AND c.relname = p_table
       AND c.relkind IN ('r', 'p');

    IF v_rel_oid IS NULL THEN
        RETURN FALSE;
    END IF;

    -- Resolve primary key columns in exact key ordinal order; fallback to legacy_rowid or all columns.
    SELECT array_agg(a.attname ORDER BY ord.pos)
      INTO v_pk_cols
      FROM pg_catalog.pg_constraint con
      CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS ord(attnum, pos)
      JOIN pg_catalog.pg_attribute a
        ON a.attrelid = con.conrelid
       AND a.attnum = ord.attnum
     WHERE con.conrelid = v_rel_oid
       AND con.contype = 'p';

    IF v_pk_cols IS NULL OR array_length(v_pk_cols, 1) IS NULL THEN
        SELECT array_agg(a.attname ORDER BY a.attnum)
          INTO v_pk_cols
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = v_rel_oid
           AND a.attnum > 0
           AND NOT a.attisdropped
           AND a.attname = 'legacy_rowid';
    END IF;

    IF v_pk_cols IS NULL OR array_length(v_pk_cols, 1) IS NULL THEN
        SELECT array_agg(a.attname ORDER BY a.attnum)
          INTO v_pk_cols
          FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = v_rel_oid
           AND a.attnum > 0
           AND NOT a.attisdropped;
    END IF;

    IF v_pk_cols IS NULL OR array_length(v_pk_cols, 1) IS NULL THEN
        RETURN FALSE;
    END IF;

    FOREACH v_col IN ARRAY v_pk_cols LOOP
        v_parts := array_append(v_parts, format('%I', v_col));
        v_parts_n := array_append(v_parts_n, format('n.%I', v_col));
        v_parts_o := array_append(v_parts_o, format('o.%I', v_col));
    END LOOP;

    IF array_length(v_pk_cols, 1) = 1 THEN
        v_pk_format := 'single_text';
        v_pk_expr := format('%I::text', v_pk_cols[1]);
        v_pk_expr_n := format('n.%I::text', v_pk_cols[1]);
        v_pk_expr_o := format('o.%I::text', v_pk_cols[1]);
    ELSE
        v_pk_format := 'json_array';
        v_pk_expr := 'json_build_array(' || array_to_string(v_parts, ', ') || ')::text';
        v_pk_expr_n := 'json_build_array(' || array_to_string(v_parts_n, ', ') || ')::text';
        v_pk_expr_o := 'json_build_array(' || array_to_string(v_parts_o, ', ') || ')::text';
    END IF;

    v_cols_lit := format('%L::text[]', v_pk_cols);

    -- Deterministic <= 63-byte identifier base using md5 hash of schema.table.
    v_fn_base := 'p5_chg_' || substr(md5(p_schema || '.' || p_table), 1, 20);
    v_fn_ins := v_fn_base || '_ins';
    v_fn_upd := v_fn_base || '_upd';
    v_fn_del := v_fn_base || '_del';
    v_tg_ins := 'p5_chg_trg_ins';
    v_tg_upd := 'p5_chg_trg_upd';
    v_tg_del := 'p5_chg_trg_del';
    v_tg_trc := 'p5_chg_trg_no_trunc';

    EXECUTE format(
        $f$
        CREATE OR REPLACE FUNCTION sv_compat.%I()
        RETURNS TRIGGER
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = sv_compat, pg_temp
        AS $body$
        DECLARE
            v_pks TEXT[];
        BEGIN
            v_pks := ARRAY(SELECT %s FROM new_rows);
            IF array_length(v_pks, 1) IS NOT NULL THEN
                INSERT INTO sv_compat.p5_cutover_changelog_v1
                    (domain, table_name, pk_cols, pk_format, pk_rows, action)
                VALUES (%L, %L, %s, %L, v_pks, 'INSERT');
            END IF;
            RETURN NULL;
        END;
        $body$;
        $f$,
        v_fn_ins, v_pk_expr, p_schema, p_table, v_cols_lit, v_pk_format
    );

    EXECUTE format(
        $f$
        CREATE OR REPLACE FUNCTION sv_compat.%I()
        RETURNS TRIGGER
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = sv_compat, pg_temp
        AS $body$
        DECLARE
            v_new_pks TEXT[];
            v_old_pks TEXT[];
            v_del_pks TEXT[];
        BEGIN
            v_new_pks := ARRAY(SELECT %s FROM new_rows n);
            IF array_length(v_new_pks, 1) IS NOT NULL THEN
                INSERT INTO sv_compat.p5_cutover_changelog_v1
                    (domain, table_name, pk_cols, pk_format, pk_rows, action)
                VALUES (%L, %L, %s, %L, v_new_pks, 'UPDATE');
            END IF;
            -- Fast path when PKs are unchanged (normal UPDATE): linear array equality avoids hash-EXCEPT.
            -- When any PK changed, EXCEPT hashes both sides in O(rows) instead of O(rows^2).
            v_old_pks := ARRAY(SELECT %s FROM old_rows o);
            IF v_old_pks IS DISTINCT FROM v_new_pks THEN
                v_del_pks := ARRAY(SELECT unnest(v_old_pks) EXCEPT SELECT unnest(v_new_pks));
                IF array_length(v_del_pks, 1) IS NOT NULL THEN
                    INSERT INTO sv_compat.p5_cutover_changelog_v1
                        (domain, table_name, pk_cols, pk_format, pk_rows, action)
                    VALUES (%L, %L, %s, %L, v_del_pks, 'DELETE');
                END IF;
            END IF;
            RETURN NULL;
        END;
        $body$;
        $f$,
        v_fn_upd,
        v_pk_expr_n, p_schema, p_table, v_cols_lit, v_pk_format,
        v_pk_expr_o, p_schema, p_table, v_cols_lit, v_pk_format
    );

    EXECUTE format(
        $f$
        CREATE OR REPLACE FUNCTION sv_compat.%I()
        RETURNS TRIGGER
        LANGUAGE plpgsql
        SECURITY DEFINER
        SET search_path = sv_compat, pg_temp
        AS $body$
        DECLARE
            v_pks TEXT[];
        BEGIN
            v_pks := ARRAY(SELECT %s FROM old_rows);
            IF array_length(v_pks, 1) IS NOT NULL THEN
                INSERT INTO sv_compat.p5_cutover_changelog_v1
                    (domain, table_name, pk_cols, pk_format, pk_rows, action)
                VALUES (%L, %L, %s, %L, v_pks, 'DELETE');
            END IF;
            RETURN NULL;
        END;
        $body$;
        $f$,
        v_fn_del, v_pk_expr, p_schema, p_table, v_cols_lit, v_pk_format
    );

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid = v_rel_oid AND tgname = v_tg_ins AND NOT tgisinternal
    ) THEN
        EXECUTE format(
            'CREATE TRIGGER %I AFTER INSERT ON %I.%I REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sv_compat.%I()',
            v_tg_ins, p_schema, p_table, v_fn_ins
        );
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid = v_rel_oid AND tgname = v_tg_upd AND NOT tgisinternal
    ) THEN
        EXECUTE format(
            'CREATE TRIGGER %I AFTER UPDATE ON %I.%I REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION sv_compat.%I()',
            v_tg_upd, p_schema, p_table, v_fn_upd
        );
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid = v_rel_oid AND tgname = v_tg_del AND NOT tgisinternal
    ) THEN
        EXECUTE format(
            'CREATE TRIGGER %I AFTER DELETE ON %I.%I REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION sv_compat.%I()',
            v_tg_del, p_schema, p_table, v_fn_del
        );
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger
         WHERE tgrelid = v_rel_oid AND tgname = v_tg_trc AND NOT tgisinternal
    ) THEN
        EXECUTE format(
            'CREATE TRIGGER %I BEFORE TRUNCATE ON %I.%I FOR EACH STATEMENT EXECUTE FUNCTION sv_compat.p5_reject_truncate()',
            v_tg_trc, p_schema, p_table
        );
    END IF;

    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.p5_install_cutover_changelog_triggers(
    p_domains TEXT[] DEFAULT ARRAY['core', 'market', 'research', 'execution', 'ops', 'paper']
)
RETURNS INTEGER
LANGUAGE plpgsql
SET search_path = sv_compat, pg_temp
AS $$
DECLARE
    v_rec RECORD;
    v_count INTEGER := 0;
BEGIN
    FOR v_rec IN
        SELECT n.nspname AS schema_name, c.relname AS table_name
          FROM pg_catalog.pg_class c
          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE c.relkind IN ('r', 'p')
           AND n.nspname = ANY(p_domains)
           AND c.relname NOT LIKE '%_retention_releases_v1'
           AND c.relname NOT IN (
               'pg_mirror_outbox_v1',
               'pg_mirror_outbox_parts_v1',
               'prediction_cold_stats_v1',
               'meta_shadow_cold_stats_v1',
               's12_replay_cold_batches_v1',
               's12_replay_cold_identities_v1',
               's12_replay_cold_rewards_v1',
               'data_retention_runs',
               'data_retention_run_items',
               'data_retention_cursors',
               'd1_migrations',
               'sqlite_sequence',
               '_cf_KV'
           )
         ORDER BY n.nspname, c.relname
    LOOP
        IF sv_compat.p5_install_table_changelog_triggers(v_rec.schema_name, v_rec.table_name) THEN
            v_count := v_count + 1;
        END IF;
    END LOOP;
    RETURN v_count;
END;
$$;

-- Apply immediately to any already-loaded cutover schemas (idempotent; safe if schemas not yet created).
SELECT sv_compat.p5_install_cutover_changelog_triggers(
    ARRAY['core', 'market', 'research', 'execution', 'ops', 'paper']
);
