-- pg-migrate: kind=additive
-- pg-migrate: tx=on
-- Card #954 (PR #930 r2, F1): True RFC 7396 recursive JSON Merge Patch compatible with SQLite `json_patch(target, patch)`.
--
-- Why: PostgreSQL's `jsonb || jsonb` is a SHALLOW top-level merge that replaces nested objects whole
-- and retains `"key": null` entries. SQLite's `json_patch(target, patch)` implements RFC 7396:
--   1. Non-object patch replaces target completely.
--   2. Object patch recursively merges into object target (preserving untouched sibling keys at every depth).
--   3. Any key whose patch value is JSON `null` is REMOVED at any nesting depth (including inside newly added objects).
--   4. NULL SQL argument returns NULL.

CREATE SCHEMA IF NOT EXISTS sv_compat;

CREATE OR REPLACE FUNCTION sv_compat.json_patch_jsonb(target JSONB, patch JSONB)
RETURNS JSONB
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
  v_result JSONB;
  v_key TEXT;
  v_val JSONB;
BEGIN
  IF target IS NULL OR patch IS NULL THEN
    RETURN NULL;
  END IF;
  IF jsonb_typeof(patch) <> 'object' THEN
    RETURN patch;
  END IF;
  IF jsonb_typeof(target) <> 'object' THEN
    v_result := '{}'::jsonb;
  ELSE
    v_result := target;
  END IF;

  FOR v_key, v_val IN SELECT key, value FROM jsonb_each(patch) LOOP
    IF v_val = 'null'::jsonb THEN
      v_result := v_result - v_key;
    ELSIF jsonb_typeof(v_val) = 'object' THEN
      IF v_result ? v_key AND jsonb_typeof(v_result -> v_key) = 'object' THEN
        v_result := jsonb_set(v_result, ARRAY[v_key], sv_compat.json_patch_jsonb(v_result -> v_key, v_val), true);
      ELSE
        v_result := jsonb_set(v_result, ARRAY[v_key], sv_compat.json_patch_jsonb('{}'::jsonb, v_val), true);
      END IF;
    ELSE
      v_result := jsonb_set(v_result, ARRAY[v_key], v_val, true);
    END IF;
  END LOOP;

  RETURN v_result;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.json_patch(target_text TEXT, patch_text TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
BEGIN
  IF target_text IS NULL OR patch_text IS NULL THEN
    RETURN NULL;
  END IF;
  RETURN sv_compat.json_patch_jsonb(target_text::jsonb, patch_text::jsonb)::text;
END;
$$;
