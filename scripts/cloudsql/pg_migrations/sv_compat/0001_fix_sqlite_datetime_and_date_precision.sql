-- pg-migrate: kind=additive
-- pg-migrate: tx=on
-- ============================================================================
-- Card #962 (cloudsql-migration): Fix float64 Julian-day -1s / -1d drift in
-- `sv_compat.sqlite_date(text)` and `sv_compat.sqlite_datetime(text, text)`.
--
-- Root cause:
--   Previous definitions in `scripts/cloudsql/build_pg_ddl.py` converted input
--   strings through `sv_compat.julianday(ts)` (float64) and back via
--   `to_timestamp((v_jd - 2440587.5) * 86400.0)`, causing IEEE-754 precision
--   loss (~1us below whole seconds -> `.999999`) that truncated by -1s
--   (and shifted TW 00:00:00 across midnight by -1 day).
--
-- Fix:
--   Direct ISO-8601 / unixepoch parsing using exact integer/timestamp
--   arithmetic (zero float64 Julian-day round-trip), clamping sub-second
--   precision to <= 999 ms per SQLite date.c rules so `.9995/.9996/.999999`
--   never rounds up to +1s.
--
-- Execution policy (M1-c via Auth Proxy as function owner / admin):
--   - 100% idempotent (`CREATE OR REPLACE FUNCTION` preserves OIDs & existing
--     `GRANT EXECUTE` privileges for `sv_controller`).
--   - MUST be followed (OUTSIDE a transaction block) by rebuilding the only
--     existing expression index using `sv_compat.sqlite_date`:
--       REINDEX INDEX CONCURRENTLY learning.idx_s12_replay_reward_evidence_v1;
--   - Contains zero project IDs, SA emails, or host identifiers.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS sv_compat;

CREATE OR REPLACE FUNCTION sv_compat.sqlite_date(ts TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_m text[];
  v_y int;
  v_mo int;
  v_d int;
  v_h int := 0;
  v_mi int := 0;
  v_s int := 0;
  v_frac_nonzero boolean := false;
  v_tz text;
  v_tz_sign int := 1;
  v_tz_h int := 0;
  v_tz_m int := 0;
  v_ts timestamp;
BEGIN
  IF ts = '' THEN
    RETURN NULL;
  END IF;
  -- Direct ISO-8601 parse with exact integer/timestamp arithmetic (Card #962: zero float64 Julian-day drift)
  v_m := regexp_match(
    ts,
    '^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:(?:T| +)([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]+))?)?(?: *([Zz]|[+-][0-9]{2}:[0-9]{2}))?)? *$'
  );
  IF v_m IS NULL THEN
    RETURN NULL;
  END IF;
  v_y := v_m[1]::int;
  v_mo := v_m[2]::int;
  v_d := v_m[3]::int;
  IF v_y < 1 OR v_mo < 1 OR v_mo > 12 OR v_d < 1 OR v_d > 31 THEN
    RETURN NULL;
  END IF;
  IF v_m[4] IS NOT NULL THEN
    v_h := v_m[4]::int;
    v_mi := v_m[5]::int;
    IF v_m[6] IS NOT NULL THEN
      v_s := v_m[6]::int;
    END IF;
    IF v_m[7] IS NOT NULL AND v_m[7] ~ '[1-9]' THEN
      v_frac_nonzero := true;
    END IF;
  END IF;
  IF v_h = 24 THEN
    IF v_mi <> 0 OR v_s <> 0 OR v_frac_nonzero THEN
      RETURN NULL;
    END IF;
  ELSIF v_h > 23 OR v_mi > 59 OR v_s > 59 THEN
    RETURN NULL;
  END IF;
  v_tz := v_m[8];
  IF v_tz IS NOT NULL AND upper(v_tz) <> 'Z' THEN
    v_tz_sign := CASE WHEN left(v_tz, 1) = '-' THEN -1 ELSE 1 END;
    v_tz_h := substr(v_tz, 2, 2)::int;
    v_tz_m := substr(v_tz, 5, 2)::int;
    IF v_tz_h > 14 OR v_tz_m > 59 THEN
      RETURN NULL;
    END IF;
  END IF;
  -- SQLite rolls over days 1..31 (e.g. 2023-02-29 -> 2023-03-01) via Gregorian calendar arithmetic
  v_ts := make_timestamp(v_y, v_mo, 1, 0, 0, 0)
        + make_interval(days => v_d - 1, hours => v_h, mins => v_mi)
        + (v_s * interval '1 second');
  IF v_tz IS NOT NULL AND upper(v_tz) <> 'Z' THEN
    -- Subtract offset to normalize to UTC (e.g. +08:00 -> UTC is -8h)
    v_ts := v_ts - make_interval(hours => v_tz_sign * v_tz_h, mins => v_tz_sign * v_tz_m);
  END IF;
  IF EXTRACT(YEAR FROM v_ts) < 1 OR EXTRACT(YEAR FROM v_ts) > 9999 THEN
    RETURN NULL;
  END IF;
  RETURN to_char(date_trunc('day', v_ts), 'YYYY-MM-DD');
EXCEPTION WHEN others THEN
  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.sqlite_datetime(ts TEXT, modifier TEXT DEFAULT NULL)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
  v_m text[];
  v_mm text[];
  v_y int;
  v_mo int;
  v_d int;
  v_h int := 0;
  v_mi int := 0;
  v_s int := 0;
  v_ms int := 0;
  v_frac_nonzero boolean := false;
  v_tz text;
  v_tz_sign int := 1;
  v_tz_h int := 0;
  v_tz_m int := 0;
  v_raw_ymd boolean := true;
  v_ts timestamp;
  v_mod text;
  v_num numeric;
  v_unit text;
  v_int int;
  v_frac_num numeric;
  v_delta_ms bigint;
  v_y2 int;
  v_mo2 int;
  v_d2 int;
  v_total_mo int;
  v_time interval;
  v_wd int;
BEGIN
  IF ts IS NULL OR ts = '' THEN
    RETURN NULL;
  END IF;
  -- Direct ISO-8601 / unixepoch parse with exact integer/timestamp arithmetic (Card #962: zero float64 drift)
  IF modifier IS NOT NULL AND lower(modifier) = 'unixepoch' THEN
    IF ts !~ '^[+-]?[0-9]+(?:\.[0-9]+)?$' THEN
      RETURN NULL;
    END IF;
    v_num := ts::numeric;
    v_delta_ms := trunc(v_num * 1000::numeric + CASE WHEN v_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
    v_ts := TIMESTAMP '1970-01-01 00:00:00' + (v_delta_ms * interval '1 millisecond');
    IF EXTRACT(YEAR FROM v_ts) < 1 OR EXTRACT(YEAR FROM v_ts) > 9999 THEN
      RETURN NULL;
    END IF;
    RETURN to_char(date_trunc('second', v_ts), 'YYYY-MM-DD HH24:MI:SS');
  END IF;
  v_m := regexp_match(
    ts,
    '^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:(?:T| +)([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.([0-9]+))?)?(?: *([Zz]|[+-][0-9]{2}:[0-9]{2}))?)? *$'
  );
  IF v_m IS NULL THEN
    RETURN NULL;
  END IF;
  v_y := v_m[1]::int;
  v_mo := v_m[2]::int;
  v_d := v_m[3]::int;
  IF v_y < 1 OR v_mo < 1 OR v_mo > 12 OR v_d < 1 OR v_d > 31 THEN
    RETURN NULL;
  END IF;
  IF v_m[4] IS NOT NULL THEN
    v_h := v_m[4]::int;
    v_mi := v_m[5]::int;
    IF v_m[6] IS NOT NULL THEN
      v_s := v_m[6]::int;
    END IF;
    IF v_m[7] IS NOT NULL THEN
      -- SQLite stores iJD at ms precision with sub-second clamped <= 999 ms (never rounds .9996 into +1s)
      v_ms := LEAST(999, (substr(rpad(v_m[7], 4, '0'), 1, 4)::int + 5) / 10);
      IF v_m[7] ~ '[1-9]' THEN
        v_frac_nonzero := true;
      END IF;
    END IF;
  END IF;
  IF v_h = 24 THEN
    IF v_mi <> 0 OR v_s <> 0 OR v_frac_nonzero THEN
      RETURN NULL;
    END IF;
    v_raw_ymd := false;
  ELSIF v_h > 23 OR v_mi > 59 OR v_s > 59 THEN
    RETURN NULL;
  END IF;
  v_tz := v_m[8];
  IF v_tz IS NOT NULL AND upper(v_tz) <> 'Z' THEN
    v_tz_sign := CASE WHEN left(v_tz, 1) = '-' THEN -1 ELSE 1 END;
    v_tz_h := substr(v_tz, 2, 2)::int;
    v_tz_m := substr(v_tz, 5, 2)::int;
    IF v_tz_h > 14 OR v_tz_m > 59 THEN
      RETURN NULL;
    END IF;
    IF v_tz_h <> 0 OR v_tz_m <> 0 THEN
      v_raw_ymd := false;
    END IF;
  END IF;
  v_ts := make_timestamp(v_y, v_mo, 1, 0, 0, 0)
        + make_interval(days => v_d - 1, hours => v_h, mins => v_mi)
        + (v_s * interval '1 second')
        + (v_ms * interval '1 millisecond');
  IF v_tz IS NOT NULL AND upper(v_tz) <> 'Z' THEN
    v_ts := v_ts - make_interval(hours => v_tz_sign * v_tz_h, mins => v_tz_sign * v_tz_m);
  END IF;
  IF modifier IS NOT NULL THEN
    v_mod := lower(modifier);
    IF v_mod = 'start of day' THEN
      v_ts := date_trunc('day', v_ts);
    ELSIF v_mod = 'start of month' THEN
      IF v_raw_ymd THEN
        v_ts := make_timestamp(v_y, v_mo, 1, 0, 0, 0);
      ELSE
        v_ts := date_trunc('month', v_ts);
      END IF;
    ELSIF v_mod = 'start of year' THEN
      IF v_raw_ymd THEN
        v_ts := make_timestamp(v_y, 1, 1, 0, 0, 0);
      ELSE
        v_ts := date_trunc('year', v_ts);
      END IF;
    ELSIF v_mod = 'auto' THEN
      -- ISO-8601 already parsed above; no-op
      NULL;
    ELSIF v_mod ~ '^weekday +[0-6]$' THEN
      v_wd := substring(v_mod from '^weekday +([0-6])$')::int;
      v_ts := v_ts + make_interval(days => (v_wd - EXTRACT(DOW FROM v_ts)::int + 7) % 7);
    ELSE
      v_mm := regexp_match(
        v_mod,
        '^([+-]?[0-9]+(?:\.[0-9]+)?) +(year|years|month|months|day|days|hour|hours|minute|minutes|second|seconds)$'
      );
      IF v_mm IS NULL THEN
        RETURN NULL;
      END IF;
      v_num := v_mm[1]::numeric;
      v_unit := v_mm[2];
      IF v_unit IN ('year', 'years') THEN
        v_int := trunc(v_num)::int;
        v_frac_num := v_num - v_int;
        IF v_raw_ymd THEN
          v_y2 := v_y + v_int;
          v_mo2 := v_mo;
          v_d2 := v_d;
        ELSE
          v_y2 := EXTRACT(YEAR FROM v_ts)::int + v_int;
          v_mo2 := EXTRACT(MONTH FROM v_ts)::int;
          v_d2 := EXTRACT(DAY FROM v_ts)::int;
        END IF;
        v_time := v_ts - date_trunc('day', v_ts);
        v_ts := make_timestamp(v_y2, v_mo2, 1, 0, 0, 0) + make_interval(days => v_d2 - 1) + v_time;
        IF v_frac_num <> 0 THEN
          v_delta_ms := trunc(v_frac_num * 365::numeric * 86400000::numeric + CASE WHEN v_frac_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
          v_ts := v_ts + (v_delta_ms * interval '1 millisecond');
        END IF;
      ELSIF v_unit IN ('month', 'months') THEN
        v_int := trunc(v_num)::int;
        v_frac_num := v_num - v_int;
        IF v_raw_ymd THEN
          v_total_mo := v_y * 12 + (v_mo - 1) + v_int;
          v_d2 := v_d;
        ELSE
          v_total_mo := EXTRACT(YEAR FROM v_ts)::int * 12 + (EXTRACT(MONTH FROM v_ts)::int - 1) + v_int;
          v_d2 := EXTRACT(DAY FROM v_ts)::int;
        END IF;
        v_y2 := floor(v_total_mo::numeric / 12::numeric)::int;
        v_mo2 := (v_total_mo - v_y2 * 12) + 1;
        v_time := v_ts - date_trunc('day', v_ts);
        v_ts := make_timestamp(v_y2, v_mo2, 1, 0, 0, 0) + make_interval(days => v_d2 - 1) + v_time;
        IF v_frac_num <> 0 THEN
          v_delta_ms := trunc(v_frac_num * 30::numeric * 86400000::numeric + CASE WHEN v_frac_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
          v_ts := v_ts + (v_delta_ms * interval '1 millisecond');
        END IF;
      ELSIF v_unit IN ('day', 'days') THEN
        IF v_num = trunc(v_num) THEN
          v_ts := v_ts + make_interval(days => v_num::int);
        ELSE
          v_delta_ms := trunc(v_num * 86400000::numeric + CASE WHEN v_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
          v_ts := v_ts + (v_delta_ms * interval '1 millisecond');
        END IF;
      ELSIF v_unit IN ('hour', 'hours') THEN
        IF v_num = trunc(v_num) THEN
          v_ts := v_ts + make_interval(hours => v_num::int);
        ELSE
          v_delta_ms := trunc(v_num * 3600000::numeric + CASE WHEN v_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
          v_ts := v_ts + (v_delta_ms * interval '1 millisecond');
        END IF;
      ELSIF v_unit IN ('minute', 'minutes') THEN
        IF v_num = trunc(v_num) THEN
          v_ts := v_ts + make_interval(mins => v_num::int);
        ELSE
          v_delta_ms := trunc(v_num * 60000::numeric + CASE WHEN v_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
          v_ts := v_ts + (v_delta_ms * interval '1 millisecond');
        END IF;
      ELSIF v_unit IN ('second', 'seconds') THEN
        IF v_num = trunc(v_num) THEN
          v_ts := v_ts + (v_num::bigint * interval '1 second');
        ELSE
          v_delta_ms := trunc(v_num * 1000::numeric + CASE WHEN v_num >= 0 THEN 0.5 ELSE -0.5 END)::bigint;
          v_ts := v_ts + (v_delta_ms * interval '1 millisecond');
        END IF;
      END IF;
    END IF;
  END IF;
  IF EXTRACT(YEAR FROM v_ts) < 1 OR EXTRACT(YEAR FROM v_ts) > 9999 THEN
    RETURN NULL;
  END IF;
  RETURN to_char(date_trunc('second', v_ts), 'YYYY-MM-DD HH24:MI:SS');
EXCEPTION WHEN others THEN
  RETURN NULL;
END;
$$;

-- Post-apply verification queries (M1-c readback):
--   1) Confirm zero float64 julianday references in function definitions:
--      SELECT p.proname,
--             position('julianday' in pg_get_functiondef(p.oid)) AS julianday_pos
--        FROM pg_proc p
--        JOIN pg_namespace n ON n.oid = p.pronamespace
--       WHERE n.nspname = 'sv_compat'
--         AND p.proname IN ('sqlite_date', 'sqlite_datetime')
--       ORDER BY p.proname;
--
--   2) Smoke parity readback (expected: '2026-12-22 10:00:00', '2026-12-10 00:00:59', '2026-12-09'):
--      SELECT sv_compat.sqlite_datetime('2026-12-22 10:00:00') AS dt_exact,
--             sv_compat.sqlite_datetime('2026-12-10 00:00:59.9996') AS dt_trunc,
--             sv_compat.sqlite_date('2026-12-10T00:00:00+08:00') AS d_tw_midnight;
--
--   3) Rebuild the only existing prod PG expression index using sv_compat.sqlite_date
--      (MUST run OUTSIDE a transaction block; ~16.6k rows -> < 1s):
--      REINDEX INDEX CONCURRENTLY learning.idx_s12_replay_reward_evidence_v1;
