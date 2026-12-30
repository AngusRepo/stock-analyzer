#!/usr/bin/env python3
"""S0-2 (Card #681): Logical SQLite schema (v2) -> PostgreSQL 16 DDL bundle generator (CR r2).

Reads S0-1 v2 logical schema JSON (`/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo/<domain>.json`),
`s1_exclusions.json`, and optional `type_overrides.json`, and writes 5 deterministic SQL files per domain to
`/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl/<domain>/`:
  - 00_schema_compat.sql  (collation='C' guard, sv_compat IMMUTABLE helpers, domain schema)
  - 10_tables.sql         (tables, identity / legacy_rowid sequences, PK, UNIQUE, CHECK, NaN CHECK, views)
  - 20_indexes.sql        (non-excluded, non-redundant indexes + legacy_rowid UNIQUE indexes)
  - 30_foreign_keys.sql   (NOT VALID -> VALIDATE CONSTRAINT FKs, incl. DEFERRABLE INITIALLY DEFERRED/IMMEDIATE)
  - 50_identity_setval.sql (GREATEST(MAX(id), sqlite_sequence.seq) setval template)

CR r2 upgrades:
  - F1: Strictly requires `schema_version == "stockvision-cloudsql-logical-v2"` and validates all required
        table/column/FK/view fields fail-closed (no default fallbacks); emits FK DEFERRABLE clauses;
        validates `autoincrement`/`strict`/`collate` (fails closed on NOCASE/RTRIM/unsupported collations);
        fails closed on unknown FK `ref_table` (only skips tables explicitly listed in `s1_exclusions.json`);
        translates & emits domain views into `10_tables.sql` (fail-closed on unsupported view constructs).
  - F2/F5: Synced `sv_compat` functions (exact 1:1 contract with `sqlite_expr_to_pg.py`, fixed `glob_to_regex`
           `[^...]` negation, strict anchored ISO-8601 `julianday`/`sqlite_date` with TZ offset conversion,
           `$[N]` array indexing in `json_extract`).
  - Suggestions: Explicit `--exclusions` path fails closed if missing (S3); A9 defaults use `statement_timestamp()`
                 instead of `now()` (S7); lowercase identifier assertions (S9).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sqlite_expr_to_pg as expr_pg  # noqa: E402

REQUIRED_LOGICAL_SCHEMA_VERSION = "stockvision-cloudsql-logical-v2"

EXPECTED_DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)

DEFAULT_LOGICAL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo")
DEFAULT_DDL_OUT_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl")
DEFAULT_PARTITION_REPORT_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1")

# SA 12/14 supplement (Card #681 comment #7694504124 / #581 comment #7694503509):
# 17 redundant same-direction D1 indexes excluded from PG 20_indexes.sql & allowlisted in pg_catalog_diff.py.
# MUST KEEP `idx_canonical_selection_outcomes_v1_strategy_join` (INDEXED BY in use).
REDUNDANT_INDEXES_17: dict[str, frozenset[str]] = {
    "core": frozenset(
        {
            "idx_users_google",
            "idx_stocks_symbol",
            "idx_wl_user_stock",
            "idx_market_risk_date",
        }
    ),
    "learning": frozenset(
        {
            "idx_state_space_shadow_run",
            "idx_model_acc",
            "idx_trade_perf",
            "idx_strategy_evidence_owner_calibration_artifacts_run",
        }
    ),
    "market": frozenset(
        {
            "idx_sector_taxonomy_snapshot_v1_date_type",
            "idx_stock_tags_symbol",
            "idx_stock_profiles_symbol",
            "idx_finlab_source_sessions_date",
        }
    ),
    "research": frozenset(
        {
            "idx_input_snapshots_run",
            "idx_strategies_version",
            "idx_workflow_steps_run_step",
            "idx_candidates_run_id",
            "idx_codex_imports_run_id",
        }
    ),
}

# Card #979: PG-only covering partial indexes emitted automatically into `20_indexes.sql`
# and verified (incl. `indisvalid = true`) by `pg_catalog_diff.py` so M1-c loads/reloads
# always install and readback-verify them without manual steps or `extra_index_in_pg` drift.
# NOTE: D1 schema stays 100% untouched per Card #979 SPEC.
PG_ONLY_INDEXES: dict[str, tuple[dict[str, Any], ...]] = {
    "learning": (
        {
            "name": "idx_pred_p7_r33_valid_pg",
            "table": "predictions",
            "unique": False,
            # (col_name, is_desc, is_nulls_first) matching PG indoption bits (&1=DESC, &2=NULLS FIRST)
            "key_cols": (
                ("prediction_date", True, True),
                ("stock_id", False, False),
                ("generated_at", True, False),
                ("id", True, True),
            ),
            "include_cols": (
                "verified_at",
                "actual_return_pct",
                "verification_label_known_date",
                "verification_label_end_date",
                "verification_label_schema_version",
            ),
            "where_pg": (
                "((model_name = 'ensemble'::text) "
                "AND (POSITION(('r33-roster-isotonic-v1'::text) IN (forecast_data)) > 0) "
                "AND (forecast_data IS JSON OBJECT))"
            ),
            # Exact pg_get_indexdef() text: also catches a non-default opclass, collation or access method.
            "indexdef": (
                "CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions USING btree "
                "(prediction_date DESC, stock_id, generated_at DESC NULLS LAST, id DESC) "
                "INCLUDE (verified_at, actual_return_pct, verification_label_known_date, "
                "verification_label_end_date, verification_label_schema_version) "
                "WHERE ((model_name = 'ensemble'::text) "
                "AND (POSITION(('r33-roster-isotonic-v1'::text) IN (forecast_data)) > 0) "
                "AND (forecast_data IS JSON OBJECT))"
            ),
            "ddl": (
                'CREATE INDEX IF NOT EXISTS "idx_pred_p7_r33_valid_pg" ON "learning"."predictions" '
                '("prediction_date" DESC, "stock_id", "generated_at" DESC NULLS LAST, "id" DESC) '
                'INCLUDE ("verified_at", "actual_return_pct", "verification_label_known_date", '
                '"verification_label_end_date", "verification_label_schema_version") '
                "WHERE \"model_name\" = 'ensemble' "
                "AND position('r33-roster-isotonic-v1' in \"forecast_data\") > 0 "
                'AND "forecast_data" IS JSON OBJECT;'
            ),
        },
    ),
}

# Exact SQLite declared type -> PostgreSQL 16 mapping (SPEC / Card #681)
TYPE_MAP: dict[str, str] = {
    "INTEGER": "BIGINT",
    "REAL": "DOUBLE PRECISION",
    "TEXT": "TEXT",
    "BLOB": "BYTEA",
}

# Exact 4 supported function defaults matching D1 string format verbatim (A9 / Card #681 / S7 statement_timestamp)
FUNCTION_DEFAULTS: dict[str, str] = {
    "CURRENT_TIMESTAMP": "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
    "DATETIME('NOW')": "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
    "STRFTIME('%Y-%M-%DT%H:%M:%FZ','NOW')": """to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')""",
    "DATETIME('NOW','+400 DAYS')": "to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '400 days', 'YYYY-MM-DD HH24:MI:SS')",
}

# 7 B5 monthly-partition candidate tables: (spec_label, domain, actual_table_name, candidate_date_col)
PARTITION_CANDIDATES: tuple[tuple[str, str, str, str], ...] = (
    ("predictions", "learning", "predictions", "prediction_date"),
    ("strategy_label_matrix_v4", "learning", "strategy_label_matrix_v4", "signal_date"),
    ("strategy_decision_log", "learning", "strategy_decision_log", "date"),
    ("stock_prices", "market", "stock_prices", "date"),
    ("technical_indicators", "market", "technical_indicators", "date"),
    ("broker_rank", "market", "canonical_broker_rank_daily", "date"),
    ("screener_funnel_items", "ops", "screener_funnel_items", "date"),
)

SCHEMA_COMPAT_SQL_BODY = """\
-- S0-2 (Card #681, CR r2): Collation C guard + IMMUTABLE SQLite compatibility functions (sv_compat)
DO $$
DECLARE
  v_collate text;
BEGIN
  SELECT datcollate INTO v_collate FROM pg_database WHERE datname = current_database();
  IF v_collate <> 'C' THEN
    RAISE EXCEPTION 'GUARDRAIL-NEW: database collation must be C (BINARY parity), got %', v_collate;
  END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS sv_compat;

CREATE OR REPLACE FUNCTION sv_compat.json_valid(doc TEXT)
RETURNS BOOLEAN
LANGUAGE plpgsql
IMMUTABLE
AS $$
BEGIN
  IF doc IS NULL THEN
    RETURN NULL;
  END IF;
  RETURN pg_input_is_valid(doc, 'jsonb');
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.json_extract(doc TEXT, jpath TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_jb jsonb;
  v_norm text;
  v_parts text[];
  v_val jsonb;
  v_idx int;
BEGIN
  IF NOT pg_input_is_valid(doc, 'jsonb') THEN
    RETURN NULL;
  END IF;
  v_jb := doc::jsonb;
  IF jpath = '$' THEN
    RETURN v_jb #>> '{}';
  END IF;
  IF jpath ~ '^\\$\\[[0-9]+\\]$' THEN
    IF jsonb_typeof(v_jb) <> 'array' THEN
      RETURN NULL;
    END IF;
    v_idx := substring(jpath from '^\\$\\[([0-9]+)\\]$')::int;
    v_val := v_jb -> v_idx;
    IF v_val IS NULL OR jsonb_typeof(v_val) = 'null' THEN
      RETURN NULL;
    END IF;
    RETURN v_jb ->> v_idx;
  END IF;
  IF left(jpath, 2) <> '$.' THEN
    RETURN NULL;
  END IF;
  v_norm := substr(jpath, 3);
  v_parts := string_to_array(v_norm, '.');
  v_val := v_jb #> v_parts;
  IF v_val IS NULL OR jsonb_typeof(v_val) = 'null' THEN
    RETURN NULL;
  END IF;
  RETURN v_jb #>> v_parts;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.json_type(doc TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_t text;
  v_jb jsonb;
BEGIN
  IF NOT pg_input_is_valid(doc, 'jsonb') THEN
    RETURN NULL;
  END IF;
  v_jb := doc::jsonb;
  v_t := jsonb_typeof(v_jb);
  IF v_t = 'string' THEN
    RETURN 'text';
  ELSIF v_t = 'boolean' THEN
    RETURN CASE WHEN v_jb::text = 'true' THEN 'true' ELSE 'false' END;
  ELSIF v_t = 'number' THEN
    RETURN CASE WHEN position('.' in v_jb::text) > 0 OR position('e' in lower(v_jb::text)) > 0 THEN 'real' ELSE 'integer' END;
  END IF;
  RETURN v_t;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.json_array_length(doc TEXT)
RETURNS INTEGER
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_jb jsonb;
BEGIN
  IF NOT pg_input_is_valid(doc, 'jsonb') THEN
    RETURN NULL;
  END IF;
  v_jb := doc::jsonb;
  IF jsonb_typeof(v_jb) <> 'array' THEN
    RETURN 0;
  END IF;
  RETURN jsonb_array_length(v_jb);
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.julianday(ts TEXT)
RETURNS DOUBLE PRECISION
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_clean text;
  v_m text[];
  v_y int;
  v_mo int;
  v_d int;
  v_h int := 0;
  v_mi int := 0;
  v_s double precision := 0;
  v_tz text;
  v_tz_sign int := 1;
  v_tz_h int := 0;
  v_tz_m int := 0;
  v_ts timestamp;
BEGIN
  v_clean := btrim(ts);
  IF v_clean = '' THEN
    RETURN NULL;
  END IF;
  -- Strict anchored ISO-8601 regex matching SQLite date/time strings (rejects unpadded & trailing junk)
  v_m := regexp_match(
    v_clean,
    '^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:[T ]([0-9]{2}):([0-9]{2})(?::([0-9]{2}(?:\\.[0-9]+)?))?(Z|[+-][0-9]{2}:[0-9]{2})?)?$'
  );
  IF v_m IS NULL THEN
    RETURN NULL;
  END IF;
  v_y := v_m[1]::int;
  v_mo := v_m[2]::int;
  v_d := v_m[3]::int;
  IF v_m[4] IS NOT NULL THEN
    v_h := v_m[4]::int;
    v_mi := v_m[5]::int;
    IF v_m[6] IS NOT NULL THEN
      v_s := v_m[6]::double precision;
    END IF;
  END IF;
  IF v_h > 23 OR v_mi > 59 OR v_s >= 60 THEN
    RETURN NULL;
  END IF;
  v_ts := make_timestamp(v_y, v_mo, v_d, v_h, v_mi, v_s);
  v_tz := v_m[7];
  IF v_tz IS NOT NULL AND upper(v_tz) <> 'Z' THEN
    v_tz_sign := CASE WHEN left(v_tz, 1) = '-' THEN -1 ELSE 1 END;
    v_tz_h := substr(v_tz, 2, 2)::int;
    v_tz_m := substr(v_tz, 5, 2)::int;
    -- Subtract offset to normalize to UTC (e.g. +08:00 -> UTC is -8h)
    v_ts := v_ts - make_interval(hours => v_tz_sign * v_tz_h, mins => v_tz_sign * v_tz_m);
  END IF;
  RETURN (EXTRACT(EPOCH FROM (v_ts AT TIME ZONE 'UTC')) / 86400.0) + 2440587.5;
EXCEPTION WHEN others THEN
  RETURN NULL;
END;
$$;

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
    '^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:(?:T| +)([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\\.([0-9]+))?)?(?: *([Zz]|[+-][0-9]{2}:[0-9]{2}))?)? *$'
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
    IF ts !~ '^[+-]?[0-9]+(?:\\.[0-9]+)?$' THEN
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
    '^([0-9]{4})-([0-9]{2})-([0-9]{2})(?:(?:T| +)([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\\.([0-9]+))?)?(?: *([Zz]|[+-][0-9]{2}:[0-9]{2}))?)? *$'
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
        '^([+-]?[0-9]+(?:\\.[0-9]+)?) +(year|years|month|months|day|days|hour|hours|minute|minutes|second|seconds)$'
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

CREATE OR REPLACE FUNCTION sv_compat.glob_to_regex(pat TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
AS $$
DECLARE
  v_out text := '^';
  v_i int := 1;
  v_j int;
  v_len int := length(pat);
  v_ch text;
  v_neg boolean;
  v_inner text;
BEGIN
  -- F5: SQLite GLOB uses [^...] for negation; '!' is a literal character.
  WHILE v_i <= v_len LOOP
    v_ch := substr(pat, v_i, 1);
    IF v_ch = '*' THEN
      v_out := v_out || '.*';
      v_i := v_i + 1;
    ELSIF v_ch = '?' THEN
      v_out := v_out || '.';
      v_i := v_i + 1;
    ELSIF v_ch = '[' THEN
      v_j := v_i + 1;
      v_neg := false;
      IF v_j <= v_len AND substr(pat, v_j, 1) = '^' THEN
        v_neg := true;
        v_j := v_j + 1;
      END IF;
      IF v_j <= v_len AND substr(pat, v_j, 1) = ']' THEN
        v_j := v_j + 1;
      END IF;
      WHILE v_j <= v_len AND substr(pat, v_j, 1) <> ']' LOOP
        v_j := v_j + 1;
      END LOOP;
      IF v_j > v_len THEN
        v_out := v_out || '\\[';
        v_i := v_i + 1;
      ELSE
        v_inner := substr(pat, v_i + 1 + CASE WHEN v_neg THEN 1 ELSE 0 END, v_j - (v_i + 1 + CASE WHEN v_neg THEN 1 ELSE 0 END));
        v_out := v_out || '[' || CASE WHEN v_neg THEN '^' ELSE '' END || v_inner || ']';
        v_i := v_j + 1;
      END IF;
    ELSIF v_ch IN ('\\', '.', '^', '$', '+', '(', ')', '{', '}', '|') THEN
      v_out := v_out || '\\' || v_ch;
      v_i := v_i + 1;
    ELSE
      v_out := v_out || v_ch;
      v_i := v_i + 1;
    END IF;
  END LOOP;
  RETURN v_out || '$';
END;
$$;
"""


def qident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def safe_pg_ident(base: str, max_len: int = 63) -> str:
    """Return deterministic PG identifier <= 63 bytes."""
    if len(base.encode("utf-8")) <= max_len:
        return base
    h = hashlib.sha256(base.encode("utf-8")).hexdigest()[:8]
    keep = max_len - 9
    return f"{base[:keep]}_{h}"


def load_exclusions(path: Path | None = None) -> dict[str, Any]:
    """Load s1_exclusions.json; fail-closed if an explicit --exclusions path does not exist (S3)."""
    if path is not None:
        if not path.is_file():
            raise FileNotFoundError(f"Explicit --exclusions path does not exist: {path}")
        return json.loads(path.read_text(encoding="utf-8"))
    local_excl = Path(__file__).resolve().parent / "s1_exclusions.json"
    if local_excl.is_file():
        return json.loads(local_excl.read_text(encoding="utf-8"))
    # Fallback default matching committed s1_exclusions.json (for standalone S0-2 worktree before S0-1 merges)
    return {
        "excluded_tables": [{"domain": "core", "table": "stock_analysis_reports"}],
        "excluded_indexes": [
            {"domain": "learning", "table": "strategy_decision_log", "index": "idx_strategy_decision_log_ref_v2_pending"}
        ],
        "allowed_system_tables": ["d1_migrations", "sqlite_sequence", "sqlite_stat1", "sqlite_stat4"],
        "allowed_system_table_prefixes": ["_cf_", "sqlite_"],
        "allowed_system_index_prefixes": ["sqlite_autoindex_"],
    }


def is_excluded_table(domain: str, table: str, excl: dict[str, Any]) -> bool:
    if table in set(excl.get("allowed_system_tables") or []):
        return True
    for pref in excl.get("allowed_system_table_prefixes") or []:
        if table.startswith(pref):
            return True
    return any(
        e.get("domain") == domain and e.get("table") == table
        for e in (excl.get("excluded_tables") or [])
    )


def is_excluded_index(domain: str, index_name: str, table: str, excl: dict[str, Any]) -> bool:
    if is_excluded_table(domain, table, excl):
        return True
    if index_name in REDUNDANT_INDEXES_17.get(domain, frozenset()):
        return True
    for pref in excl.get("allowed_system_index_prefixes") or []:
        if index_name.startswith(pref):
            return True
    return any(
        e.get("domain") == domain and e.get("index") == index_name
        for e in (excl.get("excluded_indexes") or [])
    )


def validate_logical_schema_v2(
    logical: dict[str, Any],
    *,
    exclusions: dict[str, Any],
) -> None:
    """Fail-closed validation of S0-1 v2 logical schema JSON (F1).

    Lists EVERY missing/invalid field path in one ValueError; NEVER applies silent defaults.
    """
    errors: list[str] = []

    if not isinstance(logical, dict):
        raise ValueError("Logical schema root must be a JSON object")

    sv = logical.get("schema_version")
    if sv != REQUIRED_LOGICAL_SCHEMA_VERSION:
        errors.append(
            f"$.schema_version: expected {REQUIRED_LOGICAL_SCHEMA_VERSION!r}, got {sv!r} (v1 or unversioned JSON is rejected fail-closed)"
        )

    domain = logical.get("domain")
    if not isinstance(domain, str) or not domain.strip():
        errors.append("$.domain: missing or empty string")
        domain = "<unknown>"
    elif domain != domain.lower():
        errors.append(f"$.domain: must be lowercase for unquoted PG identifier safety, got {domain!r}")

    for top_list in ("tables", "indexes", "triggers", "sqlite_sequence", "views"):
        if top_list not in logical:
            errors.append(f"$.{top_list}: missing required key")
        elif not isinstance(logical[top_list], list):
            errors.append(f"$.{top_list}: expected list, got {type(logical[top_list]).__name__}")

    if errors:
        # Still inspect tables if present so caller gets the complete list of missing paths
        pass

    tables = logical.get("tables") if isinstance(logical.get("tables"), list) else []
    active_table_names: set[str] = set()
    for t_idx, tbl in enumerate(tables):
        if isinstance(tbl, dict) and isinstance(tbl.get("name"), str):
            if not is_excluded_table(domain, tbl["name"], exclusions):
                active_table_names.add(tbl["name"])

    required_tbl_keys = (
        "name",
        "without_rowid",
        "rowid_alias",
        "autoincrement",
        "strict",
        "columns",
        "uniques",
        "checks",
        "fks",
    )
    required_col_keys = ("name", "decl_type", "notnull", "default", "pk_pos", "collate")
    required_fk_keys = ("cols", "ref_table", "ref_cols", "on_delete", "on_update", "deferrable", "initially_deferred")

    for t_idx, tbl in enumerate(tables):
        tpath = f"$.tables[{t_idx}]"
        if not isinstance(tbl, dict):
            errors.append(f"{tpath}: expected object")
            continue
        tname = tbl.get("name")
        if isinstance(tname, str) and tname:
            tpath = f"$.tables[{tname}]"

        missing_tk = [k for k in required_tbl_keys if k not in tbl]
        for mk in missing_tk:
            errors.append(f"{tpath}.{mk}: missing required key")

        if isinstance(tname, str) and is_excluded_table(domain, tname, exclusions):
            continue

        if isinstance(tname, str) and tname != tname.lower():
            errors.append(f"{tpath}.name: expected lowercase identifier, got {tname!r}")

        for bk in ("without_rowid", "autoincrement", "strict"):
            if bk in tbl and not isinstance(tbl[bk], bool):
                errors.append(f"{tpath}.{bk}: expected bool, got {type(tbl[bk]).__name__}")

        if tbl.get("autoincrement") is True and tbl.get("rowid_alias") is None:
            errors.append(f"{tpath}: autoincrement=true requires non-null rowid_alias")

        for lk in ("columns", "uniques", "checks", "fks"):
            if lk in tbl and not isinstance(tbl[lk], list):
                errors.append(f"{tpath}.{lk}: expected list, got {type(tbl[lk]).__name__}")

        cols = tbl.get("columns") if isinstance(tbl.get("columns"), list) else []
        for c_idx, col in enumerate(cols):
            cpath = f"{tpath}.columns[{c_idx}]"
            if not isinstance(col, dict):
                errors.append(f"{cpath}: expected object")
                continue
            cname = col.get("name")
            if isinstance(cname, str) and cname:
                cpath = f"{tpath}.columns[{cname}]"
            for mk in required_col_keys:
                if mk not in col:
                    errors.append(f"{cpath}.{mk}: missing required key")
            if "collate" in col:
                coll = col["collate"]
                if coll is not None:
                    if not isinstance(coll, str) or coll.strip().upper() != "BINARY":
                        errors.append(
                            f"{cpath}.collate: unsupported SQLite collation {coll!r} (only null/BINARY allowed; requires SA decision)"
                        )

        fks = tbl.get("fks") if isinstance(tbl.get("fks"), list) else []
        for f_idx, fk in enumerate(fks):
            fpath = f"{tpath}.fks[{f_idx}]"
            if not isinstance(fk, dict):
                errors.append(f"{fpath}: expected object")
                continue
            for mk in required_fk_keys:
                if mk not in fk:
                    errors.append(f"{fpath}.{mk}: missing required key")
            if "deferrable" in fk and not isinstance(fk["deferrable"], bool):
                errors.append(f"{fpath}.deferrable: expected bool, got {type(fk['deferrable']).__name__}")
            if "initially_deferred" in fk and not isinstance(fk["initially_deferred"], bool):
                errors.append(
                    f"{fpath}.initially_deferred: expected bool, got {type(fk['initially_deferred']).__name__}"
                )
            if fk.get("deferrable") is False and fk.get("initially_deferred") is True:
                errors.append(f"{fpath}: illegal combination deferrable=false with initially_deferred=true")

            ref_tbl = fk.get("ref_table")
            if isinstance(ref_tbl, str) and ref_tbl not in active_table_names:
                if not is_excluded_table(domain, ref_tbl, exclusions):
                    errors.append(
                        f"{fpath}.ref_table: references unknown table {ref_tbl!r} not in domain {domain!r} (and not in s1_exclusions)"
                    )

    if errors:
        raise ValueError("Logical schema v2 validation failed:\n  " + "\n  ".join(errors))


def map_column_type(
    domain: str,
    table: str,
    col_name: str,
    decl_type: str,
    type_overrides: dict[str, str] | None = None,
) -> str:
    if type_overrides:
        override_key = f"{domain}.{table}.{col_name}"
        if override_key in type_overrides:
            return type_overrides[override_key]
    norm = (decl_type or "").strip().upper()
    if norm in TYPE_MAP:
        return TYPE_MAP[norm]
    raise ValueError(f"Unknown declared SQLite type {decl_type!r} on {domain}.{table}.{col_name}")


def translate_default(raw_default: Any, pg_type: str, *, col_ref: str) -> str | None:
    if raw_default is None:
        return None
    s = str(raw_default).strip()
    if not s:
        return None
    if s.upper() == "NULL":
        return "NULL"
    unwrapped = s
    while unwrapped.startswith("(") and unwrapped.endswith(")"):
        candidate = unwrapped[1:-1].strip()
        if candidate.count("(") == candidate.count(")"):
            unwrapped = candidate
        else:
            break

    norm_fn = re.sub(r"\s*,\s*", ",", re.sub(r"\s+", " ", unwrapped)).upper()
    if norm_fn in FUNCTION_DEFAULTS:
        return FUNCTION_DEFAULTS[norm_fn]
    if "(" in unwrapped or norm_fn.startswith("CURRENT_"):
        raise ValueError(f"Unlisted SQLite function default {raw_default!r} on {col_ref} (A9 fail-closed)")

    if unwrapped.startswith("'") and unwrapped.endswith("'"):
        return unwrapped
    if re.fullmatch(r"[+-]?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", unwrapped):
        if pg_type == "TEXT":
            return f"'{unwrapped}'"
        return unwrapped
    raise ValueError(f"Unsupported SQLite default {raw_default!r} on {col_ref}")


def _translate_index_col(col_expr: str) -> str:
    """Translate a single index column or expression, preserving ASC/DESC."""
    s = col_expr.strip()
    order_dir = ""
    m = re.search(r"\s+(ASC|DESC)\s*$", s, re.IGNORECASE)
    if m:
        order_dir = " " + m.group(1).upper()
        s = s[: m.start()].strip()

    if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*|"[^"]+"|`[^`]+`|\[[^\]]+\]', s):
        ident = s.strip('"`[]')
        return f"{qident(ident)}{order_dir}"

    pg_expr = expr_pg.translate_expr(s, ctx={"in_index": True})
    return f"({pg_expr}){order_dir}"


_VIEW_ALLOWED_FUNCS: frozenset[str] = frozenset(
    {
        # Aggregates
        "count",
        "sum",
        "avg",
        "min",
        "max",
        # PG native & translated scalar funcs
        "coalesce",
        "nullif",
        "length",
        "octet_length",
        "trim",
        "ltrim",
        "rtrim",
        "btrim",
        "lower",
        "upper",
        "abs",
        "round",
        "substr",
        "substring",
        "replace",
        "strpos",
        "instr",
        "ifnull",
        "least",
        "greatest",
        "json_extract",
        "json_type",
        "json_array_length",
        "json_valid",
        "julianday",
        "date",
        "datetime",
        "cast",
    }
)

_VIEW_SQL_KEYWORDS: frozenset[str] = frozenset(
    {
        "SELECT", "FROM", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS",
        "ON", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "ASC", "DESC", "LIMIT", "OFFSET",
        "UNION", "ALL", "DISTINCT", "AS", "CASE", "WHEN", "THEN", "ELSE", "END",
        "AND", "OR", "NOT", "IN", "IS", "NULL", "BETWEEN", "EXISTS", "LIKE", "ILIKE",
        "WITH", "OVER", "PARTITION",
    }
)


def translate_view_sql(
    view_obj: dict[str, Any],
    *,
    domain: str,
    active_tables_by_name: dict[str, dict[str, Any]],
) -> str:
    """Translate a SQLite CREATE VIEW statement to PG 16 CREATE OR REPLACE VIEW (fail-closed)."""
    vname = str(view_obj.get("name") or "").strip()
    raw_sql = str(view_obj.get("sql") or "").strip()
    if not vname or not raw_sql:
        raise ValueError(f"Malformed view object in domain {domain}: {view_obj!r}")
    if vname != vname.lower():
        raise ValueError(f"View name must be lowercase in domain {domain}: {vname!r}")

    m = re.match(
        r"^\s*CREATE\s+(?:TEMP(?:ORARY)?\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?"
        r"(?:`[^`]+`|\"[^\"]+\"|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)\s+AS\s+(.+?)\s*;?\s*$",
        raw_sql,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        raise expr_pg.Untranslatable(f"Unsupported CREATE VIEW syntax on {domain}.{vname}: {raw_sql[:120]}")

    body_sql = m.group(1)
    toks = expr_pg._tokenize(body_sql)

    # First pass: discover FROM / JOIN table references and alias -> table mappings
    alias_to_table: dict[str, str] = {}
    i = 0
    n = len(toks)
    while i < n:
        t = toks[i]
        if t.kind == "WORD" and t.text.upper() in ("FROM", "JOIN"):
            tbl_i = expr_pg._next_non_space(toks, i + 1)
            if tbl_i < n and toks[tbl_i].kind in ("WORD", "QIDENT"):
                t_ident = toks[tbl_i].text.strip('"`[]')
                if t_ident not in active_tables_by_name:
                    raise ValueError(
                        f"View {domain}.{vname} references unknown table {t_ident!r} (not in active tables of {domain})"
                    )
                alias_to_table[t_ident.lower()] = t_ident
                nxt = expr_pg._next_non_space(toks, tbl_i + 1)
                if nxt < n and toks[nxt].kind == "WORD" and toks[nxt].text.upper() == "AS":
                    nxt = expr_pg._next_non_space(toks, nxt + 1)
                if nxt < n and toks[nxt].kind in ("WORD", "QIDENT"):
                    cand = toks[nxt].text.strip('"`[]')
                    if cand.upper() not in _VIEW_SQL_KEYWORDS:
                        alias_to_table[cand.lower()] = t_ident
        i += 1

    def _render_view_tokens(vtoks: list[expr_pg._Tok]) -> str:
        out: list[str] = []
        idx = 0
        vn = len(vtoks)
        while idx < vn:
            tk = vtoks[idx]
            if tk.kind == "SPACE":
                out.append(tk.text)
                idx += 1
                continue
            if tk.kind == "OP":
                if tk.text == "==":
                    out.append("=")
                else:
                    out.append(tk.text)
                idx += 1
                continue
            if tk.kind == "WORD":
                up = tk.text.upper()
                low = tk.text.lower()

                if up in expr_pg._FORBIDDEN_KEYWORDS or up in expr_pg._FORBIDDEN_BARE_TIME_KEYWORDS:
                    raise expr_pg.Untranslatable(f"Unsupported keyword {up!r} in view {domain}.{vname}")

                # Schema-qualify active tables after FROM / JOIN
                if up in ("FROM", "JOIN"):
                    out.append(tk.text)
                    tbl_i = expr_pg._next_non_space(vtoks, idx + 1)
                    if tbl_i < vn and vtoks[tbl_i].kind in ("WORD", "QIDENT"):
                        t_ident = vtoks[tbl_i].text.strip('"`[]')
                        if t_ident in active_tables_by_name:
                            out.append(" " + f"{qident(domain)}.{qident(t_ident)}")
                            idx = tbl_i + 1
                            continue
                    idx += 1
                    continue

                # Handle <alias>.rowid -> <alias>.legacy_rowid (or <rowid_alias>)
                nxt_dot = idx + 1
                if (
                    nxt_dot + 1 < vn
                    and vtoks[nxt_dot].kind == "PUNC"
                    and vtoks[nxt_dot].text == "."
                    and vtoks[nxt_dot + 1].kind == "WORD"
                    and vtoks[nxt_dot + 1].text.lower() == "rowid"
                ):
                    ref_tname = alias_to_table.get(low)
                    if not ref_tname:
                        raise expr_pg.Untranslatable(
                            f"Cannot resolve alias {tk.text!r} for .rowid in view {domain}.{vname}"
                        )
                    ref_tbl = active_tables_by_name[ref_tname]
                    if ref_tbl["without_rowid"]:
                        raise expr_pg.Untranslatable(
                            f"View {domain}.{vname} references .rowid on WITHOUT ROWID table {ref_tname}"
                        )
                    pg_col = ref_tbl["rowid_alias"] if ref_tbl["rowid_alias"] is not None else "legacy_rowid"
                    out.append(f"{tk.text}.{pg_col}")
                    idx = nxt_dot + 2
                    continue

                # Function call inside view
                nxt_p = expr_pg._next_non_space(vtoks, idx + 1)
                if (
                    nxt_p < vn
                    and vtoks[nxt_p].kind == "PUNC"
                    and vtoks[nxt_p].text == "("
                    and up not in _VIEW_SQL_KEYWORDS
                ):
                    if low not in _VIEW_ALLOWED_FUNCS:
                        raise expr_pg.Untranslatable(
                            f"Unsupported function {tk.text}() in view {domain}.{vname}"
                        )
                    close_i = expr_pg._find_matching_paren_tok(vtoks, nxt_p)
                    inner = vtoks[nxt_p + 1 : close_i]
                    if up == "CAST":
                        out.append(expr_pg._translate_tokens(vtoks[idx : close_i + 1], {"in_index": False}))
                        idx = close_i + 1
                        continue
                    arg_lists = expr_pg._split_arg_toks(inner)
                    if low in expr_pg._DATE_TIME_FUNCS and expr_pg._has_now_literal_arg(arg_lists):
                        raise expr_pg.Untranslatable(
                            f"Volatile 'now' in {low}() inside view {domain}.{vname}"
                        )
                    rendered_args = [_render_view_tokens(expr_pg._strip_outer_space(a)) for a in arg_lists]
                    if low == "round" and len(rendered_args) == 2:
                        out.append(f"ROUND(({rendered_args[0]})::numeric, {rendered_args[1]})::double precision")
                    elif low == "max" and len(rendered_args) >= 2:
                        out.append(f"GREATEST({', '.join(rendered_args)})")
                    elif low == "min" and len(rendered_args) >= 2:
                        out.append(f"LEAST({', '.join(rendered_args)})")
                    elif low == "json_valid":
                        out.append(f"pg_input_is_valid({', '.join(rendered_args)}, 'jsonb')")
                    elif low in expr_pg._FUNC_RENAME:
                        out.append(f"{expr_pg._FUNC_RENAME[low]}({', '.join(rendered_args)})")
                    else:
                        out.append(f"{tk.text}({', '.join(rendered_args)})")
                    idx = close_i + 1
                    continue

                if up == "LIKE":
                    out.append("ILIKE")
                    idx += 1
                    continue

                out.append(tk.text)
                idx += 1
                continue

            if tk.kind == "QIDENT" and (tk.text.startswith("`") or tk.text.startswith("[")):
                ident = tk.text[1:-1].replace("``", "`")
                out.append(qident(ident))
                idx += 1
                continue

            out.append(tk.text)
            idx += 1
        return "".join(out)

    pg_select = _render_view_tokens(toks).strip()
    return f"CREATE OR REPLACE VIEW {qident(domain)}.{qident(vname)} AS\n{pg_select};"


def analyze_partition_feasibility(logical_by_domain: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Analyze monthly range partitioning feasibility for the 7 B5 candidate tables without relaxing PK/UNIQUE (A2)."""
    report: list[dict[str, Any]] = []
    for spec_name, dom, actual_tbl, part_col in PARTITION_CANDIDATES:
        dom_obj = logical_by_domain.get(dom)
        if not dom_obj:
            report.append(
                {
                    "spec_name": spec_name,
                    "domain": dom,
                    "table": actual_tbl,
                    "partition_key": part_col,
                    "feasible_without_relaxing_constraints": False,
                    "blocking_constraints": ["domain_not_loaded"],
                    "note": "Domain logical schema not provided",
                }
            )
            continue
        tbl = next((t for t in dom_obj["tables"] if t["name"] == actual_tbl), None)
        if tbl is None:
            report.append(
                {
                    "spec_name": spec_name,
                    "domain": dom,
                    "table": actual_tbl,
                    "partition_key": part_col,
                    "feasible_without_relaxing_constraints": False,
                    "blocking_constraints": ["table_not_found"],
                    "note": f"Table {dom}.{actual_tbl} not found in logical schema",
                }
            )
            continue

        col_names = {c["name"] for c in tbl["columns"]}
        blocking: list[str] = []
        if part_col not in col_names:
            blocking.append(f"missing_partition_col:{part_col}")
        for u in tbl["uniques"]:
            if part_col not in u["cols"]:
                blocking.append(f"{u['origin']}:{u['name']}({','.join(u['cols'])})")

        feasible = len(blocking) == 0
        needs_legacy_rowid_part_key = (not tbl["without_rowid"]) and (tbl["rowid_alias"] is None)
        note = (
            f"Feasible for monthly PARTITION BY RANGE ({part_col}); all PK/UNIQUE constraints include {part_col}."
            + (
                f" Note: legacy_rowid UNIQUE index uses ({part_col}, legacy_rowid) under --partition."
                if (feasible and needs_legacy_rowid_part_key)
                else ""
            )
            if feasible
            else f"INFEASIBLE without relaxing PK/UNIQUE (forbidden by A2): blocking={blocking}."
        )
        report.append(
            {
                "spec_name": spec_name,
                "domain": dom,
                "table": actual_tbl,
                "partition_key": part_col,
                "feasible_without_relaxing_constraints": feasible,
                "blocking_constraints": blocking,
                "pk_and_uniques": tbl["uniques"],
                "note": note,
            }
        )
    return report


def render_partition_feasibility_markdown(entries: list[dict[str, Any]]) -> str:
    lines = [
        "# Monthly Partition Feasibility Report (Guardrail B5 / A2)",
        "",
        "> PostgreSQL requires **every** `PRIMARY KEY` and `UNIQUE` constraint on a partitioned table to include the partition key.",
        "> Guardrail A2 forbids relaxing any PK/UNIQUE constraint. Only tables whose existing PK/UNIQUE constraints all contain the date partition key are eligible for `--partition`.",
        "",
        "| Spec Candidate | Domain.Table | Partition Key | Feasible (A2 Strict) | Blocking PK/UNIQUE Constraints |",
        "|---|---|---|---|---|",
    ]
    for e in entries:
        blk = ", ".join(f"`{b}`" for b in e["blocking_constraints"]) if e["blocking_constraints"] else "None"
        feas = "YES" if e["feasible_without_relaxing_constraints"] else "NO"
        lines.append(
            f"| `{e['spec_name']}` | `{e['domain']}.{e['table']}` | `{e['partition_key']}` | **{feas}** | {blk} |"
        )
    lines.append("")
    lines.append("## Details")
    for e in entries:
        lines.append(f"- **`{e['domain']}.{e['table']}`**: {e['note']}")
    lines.append("")
    return "\n".join(lines)


def build_domain_ddl_bundle(
    logical: dict[str, Any],
    *,
    exclusions: dict[str, Any] | None = None,
    type_overrides: dict[str, str] | None = None,
    partition: bool = False,
) -> dict[str, str]:
    """Compile one domain's v2 logical schema into the 5 PostgreSQL 16 DDL SQL strings."""
    excl = exclusions if exclusions is not None else load_exclusions()

    # F1: Strict v2 schema validation (fail-closed; no defaults!)
    validate_logical_schema_v2(logical, exclusions=excl)

    domain = logical["domain"]
    q_dom = qident(domain)

    # Validate ALL declared types so we fail with the complete list if any unknown type exists
    unknown_types: list[str] = []
    active_tables: list[dict[str, Any]] = []
    for tbl in logical["tables"]:
        if is_excluded_table(domain, tbl["name"], excl):
            continue
        active_tables.append(tbl)
        for col in tbl["columns"]:
            try:
                map_column_type(domain, tbl["name"], col["name"], col["decl_type"], type_overrides)
            except ValueError as err:
                unknown_types.append(str(err))
    if unknown_types:
        raise ValueError("Unknown SQLite declared column types:\n  " + "\n  ".join(unknown_types))

    part_key_map: dict[str, str] = {}
    if partition:
        for entry in analyze_partition_feasibility({domain: logical}):
            if entry["feasible_without_relaxing_constraints"]:
                part_key_map[entry["table"]] = entry["partition_key"]

    # 1. 00_schema_compat.sql
    sql_00 = (
        SCHEMA_COMPAT_SQL_BODY
        + f"\nCREATE SCHEMA IF NOT EXISTS {q_dom};\n"
    )

    # 2. 10_tables.sql
    t_lines: list[str] = [
        f"-- S0-2 (Card #681, CR r2): Tables & views for domain `{domain}` "
        f"(tables={len(active_tables)}, views={len(logical['views'])}, partition={partition})",
        "DO $$ BEGIN IF (SELECT datcollate FROM pg_database WHERE datname = current_database()) <> 'C' "
        "THEN RAISE EXCEPTION 'GUARDRAIL-NEW: database collation must be C'; END IF; END $$;",
        f"CREATE SCHEMA IF NOT EXISTS {q_dom};",
        "",
    ]

    # 3. 20_indexes.sql
    i_lines: list[str] = [
        f"-- S0-2 (Card #681, CR r2): Indexes for domain `{domain}` (17 redundant D1 indexes excluded per SA #7694504124)",
        "",
    ]

    # 4. 30_foreign_keys.sql
    fk_lines: list[str] = [
        f"-- S0-2 (Card #681, CR r2): Foreign keys for domain `{domain}` (NOT VALID -> VALIDATE CONSTRAINT; DEFERRABLE preserved)",
        "",
    ]

    # 5. 50_identity_setval.sql
    seq_map = {str(r["name"]): int(r.get("seq") or 0) for r in logical["sqlite_sequence"]}
    s_lines: list[str] = [
        f"-- S0-2 (Card #681, CR r2): Identity & legacy_rowid sequence setval for domain `{domain}`",
        "-- Uses GREATEST(MAX(col), sqlite_sequence.seq) to prevent AUTOINCREMENT id reuse (A10).",
        "",
    ]

    active_tables_by_name = {t["name"]: t for t in active_tables}
    active_table_names = set(active_tables_by_name)

    for tbl in active_tables:
        tname = tbl["name"]
        q_tbl = f"{q_dom}.{qident(tname)}"
        without_rowid = bool(tbl["without_rowid"])
        rowid_alias = tbl["rowid_alias"]
        needs_legacy_rowid = (not without_rowid) and (rowid_alias is None)
        part_col = part_key_map.get(tname)

        seq_name = safe_pg_ident(f"{tname}_legacy_rowid_seq")
        q_seq = f"{q_dom}.{qident(seq_name)}"
        if needs_legacy_rowid:
            t_lines.append(f"CREATE SEQUENCE IF NOT EXISTS {q_seq};")

        col_defs: list[str] = []
        constraints: list[str] = []
        pk_cols = [c["name"] for c in sorted(tbl["columns"], key=lambda x: x["pk_pos"]) if c["pk_pos"] > 0]

        for col in tbl["columns"]:
            cname = col["name"]
            pg_type = map_column_type(domain, tname, cname, col["decl_type"], type_overrides)
            parts = [qident(cname), pg_type]

            if rowid_alias == cname:
                parts.append("GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY")
            else:
                if col["notnull"] or (cname in pk_cols):
                    parts.append("NOT NULL")
                pg_def = translate_default(col["default"], pg_type, col_ref=f"{domain}.{tname}.{cname}")
                if pg_def is not None:
                    parts.append(f"DEFAULT {pg_def}")

            col_defs.append("  " + " ".join(parts))

            # A8: NaN guard on every DOUBLE PRECISION column
            if pg_type == "DOUBLE PRECISION":
                nan_cname = safe_pg_ident(f"{tname}_{cname}_not_nan")
                constraints.append(
                    f"  CONSTRAINT {qident(nan_cname)} CHECK ({qident(cname)} <> 'NaN'::float8)"
                )

        if needs_legacy_rowid:
            col_defs.append(
                f"  \"legacy_rowid\" BIGINT NOT NULL DEFAULT nextval('{q_dom}.{qident(seq_name)}')"
            )

        # Table-level PRIMARY KEY (non-rowid-alias tables)
        if pk_cols and rowid_alias is None:
            pk_cname = safe_pg_ident(f"{tname}_pkey")
            pk_list = ", ".join(qident(c) for c in pk_cols)
            constraints.append(f"  CONSTRAINT {qident(pk_cname)} PRIMARY KEY ({pk_list})")

        # Table-level UNIQUE constraints (origin == 'u' from table DDL; origin == 'c' handled in 20_indexes.sql)
        u_idx = 0
        for u in tbl["uniques"]:
            if u["origin"] != "u":
                continue
            u_idx += 1
            u_cname = safe_pg_ident(f"{tname}_u{u_idx}_key")
            u_list = ", ".join(qident(c) for c in u["cols"])
            constraints.append(f"  CONSTRAINT {qident(u_cname)} UNIQUE ({u_list})")

        # Table-level CHECK constraints translated via sqlite_expr_to_pg
        for c_idx, raw_chk in enumerate(tbl["checks"], start=1):
            pg_chk = expr_pg.translate_expr(raw_chk, ctx={"in_index": False})
            chk_cname = safe_pg_ident(f"{tname}_chk{c_idx}")
            constraints.append(f"  CONSTRAINT {qident(chk_cname)} CHECK ({pg_chk})")

        all_items = col_defs + constraints
        suffix = f" PARTITION BY RANGE ({qident(part_col)})" if part_col else ""
        t_lines.append(f"CREATE TABLE {q_tbl} (\n" + ",\n".join(all_items) + f"\n){suffix};")
        if part_col:
            def_part = safe_pg_ident(f"{tname}_p_default")
            t_lines.append(f"CREATE TABLE {q_dom}.{qident(def_part)} PARTITION OF {q_tbl} DEFAULT;")
        if needs_legacy_rowid:
            t_lines.append(f"ALTER SEQUENCE {q_seq} OWNED BY {q_tbl}.\"legacy_rowid\";")
        t_lines.append("")

        # legacy_rowid UNIQUE index in 20_indexes.sql
        if needs_legacy_rowid:
            lr_idx = safe_pg_ident(f"{tname}_legacy_rowid_uidx")
            lr_cols = f"{qident(part_col)}, \"legacy_rowid\"" if part_col else "\"legacy_rowid\""
            i_lines.append(f"CREATE UNIQUE INDEX IF NOT EXISTS {qident(lr_idx)} ON {q_tbl} ({lr_cols});")

        # 30_foreign_keys.sql (F1: emit DEFERRABLE INITIALLY DEFERRED/IMMEDIATE; fail-closed already checked ref_table)
        for fk_idx, fk in enumerate(tbl["fks"], start=1):
            ref_tbl = fk["ref_table"]
            if ref_tbl not in active_table_names:
                # Guaranteed by validate_logical_schema_v2 to be an excluded table -> document explicitly
                fk_lines.append(
                    f"-- Excluded FK skipped per s1_exclusions.json: {domain}.{tname}({','.join(fk['cols'])}) -> {ref_tbl}"
                )
                continue
            fk_cname = safe_pg_ident(f"{tname}_fk{fk_idx}")
            cols_sql = ", ".join(qident(c) for c in fk["cols"])
            ref_cols_sql = ", ".join(qident(c) for c in fk["ref_cols"])
            clauses = ""
            on_del = (fk["on_delete"] or "NO ACTION").upper()
            on_upd = (fk["on_update"] or "NO ACTION").upper()
            if on_del != "NO ACTION":
                clauses += f" ON DELETE {on_del}"
            if on_upd != "NO ACTION":
                clauses += f" ON UPDATE {on_upd}"
            if fk["deferrable"]:
                if fk["initially_deferred"]:
                    clauses += " DEFERRABLE INITIALLY DEFERRED"
                else:
                    clauses += " DEFERRABLE INITIALLY IMMEDIATE"
            fk_lines.append(
                f"ALTER TABLE {q_tbl} ADD CONSTRAINT {qident(fk_cname)} "
                f"FOREIGN KEY ({cols_sql}) REFERENCES {q_dom}.{qident(ref_tbl)} ({ref_cols_sql}){clauses} NOT VALID;"
            )
            fk_lines.append(f"ALTER TABLE {q_tbl} VALIDATE CONSTRAINT {qident(fk_cname)};")

        # 50_identity_setval.sql
        sqlite_seq_val = seq_map.get(tname, 0)
        if rowid_alias is not None:
            q_pk = qident(rowid_alias)
            s_lines.append(
                f"SELECT setval(\n"
                f"  pg_get_serial_sequence('{q_dom}.{qident(tname)}', '{rowid_alias}'),\n"
                f"  GREATEST(COALESCE((SELECT MAX({q_pk}) FROM {q_tbl}), 0), {sqlite_seq_val}, 1),\n"
                f"  GREATEST(COALESCE((SELECT MAX({q_pk}) FROM {q_tbl}), 0), {sqlite_seq_val}) > 0\n"
                f");"
            )
        elif needs_legacy_rowid:
            s_lines.append(
                f"SELECT setval(\n"
                f"  '{q_dom}.{qident(seq_name)}',\n"
                f"  GREATEST(COALESCE((SELECT MAX(\"legacy_rowid\") FROM {q_tbl}), 0), {sqlite_seq_val}, 1),\n"
                f"  GREATEST(COALESCE((SELECT MAX(\"legacy_rowid\") FROM {q_tbl}), 0), {sqlite_seq_val}) > 0\n"
                f");"
            )

    # Views (F1 / G1: translate and emit all views after tables; fail-closed on unsupported constructs)
    if logical["views"]:
        t_lines.append(f"-- Views for domain `{domain}` ({len(logical['views'])})")
        for view_obj in logical["views"]:
            t_lines.append(
                translate_view_sql(
                    view_obj,
                    domain=domain,
                    active_tables_by_name=active_tables_by_name,
                )
            )
            t_lines.append("")

    # Explicit indexes from logical schema (20_indexes.sql)
    for idx in logical["indexes"]:
        iname = idx["name"]
        tname = idx["table"]
        if is_excluded_index(domain, iname, tname, excl):
            continue
        if tname not in active_table_names:
            continue
        q_tbl = f"{q_dom}.{qident(tname)}"
        uniq_kw = "UNIQUE " if idx["unique"] else ""
        cols_sql = ", ".join(_translate_index_col(c) for c in idx["cols"])
        where_sql = ""
        if idx.get("where"):
            pg_where = expr_pg.translate_expr(idx["where"], ctx={"in_index": True})
            where_sql = f" WHERE {pg_where}"
        idx_ident = safe_pg_ident(iname)
        i_lines.append(f"CREATE {uniq_kw}INDEX IF NOT EXISTS {qident(idx_ident)} ON {q_tbl} ({cols_sql}){where_sql};")

    # Card #979: PG-only performance indexes (installed automatically by load_pg_domain.py via 20_indexes.sql)
    pg_only_for_dom = [entry for entry in PG_ONLY_INDEXES.get(domain, ()) if entry["table"] in active_table_names]
    if pg_only_for_dom:
        i_lines.append("")
        i_lines.append(f"-- PG-only covering/partial indexes for domain `{domain}` (verified by pg_catalog_diff.py)")
        for entry in pg_only_for_dom:
            i_lines.append(entry["ddl"])

    return {
        "00_schema_compat.sql": sql_00,
        "10_tables.sql": "\n".join(t_lines) + "\n",
        "20_indexes.sql": "\n".join(i_lines) + "\n",
        "30_foreign_keys.sql": "\n".join(fk_lines) + "\n",
        "50_identity_setval.sql": "\n".join(s_lines) + "\n",
    }


def write_domain_bundle(out_dir: Path, bundle: dict[str, str]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for fname, content in bundle.items():
        (out_dir / fname).write_text(content, encoding="utf-8")


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="S0-2 PostgreSQL 16 DDL bundle generator from S0-1 v2 logical schemas.")
    p.add_argument("--logical-dir", type=Path, default=DEFAULT_LOGICAL_DIR)
    p.add_argument("--out-dir", type=Path, default=DEFAULT_DDL_OUT_DIR)
    p.add_argument("--domains", default=",".join(EXPECTED_DOMAINS))
    p.add_argument("--exclusions", type=Path, default=None)
    p.add_argument("--type-overrides", type=Path, default=None)
    p.add_argument("--partition", action="store_true", help="Emit partitioned table variants for A2-feasible tables.")
    p.add_argument("--partition-report-dir", type=Path, default=DEFAULT_PARTITION_REPORT_DIR)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    excl = load_exclusions(args.exclusions)
    overrides = json.loads(args.type_overrides.read_text(encoding="utf-8")) if args.type_overrides else None
    selected = [d.strip() for d in args.domains.split(",") if d.strip()]

    logical_by_dom: dict[str, dict[str, Any]] = {}
    summary: list[dict[str, Any]] = []
    for dom in selected:
        src = args.logical_dir / f"{dom}.json"
        logical = json.loads(src.read_text(encoding="utf-8"))
        logical_by_dom[dom] = logical
        bundle = build_domain_ddl_bundle(
            logical,
            exclusions=excl,
            type_overrides=overrides,
            partition=args.partition,
        )
        dom_out = args.out_dir / dom
        write_domain_bundle(dom_out, bundle)
        summary.append(
            {
                "domain": dom,
                "out_dir": str(dom_out),
                "files": sorted(bundle.keys()),
                "bytes": {k: len(v.encode("utf-8")) for k, v in bundle.items()},
            }
        )

    part_entries = analyze_partition_feasibility(logical_by_dom)
    args.partition_report_dir.mkdir(parents=True, exist_ok=True)
    (args.partition_report_dir / "partition_feasibility.json").write_text(
        json.dumps(part_entries, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (args.partition_report_dir / "partition_feasibility.md").write_text(
        render_partition_feasibility_markdown(part_entries), encoding="utf-8"
    )

    print(
        json.dumps(
            {
                "domains_built": len(summary),
                "partition_enabled": args.partition,
                "feasible_partition_tables": [
                    f"{e['domain']}.{e['table']}" for e in part_entries if e["feasible_without_relaxing_constraints"]
                ],
                "summary": summary,
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
