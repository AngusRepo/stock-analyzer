#!/usr/bin/env python3
"""S0-2 (Card #681): Logical SQLite schema -> PostgreSQL 16 DDL bundle generator.

Reads S0-1 logical schema JSON (`/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo/<domain>.json`),
`s1_exclusions.json`, and optional `type_overrides.json`, and writes 5 deterministic SQL files per domain to
`/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl/<domain>/`:
  - 00_schema_compat.sql  (collation='C' guard, sv_compat IMMUTABLE helpers, domain schema)
  - 10_tables.sql         (tables, identity / legacy_rowid sequences, PK, UNIQUE, CHECK, NaN CHECK)
  - 20_indexes.sql        (non-excluded, non-redundant indexes + legacy_rowid UNIQUE indexes)
  - 30_foreign_keys.sql   (NOT VALID -> VALIDATE CONSTRAINT FKs)
  - 50_identity_setval.sql (GREATEST(MAX(id), sqlite_sequence.seq) setval template)

Also generates monthly partition feasibility report (B5) for the 7 candidate tables without ever relaxing
PK/UNIQUE constraints (A2), plus optional `--partition` DDL variant for feasible tables.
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

# Exact SQLite declared type -> PostgreSQL 16 mapping (SPEC / Card #681)
TYPE_MAP: dict[str, str] = {
    "INTEGER": "BIGINT",
    "REAL": "DOUBLE PRECISION",
    "TEXT": "TEXT",
    "BLOB": "BYTEA",
}

# Exact 4 supported function defaults matching D1 string format verbatim (A9 / Card #681)
FUNCTION_DEFAULTS: dict[str, str] = {
    "CURRENT_TIMESTAMP": "to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
    "DATETIME('NOW')": "to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
    "STRFTIME('%Y-%M-%DT%H:%M:%FZ','NOW')": """to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')""",
    "DATETIME('NOW','+400 DAYS')": "to_char((now() AT TIME ZONE 'UTC') + interval '400 days', 'YYYY-MM-DD HH24:MI:SS')",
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
-- S0-2 (Card #681): Collation C guard + IMMUTABLE SQLite compatibility functions (sv_compat)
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
BEGIN
  IF NOT pg_input_is_valid(doc, 'jsonb') THEN
    RETURN NULL;
  END IF;
  v_jb := doc::jsonb;
  IF jpath = '$' THEN
    RETURN v_jb #>> '{}';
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
  v_ts timestamp;
BEGIN
  v_clean := btrim(ts);
  IF v_clean = '' THEN
    RETURN NULL;
  END IF;
  -- Strip trailing Z or +00:00 for deterministic UTC parsing (IMMUTABLE)
  v_clean := regexp_replace(v_clean, '(Z|[+-]00:?00)$', '', 'i');
  v_clean := replace(v_clean, 'T', ' ');
  IF v_clean ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN
    v_ts := to_timestamp(v_clean, 'YYYY-MM-DD')::timestamp;
  ELSIF v_clean ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]+$' THEN
    v_ts := to_timestamp(v_clean, 'YYYY-MM-DD HH24:MI:SS.US')::timestamp;
  ELSE
    v_ts := to_timestamp(v_clean, 'YYYY-MM-DD HH24:MI:SS')::timestamp;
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
  v_clean text;
BEGIN
  v_clean := btrim(ts);
  IF v_clean ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN
    RETURN left(v_clean, 10);
  END IF;
  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION sv_compat.sqlite_datetime(ts TEXT, modifier TEXT DEFAULT NULL)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
  v_clean text;
  v_ts timestamp;
BEGIN
  IF ts IS NULL THEN
    RETURN NULL;
  END IF;
  v_clean := regexp_replace(btrim(ts), '(Z|[+-]00:?00)$', '', 'i');
  v_clean := replace(v_clean, 'T', ' ');
  IF v_clean ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN
    v_ts := to_timestamp(v_clean, 'YYYY-MM-DD')::timestamp;
  ELSE
    v_ts := to_timestamp(v_clean, 'YYYY-MM-DD HH24:MI:SS')::timestamp;
  END IF;
  IF modifier IS NOT NULL AND btrim(modifier) <> '' THEN
    v_ts := v_ts + modifier::interval;
  END IF;
  RETURN to_char(v_ts, 'YYYY-MM-DD HH24:MI:SS');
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
  v_len int := length(pat);
  v_ch text;
BEGIN
  WHILE v_i <= v_len LOOP
    v_ch := substr(pat, v_i, 1);
    IF v_ch = '*' THEN
      v_out := v_out || '.*';
    ELSIF v_ch = '?' THEN
      v_out := v_out || '.';
    ELSIF v_ch IN ('\\', '.', '^', '$', '+', '(', ')', '{', '}', '|') THEN
      v_out := v_out || '\\' || v_ch;
    ELSE
      v_out := v_out || v_ch;
    END IF;
    v_i := v_i + 1;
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
    if path is not None and path.is_file():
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
    # Strip outer parens SQLite puts around expression defaults: (datetime('now'))
    unwrapped = s
    while unwrapped.startswith("(") and unwrapped.endswith(")"):
        candidate = unwrapped[1:-1].strip()
        if candidate.count("(") == candidate.count(")"):
            unwrapped = candidate
        else:
            break

    # Function default detection
    norm_fn = re.sub(r"\s*,\s*", ",", re.sub(r"\s+", " ", unwrapped)).upper()
    if norm_fn in FUNCTION_DEFAULTS:
        return FUNCTION_DEFAULTS[norm_fn]
    if "(" in unwrapped or norm_fn.startswith("CURRENT_"):
        raise ValueError(f"Unlisted SQLite function default {raw_default!r} on {col_ref} (A9 fail-closed)")

    # Literal string default
    if unwrapped.startswith("'") and unwrapped.endswith("'"):
        return unwrapped
    # Numeric literal default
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

    # Simple identifier
    if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*|"[^"]+"|`[^`]+`|\[[^\]]+\]', s):
        ident = s.strip('"`[]')
        return f"{qident(ident)}{order_dir}"

    # Expression index item -> translate with in_index=True and wrap in (...)
    pg_expr = expr_pg.translate_expr(s, ctx={"in_index": True})
    return f"({pg_expr}){order_dir}"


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
        for u in tbl.get("uniques") or []:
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
                "pk_and_uniques": tbl.get("uniques") or [],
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
    """Compile one domain's logical schema into the 5 PostgreSQL 16 DDL SQL strings."""
    excl = exclusions if exclusions is not None else load_exclusions()
    domain = logical["domain"]
    q_dom = qident(domain)

    # First pass: validate ALL declared types so we fail with the complete list if any unknown type exists
    unknown_types: list[str] = []
    active_tables: list[dict[str, Any]] = []
    for tbl in logical.get("tables") or []:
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

    # Determine feasible partitioned tables if --partition enabled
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
        f"-- S0-2 (Card #681): Tables for domain `{domain}` (tables={len(active_tables)}, partition={partition})",
        "DO $$ BEGIN IF (SELECT datcollate FROM pg_database WHERE datname = current_database()) <> 'C' "
        "THEN RAISE EXCEPTION 'GUARDRAIL-NEW: database collation must be C'; END IF; END $$;",
        f"CREATE SCHEMA IF NOT EXISTS {q_dom};",
        "",
    ]

    # 3. 20_indexes.sql
    i_lines: list[str] = [
        f"-- S0-2 (Card #681): Indexes for domain `{domain}` (17 redundant D1 indexes excluded per SA #7694504124)",
        "",
    ]

    # 4. 30_foreign_keys.sql
    fk_lines: list[str] = [
        f"-- S0-2 (Card #681): Foreign keys for domain `{domain}` (NOT VALID -> VALIDATE CONSTRAINT)",
        "",
    ]

    # 5. 50_identity_setval.sql
    seq_map = {str(r["name"]): int(r.get("seq") or 0) for r in (logical.get("sqlite_sequence") or [])}
    s_lines: list[str] = [
        f"-- S0-2 (Card #681): Identity & legacy_rowid sequence setval for domain `{domain}`",
        "-- Uses GREATEST(MAX(col), sqlite_sequence.seq) to prevent AUTOINCREMENT id reuse (A10).",
        "",
    ]

    active_table_names = {t["name"] for t in active_tables}

    for tbl in active_tables:
        tname = tbl["name"]
        q_tbl = f"{q_dom}.{qident(tname)}"
        without_rowid = bool(tbl["without_rowid"])
        rowid_alias = tbl.get("rowid_alias")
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
                f"  \"legacy_rowid\" BIGINT NOT NULL DEFAULT nextval('{domain}.{seq_name}')"
            )

        # Table-level PRIMARY KEY (non-rowid-alias tables)
        if pk_cols and rowid_alias is None:
            pk_cname = safe_pg_ident(f"{tname}_pkey")
            pk_list = ", ".join(qident(c) for c in pk_cols)
            constraints.append(f"  CONSTRAINT {qident(pk_cname)} PRIMARY KEY ({pk_list})")

        # Table-level UNIQUE constraints (origin == 'u' from table DDL; origin == 'c' handled in 20_indexes.sql)
        u_idx = 0
        for u in tbl.get("uniques") or []:
            if u["origin"] != "u":
                continue
            u_idx += 1
            u_cname = safe_pg_ident(f"{tname}_u{u_idx}_key")
            u_list = ", ".join(qident(c) for c in u["cols"])
            constraints.append(f"  CONSTRAINT {qident(u_cname)} UNIQUE ({u_list})")

        # Table-level CHECK constraints translated via sqlite_expr_to_pg
        for c_idx, raw_chk in enumerate(tbl.get("checks") or [], start=1):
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

        # 30_foreign_keys.sql
        for fk_idx, fk in enumerate(tbl.get("fks") or [], start=1):
            ref_tbl = fk["ref_table"]
            if ref_tbl not in active_table_names:
                continue
            fk_cname = safe_pg_ident(f"{tname}_fk{fk_idx}")
            cols_sql = ", ".join(qident(c) for c in fk["cols"])
            ref_cols_sql = ", ".join(qident(c) for c in fk["ref_cols"])
            actions = ""
            on_del = (fk.get("on_delete") or "NO ACTION").upper()
            on_upd = (fk.get("on_update") or "NO ACTION").upper()
            if on_del != "NO ACTION":
                actions += f" ON DELETE {on_del}"
            if on_upd != "NO ACTION":
                actions += f" ON UPDATE {on_upd}"
            fk_lines.append(
                f"ALTER TABLE {q_tbl} ADD CONSTRAINT {qident(fk_cname)} "
                f"FOREIGN KEY ({cols_sql}) REFERENCES {q_dom}.{qident(ref_tbl)} ({ref_cols_sql}){actions} NOT VALID;"
            )
            fk_lines.append(f"ALTER TABLE {q_tbl} VALIDATE CONSTRAINT {qident(fk_cname)};")

        # 50_identity_setval.sql
        sqlite_seq_val = seq_map.get(tname, 0)
        if rowid_alias is not None:
            q_pk = qident(rowid_alias)
            s_lines.append(
                f"SELECT setval(\n"
                f"  pg_get_serial_sequence('{domain}.{tname}', '{rowid_alias}'),\n"
                f"  GREATEST(COALESCE((SELECT MAX({q_pk}) FROM {q_tbl}), 0), {sqlite_seq_val}, 1),\n"
                f"  GREATEST(COALESCE((SELECT MAX({q_pk}) FROM {q_tbl}), 0), {sqlite_seq_val}) > 0\n"
                f");"
            )
        elif needs_legacy_rowid:
            s_lines.append(
                f"SELECT setval(\n"
                f"  '{domain}.{seq_name}',\n"
                f"  GREATEST(COALESCE((SELECT MAX(\"legacy_rowid\") FROM {q_tbl}), 0), {sqlite_seq_val}, 1),\n"
                f"  GREATEST(COALESCE((SELECT MAX(\"legacy_rowid\") FROM {q_tbl}), 0), {sqlite_seq_val}) > 0\n"
                f");"
            )

    # Explicit indexes from logical schema (20_indexes.sql)
    for idx in logical.get("indexes") or []:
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
    p = argparse.ArgumentParser(description="S0-2 PostgreSQL 16 DDL bundle generator from S0-1 logical schemas.")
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
