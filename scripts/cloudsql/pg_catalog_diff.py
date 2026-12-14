#!/usr/bin/env python3
"""S0-2 (Card #681): PostgreSQL 16 catalog vs S0-1 logical schema parity verifier (G1 / A1 / A2).

Reads PG `information_schema`, `pg_indexes`, `pg_constraint`, `pg_trigger`, and `pg_database.datcollate`
and diffs against a domain's logical schema JSON.

Allowed differences ONLY:
  - `s1_exclusions.json` (excluded_tables, excluded_indexes, system tables/indexes)
  - The 17 redundant D1 indexes (`build_pg_ddl.REDUNDANT_INDEXES_17`)
  - `legacy_rowid` column & `<tbl>_legacy_rowid_uidx` unique index on non-alias, non-WITHOUT-ROWID tables
  - Auto-generated NaN CHECK constraints (`*_not_nan`) on DOUBLE PRECISION columns
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_pg_ddl as builder  # noqa: E402

_PG_TYPE_NORM: dict[str, str] = {
    "bigint": "BIGINT",
    "double precision": "DOUBLE PRECISION",
    "text": "TEXT",
    "bytea": "BYTEA",
}


def inspect_pg_domain_catalog(conn: psycopg.Connection, domain: str) -> dict[str, Any]:
    """Read live PG 16 catalog metadata for one domain schema."""
    datcollate = conn.execute(
        "SELECT datcollate FROM pg_database WHERE datname = current_database()"
    ).fetchone()[0]

    # Tables (base tables + partitioned tables, excluding child partitions)
    tbl_rows = conn.execute(
        """
        SELECT c.relname, c.relkind
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s
          AND c.relkind IN ('r', 'p')
          AND NOT c.relispartition
        ORDER BY c.relname
        """,
        (domain,),
    ).fetchall()
    tables = [r[0] for r in tbl_rows]

    # Columns
    col_rows = conn.execute(
        """
        SELECT table_name, column_name, data_type, is_nullable, is_identity, ordinal_position
        FROM information_schema.columns
        WHERE table_schema = %s
        ORDER BY table_name, ordinal_position
        """,
        (domain,),
    ).fetchall()
    cols_by_tbl: dict[str, list[dict[str, Any]]] = {t: [] for t in tables}
    for tname, cname, dtype, nullable, is_ident, ord_pos in col_rows:
        if tname in cols_by_tbl:
            cols_by_tbl[tname].append(
                {
                    "name": cname,
                    "pg_type": _PG_TYPE_NORM.get(dtype.lower(), dtype.upper()),
                    "notnull": nullable == "NO",
                    "is_identity": is_ident == "YES",
                    "ordinal_position": int(ord_pos),
                }
            )

    # Constraints (PK, UNIQUE, CHECK, FK)
    con_rows = conn.execute(
        """
        SELECT
          c.relname AS table_name,
          con.conname,
          con.contype,
          con.convalidated,
          ARRAY(
            SELECT a.attname
            FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
            JOIN pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum
            ORDER BY k.ord
          ) AS cols,
          ref_c.relname AS ref_table,
          ARRAY(
            SELECT a.attname
            FROM unnest(con.confkey) WITH ORDINALITY AS k(attnum, ord)
            JOIN pg_attribute a ON a.attrelid = con.confrelid AND a.attnum = k.attnum
            ORDER BY k.ord
          ) AS ref_cols,
          pg_get_constraintdef(con.oid) AS condef
        FROM pg_constraint con
        JOIN pg_class c ON c.oid = con.conrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_class ref_c ON ref_c.oid = con.confrelid
        WHERE n.nspname = %s AND NOT c.relispartition
        ORDER BY c.relname, con.conname
        """,
        (domain,),
    ).fetchall()

    pks: dict[str, list[str]] = {}
    uniques: dict[str, list[tuple[str, ...]]] = {t: [] for t in tables}
    checks: dict[str, list[dict[str, str]]] = {t: [] for t in tables}
    fks: dict[str, list[tuple[tuple[str, ...], str, tuple[str, ...], bool]]] = {t: [] for t in tables}

    for tname, conname, contype, validated, cols, ref_tbl, ref_cols, condef in con_rows:
        if tname not in cols_by_tbl:
            continue
        col_list = list(cols or [])
        if contype == "p":
            pks[tname] = col_list
        elif contype == "u":
            uniques[tname].append(tuple(col_list))
        elif contype == "c":
            checks[tname].append({"name": conname, "def": condef})
        elif contype == "f":
            fks[tname].append((tuple(col_list), str(ref_tbl or ""), tuple(ref_cols or []), bool(validated)))

    # Indexes (explicit indexes in domain schema, excluding constraint backing indexes)
    idx_rows = conn.execute(
        """
        SELECT
          ic.relname AS index_name,
          tc.relname AS table_name,
          i.indisunique,
          pg_get_indexdef(i.indexrelid) AS indexdef
        FROM pg_index i
        JOIN pg_class ic ON ic.oid = i.indexrelid
        JOIN pg_class tc ON tc.oid = i.indrelid
        JOIN pg_namespace n ON n.oid = tc.relnamespace
        LEFT JOIN pg_constraint con ON con.conindid = i.indexrelid
        WHERE n.nspname = %s
          AND NOT tc.relispartition
          AND con.oid IS NULL
        ORDER BY ic.relname
        """,
        (domain,),
    ).fetchall()
    indexes = {
        iname: {"table": tname, "unique": bool(is_u), "def": idef}
        for iname, tname, is_u, idef in idx_rows
    }

    # Triggers (non-internal)
    trg_rows = conn.execute(
        """
        SELECT tg.tgname, tc.relname
        FROM pg_trigger tg
        JOIN pg_class tc ON tc.oid = tg.tgrelid
        JOIN pg_namespace n ON n.oid = tc.relnamespace
        WHERE n.nspname = %s AND NOT tg.tgisinternal AND NOT tc.relispartition
        ORDER BY tg.tgname
        """,
        (domain,),
    ).fetchall()
    triggers = [{"name": r[0], "table": r[1]} for r in trg_rows]

    return {
        "domain": domain,
        "datcollate": datcollate,
        "tables": tables,
        "columns": cols_by_tbl,
        "pks": pks,
        "uniques": uniques,
        "checks": checks,
        "fks": fks,
        "indexes": indexes,
        "triggers": triggers,
    }


def diff_pg_catalog_against_logical(
    pg_cat: dict[str, Any],
    logical: dict[str, Any],
    *,
    exclusions: dict[str, Any] | None = None,
    type_overrides: dict[str, str] | None = None,
    check_triggers: bool = False,
) -> dict[str, Any]:
    excl = exclusions if exclusions is not None else builder.load_exclusions()
    domain = logical["domain"]
    diffs: list[dict[str, Any]] = []

    # 1. Collation C hard check (GUARDRAIL-NEW)
    if pg_cat["datcollate"] != "C":
        diffs.append({"kind": "collation_mismatch", "expected": "C", "actual": pg_cat["datcollate"]})

    expected_tables = [
        t for t in (logical.get("tables") or []) if not builder.is_excluded_table(domain, t["name"], excl)
    ]
    exp_tbl_map = {t["name"]: t for t in expected_tables}
    pg_tbl_set = set(pg_cat["tables"])

    for tname in sorted(set(exp_tbl_map) - pg_tbl_set):
        diffs.append({"kind": "missing_table_in_pg", "table": tname})
    for tname in sorted(pg_tbl_set - set(exp_tbl_map)):
        diffs.append({"kind": "extra_table_in_pg", "table": tname})

    expected_legacy_uidxs: set[str] = set()

    # 2. Per-table columns, types, PK, UNIQUE, CHECK, FK
    for tname in sorted(set(exp_tbl_map) & pg_tbl_set):
        tbl = exp_tbl_map[tname]
        without_rowid = bool(tbl["without_rowid"])
        rowid_alias = tbl.get("rowid_alias")
        needs_legacy_rowid = (not without_rowid) and (rowid_alias is None)
        if needs_legacy_rowid:
            expected_legacy_uidxs.add(builder.safe_pg_ident(f"{tname}_legacy_rowid_uidx"))

        pg_cols = {c["name"]: c for c in pg_cat["columns"][tname]}
        exp_cols = {c["name"]: c for c in tbl["columns"]}

        # Allow legacy_rowid ONLY when needs_legacy_rowid is True
        extra_cols = set(pg_cols) - set(exp_cols)
        if needs_legacy_rowid and "legacy_rowid" in extra_cols:
            lr = pg_cols["legacy_rowid"]
            if lr["pg_type"] != "BIGINT" or not lr["notnull"]:
                diffs.append({"kind": "legacy_rowid_attr_mismatch", "table": tname, "actual": lr})
            extra_cols.remove("legacy_rowid")
        elif needs_legacy_rowid and "legacy_rowid" not in pg_cols:
            diffs.append({"kind": "missing_legacy_rowid", "table": tname})

        for c in sorted(extra_cols):
            diffs.append({"kind": "extra_column_in_pg", "table": tname, "column": c})
        for c in sorted(set(exp_cols) - set(pg_cols)):
            diffs.append({"kind": "missing_column_in_pg", "table": tname, "column": c})

        nan_expected = 0
        pk_cols = [c["name"] for c in sorted(tbl["columns"], key=lambda x: x["pk_pos"]) if c["pk_pos"] > 0]
        for cname in sorted(set(exp_cols) & set(pg_cols)):
            ec, pc = exp_cols[cname], pg_cols[cname]
            exp_pg_type = builder.map_column_type(domain, tname, cname, ec["decl_type"], type_overrides)
            if exp_pg_type == "DOUBLE PRECISION":
                nan_expected += 1
            if pc["pg_type"] != exp_pg_type:
                diffs.append(
                    {"kind": "column_type_mismatch", "table": tname, "column": cname, "expected": exp_pg_type, "actual": pc["pg_type"]}
                )
            exp_notnull = bool(ec["notnull"] or (cname in pk_cols))
            if pc["notnull"] != exp_notnull:
                diffs.append(
                    {"kind": "column_notnull_mismatch", "table": tname, "column": cname, "expected": exp_notnull, "actual": pc["notnull"]}
                )
            if rowid_alias == cname and not pc["is_identity"]:
                diffs.append({"kind": "missing_identity_on_rowid_alias", "table": tname, "column": cname})

        # PK check
        pg_pk = pg_cat["pks"].get(tname, [])
        if pk_cols != pg_pk:
            diffs.append({"kind": "pk_mismatch", "table": tname, "expected": pk_cols, "actual": pg_pk})

        # Table-level UNIQUE (origin == 'u')
        exp_u = sorted({tuple(u["cols"]) for u in tbl.get("uniques") or [] if u["origin"] == "u"})
        pg_u = sorted(set(pg_cat["uniques"].get(tname, [])))
        if exp_u != pg_u:
            diffs.append({"kind": "unique_mismatch", "table": tname, "expected": exp_u, "actual": pg_u})

        # CHECK count: logical checks + auto NaN checks
        pg_chks = pg_cat["checks"].get(tname, [])
        pg_nan_chks = [c for c in pg_chks if c["name"].endswith("_not_nan") or "'NaN'::double precision" in c["def"]]
        pg_user_chks = [c for c in pg_chks if c not in pg_nan_chks]
        if len(pg_nan_chks) != nan_expected:
            diffs.append(
                {"kind": "nan_check_count_mismatch", "table": tname, "expected": nan_expected, "actual": len(pg_nan_chks)}
            )
        if len(pg_user_chks) != len(tbl.get("checks") or []):
            diffs.append(
                {
                    "kind": "check_count_mismatch",
                    "table": tname,
                    "expected": len(tbl.get("checks") or []),
                    "actual": len(pg_user_chks),
                }
            )

        # FKs (all must be validated)
        exp_fks = sorted(
            {
                (tuple(fk["cols"]), fk["ref_table"], tuple(fk["ref_cols"]))
                for fk in (tbl.get("fks") or [])
                if fk["ref_table"] in exp_tbl_map
            }
        )
        pg_fk_entries = pg_cat["fks"].get(tname, [])
        unvalidated = [f for f in pg_fk_entries if not f[3]]
        if unvalidated:
            diffs.append({"kind": "unvalidated_fks", "table": tname, "count": len(unvalidated)})
        pg_fks = sorted({(f[0], f[1], f[2]) for f in pg_fk_entries})
        if exp_fks != pg_fks:
            diffs.append({"kind": "fk_mismatch", "table": tname, "expected": exp_fks, "actual": pg_fks})

    # 3. Indexes
    exp_idxs: dict[str, dict[str, Any]] = {}
    for idx in logical.get("indexes") or []:
        if builder.is_excluded_index(domain, idx["name"], idx["table"], excl):
            continue
        if idx["table"] not in exp_tbl_map:
            continue
        exp_idxs[builder.safe_pg_ident(idx["name"])] = idx

    pg_idxs = dict(pg_cat["indexes"])
    for lr_idx in sorted(expected_legacy_uidxs):
        if lr_idx not in pg_idxs:
            diffs.append({"kind": "missing_legacy_rowid_uidx", "index": lr_idx})
        else:
            pg_idxs.pop(lr_idx)

    for iname in sorted(set(exp_idxs) - set(pg_idxs)):
        diffs.append({"kind": "missing_index_in_pg", "index": iname, "table": exp_idxs[iname]["table"]})
    for iname in sorted(set(pg_idxs) - set(exp_idxs)):
        diffs.append({"kind": "extra_index_in_pg", "index": iname, "table": pg_idxs[iname]["table"]})
    for iname in sorted(set(exp_idxs) & set(pg_idxs)):
        if bool(exp_idxs[iname]["unique"]) != bool(pg_idxs[iname]["unique"]):
            diffs.append(
                {
                    "kind": "index_unique_mismatch",
                    "index": iname,
                    "expected": exp_idxs[iname]["unique"],
                    "actual": pg_idxs[iname]["unique"],
                }
            )

    if check_triggers:
        exp_trgs = {t["name"] for t in (logical.get("triggers") or []) if t["table"] in exp_tbl_map}
        pg_trgs = {t["name"] for t in pg_cat["triggers"]}
        for tr in sorted(exp_trgs - pg_trgs):
            diffs.append({"kind": "missing_trigger_in_pg", "trigger": tr})
        for tr in sorted(pg_trgs - exp_trgs):
            diffs.append({"kind": "extra_trigger_in_pg", "trigger": tr})

    return {
        "schema_version": "stockvision-cloudsql-s0-2-pg-catalog-diff-v1",
        "domain": domain,
        "datcollate": pg_cat["datcollate"],
        "tables_checked": len(exp_tbl_map),
        "indexes_checked": len(exp_idxs),
        "legacy_rowid_indexes_checked": len(expected_legacy_uidxs),
        "diff_count": len(diffs),
        "diffs": diffs,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="S0-2 PostgreSQL 16 catalog diff against S0-1 logical schema.")
    p.add_argument("--domain", required=True)
    p.add_argument("--logical", type=Path, required=True)
    p.add_argument("--dsn", default=None, help="PG DSN (defaults to CLOUDSQL_TEST_PG_DSN env).")
    p.add_argument("--exclusions", type=Path, default=None)
    p.add_argument("--check-triggers", action="store_true")
    p.add_argument("--out", type=Path, default=None)
    args = p.parse_args(argv)

    dsn = (args.dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        print("ERROR: CLOUDSQL_TEST_PG_DSN not set and --dsn omitted (fail-closed per SPEC §3 #5)", file=sys.stderr)
        return 1

    logical = json.loads(args.logical.read_text(encoding="utf-8"))
    excl = builder.load_exclusions(args.exclusions)
    with psycopg.connect(dsn) as conn:
        pg_cat = inspect_pg_domain_catalog(conn, args.domain)
    report = diff_pg_catalog_against_logical(
        pg_cat, logical, exclusions=excl, check_triggers=args.check_triggers
    )
    txt = json.dumps(report, indent=2, ensure_ascii=False) + "\n"
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(txt, encoding="utf-8")
    else:
        print(txt)
    return 0 if report["diff_count"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
