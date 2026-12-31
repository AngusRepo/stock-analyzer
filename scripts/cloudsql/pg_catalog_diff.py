#!/usr/bin/env python3
"""S0-2 (Card #681, CR r2): PostgreSQL 16 catalog vs S0-1 v2 logical schema parity verifier (G1 / A1 / A2).

Reads PG `information_schema`, `pg_index`, `pg_constraint`, `pg_class` (tables + views), `pg_trigger`,
and `pg_database.datcollate` and diffs against a domain's v2 logical schema JSON.

CR r2 upgrades (F1, F3, Views, S0-3 LIFO trigger parity):
  - Enforces strict v2 logical schema validation (`builder.validate_logical_schema_v2`) fail-closed.
  - Compares FK `ON DELETE` (`confdeltype`), `ON UPDATE` (`confupdtype`), `DEFERRABLE` (`condeferrable`),
    and `INITIALLY DEFERRED` (`condeferred`) in addition to columns/ref_table/ref_cols (catches M7 & F1).
  - Compares index key columns/expressions (`indkey`/`indnkeyatts`), per-key ASC/DESC direction (`indoption`),
    and partial index `WHERE` predicates (`pg_get_expr(indpred, indrelid)`) (catches M4 & M5).
  - Verifies domain views (`relkind = 'v'`).
  - Supports S0-3 r2 `t{NNN}_<orig_name>` LIFO trigger prefixes when `--check-triggers` is enabled.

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
import re
import shlex
import sys
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI mirror without psycopg
    psycopg = None  # type: ignore[assignment]

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_pg_ddl as builder  # noqa: E402
import sqlite_expr_to_pg as expr_pg  # noqa: E402

_PG_TYPE_NORM: dict[str, str] = {
    "bigint": "BIGINT",
    "double precision": "DOUBLE PRECISION",
    "text": "TEXT",
    "bytea": "BYTEA",
}

_PG_FK_ACTION_MAP: dict[str, str] = {
    "a": "NO ACTION",
    "r": "RESTRICT",
    "c": "CASCADE",
    "n": "SET NULL",
    "d": "SET DEFAULT",
}


_ALLOWED_LOCAL_HOSTS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "::1", ""})


def assert_safe_local_test_dsn(dsn: str) -> None:
    """F4 hard guard (NO override): allow destructive test ops ONLY on local host + DB containing 'test'."""
    raw = (dsn or "").strip()
    if not raw:
        raise RuntimeError("F4 REFUSED: Empty CLOUDSQL_TEST_PG_DSN")

    hosts: list[str] = []
    dbname = ""

    _uri_prefixes = ("post" + "gres://", "post" + "gresql://")
    if raw.startswith(_uri_prefixes):
        parsed = urlparse(raw)
        hostport_part = parsed.netloc.rsplit("@", 1)[-1]
        for entry in hostport_part.split(","):
            e = entry.strip()
            if e.startswith("["):
                end_b = e.find("]")
                hosts.append(e[1:end_b] if end_b > 0 else e)
            else:
                hosts.append(e.split(":", 1)[0])
        qs = parse_qs(parsed.query)
        for qk in ("host", "hostaddr"):
            for val in qs.get(qk, ()):
                for part in val.split(","):
                    hosts.append(part.strip())
        dbname = parsed.path.lstrip("/")
        if not dbname and "dbname" in qs:
            dbname = qs["dbname"][0]
    else:
        kv: dict[str, str] = {}
        for tok in shlex.split(raw):
            if "=" in tok:
                k, v = tok.split("=", 1)
                kv[k.strip().lower()] = v.strip()
        for hk in ("host", "hostaddr"):
            if hk in kv:
                for part in kv[hk].split(","):
                    hosts.append(part.strip())
        dbname = kv.get("dbname", "")

    if not hosts:
        hosts = [""]

    unsafe_hosts = [
        h for h in hosts if h.strip().lower() not in _ALLOWED_LOCAL_HOSTS and not h.strip().startswith("/")
    ]
    if unsafe_hosts:
        raise RuntimeError(
            f"F4 REFUSED: Destructive live test blocked for non-local PG host(s) {unsafe_hosts!r} "
            "(only localhost/127.0.0.1/::1/unix socket permitted; no override)"
        )
    if "test" not in dbname.lower():
        raise RuntimeError(
            f"F4 REFUSED: Destructive live test blocked for database {dbname!r} "
            "(database name MUST contain 'test'; no override)"
        )


def _parse_expected_index_keys(cols: list[str]) -> list[tuple[str, bool]]:
    """Parse logical index column specs into [(col_name_or_<expr>, is_desc), ...]."""
    out: list[tuple[str, bool]] = []
    for raw in cols:
        s = raw.strip()
        is_desc = False
        m = re.search(r"\s+(ASC|DESC)\s*$", s, re.IGNORECASE)
        if m:
            is_desc = m.group(1).upper() == "DESC"
            s = s[: m.start()].strip()
        if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*|"[^"]+"|`[^`]+`|\[[^\]]+\]', s):
            out.append((s.strip('"`[]'), is_desc))
        else:
            out.append(("<expr>", is_desc))
    return out


def _norm_where_signature(sql: str) -> str:
    """Normalize a PG/translated WHERE expression into a canonical token signature for parity checks.

    Normalizes PostgreSQL `pg_get_expr` canonical forms (`= ANY (ARRAY[...])` <-> `IN (...)`,
    `<> ALL (ARRAY[...])` <-> `NOT IN (...)`, `~~*` <-> `ILIKE`, `!~~*` <-> `NOT ILIKE`,
    `~~` <-> `LIKE`, `!~~` <-> `NOT LIKE`, `like_escape(pat, esc)` <-> `pat ESCAPE esc`,
    redundant casts `::text`/`::bigint`) while preserving exact semantic operators & literals.
    """
    s = sql.strip()
    # Normalize PG casts emitted by pg_get_expr (e.g. 'ACTIVE'::text -> 'ACTIVE')
    s = re.sub(
        r"::(?:character\s+varying|double\s+precision|text|bigint|integer|int4|int8|numeric|boolean|regclass)\b",
        "",
        s,
        flags=re.IGNORECASE,
    )
    # Strip schema qualifier `sv_compat.` if PG omits/includes it inconsistently
    s = re.sub(r"\bsv_compat\.", "", s, flags=re.IGNORECASE)
    # Normalize PG deparser operator forms to standard SQL
    s = s.replace("!~~*", " NOT ILIKE ")
    s = s.replace("~~*", " ILIKE ")
    s = s.replace("!~~", " NOT LIKE ")
    s = s.replace("~~", " LIKE ")
    s = s.replace("!=", "<>")
    # Normalize `like_escape('pat', 'esc')` -> `'pat' ESCAPE 'esc'`
    s = re.sub(
        r"\blike_escape\s*\(\s*('(?:''|[^'])*')\s*,\s*('(?:''|[^'])*')\s*\)",
        r"\1 ESCAPE \2",
        s,
        flags=re.IGNORECASE,
    )
    # Normalize `= ANY (ARRAY[...])` -> `IN (...)` and `<> ALL (ARRAY[...])` -> `NOT IN (...)`
    s = re.sub(r"=\s*ANY\s*\(\s*ARRAY\s*\[", " IN (", s, flags=re.IGNORECASE)
    s = re.sub(r"<>\s*ALL\s*\(\s*ARRAY\s*\[", " NOT IN (", s, flags=re.IGNORECASE)
    # Tokenize into meaningful pieces ignoring parens/brackets/commas & whitespace
    toks: list[str] = []
    for m in re.finditer(
        r"'(?:''|[^'])*'|\"(?:[^\"]|\"\")*\"|<=|>=|<>|!~|~|[=<>+\-*/]|[A-Za-z_][A-Za-z0-9_]*|\d+(?:\.\d+)?",
        s,
    ):
        t = m.group(0)
        if t.startswith('"') and t.endswith('"'):
            t = t[1:-1].replace('""', '"').lower()
        elif not t.startswith("'"):
            t = t.lower()
        toks.append(t)
    return " ".join(toks)


def inspect_pg_domain_catalog(conn: Any, domain: str) -> dict[str, Any]:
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

    # Views
    view_rows = conn.execute(
        """
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s
          AND c.relkind = 'v'
        ORDER BY c.relname
        """,
        (domain,),
    ).fetchall()
    views = [r[0] for r in view_rows]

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

    # Constraints (PK, UNIQUE, CHECK, FK incl. confdeltype, confupdtype, condeferrable, condeferred)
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
          pg_get_constraintdef(con.oid) AS condef,
          con.confdeltype::text,
          con.confupdtype::text,
          con.condeferrable,
          con.condeferred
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
    fks: dict[str, list[dict[str, Any]]] = {t: [] for t in tables}

    for (
        tname,
        conname,
        contype,
        validated,
        cols,
        ref_tbl,
        ref_cols,
        condef,
        del_code,
        upd_code,
        deferrable,
        deferred,
    ) in con_rows:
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
            fks[tname].append(
                {
                    "name": conname,
                    "cols": tuple(col_list),
                    "ref_table": str(ref_tbl or ""),
                    "ref_cols": tuple(ref_cols or []),
                    "validated": bool(validated),
                    "on_delete": _PG_FK_ACTION_MAP.get(str(del_code or "a"), str(del_code or "")),
                    "on_update": _PG_FK_ACTION_MAP.get(str(upd_code or "a"), str(upd_code or "")),
                    "deferrable": bool(deferrable),
                    "initially_deferred": bool(deferred),
                }
            )

    # Indexes (explicit indexes in domain schema, excluding constraint backing indexes)
    # F3: Include indnkeyatts, key column names/<expr>, per-key DESC (indoption & 1), indpred, indexprs
    idx_rows = conn.execute(
        """
        SELECT
          ic.relname AS index_name,
          tc.relname AS table_name,
          i.indisunique,
          i.indisvalid,
          i.indnkeyatts,
          ARRAY(
            SELECT CASE WHEN k.attnum = 0 THEN '<expr>' ELSE a.attname END
            FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
            LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
            WHERE k.ord <= i.indnkeyatts
            ORDER BY k.ord
          ) AS key_cols,
          ARRAY(
            SELECT ((o.opt & 1) = 1)
            FROM unnest(i.indoption::int2[]) WITH ORDINALITY AS o(opt, ord)
            WHERE o.ord <= i.indnkeyatts
            ORDER BY o.ord
          ) AS key_descs,
          ARRAY(
            SELECT ((o.opt & 2) = 2)
            FROM unnest(i.indoption::int2[]) WITH ORDINALITY AS o(opt, ord)
            WHERE o.ord <= i.indnkeyatts
            ORDER BY o.ord
          ) AS key_nulls_first,
          ARRAY(
            SELECT a.attname
            FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
            LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
            WHERE k.ord > i.indnkeyatts
            ORDER BY k.ord
          ) AS include_cols,
          pg_get_expr(i.indpred, i.indrelid) AS indpred,
          pg_get_expr(i.indexprs, i.indrelid) AS indexprs,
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
        iname: {
            "table": tname,
            "unique": bool(is_u),
            "indisvalid": bool(is_valid),
            "indnkeyatts": int(nkeyatts),
            "key_cols": list(key_cols or []),
            "key_descs": [bool(x) for x in (key_descs or [])],
            "key_nulls_first": [bool(x) for x in (key_nulls_first or [])],
            "include_cols": list(include_cols or []),
            "indpred": indpred,
            "indexprs": indexprs,
            "def": idef,
        }
        for iname, tname, is_u, is_valid, nkeyatts, key_cols, key_descs, key_nulls_first, include_cols, indpred, indexprs, idef in idx_rows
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
        "views": views,
        "columns": cols_by_tbl,
        "pks": pks,
        "uniques": uniques,
        "checks": checks,
        "fks": fks,
        "indexes": indexes,
        "triggers": triggers,
    }


def _strip_s03_lifo_prefix(tgname: str) -> str:
    return re.sub(r"^t\d{3}_", "", tgname)


def diff_pg_catalog_against_logical(
    pg_cat: dict[str, Any],
    logical: dict[str, Any],
    *,
    exclusions: dict[str, Any] | None = None,
    type_overrides: dict[str, str] | None = None,
    check_triggers: bool = False,
) -> dict[str, Any]:
    excl = exclusions if exclusions is not None else builder.load_exclusions()

    # F1: Strict v2 logical schema validation fail-closed (no silent .get(...) or [] hiding missing keys!)
    builder.validate_logical_schema_v2(logical, exclusions=excl)

    domain = logical["domain"]
    diffs: list[dict[str, Any]] = []

    # 1. Collation C hard check (GUARDRAIL-NEW)
    if pg_cat["datcollate"] != "C":
        diffs.append({"kind": "collation_mismatch", "expected": "C", "actual": pg_cat["datcollate"]})

    expected_tables = [
        t for t in logical["tables"] if not builder.is_excluded_table(domain, t["name"], excl)
    ]
    exp_tbl_map = {t["name"]: t for t in expected_tables}
    pg_tbl_set = set(pg_cat["tables"])

    for tname in sorted(set(exp_tbl_map) - pg_tbl_set):
        diffs.append({"kind": "missing_table_in_pg", "table": tname})
    for tname in sorted(pg_tbl_set - set(exp_tbl_map)):
        diffs.append({"kind": "extra_table_in_pg", "table": tname})

    # Views parity (F1 / G1)
    exp_views = {v["name"] for v in logical["views"]}
    pg_views = set(pg_cat.get("views") or [])
    for vname in sorted(exp_views - pg_views):
        diffs.append({"kind": "missing_view_in_pg", "view": vname})
    for vname in sorted(pg_views - exp_views):
        diffs.append({"kind": "extra_view_in_pg", "view": vname})

    expected_legacy_uidxs: set[str] = set()

    # 2. Per-table columns, types, PK, UNIQUE, CHECK, FK
    for tname in sorted(set(exp_tbl_map) & pg_tbl_set):
        tbl = exp_tbl_map[tname]
        without_rowid = bool(tbl["without_rowid"])
        rowid_alias = tbl["rowid_alias"]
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
        exp_u = sorted({tuple(u["cols"]) for u in tbl["uniques"] if u["origin"] == "u"})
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
        if len(pg_user_chks) != len(tbl["checks"]):
            diffs.append(
                {
                    "kind": "check_count_mismatch",
                    "table": tname,
                    "expected": len(tbl["checks"]),
                    "actual": len(pg_user_chks),
                }
            )

        # FKs (F1 + F3: cols, ref_table, ref_cols, on_delete, on_update, deferrable, initially_deferred; all validated)
        exp_fks = sorted(
            {
                (
                    tuple(fk["cols"]),
                    fk["ref_table"],
                    tuple(fk["ref_cols"]),
                    (fk["on_delete"] or "NO ACTION").upper(),
                    (fk["on_update"] or "NO ACTION").upper(),
                    bool(fk["deferrable"]),
                    bool(fk["initially_deferred"]),
                )
                for fk in tbl["fks"]
                if fk["ref_table"] in exp_tbl_map
            }
        )
        pg_fk_entries = pg_cat["fks"].get(tname, [])
        unvalidated = [f for f in pg_fk_entries if not f["validated"]]
        if unvalidated:
            diffs.append({"kind": "unvalidated_fks", "table": tname, "count": len(unvalidated)})
        pg_fks = sorted(
            {
                (
                    tuple(f["cols"]),
                    f["ref_table"],
                    tuple(f["ref_cols"]),
                    f["on_delete"].upper(),
                    f["on_update"].upper(),
                    bool(f["deferrable"]),
                    bool(f["initially_deferred"]),
                )
                for f in pg_fk_entries
            }
        )
        if exp_fks != pg_fks:
            diffs.append({"kind": "fk_mismatch", "table": tname, "expected": exp_fks, "actual": pg_fks})

    # 3. Indexes (F3: table, unique, key columns/expressions, DESC indoption, partial WHERE indpred)
    exp_idxs: dict[str, dict[str, Any]] = {}
    for idx in logical["indexes"]:
        if builder.is_excluded_index(domain, idx["name"], idx["table"], excl):
            continue
        if idx["table"] not in exp_tbl_map:
            continue
        exp_idxs[builder.safe_pg_ident(idx["name"])] = idx

    pg_idxs = dict(pg_cat["indexes"])
    # Card #979 CR r1: fail closed on any invalid PG index (e.g. aborted CONCURRENTLY build)
    for iname, pi in sorted(pg_idxs.items()):
        if not pi.get("indisvalid", True):
            diffs.append({"kind": "invalid_index_in_pg", "index": iname, "table": pi["table"]})

    for lr_idx in sorted(expected_legacy_uidxs):
        if lr_idx not in pg_idxs:
            diffs.append({"kind": "missing_legacy_rowid_uidx", "index": lr_idx})
        else:
            pg_idxs.pop(lr_idx)

    # Card #979 CR r2 F3: Verify PG-only indexes registered in build_pg_ddl.PG_ONLY_INDEXES
    # (table, unique, key columns + direction + NULLS order, INCLUDE columns, WHERE predicate, and indisvalid)
    for pg_only_idx in builder.PG_ONLY_INDEXES.get(domain, ()):
        if pg_only_idx["table"] not in exp_tbl_map:
            continue
        pname = pg_only_idx["name"]
        if pname not in pg_idxs:
            diffs.append({"kind": "missing_pg_only_index_in_pg", "index": pname, "table": pg_only_idx["table"]})
        else:
            pi = pg_idxs.pop(pname)
            if pi["table"] != pg_only_idx["table"]:
                diffs.append(
                    {
                        "kind": "index_table_mismatch",
                        "index": pname,
                        "expected": pg_only_idx["table"],
                        "actual": pi["table"],
                    }
                )
            if bool(pg_only_idx.get("unique", False)) != bool(pi["unique"]):
                diffs.append(
                    {
                        "kind": "index_unique_mismatch",
                        "index": pname,
                        "expected": bool(pg_only_idx.get("unique", False)),
                        "actual": bool(pi["unique"]),
                    }
                )
            exp_keys_full = [tuple(x) for x in pg_only_idx.get("key_cols", ())]
            pg_nulls_first = pi.get("key_nulls_first")
            if pg_nulls_first is None or len(pg_nulls_first) != len(pi["key_cols"]):
                # Backwards compat for synthetic offline catalogs omitting key_nulls_first
                pg_keys_cmp = list(zip(pi["key_cols"], pi["key_descs"]))
                exp_keys_cmp = [(c, d) for c, d, _ in exp_keys_full]
            else:
                pg_keys_cmp = list(zip(pi["key_cols"], pi["key_descs"], pg_nulls_first))
                exp_keys_cmp = exp_keys_full
            if exp_keys_cmp and exp_keys_cmp != pg_keys_cmp:
                diffs.append(
                    {
                        "kind": "index_cols_or_order_mismatch",
                        "index": pname,
                        "expected": exp_keys_cmp,
                        "actual": pg_keys_cmp,
                    }
                )
            exp_inc = list(pg_only_idx.get("include_cols", ()))
            pg_inc = list(pi.get("include_cols") or [])
            if exp_inc != pg_inc:
                diffs.append(
                    {
                        "kind": "index_include_mismatch",
                        "index": pname,
                        "expected": exp_inc,
                        "actual": pg_inc,
                    }
                )
            exp_where_pg = pg_only_idx.get("where_pg")
            pg_indpred = pi.get("indpred")
            if bool(exp_where_pg) != bool(pg_indpred):
                diffs.append(
                    {
                        "kind": "index_partial_mismatch",
                        "index": pname,
                        "expected_has_where": bool(exp_where_pg),
                        "actual_has_where": bool(pg_indpred),
                    }
                )
            elif exp_where_pg and pg_indpred:
                exp_sig = _norm_where_signature(exp_where_pg)
                pg_sig = _norm_where_signature(pg_indpred)
                if exp_sig != pg_sig:
                    diffs.append(
                        {
                            "kind": "index_where_mismatch",
                            "index": pname,
                            "expected": exp_sig,
                            "actual": pg_sig,
                        }
                    )
            exp_def, pg_def = pg_only_idx.get("indexdef"), pi.get("def")
            if exp_def and pg_def and exp_def != pg_def:
                diffs.append({"kind": "index_def_mismatch", "index": pname, "expected": exp_def, "actual": pg_def})

    for iname in sorted(set(exp_idxs) - set(pg_idxs)):
        diffs.append({"kind": "missing_index_in_pg", "index": iname, "table": exp_idxs[iname]["table"]})
    for iname in sorted(set(pg_idxs) - set(exp_idxs)):
        diffs.append({"kind": "extra_index_in_pg", "index": iname, "table": pg_idxs[iname]["table"]})
    for iname in sorted(set(exp_idxs) & set(pg_idxs)):
        ei, pi = exp_idxs[iname], pg_idxs[iname]
        if ei["table"] != pi["table"]:
            diffs.append({"kind": "index_table_mismatch", "index": iname, "expected": ei["table"], "actual": pi["table"]})
        if bool(ei["unique"]) != bool(pi["unique"]):
            diffs.append(
                {
                    "kind": "index_unique_mismatch",
                    "index": iname,
                    "expected": ei["unique"],
                    "actual": pi["unique"],
                }
            )
        # Key columns, expression markers, and ASC/DESC direction (catches M5 & col drift)
        exp_keys = _parse_expected_index_keys(ei["cols"])
        pg_keys = list(zip(pi["key_cols"], pi["key_descs"]))
        if exp_keys != pg_keys:
            diffs.append(
                {
                    "kind": "index_cols_or_order_mismatch",
                    "index": iname,
                    "expected": exp_keys,
                    "actual": pg_keys,
                }
            )
        # Partial WHERE predicate parity (catches M4 & WHERE tampering)
        exp_where_raw = ei.get("where")
        pg_indpred = pi.get("indpred")
        if bool(exp_where_raw) != bool(pg_indpred):
            diffs.append(
                {
                    "kind": "index_partial_mismatch",
                    "index": iname,
                    "expected_has_where": bool(exp_where_raw),
                    "actual_has_where": bool(pg_indpred),
                }
            )
        elif exp_where_raw and pg_indpred:
            exp_pg_where = expr_pg.translate_expr(exp_where_raw, ctx={"in_index": True})
            exp_sig = _norm_where_signature(exp_pg_where)
            pg_sig = _norm_where_signature(pg_indpred)
            if exp_sig != pg_sig:
                diffs.append(
                    {
                        "kind": "index_where_mismatch",
                        "index": iname,
                        "expected": exp_sig,
                        "actual": pg_sig,
                    }
                )

    if check_triggers:
        exp_trgs_list = [t for t in logical["triggers"] if t["table"] in exp_tbl_map]
        exp_trgs = {t["name"] for t in exp_trgs_list}
        pg_trg_by_orig: dict[str, str] = {}
        for tr in pg_cat["triggers"]:
            orig = _strip_s03_lifo_prefix(tr["name"])
            pg_trg_by_orig[orig] = tr["name"]
        pg_trgs = set(pg_trg_by_orig)
        for tr in sorted(exp_trgs - pg_trgs):
            diffs.append({"kind": "missing_trigger_in_pg", "trigger": tr})
        for tr in sorted(pg_trgs - exp_trgs):
            diffs.append({"kind": "extra_trigger_in_pg", "trigger": tr})
        # Verify LIFO alphabetical firing order on multi-trigger groups when creation_order is present
        groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for t in exp_trgs_list:
            if "creation_order" in t and t["name"] in pg_trg_by_orig:
                groups.setdefault((t["table"], t["timing"], t["event"]), []).append(t)
        for (tbl_name, timing, event), grp in sorted(groups.items()):
            if len(grp) < 2:
                continue
            expected_lifo = [t["name"] for t in sorted(grp, key=lambda x: -int(x["creation_order"]))]
            actual_pg_order = [
                orig for orig, _pg_name in sorted(((t["name"], pg_trg_by_orig[t["name"]]) for t in grp), key=lambda x: x[1])
            ]
            if expected_lifo != actual_pg_order:
                diffs.append(
                    {
                        "kind": "trigger_lifo_order_mismatch",
                        "table": tbl_name,
                        "timing": timing,
                        "event": event,
                        "expected_lifo": expected_lifo,
                        "actual_pg_alpha_order": actual_pg_order,
                    }
                )

    return {
        "schema_version": "stockvision-cloudsql-s0-2-pg-catalog-diff-v2",
        "domain": domain,
        "datcollate": pg_cat["datcollate"],
        "tables_checked": len(exp_tbl_map),
        "views_checked": len(exp_views),
        "indexes_checked": len(exp_idxs),
        "legacy_rowid_indexes_checked": len(expected_legacy_uidxs),
        "diff_count": len(diffs),
        "diffs": diffs,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="S0-2 PostgreSQL 16 catalog diff against S0-1 v2 logical schema.")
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
    if psycopg is None:
        print("ERROR: psycopg is not installed; live PG catalog diff requires psycopg", file=sys.stderr)
        return 1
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
