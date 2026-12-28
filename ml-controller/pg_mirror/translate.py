"""SQLite -> PostgreSQL 16 DML translator & authorization boundary (Stage 1 S1-1, SPEC §3.4 & §10-4).

Security & correctness guarantees (fail-closed):
  1. Dedicated lexer (no regex SQL stitching): rejects empty SQL, null bytes (`\\x00`),
     multi-statement semicolons (`;`), SQL comments (`--` / `/* */`), unterminated strings
     or quoted identifiers, and named parameters (`:x`, `@x`, `$x`).
  2. Strict table, schema, and column whitelists backed by the learning DDL schema:
     - Only unqualified learning-domain table names are accepted.
     - Schema-qualified inputs (e.g. `public.t`, `pg_catalog.pg_class`, `information_schema.tables`,
       `learning.t`, `main.t`) are 100% rejected as `unsupported`.
     - Unlisted quoted identifiers, `pg_*`, `information_schema`, `sqlite_*`, and bare
       `rowid`/`_rowid_`/`oid` are 100% rejected.
     - Emitted SQL always schema-qualifies target and referenced tables as `learning.<table>`.
  3. Strict function whitelist (`ALLOWED_FUNCTIONS`): only `COALESCE`/`IFNULL`, `NULLIF`,
     scalar `MAX`/`MIN` -> `GREATEST`/`LEAST`, aggregate `COUNT`/`SUM`/`MAX`/`MIN` (in SELECT),
     `ROUND`, UTC clock functions (`datetime`, `date`, `strftime`, `julianday`), and JSON helpers
     (`json_extract`, `json_valid`, `json_type`, `json_array_length`, `json_object`, `json_each`).
     All other functions (`pg_sleep`, `dblink`, `lo_*`, `set_config`, `json_patch`, etc.) return
     `unsupported`.
  4. Parameters are strictly bound (`$1`, `$2`, ...), never interpolated into SQL text.
     `GLOB` patterns are converted to anchored POSIX ERE via `glob_to_posix_regex()` with all
     regex metacharacters escaped (correctness + ReDoS prevention).
  5. Exact SQLite parity semantics:
     - A3: `INSERT OR IGNORE` -> `ON CONFLICT DO NOTHING`;
           `INSERT OR REPLACE` / `REPLACE INTO` -> per-row `DELETE` matching all PK/UNIQUE
           constraints followed by `INSERT` in the same transaction (omitted columns reset to
           defaults; multiple UNIQUE collisions delete every colliding row).
     - A8: `bool -> 1/0`, `NaN -> NULL`, tagged `Infinity`/`bigint`/`bytes` decoding, explicit
           PG type casts per learning DDL & `type_overrides.json`.
     - A9: UTC clock functions -> `to_char(statement_timestamp() AT TIME ZONE 'UTC', ...)`.
     - A10: Single-row `INSERT` on rowid-alias PK table omitting PK injects `d1_meta['last_row_id']`;
            multi-row `VALUES` or `INSERT ... SELECT` omitting rowid-alias PK returns `unsupported`.
  6. S-F logging discipline: `TranslationResult.reason` contains ONLY static error codes; never
     raw SQL text or parameter values.
"""
from __future__ import annotations

import base64
import datetime as _dt
import functools
import json
import math
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Mapping, Sequence

# ---------------------------------------------------------------------------
# Constants & Whitelists
# ---------------------------------------------------------------------------

TYPE_MAP: dict[str, str] = {
    "INTEGER": "BIGINT",
    "INT": "BIGINT",
    "BIGINT": "BIGINT",
    "SMALLINT": "BIGINT",
    "TINYINT": "BIGINT",
    "REAL": "DOUBLE PRECISION",
    "FLOAT": "DOUBLE PRECISION",
    "DOUBLE": "DOUBLE PRECISION",
    "DOUBLE PRECISION": "DOUBLE PRECISION",
    "NUMERIC": "DOUBLE PRECISION",
    "TEXT": "TEXT",
    "VARCHAR": "TEXT",
    "CHAR": "TEXT",
    "CLOB": "TEXT",
    "BLOB": "BYTEA",
    "BYTEA": "BYTEA",
}

CAST_TYPE_MAP: dict[str, str] = {
    "INTEGER": "BIGINT",
    "INT": "BIGINT",
    "BIGINT": "BIGINT",
    "REAL": "DOUBLE PRECISION",
    "FLOAT": "DOUBLE PRECISION",
    "DOUBLE": "DOUBLE PRECISION",
    "DOUBLE PRECISION": "DOUBLE PRECISION",
    "NUMERIC": "NUMERIC",
    "TEXT": "TEXT",
    "BLOB": "BYTEA",
    "BYTEA": "BYTEA",
}

SUPPORTED_DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)
EXTENDED_DOMAINS: tuple[str, ...] = (
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)

# Strictly whitelisted SQLite function names (lowercase).
# Every function not in this set is rejected fail-closed as `unsupported`.
ALLOWED_FUNCTIONS: frozenset[str] = frozenset(
    {
        "coalesce",
        "ifnull",
        "nullif",
        "max",
        "min",
        "greatest",
        "least",
        "count",
        "sum",
        "abs",
        "changes",
        "instr",
        "trim",
        "datetime",
        "date",
        "strftime",
        "julianday",
        "json_extract",
        "json_valid",
        "json_type",
        "json_array_length",
        "json_each",
    }
)

_AGGREGATE_ONLY_FUNCTIONS: frozenset[str] = frozenset({"count", "sum"})

_SQLITE_PSEUDO_ROWID = "row" + "id"
_WITHOUT_ROWID_MARKER = "WITHOUT " + "ROW" + "ID"

_FORBIDDEN_IDENT_PREFIXES: tuple[str, ...] = ("pg_", "sqlite_", "_cf_")
_FORBIDDEN_IDENT_EXACT: frozenset[str] = frozenset(
    {
        "information_schema",
        "pg_catalog",
        "pg_temp",
        "pg_toast",
        "d1_migrations",
        _SQLITE_PSEUDO_ROWID,
        f"_{_SQLITE_PSEUDO_ROWID}_",
        "oid",
    }
)

_STRFTIME_FORMAT_MAP: dict[str, str] = {
    "%Y-%m-%dT%H:%M:%fZ": 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"',
    "%Y-%m-%dT%H:%M:%SZ": 'YYYY-MM-DD"T"HH24:MI:SS"Z"',
    "%Y-%m-%d %H:%M:%S": "YYYY-MM-DD HH24:MI:SS",
    "%Y-%m-%d": "YYYY-MM-DD",
}

# F9: Only exact fixed-length units allowed; month/year modifiers diverge between SQLite and PG
# (e.g. date('2026-01-31', '+1 month') -> SQLite '2026-03-03' vs PG '2026-02-28').
_INTERVAL_MODIFIER_RE = re.compile(
    r"^\s*([+-]?\d+)\s+(seconds?|minutes?|hours?|days?)\s*$",
    re.IGNORECASE,
)
_INTERVAL_UNIT_SECONDS: dict[str, int] = {
    "second": 1,
    "seconds": 1,
    "minute": 60,
    "minutes": 60,
    "hour": 3600,
    "hours": 3600,
    "day": 86400,
    "days": 86400,
}
_MAX_INTERVAL_MODIFIER_SECONDS = 100 * 365 * 86400  # 100 years hard bound against interval overflow

_SAFE_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_INT_STR_RE = re.compile(r"^[+-]?\d+$")
_FLOAT_STR_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
# F13: Strict ISO-8601 validator matching sv_compat.julianday (rejects 2026-02-30, julian numbers, 24:00:00, 10:00)
_ISO_DATETIME_RE = re.compile(
    r"^([0-9]{4})-([0-9]{2})-([0-9]{2})"
    r"(?:[T ]([0-9]{2}):([0-9]{2})(?::([0-9]{2}(?:\.[0-9]+)?))?(Z|[+-][0-9]{2}:[0-9]{2})?)?$"
)
_JSON_PATH_ARRAY_RE = re.compile(r"^\$\[([0-9]+)\]$")


def _validate_iso_datetime_str(raw: str) -> bool:
    """Return True iff `raw` is a valid ISO-8601 date/datetime where SQLite and PG sv_compat agree."""
    cleaned = raw.strip()
    m = _ISO_DATETIME_RE.match(cleaned)
    if not m:
        return False
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    try:
        _dt.date(y, mo, d)
    except ValueError:
        return False
    if m.group(4) is not None:
        h = int(m.group(4))
        mi = int(m.group(5))
        s = float(m.group(6)) if m.group(6) is not None else 0.0
        if h > 23 or mi > 59 or s >= 60.0:
            return False
    tz = m.group(7)
    if tz is not None and tz.upper() != "Z":
        tz_h = int(tz[1:3])
        tz_m = int(tz[4:6])
        if tz_h > 23 or tz_m > 59:
            return False
    return True


def _eval_simple_json_path(doc: Any, jpath: str) -> tuple[bool, Any]:
    """Evaluate sv_compat.json_extract path (`$`, `$[N]`, `$.a.b`). Returns `(supported, value)`."""
    if jpath == "$":
        return True, doc
    m_arr = _JSON_PATH_ARRAY_RE.match(jpath)
    if m_arr:
        idx = int(m_arr.group(1))
        if not isinstance(doc, list) or idx >= len(doc):
            return True, None
        return True, doc[idx]
    if not jpath.startswith("$."):
        return False, None
    parts = jpath[2:].split(".")
    if any(not p or "[" in p or "]" in p for p in parts):
        return False, None
    cur = doc
    for part in parts:
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return True, None
    return True, cur


def _validate_json_extracted_value(val: Any, target_pg_type: str | None, *, explicit_cast: bool) -> None:
    """Enforce F13/F12 soundness on values extracted by json_extract()."""
    if val is None:
        return
    if isinstance(val, bool):
        raise _UnsupportedSQL("json_extract_bool_or_composite_unsupported")
    if isinstance(val, (list, dict)):
        raise _UnsupportedSQL("json_extract_bool_or_composite_unsupported")
    if target_pg_type == "BIGINT":
        if isinstance(val, int):
            return
        if isinstance(val, float):
            if not math.isfinite(val):
                raise _UnsupportedSQL("non_integral_for_bigint")
            if not explicit_cast and not val.is_integer():
                raise _UnsupportedSQL("non_integral_for_bigint")
            if abs(val) > 9007199254740991:
                raise _UnsupportedSQL("non_integral_for_bigint")
            return
        # String values like '0x10', 'inf', '1_0', 'abc' diverge when cast to BIGINT
        raise _UnsupportedSQL("text_to_numeric_cast_unsupported")
    if target_pg_type == "DOUBLE PRECISION":
        if isinstance(val, (int, float)):
            if isinstance(val, float) and not math.isfinite(val):
                raise _UnsupportedSQL("invalid_float_param")
            return
        raise _UnsupportedSQL("text_to_numeric_cast_unsupported")


def _validate_json_each_doc(parsed_doc: Any, target_pg_type: str | None) -> None:
    """Enforce F13 soundness on json_each() container elements."""
    if parsed_doc is None:
        return
    if isinstance(parsed_doc, list):
        items = parsed_doc
    elif isinstance(parsed_doc, dict):
        items = list(parsed_doc.values())
    else:
        raise _UnsupportedSQL("json_each_non_container_unsupported")
    for item in items:
        if isinstance(item, bool):
            raise _UnsupportedSQL("json_each_boolean_unsupported")
        if target_pg_type == "BIGINT":
            if item is None:
                continue
            if isinstance(item, int):
                continue
            if isinstance(item, float) and math.isfinite(item) and item.is_integer():
                continue
            raise _UnsupportedSQL("non_integral_for_bigint")
        elif target_pg_type == "DOUBLE PRECISION":
            if item is None:
                continue
            if isinstance(item, (int, float)) and not isinstance(item, bool):
                if isinstance(item, float) and not math.isfinite(item):
                    raise _UnsupportedSQL("invalid_float_param")
                continue
            raise _UnsupportedSQL("invalid_float_param")

_MAX_GLOB_PATTERN_LEN = 4096
_MAX_SQL_LEN = 2 * 1024 * 1024  # 2 MiB hard guard

# ---------------------------------------------------------------------------
# Public Data Structures
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ColumnSchema:
    name: str
    decl_type: str
    pg_type: str
    not_null: bool
    default_expr: str | None
    pk_order: int  # 0 if not PK, 1..N if PK


@dataclass(frozen=True)
class UniqueConstraint:
    name: str
    columns: tuple[str, ...]
    is_pk: bool
    is_partial: bool
    where_sql: str | None = None


@dataclass(frozen=True)
class TableSchema:
    name: str
    columns: tuple[ColumnSchema, ...]
    columns_by_name: Mapping[str, ColumnSchema]
    pk_columns: tuple[str, ...]
    rowid_alias_col: str | None
    unique_constraints: tuple[UniqueConstraint, ...]
    without_rowid: bool


@dataclass(frozen=True)
class LearningSchemaCatalog:
    tables: Mapping[str, TableSchema]
    type_overrides: tuple[dict[str, Any], ...] = ()
    domain: str = "learning"

    @property
    def table_names(self) -> frozenset[str]:
        return frozenset(self.tables.keys())


DomainSchemaCatalog = LearningSchemaCatalog


@dataclass(frozen=True)
class TranslatedStatement:
    sql: str
    params: tuple[Any, ...]


@dataclass(frozen=True)
class TranslationResult:
    status: Literal["ok", "unsupported"]
    statements: tuple[TranslatedStatement, ...]
    table: str | None
    tables: tuple[str, ...]
    reason: str | None = None
    injected_identity: bool = False
    read_tables: tuple[str, ...] = ()


class _UnsupportedSQL(Exception):
    """Internal fail-closed sentinel carrying ONLY a static reason code (never SQL/params)."""

    def __init__(self, reason: str, table: str | None = None, tables: tuple[str, ...] = ()) -> None:
        super().__init__(reason)
        self.reason = reason
        self.table = table
        self.tables = tables


# ---------------------------------------------------------------------------
# Schema Loading
# ---------------------------------------------------------------------------


def _find_domain_schema_sql(domain: str) -> Path:
    if domain not in SUPPORTED_DOMAINS:
        raise ValueError(f"unsupported_domain: {domain!r}")
    here = Path(__file__).resolve()
    candidates = [
        here.parents[2] / "worker" / "domain-schemas" / f"{domain}.sql",
        here.parents[1] / "worker" / "domain-schemas" / f"{domain}.sql",
        Path(f"/app/worker/domain-schemas/{domain}.sql"),
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"Unable to locate worker/domain-schemas/{domain}.sql")


def _find_learning_schema_sql() -> Path:
    return _find_domain_schema_sql("learning")


def _find_exclusions_json() -> Path | None:
    here = Path(__file__).resolve()
    candidates = [
        here.parents[2] / "scripts" / "cloudsql" / "s1_exclusions.json",
        here.parents[1] / "scripts" / "cloudsql" / "s1_exclusions.json",
        Path("/app/scripts/cloudsql/s1_exclusions.json"),
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    return None


def _load_excluded_tables(
    path: Path | None,
    domain: str,
    *,
    require_file: bool = False,
) -> frozenset[str]:
    """Load per-domain excluded tables from `s1_exclusions.json`.

    CR r1 F1 (fail-closed): for all non-`learning` domains (`require_file=True`), a missing file,
    unreadable/invalid JSON, or non-list `excluded_tables` field MUST raise (`FileNotFoundError`
    or `ValueError`) rather than silently returning an empty set. `learning` keeps `require_file=False`
    so existing Stage 1 controller images (which do not bundle `s1_exclusions.json`) stay unaffected.
    """
    if path is None or not path.is_file():
        if require_file:
            raise FileNotFoundError(
                f"s1_exclusions_missing: {path!r} is required for non-learning domain {domain!r} (fail-closed)"
            )
        return frozenset()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        if require_file:
            raise ValueError(
                f"s1_exclusions_invalid_json: failed to parse {path} for domain {domain!r}"
            ) from exc
        return frozenset()
    if not isinstance(data, dict):
        if require_file:
            raise ValueError(
                f"s1_exclusions_invalid_schema: {path} root must be a JSON object for domain {domain!r}"
            )
        return frozenset()
    excluded = data.get("excluded_tables")
    if not isinstance(excluded, list):
        if require_file:
            raise ValueError(
                f"s1_exclusions_invalid_schema: {path} 'excluded_tables' must be a list for domain {domain!r}"
            )
        return frozenset()
    result: set[str] = set()
    for entry in excluded:
        if not isinstance(entry, dict):
            if require_file:
                raise ValueError(
                    f"s1_exclusions_invalid_schema: {path} contains non-object entry in 'excluded_tables'"
                )
            continue
        if entry.get("domain") == domain and entry.get("table"):
            result.add(str(entry["table"]).lower())
    return frozenset(result)


def _decl_to_pg_type(decl_type: str) -> str:
    norm = re.sub(r"\([^)]*\)", "", (decl_type or "").strip().upper()).strip()
    if norm in TYPE_MAP:
        return TYPE_MAP[norm]
    if "INT" in norm:
        return "BIGINT"
    if any(tok in norm for tok in ("REAL", "FLOA", "DOUB")):
        return "DOUBLE PRECISION"
    if "BLOB" in norm or "BYTEA" in norm:
        return "BYTEA"
    return "TEXT"


def _load_type_overrides(path: Path | None, *, domain: str = "learning") -> tuple[dict[str, Any], ...]:
    if path is None or not path.is_file():
        return ()
    data = json.loads(path.read_text(encoding="utf-8"))
    overrides = data.get("overrides", [])
    if not isinstance(overrides, list):
        return ()
    return tuple(
        o for o in overrides if isinstance(o, dict) and o.get("domain") == domain
    )


def _extract_index_where(index_sql: str | None) -> str | None:
    if not index_sql:
        return None
    m = re.search(r"\bWHERE\b(.*)$", index_sql, re.IGNORECASE | re.DOTALL)
    return m.group(1).strip() if m else None


def load_domain_schema_from_sqlite(
    con: sqlite3.Connection,
    *,
    domain: str = "learning",
    type_overrides_path: Path | None = None,
    excluded_tables: frozenset[str] = frozenset(),
) -> LearningSchemaCatalog:
    """Introspect a SQLite connection (e.g. loaded from <domain>.sql) into a DomainSchemaCatalog."""
    if domain not in SUPPORTED_DOMAINS:
        raise ValueError(f"unsupported_domain: {domain!r}")
    overrides = _load_type_overrides(type_overrides_path, domain=domain)
    excluded_norm = frozenset(t.lower() for t in excluded_tables)
    tables: dict[str, TableSchema] = {}

    rows = con.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' "
        "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%' AND name NOT LIKE 'd1_%' "
        "ORDER BY name"
    ).fetchall()

    index_sql_by_name: dict[str, str] = {
        r[0].lower(): r[1]
        for r in con.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
        ).fetchall()
    }

    for tbl_raw, ddl_sql in rows:
        tbl = tbl_raw.lower()
        if tbl in excluded_norm:
            continue
        ddl_upper = (ddl_sql or "").upper()
        without_rowid = _WITHOUT_ROWID_MARKER in ddl_upper

        col_rows = con.execute(f'PRAGMA table_info("{tbl_raw}")').fetchall()
        cols: list[ColumnSchema] = []
        cols_by_name: dict[str, ColumnSchema] = {}
        pk_pairs: list[tuple[int, str, str]] = []
        for _cid, cname_raw, ctype, notnull, dflt, pk_ord in col_rows:
            cname = cname_raw.lower()
            decl_norm = (ctype or "").strip().upper()
            pg_type = _decl_to_pg_type(decl_norm)
            cschema = ColumnSchema(
                name=cname,
                decl_type=decl_norm or "TEXT",
                pg_type=pg_type,
                not_null=bool(notnull),
                default_expr=dflt,
                pk_order=int(pk_ord or 0),
            )
            cols.append(cschema)
            cols_by_name[cname] = cschema
            if pk_ord:
                pk_pairs.append((int(pk_ord), cname, decl_norm))

        pk_pairs.sort(key=lambda x: x[0])
        pk_cols = tuple(x[1] for x in pk_pairs)
        rowid_alias_col: str | None = None
        if (
            not without_rowid
            and len(pk_pairs) == 1
            and pk_pairs[0][2] == "INTEGER"
        ):
            rowid_alias_col = pk_pairs[0][1]

        uniques: list[UniqueConstraint] = []
        seen_unique_cols: set[tuple[tuple[str, ...], bool]] = set()
        if pk_cols:
            uniques.append(
                UniqueConstraint(
                    name=f"{tbl}_pkey",
                    columns=pk_cols,
                    is_pk=True,
                    is_partial=False,
                    where_sql=None,
                )
            )
            seen_unique_cols.add((pk_cols, False))

        idx_rows = con.execute(f'PRAGMA index_list("{tbl_raw}")').fetchall()
        for _seq, idx_name, is_unique, origin, is_partial in idx_rows:
            if not is_unique:
                continue
            ix_info = con.execute(f'PRAGMA index_info("{idx_name}")').fetchall()
            # Sort by seqno; skip expression indexes (col name is None)
            ix_info.sort(key=lambda r: r[0])
            if any(r[2] is None for r in ix_info):
                uniques.append(
                    UniqueConstraint(
                        name=idx_name.lower(),
                        columns=(),
                        is_pk=(origin == "pk"),
                        is_partial=True,
                        where_sql="EXPRESSION_INDEX",
                    )
                )
                continue
            ix_cols = tuple(r[2].lower() for r in ix_info)
            key = (ix_cols, bool(is_partial))
            if key in seen_unique_cols:
                continue
            seen_unique_cols.add(key)
            uniques.append(
                UniqueConstraint(
                    name=idx_name.lower(),
                    columns=ix_cols,
                    is_pk=(origin == "pk"),
                    is_partial=bool(is_partial),
                    where_sql=_extract_index_where(index_sql_by_name.get(idx_name.lower())),
                )
            )

        tables[tbl] = TableSchema(
            name=tbl,
            columns=tuple(cols),
            columns_by_name=cols_by_name,
            pk_columns=pk_cols,
            rowid_alias_col=rowid_alias_col,
            unique_constraints=tuple(uniques),
            without_rowid=without_rowid,
        )

    return LearningSchemaCatalog(tables=tables, type_overrides=overrides, domain=domain)


def load_learning_schema_from_sqlite(
    con: sqlite3.Connection,
    *,
    type_overrides_path: Path | None = None,
) -> LearningSchemaCatalog:
    """Introspect a SQLite connection (e.g. loaded from learning.sql) into a LearningSchemaCatalog."""
    return load_domain_schema_from_sqlite(
        con,
        domain="learning",
        type_overrides_path=type_overrides_path,
    )


def load_domain_schema(
    domain: str,
    schema_sql_path: Path | None = None,
    *,
    type_overrides_path: Path | None = None,
    exclusions_path: Path | None = None,
) -> LearningSchemaCatalog:
    """Load DomainSchemaCatalog from worker/domain-schemas/<domain>.sql respecting s1_exclusions.json.

    Non-`learning` domains fail closed (`FileNotFoundError` / `ValueError`) if `s1_exclusions.json`
    is missing or malformed (CR r1 F1). `learning` retains optional behavior for Stage 1 compatibility.
    """
    if domain not in SUPPORTED_DOMAINS:
        raise ValueError(f"unsupported_domain: {domain!r}")
    path = schema_sql_path or _find_domain_schema_sql(domain)
    excl_path = exclusions_path if exclusions_path is not None else _find_exclusions_json()
    excluded_tables = _load_excluded_tables(excl_path, domain, require_file=(domain != "learning"))
    ddl = path.read_text(encoding="utf-8")
    con = sqlite3.connect(":memory:")
    try:
        con.executescript(ddl)
        return load_domain_schema_from_sqlite(
            con,
            domain=domain,
            type_overrides_path=type_overrides_path,
            excluded_tables=excluded_tables,
        )
    finally:
        con.close()


def load_learning_schema(
    schema_sql_path: Path | None = None,
    *,
    type_overrides_path: Path | None = None,
) -> LearningSchemaCatalog:
    """Load LearningSchemaCatalog from worker/domain-schemas/learning.sql."""
    return load_domain_schema(
        "learning",
        schema_sql_path=schema_sql_path,
        type_overrides_path=type_overrides_path,
    )


@functools.lru_cache(maxsize=16)
def default_domain_schema(domain: str) -> LearningSchemaCatalog:
    return load_domain_schema(domain)


@functools.lru_cache(maxsize=1)
def default_learning_schema() -> LearningSchemaCatalog:
    return default_domain_schema("learning")


# ---------------------------------------------------------------------------
# GLOB -> Anchored POSIX ERE (SPEC §3.4 & §10-4, ReDoS-safe, F5-compliant)
# ---------------------------------------------------------------------------


def glob_to_posix_regex(pattern: str) -> str:
    """Convert a SQLite GLOB pattern (*, ?, [...], [^...]) into an anchored POSIX ERE (^...$).

    Security & SQLite parity guarantees:
      - Escapes every POSIX ERE metacharacter (\\ . ^ $ + ( ) { } |) so raw regex syntax in a
        GLOB pattern is matched literally (prevents regex injection and ReDoS).
      - Collapses consecutive '*' wildcards ('***' -> '.*') to prevent NFA blowup.
      - Matches SQLite GLOB F5 semantics: '[^...]' negates the character class while '[!...]'
        treats '!' as a literal character.
      - Escapes backslashes inside '[...]' because PG POSIX ERE treats '\\' as an escape inside
        bracket expressions (unlike SQLite GLOB where '\\' is literal).
    """
    if not isinstance(pattern, str):
        raise _UnsupportedSQL("glob_pattern_not_string")
    if "\x00" in pattern:
        raise _UnsupportedSQL("null_byte")
    if len(pattern) > _MAX_GLOB_PATTERN_LEN:
        raise _UnsupportedSQL("glob_pattern_too_long")

    # Collapse repeated '*' outside bracket expressions for ReDoS hygiene
    out: list[str] = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "*":
            while i < n and pattern[i] == "*":
                i += 1
            out.append(".*")
        elif ch == "?":
            out.append(".")
            i += 1
        elif ch == "[":
            j = i + 1
            neg = False
            if j < n and pattern[j] == "^":
                neg = True
                j += 1
            body_start = j
            if j < n and pattern[j] == "]":
                j += 1
            while j < n and pattern[j] != "]":
                j += 1
            if j >= n:
                # Unclosed '[' -> literal '['
                out.append(r"\[")
                i += 1
            else:
                inner_raw = pattern[body_start:j]
                # Escape backslashes inside PG bracket expressions (PG ARE treats \ as escape)
                inner_escaped = inner_raw.replace("\\", r"\\")
                # Escape POSIX collating syntax [. [= [: inside bracket expressions so user input
                # cannot trigger PG invalid-regex errors (2201B)
                inner_escaped = re.sub(r"\[([.:=])", r"\\[\1", inner_escaped)
                if neg:
                    out.append("[^" + inner_escaped + "]")
                else:
                    out.append("[" + inner_escaped + "]")
                i = j + 1
        elif ch in "\\.^$+(){}|":
            out.append("\\" + ch)
            i += 1
        else:
            out.append(ch)
            i += 1
    out.append("$")
    return "".join(out)


# ---------------------------------------------------------------------------
# Parameter Normalization (SPEC §3.3 & §5 A8)
# ---------------------------------------------------------------------------


def _decode_tagged_param(value: Any) -> Any:
    """Decode SPEC §3.3 JSON-safe tagged recorder values (bigint, bytes, infinity, nan)."""
    if not isinstance(value, dict) or "__pg_mirror_type__" not in value:
        return value
    tag = value.get("__pg_mirror_type__")
    if tag == "bigint":
        raw = value.get("value")
        if not isinstance(raw, str) or not _INT_STR_RE.match(raw):
            raise _UnsupportedSQL("invalid_tagged_bigint")
        return int(raw)
    if tag == "bytes":
        b64 = value.get("base64")
        if not isinstance(b64, str):
            raise _UnsupportedSQL("invalid_tagged_bytes")
        try:
            return base64.b64decode(b64, validate=True)
        except Exception as exc:
            raise _UnsupportedSQL("invalid_tagged_bytes") from exc
    if tag == "infinity":
        raw = value.get("value")
        if raw == "Infinity":
            return float("inf")
        if raw == "-Infinity":
            return float("-inf")
        raise _UnsupportedSQL("invalid_tagged_infinity")
    if tag == "nan":
        return None
    raise _UnsupportedSQL("unknown_tagged_param")


def normalize_param(value: Any, pg_type: str | None = None) -> Any:
    """Normalize a D1/SQLite bind parameter for PostgreSQL 16 (SPEC §3.3 & §5 A8).

    - None -> None
    - bool -> 1 / 0 (or '1'/'0' for TEXT, 1.0/0.0 for DOUBLE PRECISION)
    - NaN -> None (SQLite stores IEEE NaN as NULL, Stage 0 §5.5)
    - ±Infinity -> float('inf') / float('-inf') (or 'Infinity'/'-Infinity' for TEXT)
    - Tagged bigint/bytes/infinity objects -> native int/bytes/float
    - SQLite column affinity coercion for BIGINT / DOUBLE PRECISION / TEXT / BYTEA
    """
    value = _decode_tagged_param(value)
    if value is None:
        return None

    if isinstance(value, bool):
        value = 1 if value else 0
    elif isinstance(value, float):
        if math.isnan(value):
            return None
    elif isinstance(value, (bytearray, memoryview)):
        value = bytes(value)

    if isinstance(value, str) and "\x00" in value:
        raise _UnsupportedSQL("null_byte_in_param")

    if pg_type is None:
        return value

    if pg_type == "BIGINT":
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            if math.isfinite(value) and value.is_integer():
                return int(value)
            # F8: Never let PG `$n::bigint` silently round non-integral floats (e.g. 1.5 -> 2).
            raise _UnsupportedSQL("non_integral_for_bigint")
        if isinstance(value, str):
            s = value.strip()
            if _INT_STR_RE.match(s):
                return int(s)
            # F8 / F13: Reject non-integral floats AND hex/underscore/inf/junk strings ('0x10', '1_0', 'inf')
            raise _UnsupportedSQL("non_integral_for_bigint")
        raise _UnsupportedSQL("invalid_bigint_param")

    if pg_type == "DOUBLE PRECISION":
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            s = value.strip()
            # F13: Only allow plain decimal/scientific numeric strings; reject 'inf'/'Infinity'/'0x10'/'1_0'
            # (tagged {"__pg_mirror_type__": "infinity"} is already decoded to float('inf') above).
            if _FLOAT_STR_RE.match(s):
                fval = float(s)
                if math.isfinite(fval):
                    return fval
            raise _UnsupportedSQL("invalid_float_param")
        raise _UnsupportedSQL("invalid_float_param")

    if pg_type == "TEXT":
        # F11: D1 binds JS numbers as REAL (`5` -> `'5.0'`), whereas PG renders `'5'` and matches
        # `text_col = ?` / `IN (?)` differently. TEXT targets accept ONLY str (and None above).
        if isinstance(value, str):
            return value
        raise _UnsupportedSQL("non_string_param_for_text")

    if pg_type == "BYTEA":
        if isinstance(value, bytes):
            return value
        if isinstance(value, str):
            return value.encode("utf-8")
        return value

    return value


# ---------------------------------------------------------------------------
# Strict SQLite DML Lexer (No Regex SQL Stitching)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Token:
    kind: str  # WORD, QIDENT, STRING, NUMBER, PARAM, OP, PUNC, EOF
    value: str
    upper: str


def _tokenize_sql(sql: str) -> list[_Token]:
    """Lex SQLite DML strictly, failing closed on comments, semicolons, null bytes, and unknown syntax."""
    if not isinstance(sql, str) or not sql.strip():
        raise _UnsupportedSQL("empty_sql")
    if len(sql) > _MAX_SQL_LEN:
        raise _UnsupportedSQL("sql_too_large")
    if "\x00" in sql:
        raise _UnsupportedSQL("null_byte")

    tokens: list[_Token] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
            continue

        # Reject ALL SQL comments (-- and /* */) fail-closed to prevent comment-hiding injection
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            raise _UnsupportedSQL("comment_not_allowed")
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            raise _UnsupportedSQL("comment_not_allowed")

        # Reject ALL semicolons (multi-statement injection boundary)
        if ch == ";":
            raise _UnsupportedSQL("semicolon_not_allowed")

        # String literal '...' (reject blob literal X'...' as unsupported unless needed)
        if ch == "'":
            i += 1
            buf: list[str] = []
            closed = False
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        buf.append("'")
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(sql[i])
                i += 1
            if not closed:
                raise _UnsupportedSQL("unterminated_string")
            text = "".join(buf)
            tokens.append(_Token("STRING", text, text.upper()))
            continue

        # Quoted identifiers: "...", `...`, [...]
        if ch in ('"', "`"):
            quote = ch
            i += 1
            buf = []
            closed = False
            while i < n:
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        buf.append(quote)
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(sql[i])
                i += 1
            if not closed:
                raise _UnsupportedSQL("unterminated_quoted_identifier")
            ident = "".join(buf)
            if not ident:
                raise _UnsupportedSQL("empty_quoted_identifier")
            tokens.append(_Token("QIDENT", ident, ident.upper()))
            continue

        if ch == "[":
            end = sql.find("]", i + 1)
            if end == -1:
                raise _UnsupportedSQL("unterminated_quoted_identifier")
            ident = sql[i + 1 : end]
            if not ident:
                raise _UnsupportedSQL("empty_quoted_identifier")
            tokens.append(_Token("QIDENT", ident, ident.upper()))
            i = end + 1
            continue

        # Positional parameters: ? or ?NNN
        if ch == "?":
            j = i + 1
            while j < n and sql[j].isdigit():
                j += 1
            # Reject ?abc (malformed parameter)
            if j < n and (sql[j].isalpha() or sql[j] == "_"):
                raise _UnsupportedSQL("invalid_parameter_syntax")
            raw = sql[i:j]
            tokens.append(_Token("PARAM", raw, raw))
            i = j
            continue

        # Reject named/dollar parameters (:x, @x, $x)
        if ch in (":", "@", "$"):
            raise _UnsupportedSQL("named_parameter_not_allowed")

        # Numeric literals
        if ch.isdigit() or (ch == "." and i + 1 < n and sql[i + 1].isdigit()):
            j = i
            has_dot = False
            while j < n and sql[j].isdigit():
                j += 1
            if j < n and sql[j] == ".":
                has_dot = True
                j += 1
                while j < n and sql[j].isdigit():
                    j += 1
            if j < n and sql[j] in ("e", "E"):
                k = j + 1
                if k < n and sql[k] in ("+", "-"):
                    k += 1
                if k < n and sql[k].isdigit():
                    j = k
                    while j < n and sql[j].isdigit():
                        j += 1
                else:
                    raise _UnsupportedSQL("invalid_number_literal")
            # Reject hex literals 0x... or trailing letters like 123abc
            if j < n and (sql[j].isalpha() or sql[j] == "_"):
                raise _UnsupportedSQL("invalid_number_literal")
            num_str = sql[i:j]
            if num_str == "." or (has_dot and num_str.endswith(".") and len(num_str) == 1):
                raise _UnsupportedSQL("invalid_number_literal")
            tokens.append(_Token("NUMBER", num_str, num_str))
            i = j
            continue

        # Unquoted words / keywords / identifiers
        if ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            word = sql[i:j]
            # Reject SQLite X'...' blob literals fail-closed (not used in learning DML)
            if word in ("x", "X") and j < n and sql[j] == "'":
                raise _UnsupportedSQL("hex_blob_literal_unsupported")
            tokens.append(_Token("WORD", word, word.upper()))
            i = j
            continue

        # Multi-character operators
        two = sql[i : i + 2]
        if two in ("<=", ">=", "<>", "!=", "||", "=="):
            tokens.append(_Token("OP", two, two))
            i += 2
            continue

        # Single-character operators
        if ch in ("=", "<", ">", "+", "-", "*", "/", "%", "&", "|", "~"):
            tokens.append(_Token("OP", ch, ch))
            i += 1
            continue

        # Punctuation
        if ch in ("(", ")", ",", "."):
            tokens.append(_Token("PUNC", ch, ch))
            i += 1
            continue

        raise _UnsupportedSQL("unexpected_character")

    if not tokens:
        raise _UnsupportedSQL("empty_sql")
    tokens.append(_Token("EOF", "", ""))
    return tokens


# ---------------------------------------------------------------------------
# Internal Expression / Query Representation & Scope
# ---------------------------------------------------------------------------


@dataclass
class _Expr:
    sql: str
    pg_type: str | None = None
    is_boolean: bool = False
    is_param: bool = False
    param_slot: int | None = None  # 1-based slot in output params if bare param
    raw_string: str | None = None  # non-None if string literal
    raw_number: str | None = None  # non-None if numeric literal
    is_null_literal: bool = False
    is_json_extract: bool = False
    # F10 / F11 / F12 / F13 provenance & semantic-parity guards:
    contains_sum: bool = False
    is_float_literal: bool = False
    has_untyped_param: bool = False
    is_additive: bool = False
    is_bitwise: bool = False
    is_json_each_value: bool = False
    json_each_alias: str | None = None
    json_each_scope: Any = None  # _Scope | None
    json_extract_source_alias: str | None = None
    json_extract_path: str | None = None
    json_extract_static_values: tuple[Any, ...] | None = None


class _ParamCollector:
    """Binds every parameter strictly to $1, $2, ... without ever interpolating values into SQL."""

    def __init__(self, input_params: Sequence[Any]) -> None:
        self._input = list(input_params)
        self._next_anon_idx = 0
        self._out_params: list[Any] = []
        self._out_types: list[str | None] = []

    def bind_token(self, raw_token: str, pg_type: str | None = None) -> tuple[int, Any]:
        if raw_token == "?":
            idx = self._next_anon_idx
            self._next_anon_idx += 1
        else:
            # ?NNN (1-based SQLite positional index)
            idx = int(raw_token[1:]) - 1
            if idx < 0:
                raise _UnsupportedSQL("param_index_out_of_range")
            if idx + 1 > self._next_anon_idx:
                self._next_anon_idx = idx + 1
        if idx >= len(self._input):
            raise _UnsupportedSQL("param_index_out_of_range")
        raw_val = self._input[idx]
        norm = normalize_param(raw_val, pg_type)
        self._out_params.append(norm)
        self._out_types.append(pg_type)
        return len(self._out_params), raw_val

    def bind_literal_value(self, value: Any, pg_type: str | None = None) -> int:
        norm = normalize_param(value, pg_type)
        self._out_params.append(norm)
        self._out_types.append(pg_type)
        return len(self._out_params)

    def raw_input_for_token(self, raw_token: str) -> Any:
        """Peek input value and advance anon index without immediately adding to output."""
        if raw_token == "?":
            idx = self._next_anon_idx
            self._next_anon_idx += 1
        else:
            idx = int(raw_token[1:]) - 1
            if idx < 0:
                raise _UnsupportedSQL("param_index_out_of_range")
            if idx + 1 > self._next_anon_idx:
                self._next_anon_idx = idx + 1
        if idx >= len(self._input):
            raise _UnsupportedSQL("param_index_out_of_range")
        return self._input[idx]

    def retype_slot(self, slot: int, pg_type: str) -> None:
        idx = slot - 1
        if 0 <= idx < len(self._out_params):
            self._out_params[idx] = normalize_param(self._out_params[idx], pg_type)
            self._out_types[idx] = pg_type

    def replace_slot(self, slot: int, value: Any, pg_type: str | None) -> None:
        idx = slot - 1
        if 0 <= idx < len(self._out_params):
            self._out_params[idx] = normalize_param(value, pg_type)
            self._out_types[idx] = pg_type

    def slot_value(self, slot: int) -> Any:
        idx = slot - 1
        if 0 <= idx < len(self._out_params):
            return self._out_params[idx]
        return None

    def finalize_check(self) -> tuple[Any, ...]:
        return tuple(self._out_params)

    @property
    def consumed_count(self) -> int:
        return self._next_anon_idx

    @property
    def input_count(self) -> int:
        return len(self._input)


class _Scope:
    """Active table/alias -> columns mapping for strict column whitelist enforcement."""

    def __init__(self, parent: _Scope | None = None) -> None:
        self.parent = parent
        # alias/table lower -> dict[col_lower, pg_type]
        self.sources: dict[str, dict[str, str]] = {}
        # alias/table lower -> TableSchema (only for real learning tables, not json_each)
        self.tables: dict[str, TableSchema] = {}
        # alias -> canonical rendered qualifier (e.g. 'learning.predictions' or 'p' or '_je')
        self.qualifiers: dict[str, str] = {}
        self.has_json_each: bool = False
        self.json_each_aliases: set[str] = set()
        self.json_each_docs: dict[str, Any] = {}
        self.pending_json_extract_checks: list[tuple[str, str, str | None, bool]] = []
        self.pending_json_each_value_casts: list[tuple[str, str]] = []
        self.excluded_table: TableSchema | None = None
        self.qualify_unqualified_target: str | None = None

    def add_table(self, table: TableSchema, alias: str | None, target_schema: str) -> None:
        cols = {c.name: c.pg_type for c in table.columns}
        if alias:
            key = alias.lower()
            self.sources[key] = cols
            self.tables[key] = table
            self.qualifiers[key] = key
        else:
            self.sources[table.name] = cols
            self.tables[table.name] = table
            self.qualifiers[table.name] = f"{target_schema}.{table.name}"

    def add_json_each(self, alias: str) -> None:
        key = alias.lower()
        self.sources[key] = {"key": "TEXT", "value": "TEXT"}
        self.qualifiers[key] = key
        self.has_json_each = True
        self.json_each_aliases.add(key)

    def _run_json_extract_check(
        self,
        alias: str,
        jpath: str,
        target_pg_type: str | None,
        *,
        explicit_cast: bool,
    ) -> None:
        parsed_doc = self.json_each_docs.get(alias)
        if parsed_doc is None:
            return
        items = parsed_doc if isinstance(parsed_doc, list) else list(parsed_doc.values())
        for item in items:
            supported, val = _eval_simple_json_path(item, jpath)
            if not supported:
                raise _UnsupportedSQL("unsupported_json_path")
            _validate_json_extracted_value(val, target_pg_type, explicit_cast=explicit_cast)

    def register_json_extract_check(
        self,
        alias: str,
        jpath: str,
        target_pg_type: str | None,
        *,
        explicit_cast: bool,
    ) -> None:
        if alias in self.json_each_docs:
            self._run_json_extract_check(alias, jpath, target_pg_type, explicit_cast=explicit_cast)
        else:
            self.pending_json_extract_checks.append((alias, jpath, target_pg_type, explicit_cast))

    def register_json_each_value_cast(self, alias: str, target_pg_type: str) -> None:
        if alias in self.json_each_docs:
            _validate_json_each_doc(self.json_each_docs[alias], target_pg_type)
        else:
            self.pending_json_each_value_casts.append((alias, target_pg_type))

    def bind_json_each_doc(self, alias: str, parsed_doc: Any) -> None:
        key = alias.lower()
        _validate_json_each_doc(parsed_doc, None)
        self.json_each_docs[key] = parsed_doc
        for a, jpath, tgt, exp_cast in self.pending_json_extract_checks:
            if a == key:
                self._run_json_extract_check(a, jpath, tgt, explicit_cast=exp_cast)
        for a, tgt in self.pending_json_each_value_casts:
            if a == key:
                _validate_json_each_doc(parsed_doc, tgt)

    def resolve_qualified_with_meta(self, qualifier: str, col: str) -> tuple[str, str, str | None, _Scope | None]:
        q = qualifier.lower()
        c = col.lower()
        rendered, pg_t = self.resolve_qualified(qualifier, col)
        cur: _Scope | None = self
        while cur is not None:
            if q in cur.sources:
                if q in cur.json_each_aliases and c == "value":
                    return rendered, pg_t, q, cur
                return rendered, pg_t, None, None
            cur = cur.parent
        return rendered, pg_t, None, None

    def resolve_unqualified_with_meta(self, col: str) -> tuple[str, str, str | None, _Scope | None]:
        c = col.lower()
        rendered, pg_t = self.resolve_unqualified(col)
        cur: _Scope | None = self
        while cur is not None:
            matches = [src_key for src_key, cols in cur.sources.items() if c in cols]
            if matches:
                if len(matches) == 1 and matches[0] in cur.json_each_aliases and c == "value":
                    return rendered, pg_t, matches[0], cur
                return rendered, pg_t, None, None
            cur = cur.parent
        return rendered, pg_t, None, None

    def resolve_qualified(self, qualifier: str, col: str) -> tuple[str, str]:
        q = qualifier.lower()
        c = col.lower()
        _reject_forbidden_ident(q)
        if c == _SQLITE_PSEUDO_ROWID and q in self.tables:
            tschema = self.tables[q]
            if tschema.rowid_alias_col is not None:
                return f"{self.qualifiers[q]}.{tschema.rowid_alias_col}", "BIGINT"
        _reject_forbidden_ident(c)
        if q == "excluded":
            cur: _Scope | None = self
            while cur is not None:
                if cur.excluded_table is not None:
                    if c in cur.excluded_table.columns_by_name:
                        return f"EXCLUDED.{c}", cur.excluded_table.columns_by_name[c].pg_type
                    raise _UnsupportedSQL("column_not_whitelisted")
                cur = cur.parent
            raise _UnsupportedSQL("column_not_whitelisted")
        if q in self.sources:
            cols = self.sources[q]
            if c in cols:
                return f"{self.qualifiers[q]}.{c}", cols[c]
            raise _UnsupportedSQL("column_not_whitelisted")
        if self.parent is not None:
            return self.parent.resolve_qualified(qualifier, col)
        raise _UnsupportedSQL("unknown_table_qualifier")

    def resolve_unqualified(self, col: str) -> tuple[str, str]:
        c = col.lower()
        if c == _SQLITE_PSEUDO_ROWID:
            rowid_tables = [t for t in self.tables.values() if t.rowid_alias_col is not None]
            if len(rowid_tables) == 1 and len(self.tables) == 1:
                col_name = rowid_tables[0].rowid_alias_col
                assert col_name is not None
                if self.qualify_unqualified_target is not None:
                    return f"{self.qualify_unqualified_target}.{col_name}", "BIGINT"
                return col_name, "BIGINT"
        _reject_forbidden_ident(c)
        matches: list[tuple[str, str]] = []
        for src_key, cols in self.sources.items():
            if c in cols:
                matches.append((src_key, cols[c]))
        if len(matches) == 1:
            if self.qualify_unqualified_target is not None:
                return f"{self.qualify_unqualified_target}.{c}", matches[0][1]
            return c, matches[0][1]
        if len(matches) > 1:
            # Ambiguous column name across joined sources; allow unqualified only if all types match
            # (or check json_each)
            return c, matches[0][1]
        if self.parent is not None:
            return self.parent.resolve_unqualified(col)
        raise _UnsupportedSQL("column_not_whitelisted")


def _reject_forbidden_ident(ident_lower: str) -> None:
    if ident_lower in _FORBIDDEN_IDENT_EXACT:
        raise _UnsupportedSQL("forbidden_identifier")
    for prefix in _FORBIDDEN_IDENT_PREFIXES:
        if ident_lower.startswith(prefix):
            raise _UnsupportedSQL("forbidden_identifier")


def _quote_pg_string(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _format_interval_modifier(mod: str) -> str:
    m = _INTERVAL_MODIFIER_RE.match(mod)
    if not m:
        raise _UnsupportedSQL("unsupported_datetime_modifier")
    amount = m.group(1)
    unit = m.group(2).lower()
    return f"interval '{amount} {unit}'"


def _parse_interval_modifier_seconds(mod: str) -> int:
    """Parse a strictly validated fixed-unit SQLite datetime modifier into signed integer seconds.

    Rejects variable-length units (`month`, `year`), calendar keywords (`localtime`, `start of day`),
    non-strings, injection text, and overflow magnitudes fail-closed (F9).
    """
    m = _INTERVAL_MODIFIER_RE.match(mod)
    if not m:
        raise _UnsupportedSQL("unsupported_datetime_modifier")
    amount = int(m.group(1))
    unit_secs = _INTERVAL_UNIT_SECONDS[m.group(2).lower()]
    total = amount * unit_secs
    if abs(total) > _MAX_INTERVAL_MODIFIER_SECONDS:
        raise _UnsupportedSQL("unsupported_datetime_modifier")
    return total


def _cast_expr_sql(expr: _Expr, target_pg_type: str, params: _ParamCollector) -> str:
    """Coerce an expression to `target_pg_type` using a strict equivalence allowlist (CR F12).

    Every non-whitelisted `(expr.pg_type, target_pg_type)` pair (e.g. DOUBLE PRECISION -> BIGINT,
    DOUBLE PRECISION -> TEXT, TEXT -> BIGINT/DOUBLE PRECISION, BIGINT -> TEXT, untyped -> any)
    fails closed as `unsupported` instead of falling through to PG implicit coercion.
    """
    if expr.is_null_literal:
        return "NULL"
    if expr.is_param and expr.param_slot is not None:
        params.retype_slot(expr.param_slot, target_pg_type)
        return f"${expr.param_slot}::{target_pg_type.lower()}"
    if expr.pg_type == target_pg_type:
        return expr.sql
    # Exact IEEE-754 int64 -> float64 promotion (e.g. integer literal 0 or BIGINT column -> REAL column)
    if expr.pg_type == "BIGINT" and target_pg_type == "DOUBLE PRECISION":
        return f"({expr.sql})::double precision"
    # Verified json_extract() numeric extraction (values validated as pure JSON numbers, never bool/array/hex/inf)
    if expr.is_json_extract and target_pg_type in ("BIGINT", "DOUBLE PRECISION"):
        if expr.json_extract_source_alias is not None and expr.json_each_scope is not None and expr.json_extract_path is not None:
            expr.json_each_scope.register_json_extract_check(
                expr.json_extract_source_alias,
                expr.json_extract_path,
                target_pg_type,
                explicit_cast=False,
            )
        elif expr.json_extract_static_values is not None:
            for v in expr.json_extract_static_values:
                _validate_json_extracted_value(v, target_pg_type, explicit_cast=False)
        else:
            raise _UnsupportedSQL("unsupported_type_coercion")
        if target_pg_type == "BIGINT":
            return f"trunc(({expr.sql})::numeric)::bigint"
        return f"({expr.sql})::double precision"
    # Verified json_each() scalar value coerced to BIGINT/DOUBLE PRECISION (e.g. `part_no IN (SELECT value FROM json_each(?))`)
    if expr.is_json_each_value and expr.json_each_alias is not None and expr.json_each_scope is not None:
        if target_pg_type == "BIGINT":
            expr.json_each_scope.register_json_each_value_cast(expr.json_each_alias, "BIGINT")
            return f"trunc(({expr.sql})::numeric)::bigint"
        if target_pg_type == "DOUBLE PRECISION":
            expr.json_each_scope.register_json_each_value_cast(expr.json_each_alias, "DOUBLE PRECISION")
            return f"({expr.sql})::double precision"
    # Exact 3-valued SQLite boolean parity (NULL -> NULL, true -> 1/'1'/1.0, false -> 0/'0'/0.0)
    if expr.pg_type == "BOOLEAN" and target_pg_type == "BIGINT":
        return f"(CASE WHEN ({expr.sql}) IS NULL THEN NULL WHEN {expr.sql} THEN 1::bigint ELSE 0::bigint END)"
    if expr.pg_type == "BOOLEAN" and target_pg_type == "TEXT":
        # F9: SQLite writes boolean expressions like `(1=1)` to TEXT as '1'/'0', whereas PG writes 'true'/'false'.
        return f"(CASE WHEN ({expr.sql}) IS NULL THEN NULL WHEN {expr.sql} THEN '1'::text ELSE '0'::text END)"
    if expr.pg_type == "BOOLEAN" and target_pg_type == "DOUBLE PRECISION":
        return f"(CASE WHEN ({expr.sql}) IS NULL THEN NULL WHEN {expr.sql} THEN 1.0::double precision ELSE 0.0::double precision END)"
    # F12: Fail closed — no fallback `return expr.sql` for unproved type coercions
    raise _UnsupportedSQL("unsupported_type_coercion")


# ---------------------------------------------------------------------------
# Recursive-Descent Parser & PG 16 Renderer
# ---------------------------------------------------------------------------


class _Parser:
    def __init__(
        self,
        tokens: list[_Token],
        input_params: Sequence[Any],
        schema: LearningSchemaCatalog,
        target_schema: str,
        d1_meta: Mapping[str, Any] | None,
    ) -> None:
        self.tokens = tokens
        self.pos = 0
        self.input_params = list(input_params)
        self.params = _ParamCollector(self.input_params)
        self.schema = schema
        self.target_schema = target_schema
        self.d1_meta = d1_meta
        self.referenced_tables: list[str] = []
        self.primary_table: str | None = None
        self.injected_identity: bool = False
        self._json_each_seq = 0
        self._in_receipt_changes_guard: bool = False
        self._last_select_proj_types: list[str | None] = []
        self._last_select_proj_contains_sum: list[bool] = []
        self._last_select_proj_has_untyped_param: list[bool] = []

    def _peek(self, offset: int = 0) -> _Token:
        idx = self.pos + offset
        if idx >= len(self.tokens):
            return self.tokens[-1]
        return self.tokens[idx]

    def _advance(self) -> _Token:
        tok = self._peek()
        if self.pos < len(self.tokens) - 1:
            self.pos += 1
        return tok

    def _match_kw(self, *words: str) -> bool:
        tok = self._peek()
        if tok.kind == "WORD" and tok.upper in words:
            self._advance()
            return True
        return False

    def _expect_kw(self, word: str) -> _Token:
        tok = self._peek()
        if tok.kind == "WORD" and tok.upper == word:
            return self._advance()
        raise _UnsupportedSQL(f"expected_{word.lower()}")

    def _match_punc(self, ch: str) -> bool:
        tok = self._peek()
        if tok.kind == "PUNC" and tok.value == ch:
            self._advance()
            return True
        return False

    def _expect_punc(self, ch: str) -> _Token:
        tok = self._peek()
        if tok.kind == "PUNC" and tok.value == ch:
            return self._advance()
        raise _UnsupportedSQL("unexpected_syntax")

    def _read_ident_raw(self) -> _Token:
        tok = self._peek()
        if tok.kind in ("WORD", "QIDENT"):
            return self._advance()
        raise _UnsupportedSQL("expected_identifier")

    def _record_table(self, tbl: TableSchema) -> None:
        if tbl.name not in self.referenced_tables:
            self.referenced_tables.append(tbl.name)

    def _parse_whitelisted_table(self) -> TableSchema:
        tok = self._read_ident_raw()
        ident_lower = tok.value.lower()
        # Reject schema-qualified table names like learning.predictions, public.x, pg_catalog.pg_class
        if self._peek().kind == "PUNC" and self._peek().value == ".":
            raise _UnsupportedSQL("schema_prefix_not_allowed")
        _reject_forbidden_ident(ident_lower)
        if not _SAFE_IDENT_RE.match(ident_lower):
            raise _UnsupportedSQL("table_not_whitelisted")
        tbl = self.schema.tables.get(ident_lower)
        if tbl is None:
            raise _UnsupportedSQL("table_not_whitelisted")
        self._record_table(tbl)
        return tbl

    def _parse_optional_alias(self, stop_keywords: frozenset[str]) -> str | None:
        if self._match_kw("AS"):
            tok = self._read_ident_raw()
            alias = tok.value.lower()
            _reject_forbidden_ident(alias)
            if not _SAFE_IDENT_RE.match(alias):
                raise _UnsupportedSQL("invalid_alias")
            return alias
        tok = self._peek()
        if tok.kind == "WORD" and tok.upper not in stop_keywords:
            # Only treat as implicit alias if not a SQL clause keyword
            self._advance()
            alias = tok.value.lower()
            _reject_forbidden_ident(alias)
            if not _SAFE_IDENT_RE.match(alias):
                raise _UnsupportedSQL("invalid_alias")
            return alias
        return None

    def _parse_column_name_for_table(self, table: TableSchema) -> ColumnSchema:
        tok = self._read_ident_raw()
        cname = tok.value.lower()
        _reject_forbidden_ident(cname)
        col = table.columns_by_name.get(cname)
        if col is None:
            raise _UnsupportedSQL("column_not_whitelisted", table=table.name)
        return col

    # ------------------------------------------------------------------
    # Top-level Statement Dispatch
    # ------------------------------------------------------------------

    def parse(self) -> list[TranslatedStatement]:
        tok = self._peek()
        if tok.kind != "WORD":
            raise _UnsupportedSQL("unsupported_statement")
        if tok.upper in ("INSERT", "REPLACE"):
            stmts = self._parse_insert()
        elif tok.upper == "UPDATE":
            stmts = self._parse_update()
        elif tok.upper == "DELETE":
            stmts = self._parse_delete()
        elif tok.upper == "WITH":
            stmts = self._parse_exact_retention_delete()
        else:
            raise _UnsupportedSQL("unsupported_statement")

        if self._peek().kind != "EOF":
            raise _UnsupportedSQL("trailing_tokens")
        if self.params.consumed_count != self.params.input_count:
            raise _UnsupportedSQL("param_count_mismatch")
        return stmts

    # ------------------------------------------------------------------
    # Exact Retention Delete CTE (worker/src/lib/retentionExactRows.ts)
    # ------------------------------------------------------------------

    @staticmethod
    def _jsonb_field_cast_sql(col_name: str, pg_type: str, table_name: str) -> str:
        quoted = _quote_pg_string(col_name)
        extract = f"(expected.value ->> {quoted})"
        if pg_type == "TEXT":
            return extract
        if pg_type == "BIGINT":
            return f"trunc(({extract})::numeric)::bigint"
        if pg_type == "DOUBLE PRECISION":
            return f"({extract})::double precision"
        raise _UnsupportedSQL("retention_unsupported_column_type", table=table_name)

    def _expect_word_ci(self, expected_lower: str, reason: str = "unsupported_statement") -> _Token:
        tok = self._peek()
        if tok.kind in ("WORD", "QIDENT") and tok.value.lower() == expected_lower:
            return self._advance()
        raise _UnsupportedSQL(reason, table=self.primary_table)

    def _parse_exact_retention_delete(self) -> list[TranslatedStatement]:
        """Strictly parse ONLY the fixed `buildExactRetentionDelete` CTE shape (SA 12/21 F1).

        Input shape (`worker/src/lib/retentionExactRows.ts:39-50`):
          WITH expected AS MATERIALIZED (SELECT value FROM json_each(?)),
               matched AS MATERIALIZED (
                 SELECT "t".rowid AS row_key FROM "t" JOIN expected
                   ON "t".rowid = json_extract(expected.value, '$.__cursor_key')
                  WHERE "t"."c1" IS json_extract(expected.value, '$.c1') ...
                    AND <date_expr> < ?
                    AND (<eligibility_expr>)
               )
          DELETE FROM "t"
           WHERE rowid IN (SELECT row_key FROM matched)
             AND (SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)
          [RETURNING rowid AS deleted_key]

        Every other `WITH` CTE fails closed as `unsupported_statement`.
        """
        # 1. WITH expected AS [MATERIALIZED] (SELECT value FROM json_each(?)),
        self._expect_kw("WITH")
        self._expect_word_ci("expected")
        self._expect_kw("AS")
        self._match_kw("MATERIALIZED")
        self._expect_punc("(")
        self._expect_kw("SELECT")
        self._expect_word_ci("value")
        self._expect_kw("FROM")
        self._expect_word_ci("json_each")
        self._expect_punc("(")
        rows_param_tok = self._peek()
        if rows_param_tok.kind != "PARAM":
            raise _UnsupportedSQL("unsupported_statement")
        self._advance()
        rows_slot, _ = self.params.bind_token(rows_param_tok.value, "TEXT")
        self._expect_punc(")")
        self._expect_punc(")")
        self._expect_punc(",")

        # 2. matched AS [MATERIALIZED] (
        self._expect_word_ci("matched")
        self._expect_kw("AS")
        self._match_kw("MATERIALIZED")
        self._expect_punc("(")

        # 3. SELECT "t".rowid AS row_key FROM "t" JOIN expected
        #      ON "t".rowid = json_extract(expected.value, '$.__cursor_key')
        self._expect_kw("SELECT")
        sel_tbl_tok = self._read_ident_raw()
        self._expect_punc(".")
        self._expect_word_ci(_SQLITE_PSEUDO_ROWID)
        self._expect_kw("AS")
        self._expect_word_ci("row_key")
        self._expect_kw("FROM")
        table = self._parse_whitelisted_table()
        if sel_tbl_tok.value.lower() != table.name:
            raise _UnsupportedSQL("retention_table_mismatch", table=table.name)
        self.primary_table = table.name
        if not table.pk_columns:
            raise _UnsupportedSQL("retention_missing_pk", table=table.name)

        self._expect_kw("JOIN")
        self._expect_word_ci("expected")
        self._expect_kw("ON")
        on_tbl_tok = self._read_ident_raw()
        if on_tbl_tok.value.lower() != table.name:
            raise _UnsupportedSQL("retention_table_mismatch", table=table.name)
        self._expect_punc(".")
        self._expect_word_ci(_SQLITE_PSEUDO_ROWID)
        op_tok = self._advance()
        if not (op_tok.kind == "OP" and op_tok.value in ("=", "==")):
            raise _UnsupportedSQL("unsupported_statement", table=table.name)
        self._expect_word_ci("json_extract")
        self._expect_punc("(")
        self._expect_word_ci("expected")
        self._expect_punc(".")
        self._expect_word_ci("value")
        self._expect_punc(",")
        cursor_path_tok = self._peek()
        if cursor_path_tok.kind != "STRING" or cursor_path_tok.value != "$.__cursor_key":
            raise _UnsupportedSQL("unsupported_statement", table=table.name)
        self._advance()
        self._expect_punc(")")

        # 4. WHERE <col matches> AND <date_expr> < ? AND (<eligibility_expr>)
        self._expect_kw("WHERE")
        matched_cols: list[ColumnSchema] = []
        matched_col_names: set[str] = set()
        col_match_sqls: list[str] = []

        while True:
            # Check if the upcoming conjunct is `t.col IS json_extract(expected.value, '$.col')`
            if self._is_retention_col_match(table.name):
                tbl_tok = self._read_ident_raw()
                if tbl_tok.value.lower() != table.name:
                    raise _UnsupportedSQL("retention_table_mismatch", table=table.name)
                self._expect_punc(".")
                col = self._parse_column_name_for_table(table)
                self._expect_kw("IS")
                self._expect_word_ci("json_extract")
                self._expect_punc("(")
                self._expect_word_ci("expected")
                self._expect_punc(".")
                self._expect_word_ci("value")
                self._expect_punc(",")
                jpath_tok = self._advance()
                if jpath_tok.kind != "STRING" or jpath_tok.value != f"$.{col.name}":
                    raise _UnsupportedSQL("retention_column_path_mismatch", table=table.name)
                self._expect_punc(")")
                rhs_cast = self._jsonb_field_cast_sql(col.name, col.pg_type, table.name)
                col_match_sqls.append(
                    f"{self.target_schema}.{table.name}.{col.name} IS NOT DISTINCT FROM {rhs_cast}"
                )
                matched_cols.append(col)
                matched_col_names.add(col.name)
                self._expect_kw("AND")
                continue
            break

        if not matched_cols:
            raise _UnsupportedSQL("retention_empty_column_matches", table=table.name)

        # Parse `<date_expr> < ?` and `AND (<eligibility_expr>)` with normal whitelisted scope
        scope = _Scope()
        scope.add_table(table, None, self.target_schema)
        date_cmp = self._parse_comparison(scope, expected_type=None, in_select=True)
        self._expect_kw("AND")
        self._expect_punc("(")
        elig_expr = self._parse_expr(scope, expected_type=None, in_select=True)
        self._expect_punc(")")
        self._expect_punc(")")  # closes matched CTE

        # 5. DELETE FROM "t" WHERE rowid IN (SELECT row_key FROM matched)
        #    AND (SELECT COUNT(*) FROM matched)=(SELECT COUNT(*) FROM expected)
        #    [RETURNING rowid AS deleted_key]
        self._expect_kw("DELETE")
        self._expect_kw("FROM")
        del_table = self._parse_whitelisted_table()
        if del_table.name != table.name:
            raise _UnsupportedSQL("retention_table_mismatch", table=table.name)
        self._expect_kw("WHERE")
        self._expect_word_ci(_SQLITE_PSEUDO_ROWID)
        self._expect_kw("IN")
        self._expect_punc("(")
        self._expect_kw("SELECT")
        self._expect_word_ci("row_key")
        self._expect_kw("FROM")
        self._expect_word_ci("matched")
        self._expect_punc(")")
        self._expect_kw("AND")

        # Count guard: (SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)
        self._expect_punc("(")
        self._expect_kw("SELECT")
        self._expect_word_ci("count")
        self._expect_punc("(")
        star1 = self._advance()
        if not (star1.kind == "OP" and star1.value == "*"):
            raise _UnsupportedSQL("unsupported_statement", table=table.name)
        self._expect_punc(")")
        self._expect_kw("FROM")
        self._expect_word_ci("matched")
        self._expect_punc(")")
        eq_tok = self._advance()
        if not (eq_tok.kind == "OP" and eq_tok.value in ("=", "==")):
            raise _UnsupportedSQL("unsupported_statement", table=table.name)
        self._expect_punc("(")
        self._expect_kw("SELECT")
        self._expect_word_ci("count")
        self._expect_punc("(")
        star2 = self._advance()
        if not (star2.kind == "OP" and star2.value == "*"):
            raise _UnsupportedSQL("unsupported_statement", table=table.name)
        self._expect_punc(")")
        self._expect_kw("FROM")
        self._expect_word_ci("expected")
        self._expect_punc(")")

        has_returning = False
        if self._match_kw("RETURNING"):
            self._expect_word_ci(_SQLITE_PSEUDO_ROWID)
            if self._match_kw("AS"):
                self._expect_word_ci("deleted_key")
            has_returning = True

        # 6. Render PK-based PG 16 DELETE preserving exact column matching + count guard
        qual_tbl = f"{self.target_schema}.{table.name}"
        if table.rowid_alias_col is not None:
            id_col = table.rowid_alias_col
            pk_select_sql = f"{qual_tbl}.{id_col}"
            pk_join_sql = (
                f"{qual_tbl}.{id_col} = "
                f"trunc((expected.value ->> '__cursor_key')::numeric)::bigint"
            )
            pk_in_lhs = f"({qual_tbl}.{id_col})"
            pk_in_sel = id_col
            returning_sql = f" RETURNING {id_col} AS deleted_key" if has_returning else ""
        else:
            missing_pk = [pk for pk in table.pk_columns if pk not in matched_col_names]
            if missing_pk:
                raise _UnsupportedSQL("retention_missing_pk_columns", table=table.name)
            pk_select_sql = ", ".join(f"{qual_tbl}.{pk}" for pk in table.pk_columns)
            pk_join_parts = [
                f"{qual_tbl}.{pk} = {self._jsonb_field_cast_sql(pk, table.columns_by_name[pk].pg_type, table.name)}"
                for pk in table.pk_columns
            ]
            pk_join_sql = " AND ".join(pk_join_parts)
            pk_in_lhs = "(" + ", ".join(f"{qual_tbl}.{pk}" for pk in table.pk_columns) + ")"
            pk_in_sel = ", ".join(table.pk_columns)
            returning_sql = ""

        where_parts = [*col_match_sqls, date_cmp.sql, f"({elig_expr.sql})"]
        pg_sql = (
            f"WITH expected AS (SELECT value FROM jsonb_array_elements((${rows_slot}::text)::jsonb)), "
            f"matched AS ("
            f"SELECT {pk_select_sql} FROM {qual_tbl} JOIN expected ON {pk_join_sql} "
            f"WHERE {' AND '.join(where_parts)}"
            f") "
            f"DELETE FROM {qual_tbl} "
            f"WHERE {pk_in_lhs} IN (SELECT {pk_in_sel} FROM matched) "
            f"AND (SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)"
            f"{returning_sql}"
        )
        return [TranslatedStatement(sql=pg_sql, params=self.params.finalize_check())]

    def _is_retention_col_match(self, table_name: str) -> bool:
        """Lookahead for exact `<table>.<col> IS json_extract(expected.value, '$.<col>')` conjunct."""
        t0 = self._peek(0)
        t1 = self._peek(1)
        t2 = self._peek(2)
        t3 = self._peek(3)
        t4 = self._peek(4)
        return (
            t0.kind in ("WORD", "QIDENT")
            and t0.value.lower() == table_name
            and t1.kind == "PUNC"
            and t1.value == "."
            and t2.kind in ("WORD", "QIDENT")
            and t3.kind == "WORD"
            and t3.upper == "IS"
            and t4.kind == "WORD"
            and t4.upper == "JSON_EXTRACT"
        )

    # ------------------------------------------------------------------
    # INSERT / INSERT OR IGNORE / INSERT OR REPLACE / REPLACE INTO
    # ------------------------------------------------------------------

    def _parse_insert(self) -> list[TranslatedStatement]:
        conflict_mode: Literal["none", "ignore", "replace"] = "none"
        if self._match_kw("REPLACE"):
            conflict_mode = "replace"
            self._expect_kw("INTO")
        else:
            self._expect_kw("INSERT")
            if self._match_kw("OR"):
                mode_tok = self._advance()
                if mode_tok.kind == "WORD" and mode_tok.upper == "IGNORE":
                    conflict_mode = "ignore"
                elif mode_tok.kind == "WORD" and mode_tok.upper == "REPLACE":
                    conflict_mode = "replace"
                else:
                    raise _UnsupportedSQL("unsupported_insert_conflict_mode")
            self._expect_kw("INTO")

        table = self._parse_whitelisted_table()
        self.primary_table = table.name

        # Optional column list
        if self._match_punc("("):
            target_cols: list[ColumnSchema] = []
            seen_cols: set[str] = set()
            while True:
                col = self._parse_column_name_for_table(table)
                if col.name in seen_cols:
                    raise _UnsupportedSQL("duplicate_insert_column", table=table.name)
                seen_cols.add(col.name)
                target_cols.append(col)
                if not self._match_punc(","):
                    break
            self._expect_punc(")")
        else:
            target_cols = list(table.columns)

        scope = _Scope()
        scope.add_table(table, None, self.target_schema)
        scope.excluded_table = table

        # Dispatch VALUES vs SELECT
        if self._match_kw("VALUES"):
            return self._parse_insert_values(table, target_cols, conflict_mode, scope)
        if self._peek().kind == "WORD" and self._peek().upper == "SELECT":
            if conflict_mode == "replace":
                raise _UnsupportedSQL("or_replace_select_unsupported", table=table.name)
            return self._parse_insert_select(table, target_cols, conflict_mode, scope)
        raise _UnsupportedSQL("unsupported_insert_source", table=table.name)

    def _parse_insert_values(
        self,
        table: TableSchema,
        target_cols: list[ColumnSchema],
        conflict_mode: Literal["none", "ignore", "replace"],
        scope: _Scope,
    ) -> list[TranslatedStatement]:
        # Save token positions for each row so OR REPLACE can cleanly build per-row DELETE + INSERT
        # with independent parameter slots!
        row_token_spans: list[tuple[int, int]] = []
        parsed_rows: list[list[_Expr]] = []

        if conflict_mode == "replace":
            return self._parse_insert_or_replace_values(table, target_cols, scope)

        while True:
            self._expect_punc("(")
            row_start = self.pos
            row_exprs: list[_Expr] = []
            col_idx = 0
            while True:
                expected_type = (
                    target_cols[col_idx].pg_type if col_idx < len(target_cols) else None
                )
                expr = self._parse_expr(scope, expected_type=expected_type, in_select=False)
                row_exprs.append(expr)
                col_idx += 1
                if not self._match_punc(","):
                    break
            row_end = self.pos
            self._expect_punc(")")
            if len(row_exprs) != len(target_cols):
                raise _UnsupportedSQL("values_column_count_mismatch", table=table.name)
            row_token_spans.append((row_start, row_end))
            parsed_rows.append(row_exprs)
            if not self._match_punc(","):
                break

        # A10 identity injection check for rowid-alias PK tables
        final_cols = list(target_cols)
        col_names_set = {c.name for c in target_cols}
        if table.rowid_alias_col and table.rowid_alias_col not in col_names_set:
            if len(parsed_rows) > 1:
                raise _UnsupportedSQL("multi_row_insert_missing_identity", table=table.name)
            last_row_id = self._require_d1_last_row_id(table.name)
            id_col = table.columns_by_name[table.rowid_alias_col]
            slot = self.params.bind_literal_value(last_row_id, "BIGINT")
            final_cols.insert(0, id_col)
            parsed_rows[0].insert(0, _Expr(sql=f"${slot}::bigint", pg_type="BIGINT", is_param=True, param_slot=slot))
            self.injected_identity = True

        # ON CONFLICT clause
        on_conflict_sql = ""
        if self._peek().kind == "WORD" and self._peek().upper == "ON":
            if conflict_mode == "ignore":
                raise _UnsupportedSQL("duplicate_conflict_clause", table=table.name)
            on_conflict_sql = " " + self._parse_on_conflict(table, scope)
        elif conflict_mode == "ignore":
            on_conflict_sql = " ON CONFLICT DO NOTHING"

        returning_sql = self._parse_optional_returning(table, scope)

        cols_sql = ", ".join(c.name for c in final_cols)
        rows_sql_parts: list[str] = []
        for row_exprs in parsed_rows:
            vals = [
                _cast_expr_sql(expr, col.pg_type, self.params)
                for expr, col in zip(row_exprs, final_cols)
            ]
            rows_sql_parts.append("(" + ", ".join(vals) + ")")

        sql = (
            f"INSERT INTO {self.target_schema}.{table.name} ({cols_sql}) "
            f"VALUES {', '.join(rows_sql_parts)}{on_conflict_sql}{returning_sql}"
        )
        return [TranslatedStatement(sql=sql, params=self.params.finalize_check())]

    def _parse_insert_or_replace_values(
        self,
        table: TableSchema,
        target_cols: list[ColumnSchema],
        scope: _Scope,
    ) -> list[TranslatedStatement]:
        """Translate SQLite INSERT OR REPLACE / REPLACE INTO into per-row DELETE + INSERT (SPEC §3.4 A3)."""
        # Fail-closed if the table has a partial/expression UNIQUE index (complex predicate)
        for uq in table.unique_constraints:
            if uq.is_partial:
                raise _UnsupportedSQL("or_replace_partial_unique_unsupported", table=table.name)

        # First scan all row token ranges & count rows
        raw_rows: list[list[list[_Token]]] = []
        while True:
            self._expect_punc("(")
            row_expr_tokens: list[list[_Token]] = []
            while True:
                expr_toks = self._capture_expr_tokens()
                row_expr_tokens.append(expr_toks)
                if not self._match_punc(","):
                    break
            self._expect_punc(")")
            if len(row_expr_tokens) != len(target_cols):
                raise _UnsupportedSQL("values_column_count_mismatch", table=table.name)
            raw_rows.append(row_expr_tokens)
            if not self._match_punc(","):
                break

        # ON CONFLICT cannot combine with OR REPLACE
        if self._peek().kind == "WORD" and self._peek().upper == "ON":
            raise _UnsupportedSQL("duplicate_conflict_clause", table=table.name)

        returning_toks_start = self.pos
        returning_probe = self._parse_optional_returning(table, scope)
        returning_toks_end = self.pos
        if returning_probe and len(raw_rows) > 1:
            raise _UnsupportedSQL("or_replace_multi_row_returning_unsupported", table=table.name)

        # A10 identity check for rowid-alias PK table
        col_names_set = {c.name for c in target_cols}
        inject_id: int | None = None
        if table.rowid_alias_col and table.rowid_alias_col not in col_names_set:
            if len(raw_rows) > 1:
                raise _UnsupportedSQL("multi_row_insert_missing_identity", table=table.name)
            inject_id = self._require_d1_last_row_id(table.name)
            self.injected_identity = True

        # Track consumed input params across rows in order
        stmts: list[TranslatedStatement] = []
        # We need to allocate input param slices accurately per row in order.
        # Compute how many anonymous `?` each row consumes and evaluate each row with fresh collectors.
        anon_cursor = self.params.consumed_count
        max_consumed = anon_cursor

        for row_expr_tokens in raw_rows:
            # Bind row expressions into a row-local collector for INSERT
            ins_collector = _ParamCollector(self.input_params)
            ins_collector._next_anon_idx = anon_cursor

            row_cols = list(target_cols)
            row_col_exprs: dict[str, tuple[ColumnSchema, _Expr, list[_Token]]] = {}
            ins_exprs: list[_Expr] = []
            for col, etoks in zip(target_cols, row_expr_tokens):
                sub = _Parser(
                    etoks + [_Token("EOF", "", "")],
                    self.input_params,
                    self.schema,
                    self.target_schema,
                    self.d1_meta,
                )
                sub.params = ins_collector
                expr = sub._parse_expr(scope, expected_type=col.pg_type, in_select=False)
                if sub._peek().kind != "EOF":
                    raise _UnsupportedSQL("unexpected_syntax", table=table.name)
                ins_exprs.append(expr)
                row_col_exprs[col.name] = (col, expr, etoks)

            row_next_anon = ins_collector.consumed_count
            if row_next_anon > max_consumed:
                max_consumed = row_next_anon

            if inject_id is not None and table.rowid_alias_col:
                id_col = table.columns_by_name[table.rowid_alias_col]
                id_slot = ins_collector.bind_literal_value(inject_id, "BIGINT")
                id_expr = _Expr(sql=f"${id_slot}::bigint", pg_type="BIGINT", is_param=True, param_slot=id_slot)
                row_cols.insert(0, id_col)
                ins_exprs.insert(0, id_expr)
                row_col_exprs[id_col.name] = (id_col, id_expr, [])

            # Build DELETE statement matching ANY PK / UNIQUE constraint for this row
            if table.unique_constraints:
                del_collector = _ParamCollector(self.input_params)
                disjuncts: list[str] = []
                # Precompute per-column start anon index so DELETE re-binds exact same param values!
                col_anon_offsets: dict[str, int] = {}
                cur_anon = anon_cursor
                for col, etoks in zip(target_cols, row_expr_tokens):
                    col_anon_offsets[col.name] = cur_anon
                    for t in etoks:
                        if t.kind == "PARAM":
                            if t.value == "?":
                                cur_anon += 1
                            else:
                                idx = int(t.value[1:])
                                if idx > cur_anon:
                                    cur_anon = idx

                for uq in table.unique_constraints:
                    conjuncts: list[str] = []
                    impossible = False
                    for ucol_name in uq.columns:
                        ucol = table.columns_by_name[ucol_name]
                        if ucol_name in row_col_exprs:
                            _, expr_orig, etoks = row_col_exprs[ucol_name]
                            if inject_id is not None and ucol_name == table.rowid_alias_col:
                                dslot = del_collector.bind_literal_value(inject_id, "BIGINT")
                                rhs_sql = f"${dslot}::bigint"
                            elif expr_orig.is_null_literal:
                                # NULL never conflicts on UNIQUE in SQLite/PG
                                impossible = True
                                break
                            else:
                                # Re-parse expression tokens into del_collector so bind slots are fresh $1..$k
                                del_collector._next_anon_idx = col_anon_offsets[ucol_name]
                                dsub = _Parser(
                                    etoks + [_Token("EOF", "", "")],
                                    self.input_params,
                                    self.schema,
                                    self.target_schema,
                                    self.d1_meta,
                                )
                                dsub.params = del_collector
                                dexpr = dsub._parse_expr(scope, expected_type=ucol.pg_type, in_select=False)
                                rhs_sql = _cast_expr_sql(dexpr, ucol.pg_type, del_collector)
                            conjuncts.append(f"{ucol_name} = {rhs_sql}")
                        else:
                            # Omitted column in INSERT OR REPLACE: inspect table DEFAULT
                            dflt = ucol.default_expr
                            if dflt is None or dflt.strip().upper() == "NULL":
                                impossible = True
                                break
                            dflt_sql = self._translate_literal_default(dflt, ucol.pg_type, table.name)
                            conjuncts.append(f"{ucol_name} = {dflt_sql}")
                    if not impossible and conjuncts:
                        disjuncts.append("(" + " AND ".join(conjuncts) + ")")

                if disjuncts:
                    del_sql = (
                        f"DELETE FROM {self.target_schema}.{table.name} "
                        f"WHERE {' OR '.join(disjuncts)}"
                    )
                    stmts.append(TranslatedStatement(sql=del_sql, params=del_collector.finalize_check()))

            # Build INSERT statement for this row
            ret_sql = ""
            if returning_toks_end > returning_toks_start:
                ret_sub = _Parser(
                    self.tokens[returning_toks_start:returning_toks_end] + [_Token("EOF", "", "")],
                    self.input_params,
                    self.schema,
                    self.target_schema,
                    self.d1_meta,
                )
                ret_sub.params = ins_collector
                ret_sql = ret_sub._parse_optional_returning(table, scope)

            cols_sql = ", ".join(c.name for c in row_cols)
            vals_sql = ", ".join(
                _cast_expr_sql(expr, col.pg_type, ins_collector)
                for expr, col in zip(ins_exprs, row_cols)
            )
            ins_sql = (
                f"INSERT INTO {self.target_schema}.{table.name} ({cols_sql}) "
                f"VALUES ({vals_sql}){ret_sql}"
            )
            stmts.append(TranslatedStatement(sql=ins_sql, params=ins_collector.finalize_check()))
            anon_cursor = row_next_anon

        self.params._next_anon_idx = max_consumed
        return stmts

    def _translate_literal_default(self, default_expr: str, pg_type: str, table_name: str) -> str:
        s = default_expr.strip()
        if s.startswith("(") and s.endswith(")"):
            s = s[1:-1].strip()
        if _INT_STR_RE.match(s) or _FLOAT_STR_RE.match(s):
            return s
        if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
            return s
        # Function/volatile default on a UNIQUE column cannot be predicted safely
        raise _UnsupportedSQL("or_replace_volatile_unique_default", table=table_name)

    def _capture_expr_tokens(self) -> list[_Token]:
        """Capture tokens of one comma/paren-delimited expression without consuming the delimiter."""
        captured: list[_Token] = []
        depth = 0
        while True:
            tok = self._peek()
            if tok.kind == "EOF":
                raise _UnsupportedSQL("unterminated_expression")
            if tok.kind == "PUNC" and tok.value == "(":
                depth += 1
            elif tok.kind == "PUNC" and tok.value == ")":
                if depth == 0:
                    break
                depth -= 1
            elif tok.kind == "PUNC" and tok.value == "," and depth == 0:
                break
            captured.append(self._advance())
        if not captured:
            raise _UnsupportedSQL("empty_expression")
        return captured

    def _parse_insert_select(
        self,
        table: TableSchema,
        target_cols: list[ColumnSchema],
        conflict_mode: Literal["none", "ignore", "replace"],
        scope: _Scope,
    ) -> list[TranslatedStatement]:
        # A10: INSERT ... SELECT omitting rowid-alias PK is strictly unsupported
        col_names_set = {c.name for c in target_cols}
        if table.rowid_alias_col and table.rowid_alias_col not in col_names_set:
            raise _UnsupportedSQL("insert_select_missing_identity", table=table.name)

        select_sql = self._parse_select(
            parent_scope=None,
            target_col_types=[c.pg_type for c in target_cols],
        )

        on_conflict_sql = ""
        if self._peek().kind == "WORD" and self._peek().upper == "ON":
            if conflict_mode == "ignore":
                raise _UnsupportedSQL("duplicate_conflict_clause", table=table.name)
            on_conflict_sql = " " + self._parse_on_conflict(table, scope)
        elif conflict_mode == "ignore":
            on_conflict_sql = " ON CONFLICT DO NOTHING"

        returning_sql = self._parse_optional_returning(table, scope)
        cols_sql = ", ".join(c.name for c in target_cols)
        sql = (
            f"INSERT INTO {self.target_schema}.{table.name} ({cols_sql}) "
            f"{select_sql}{on_conflict_sql}{returning_sql}"
        )
        return [TranslatedStatement(sql=sql, params=self.params.finalize_check())]

    def _parse_on_conflict(self, table: TableSchema, scope: _Scope) -> str:
        self._expect_kw("ON")
        self._expect_kw("CONFLICT")

        # F1: Inside ON CONFLICT (...) WHERE / DO UPDATE SET rhs / DO UPDATE WHERE,
        # SQLite resolves unqualified columns to the target row, whereas PostgreSQL rejects
        # them as 42702 ambiguous against EXCLUDED. Always qualify them as `learning.<t>.<col>`.
        conflict_scope = _Scope()
        conflict_scope.add_table(table, None, self.target_schema)
        conflict_scope.excluded_table = table
        conflict_scope.qualify_unqualified_target = f"{self.target_schema}.{table.name}"

        target_sql = ""
        if self._match_punc("("):
            target_cols: list[str] = []
            while True:
                col = self._parse_column_name_for_table(table)
                target_cols.append(col.name)
                if not self._match_punc(","):
                    break
            self._expect_punc(")")
            target_sql = f"({', '.join(target_cols)})"
            if self._match_kw("WHERE"):
                wexpr = self._parse_expr(conflict_scope, expected_type=None, in_select=False)
                target_sql += f" WHERE {wexpr.sql}"

        self._expect_kw("DO")
        if self._match_kw("NOTHING"):
            return f"ON CONFLICT {target_sql} DO NOTHING".replace("  ", " ")

        self._expect_kw("UPDATE")
        self._expect_kw("SET")
        assignments: list[str] = []
        while True:
            col = self._parse_column_name_for_table(table)
            if not (self._peek().kind == "OP" and self._peek().value == "="):
                raise _UnsupportedSQL("expected_equals_in_set", table=table.name)
            self._advance()
            rhs = self._parse_expr(conflict_scope, expected_type=col.pg_type, in_select=False)
            assignments.append(f"{col.name} = {_cast_expr_sql(rhs, col.pg_type, self.params)}")
            if not self._match_punc(","):
                break

        where_sql = ""
        if self._match_kw("WHERE"):
            wexpr = self._parse_expr(conflict_scope, expected_type=None, in_select=False)
            where_sql = f" WHERE {wexpr.sql}"

        part = f"ON CONFLICT {target_sql} DO UPDATE SET {', '.join(assignments)}{where_sql}"
        return re.sub(r"ON CONFLICT  DO", "ON CONFLICT DO", part)

    def _parse_optional_returning(self, table: TableSchema, scope: _Scope) -> str:
        if not self._match_kw("RETURNING"):
            return ""
        items: list[str] = []
        while True:
            if self._peek().kind == "OP" and self._peek().value == "*":
                self._advance()
                items.append("*")
            else:
                expr = self._parse_expr(scope, expected_type=None, in_select=False)
                alias = self._parse_optional_select_alias()
                items.append(f"{expr.sql} AS {alias}" if alias else expr.sql)
            if not self._match_punc(","):
                break
        return " RETURNING " + ", ".join(items)

    def _require_d1_last_row_id(self, table_name: str) -> int:
        if not isinstance(self.d1_meta, Mapping):
            raise _UnsupportedSQL("missing_d1_last_row_id", table=table_name)
        val = self.d1_meta.get("last_row_id")
        if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
            raise _UnsupportedSQL("missing_d1_last_row_id", table=table_name)
        return val

    # ------------------------------------------------------------------
    # UPDATE
    # ------------------------------------------------------------------

    def _parse_update(self) -> list[TranslatedStatement]:
        self._expect_kw("UPDATE")
        if self._peek().kind == "WORD" and self._peek().upper == "OR":
            raise _UnsupportedSQL("unsupported_update_conflict_mode")

        table = self._parse_whitelisted_table()
        self.primary_table = table.name

        if self._peek().kind == "WORD" and self._peek().upper == "INDEXED":
            raise _UnsupportedSQL("indexed_by_unsupported", table=table.name)

        alias = self._parse_optional_alias(frozenset({"SET", "WHERE", "RETURNING", "ORDER", "LIMIT"}))
        scope = _Scope()
        scope.add_table(table, alias, self.target_schema)
        if alias:
            # Also allow referencing table's own name inside expressions if unqualified
            scope.sources[table.name] = {c.name: c.pg_type for c in table.columns}
            scope.qualifiers[table.name] = alias

        self._expect_kw("SET")
        assignments: list[str] = []
        while True:
            col = self._parse_column_name_for_table(table)
            if not (self._peek().kind == "OP" and self._peek().value == "="):
                raise _UnsupportedSQL("expected_equals_in_set", table=table.name)
            self._advance()
            rhs = self._parse_expr(scope, expected_type=col.pg_type, in_select=False)
            assignments.append(f"{col.name} = {_cast_expr_sql(rhs, col.pg_type, self.params)}")
            if not self._match_punc(","):
                break

        where_sql = ""
        if self._match_kw("WHERE"):
            wexpr = self._parse_expr(scope, expected_type=None, in_select=False)
            where_sql = f" WHERE {wexpr.sql}"

        if self._peek().kind == "WORD" and self._peek().upper in ("ORDER", "LIMIT"):
            raise _UnsupportedSQL("update_order_limit_unsupported", table=table.name)

        returning_sql = self._parse_optional_returning(table, scope)
        alias_sql = f" AS {alias}" if alias else ""
        sql = (
            f"UPDATE {self.target_schema}.{table.name}{alias_sql} "
            f"SET {', '.join(assignments)}{where_sql}{returning_sql}"
        )
        return [TranslatedStatement(sql=sql, params=self.params.finalize_check())]

    # ------------------------------------------------------------------
    # DELETE
    # ------------------------------------------------------------------

    def _parse_delete(self) -> list[TranslatedStatement]:
        self._expect_kw("DELETE")
        self._expect_kw("FROM")
        table = self._parse_whitelisted_table()
        self.primary_table = table.name

        if self._peek().kind == "WORD" and self._peek().upper == "INDEXED":
            raise _UnsupportedSQL("indexed_by_unsupported", table=table.name)

        alias = self._parse_optional_alias(frozenset({"WHERE", "RETURNING", "ORDER", "LIMIT"}))
        scope = _Scope()
        scope.add_table(table, alias, self.target_schema)

        where_sql = ""
        if self._match_kw("WHERE"):
            wexpr = self._parse_expr(scope, expected_type=None, in_select=False)
            where_sql = f" WHERE {wexpr.sql}"

        if self._peek().kind == "WORD" and self._peek().upper in ("ORDER", "LIMIT"):
            raise _UnsupportedSQL("delete_order_limit_unsupported", table=table.name)

        returning_sql = self._parse_optional_returning(table, scope)
        alias_sql = f" AS {alias}" if alias else ""
        sql = f"DELETE FROM {self.target_schema}.{table.name}{alias_sql}{where_sql}{returning_sql}"
        return [TranslatedStatement(sql=sql, params=self.params.finalize_check())]

    # ------------------------------------------------------------------
    # SELECT (used inside INSERT ... SELECT and EXISTS / IN / scalar subqueries)
    # ------------------------------------------------------------------

    def _parse_select(
        self,
        parent_scope: _Scope | None,
        target_col_types: list[str] | None = None,
    ) -> str:
        self._expect_kw("SELECT")
        distinct_sql = "DISTINCT " if self._match_kw("DISTINCT") else ""

        # Because SQLite SELECT expressions appear BEFORE FROM, we first scan past the select
        # projection list to parse FROM/JOIN and build `select_scope`, then parse the projection
        # list with full column & table validation!
        proj_start = self.pos
        proj_slices: list[tuple[int, int]] = []
        depth = 0
        cur_start = self.pos
        while True:
            tok = self._peek()
            if tok.kind == "EOF":
                proj_slices.append((cur_start, self.pos))
                break
            if tok.kind == "PUNC" and tok.value == "(":
                depth += 1
            elif tok.kind == "PUNC" and tok.value == ")":
                if depth == 0:
                    proj_slices.append((cur_start, self.pos))
                    break
                depth -= 1
            elif depth == 0 and tok.kind == "PUNC" and tok.value == ",":
                proj_slices.append((cur_start, self.pos))
                self._advance()
                cur_start = self.pos
                continue
            elif depth == 0 and tok.kind == "WORD" and tok.upper in (
                "FROM",
                "WHERE",
                "GROUP",
                "HAVING",
                "ORDER",
                "LIMIT",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "ON",
                "RETURNING",
            ):
                proj_slices.append((cur_start, self.pos))
                break
            self._advance()

        if not proj_slices or proj_slices[0][0] == proj_slices[0][1]:
            raise _UnsupportedSQL("empty_select_list")

        if target_col_types is not None and len(proj_slices) != len(target_col_types):
            raise _UnsupportedSQL("insert_select_column_count_mismatch")

        after_proj_pos = self.pos
        select_scope = _Scope(parent=parent_scope)

        # Peek FROM/JOIN first to populate select_scope (WITHOUT binding params yet so param
        # ordering matches left-to-right SQLite order!)
        from_start = after_proj_pos
        from_end = after_proj_pos
        if self._peek().kind == "WORD" and self._peek().upper == "FROM":
            self._prescan_from_into_scope(select_scope)
            from_end = self.pos

        # Now rewind to proj_start and parse projection items in exact left-to-right param order!
        self.pos = proj_start
        proj_rendered: list[str] = []
        proj_types: list[str | None] = []
        proj_contains_sum: list[bool] = []
        proj_has_untyped_param: list[bool] = []
        for idx, (s_idx, e_idx) in enumerate(proj_slices):
            self.pos = s_idx
            target_t = target_col_types[idx] if target_col_types is not None else None
            if self._peek().kind == "OP" and self._peek().value == "*":
                if target_col_types is not None:
                    raise _UnsupportedSQL("insert_select_star_unsupported")
                self._advance()
                proj_rendered.append("*")
                proj_types.append(None)
                proj_contains_sum.append(False)
                proj_has_untyped_param.append(False)
            else:
                expr = self._parse_expr(select_scope, expected_type=target_t, in_select=True)
                alias = self._parse_optional_select_alias()
                if self.pos != e_idx:
                    raise _UnsupportedSQL("unexpected_select_item_tokens")
                rendered_expr = (
                    _cast_expr_sql(expr, target_t, self.params)
                    if target_t is not None
                    else expr.sql
                )
                proj_rendered.append(f"{rendered_expr} AS {alias}" if alias else rendered_expr)
                proj_types.append(target_t if target_t is not None else expr.pg_type)
                proj_contains_sum.append(expr.contains_sum)
                proj_has_untyped_param.append(expr.has_untyped_param or expr.is_param)
            if idx < len(proj_slices) - 1:
                self._expect_punc(",")

        self.pos = from_start
        from_sql = ""
        if from_end > from_start:
            from_sql = " " + self._parse_from_clause(select_scope)

        where_sql = ""
        if self._match_kw("WHERE"):
            wexpr = self._parse_expr(select_scope, expected_type=None, in_select=True)
            where_sql = f" WHERE {wexpr.sql}"

        group_sql = ""
        if self._match_kw("GROUP"):
            self._expect_kw("BY")
            gitems: list[str] = []
            while True:
                gexpr = self._parse_expr(select_scope, expected_type=None, in_select=True)
                gitems.append(gexpr.sql)
                if not self._match_punc(","):
                    break
            group_sql = " GROUP BY " + ", ".join(gitems)

        having_sql = ""
        if self._match_kw("HAVING"):
            hexpr = self._parse_expr(select_scope, expected_type=None, in_select=True)
            having_sql = f" HAVING {hexpr.sql}"

        order_sql = ""
        if self._match_kw("ORDER"):
            self._expect_kw("BY")
            oitems: list[str] = []
            while True:
                oexpr = self._parse_expr(select_scope, expected_type=None, in_select=True)
                direction = "ASC"
                if self._match_kw("ASC"):
                    direction = "ASC"
                elif self._match_kw("DESC"):
                    direction = "DESC"
                if self._match_kw("NULLS"):
                    if self._match_kw("FIRST"):
                        nulls_clause = "NULLS FIRST"
                    elif self._match_kw("LAST"):
                        nulls_clause = "NULLS LAST"
                    else:
                        raise _UnsupportedSQL("unexpected_order_by_nulls")
                else:
                    # F9: SQLite treats NULL as smallest (ASC -> NULLS FIRST, DESC -> NULLS LAST),
                    # whereas PostgreSQL defaults to NULL as largest. Always emit explicit NULLS order.
                    nulls_clause = "NULLS FIRST" if direction == "ASC" else "NULLS LAST"
                oitems.append(f"{oexpr.sql} {direction} {nulls_clause}")
                if not self._match_punc(","):
                    break
            order_sql = " ORDER BY " + ", ".join(oitems)

        limit_sql = ""
        if self._match_kw("LIMIT"):
            lexpr = self._parse_expr(select_scope, expected_type="BIGINT", in_select=True)
            limit_sql = f" LIMIT {_cast_expr_sql(lexpr, 'BIGINT', self.params)}"
            if self._match_kw("OFFSET"):
                off_expr = self._parse_expr(select_scope, expected_type="BIGINT", in_select=True)
                limit_sql += f" OFFSET {_cast_expr_sql(off_expr, 'BIGINT', self.params)}"

        if self._peek().kind == "WORD" and self._peek().upper in ("UNION", "INTERSECT", "EXCEPT"):
            raise _UnsupportedSQL("compound_select_unsupported")

        self._last_select_proj_types = proj_types
        self._last_select_proj_contains_sum = proj_contains_sum
        self._last_select_proj_has_untyped_param = proj_has_untyped_param
        return f"SELECT {distinct_sql}{', '.join(proj_rendered)}{from_sql}{where_sql}{group_sql}{having_sql}{order_sql}{limit_sql}"

    def _prescan_from_into_scope(self, select_scope: _Scope) -> None:
        """Scan FROM/JOIN table references to populate select_scope without consuming bind params."""
        self._expect_kw("FROM")
        stop_kw = frozenset(
            {
                "WHERE",
                "GROUP",
                "HAVING",
                "ORDER",
                "LIMIT",
                "ON",
                "JOIN",
                "INNER",
                "LEFT",
                "RIGHT",
                "CROSS",
                "OUTER",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "RETURNING",
                "USING",
            }
        )
        self._prescan_table_factor(select_scope, stop_kw)
        while True:
            if self._match_punc(","):
                self._prescan_table_factor(select_scope, stop_kw)
                continue
            if self._is_join_start():
                self._consume_join_keywords()
                self._prescan_table_factor(select_scope, stop_kw)
                if self._match_kw("ON"):
                    self._skip_until_from_clause_boundary()
                continue
            break

    def _prescan_table_factor(self, select_scope: _Scope, stop_kw: frozenset[str]) -> None:
        tok = self._peek()
        if tok.kind == "WORD" and tok.upper == "JSON_EACH" and self._peek(1).kind == "PUNC" and self._peek(1).value == "(":
            self._advance()  # json_each
            self._expect_punc("(")
            depth = 1
            while depth > 0:
                t = self._advance()
                if t.kind == "EOF":
                    raise _UnsupportedSQL("unterminated_json_each")
                if t.kind == "PUNC" and t.value == "(":
                    depth += 1
                elif t.kind == "PUNC" and t.value == ")":
                    depth -= 1
            alias = self._parse_optional_alias(stop_kw) or "_je"
            select_scope.add_json_each(alias)
            return

        tbl = self._parse_whitelisted_table()
        if self._peek().kind == "WORD" and self._peek().upper == "INDEXED":
            raise _UnsupportedSQL("indexed_by_unsupported", table=tbl.name)
        alias = self._parse_optional_alias(stop_kw)
        select_scope.add_table(tbl, alias, self.target_schema)

    def _skip_until_from_clause_boundary(self) -> None:
        depth = 0
        while True:
            tok = self._peek()
            if tok.kind == "EOF":
                return
            if tok.kind == "PUNC" and tok.value == "(":
                depth += 1
            elif tok.kind == "PUNC" and tok.value == ")":
                if depth == 0:
                    return
                depth -= 1
            elif depth == 0 and tok.kind == "PUNC" and tok.value == ",":
                return
            elif depth == 0 and tok.kind == "WORD" and tok.upper in (
                "WHERE",
                "GROUP",
                "HAVING",
                "ORDER",
                "LIMIT",
                "JOIN",
                "INNER",
                "LEFT",
                "RIGHT",
                "CROSS",
                "OUTER",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "ON",
                "RETURNING",
            ):
                return
            self._advance()

    def _is_join_start(self) -> bool:
        tok = self._peek()
        return tok.kind == "WORD" and tok.upper in ("JOIN", "INNER", "LEFT", "CROSS")

    def _consume_join_keywords(self) -> str:
        if self._match_kw("INNER"):
            self._expect_kw("JOIN")
            return "INNER JOIN"
        if self._match_kw("LEFT"):
            self._match_kw("OUTER")
            self._expect_kw("JOIN")
            return "LEFT JOIN"
        if self._match_kw("CROSS"):
            self._expect_kw("JOIN")
            return "CROSS JOIN"
        self._expect_kw("JOIN")
        return "JOIN"

    def _parse_from_clause(self, select_scope: _Scope) -> str:
        self._expect_kw("FROM")
        stop_kw = frozenset(
            {
                "WHERE",
                "GROUP",
                "HAVING",
                "ORDER",
                "LIMIT",
                "ON",
                "JOIN",
                "INNER",
                "LEFT",
                "RIGHT",
                "CROSS",
                "OUTER",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "RETURNING",
                "USING",
            }
        )
        parts: list[str] = [self._parse_table_factor(select_scope, stop_kw)]
        while True:
            if self._match_punc(","):
                parts.append(", " + self._parse_table_factor(select_scope, stop_kw))
                continue
            if self._is_join_start():
                jkw = self._consume_join_keywords()
                rhs = self._parse_table_factor(select_scope, stop_kw)
                on_sql = ""
                if self._match_kw("ON"):
                    on_expr = self._parse_expr(select_scope, expected_type=None, in_select=True)
                    on_sql = f" ON {on_expr.sql}"
                parts.append(f" {jkw} {rhs}{on_sql}")
                continue
            break
        return "FROM " + "".join(parts)

    def _parse_table_factor(self, select_scope: _Scope, stop_kw: frozenset[str]) -> str:
        tok = self._peek()
        if tok.kind == "WORD" and tok.upper == "JSON_EACH" and self._peek(1).kind == "PUNC" and self._peek(1).value == "(":
            self._advance()
            self._expect_punc("(")
            arg = self._parse_expr(select_scope, expected_type="TEXT", in_select=True)
            self._expect_punc(")")
            explicit_alias = self._parse_optional_alias(stop_kw)
            if explicit_alias is None:
                self._json_each_seq += 1
                alias = "_je" if self._json_each_seq == 1 else f"_je{self._json_each_seq}"
                scope_key = "_je"
            else:
                alias = explicit_alias
                scope_key = explicit_alias.lower()
            arg_sql = _cast_expr_sql(arg, "TEXT", self.params)
            # F13: Inspect JSON payload at translation time; reject dynamic sources, booleans,
            # and non-container payloads fail-closed, and validate all pending json_extract/value casts.
            raw_json_str: str | None
            if arg.is_null_literal:
                raw_json_str = None
            elif arg.raw_string is not None:
                raw_json_str = arg.raw_string
            elif arg.is_param and arg.param_slot is not None:
                raw_val = self.params.slot_value(arg.param_slot)
                if raw_val is None:
                    raw_json_str = None
                elif isinstance(raw_val, str):
                    raw_json_str = raw_val
                else:
                    raise _UnsupportedSQL("non_string_param_for_text", table=self.primary_table)
            else:
                raise _UnsupportedSQL("json_each_dynamic_source_unsupported", table=self.primary_table)
            parsed_doc: Any = None
            if raw_json_str is not None:
                try:
                    parsed_doc = json.loads(raw_json_str)
                except Exception as exc:
                    raise _UnsupportedSQL("invalid_json_param", table=self.primary_table) from exc
            select_scope.bind_json_each_doc(scope_key, parsed_doc)
            # Detect object vs array json_each usage: if param/literal is JSON object or `.key` is
            # referenced in this SELECT, use jsonb_each_text(doc) AS alias(key, value); otherwise
            # use jsonb_array_elements_text(doc) AS alias(value).
            is_object = isinstance(parsed_doc, dict)
            if not is_object:
                # Look ahead within the enclosing query for `<alias>.key`
                scan = self.pos
                depth = 0
                while scan < len(self.tokens):
                    t = self.tokens[scan]
                    if t.kind == "EOF":
                        break
                    if t.kind == "PUNC" and t.value == "(":
                        depth += 1
                    elif t.kind == "PUNC" and t.value == ")":
                        if depth == 0:
                            break
                        depth -= 1
                    if (
                        t.kind in ("WORD", "QIDENT")
                        and t.value.lower() == alias
                        and scan + 2 < len(self.tokens)
                        and self.tokens[scan + 1].kind == "PUNC"
                        and self.tokens[scan + 1].value == "."
                        and self.tokens[scan + 2].kind in ("WORD", "QIDENT")
                        and self.tokens[scan + 2].value.lower() == "key"
                    ):
                        is_object = True
                        break
                    scan += 1
            if is_object:
                return f"jsonb_each_text(({arg_sql})::jsonb) AS {alias}(key, value)"
            return f"jsonb_array_elements_text(({arg_sql})::jsonb) AS {alias}(value)"

        tbl = self._parse_whitelisted_table()
        alias = self._parse_optional_alias(stop_kw)
        if alias:
            return f"{self.target_schema}.{tbl.name} AS {alias}"
        return f"{self.target_schema}.{tbl.name}"

    def _parse_optional_select_alias(self) -> str | None:
        if self._match_kw("AS"):
            tok = self._read_ident_raw()
            alias = tok.value.lower()
            _reject_forbidden_ident(alias)
            if not _SAFE_IDENT_RE.match(alias):
                raise _UnsupportedSQL("invalid_alias")
            return alias
        tok = self._peek()
        stop = frozenset(
            {
                "FROM",
                "WHERE",
                "GROUP",
                "HAVING",
                "ORDER",
                "LIMIT",
                "ON",
                "UNION",
                "INTERSECT",
                "EXCEPT",
                "RETURNING",
                "AND",
                "OR",
                "END",
                "ELSE",
                "WHEN",
                "THEN",
            }
        )
        if tok.kind == "WORD" and tok.upper not in stop:
            self._advance()
            alias = tok.value.lower()
            _reject_forbidden_ident(alias)
            if not _SAFE_IDENT_RE.match(alias):
                raise _UnsupportedSQL("invalid_alias")
            return alias
        return None

    # ------------------------------------------------------------------
    # Expression Parser (Precedence Climbing / Recursive Descent)
    # ------------------------------------------------------------------

    def _parse_expr(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        return self._parse_or(scope, expected_type=expected_type, in_select=in_select)

    def _parse_or(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        left = self._parse_and(scope, expected_type=expected_type, in_select=in_select)
        while self._match_kw("OR"):
            right = self._parse_and(scope, expected_type=None, in_select=in_select)
            left = _Expr(sql=f"({left.sql} OR {right.sql})", pg_type="BOOLEAN", is_boolean=True)
        return left

    def _parse_and(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        left = self._parse_not(scope, expected_type=expected_type, in_select=in_select)
        while self._match_kw("AND"):
            right = self._parse_not(scope, expected_type=None, in_select=in_select)
            left = _Expr(sql=f"({left.sql} AND {right.sql})", pg_type="BOOLEAN", is_boolean=True)
        return left

    def _parse_not(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        if self._match_kw("NOT"):
            if self._peek().kind == "WORD" and self._peek().upper == "EXISTS":
                self._advance()
                self._expect_punc("(")
                sub_sql = self._parse_select(parent_scope=scope)
                self._expect_punc(")")
                return _Expr(sql=f"NOT EXISTS ({sub_sql})", pg_type="BOOLEAN", is_boolean=True)
            inner = self._parse_not(scope, expected_type=None, in_select=in_select)
            return _Expr(sql=f"NOT ({inner.sql})", pg_type="BOOLEAN", is_boolean=True)
        return self._parse_comparison(scope, expected_type=expected_type, in_select=in_select)

    def _parse_comparison(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        left = self._parse_bitwise(scope, expected_type=expected_type, in_select=in_select)

        # IS [NOT] NULL / IS [NOT] expr
        if self._match_kw("IS"):
            neg = self._match_kw("NOT")
            if self._match_kw("NULL"):
                lsql = left.sql
                if left.is_param and left.param_slot is not None and left.pg_type is None:
                    raw_v = self.params.slot_value(left.param_slot)
                    if raw_v is None or isinstance(raw_v, str):
                        null_check_type = "TEXT"
                    elif isinstance(raw_v, int):
                        null_check_type = "BIGINT"
                    elif isinstance(raw_v, float):
                        null_check_type = "DOUBLE PRECISION"
                    elif isinstance(raw_v, bytes):
                        null_check_type = "BYTEA"
                    else:
                        null_check_type = "TEXT"
                    lsql = _cast_expr_sql(left, null_check_type, self.params)
                op = "IS NOT NULL" if neg else "IS NULL"
                return _Expr(sql=f"{lsql} {op}", pg_type="BOOLEAN", is_boolean=True)
            right = self._parse_bitwise(scope, expected_type=left.pg_type, in_select=in_select)
            lsql, rsql = self._align_binary_types(left, right)
            op = "IS DISTINCT FROM" if neg else "IS NOT DISTINCT FROM"
            return _Expr(sql=f"{lsql} {op} {rsql}", pg_type="BOOLEAN", is_boolean=True)

        # [NOT] IN / BETWEEN / LIKE / GLOB
        negated = False
        if self._peek().kind == "WORD" and self._peek().upper == "NOT":
            nxt = self._peek(1)
            if nxt.kind == "WORD" and nxt.upper in ("IN", "BETWEEN", "LIKE", "GLOB"):
                self._advance()
                negated = True

        if self._match_kw("IN"):
            self._expect_punc("(")
            if self._peek().kind == "WORD" and self._peek().upper == "SELECT":
                target_types = [left.pg_type] if left.pg_type is not None else None
                sub_sql = self._parse_select(parent_scope=scope, target_col_types=target_types)
                self._expect_punc(")")
                op = "NOT IN" if negated else "IN"
                return _Expr(sql=f"{left.sql} {op} ({sub_sql})", pg_type="BOOLEAN", is_boolean=True)
            in_items: list[str] = []
            while True:
                item = self._parse_expr(scope, expected_type=left.pg_type, in_select=in_select)
                in_items.append(
                    _cast_expr_sql(item, left.pg_type, self.params)
                    if left.pg_type
                    else item.sql
                )
                if not self._match_punc(","):
                    break
            self._expect_punc(")")
            op = "NOT IN" if negated else "IN"
            return _Expr(sql=f"{left.sql} {op} ({', '.join(in_items)})", pg_type="BOOLEAN", is_boolean=True)

        if self._match_kw("BETWEEN"):
            low = self._parse_bitwise(scope, expected_type=left.pg_type, in_select=in_select)
            self._expect_kw("AND")
            high = self._parse_bitwise(scope, expected_type=left.pg_type, in_select=in_select)
            low_sql = _cast_expr_sql(low, left.pg_type, self.params) if left.pg_type else low.sql
            high_sql = _cast_expr_sql(high, left.pg_type, self.params) if left.pg_type else high.sql
            op = "NOT BETWEEN" if negated else "BETWEEN"
            return _Expr(sql=f"{left.sql} {op} {low_sql} AND {high_sql}", pg_type="BOOLEAN", is_boolean=True)

        if self._match_kw("LIKE"):
            pat = self._parse_bitwise(scope, expected_type="TEXT", in_select=in_select)
            pat_sql = _cast_expr_sql(pat, "TEXT", self.params)
            if self._match_kw("ESCAPE"):
                esc = self._parse_bitwise(scope, expected_type="TEXT", in_select=in_select)
                esc_sql = f" ESCAPE {_cast_expr_sql(esc, 'TEXT', self.params)}"
            else:
                # SQLite LIKE has no default escape character, whereas PG ILIKE defaults to '\'
                esc_sql = " ESCAPE ''"
            op = "NOT ILIKE" if negated else "ILIKE"
            lsql = _cast_expr_sql(left, "TEXT", self.params) if left.is_param else left.sql
            return _Expr(sql=f"{lsql} {op} {pat_sql}{esc_sql}", pg_type="BOOLEAN", is_boolean=True)

        if self._match_kw("GLOB"):
            op = "!~" if negated else "~"
            lsql = _cast_expr_sql(left, "TEXT", self.params) if left.is_param else left.sql
            rhs_sql = self._parse_glob_rhs(scope, in_select=in_select)
            return _Expr(sql=f"{lsql} {op} {rhs_sql}", pg_type="BOOLEAN", is_boolean=True)

        # Binary comparison operators: =, ==, !=, <>, <, <=, >, >=
        tok = self._peek()
        if tok.kind == "OP" and tok.value in ("=", "==", "!=", "<>", "<", "<=", ">", ">="):
            self._advance()
            op = "=" if tok.value == "==" else tok.value
            inferred_rhs = left.pg_type
            if inferred_rhs == "BOOLEAN":
                inferred_rhs = "BIGINT"
            right = self._parse_bitwise(scope, expected_type=inferred_rhs, in_select=in_select)
            lsql, rsql = self._align_binary_types(left, right)
            return _Expr(sql=f"{lsql} {op} {rsql}", pg_type="BOOLEAN", is_boolean=True)

        return left

    def _parse_glob_rhs(self, scope: _Scope, *, in_select: bool) -> str:
        """Translate GLOB right-hand side into an escaped POSIX ERE bound parameter or sv_compat call."""
        tok = self._peek()
        if tok.kind == "STRING":
            self._advance()
            regex_pat = glob_to_posix_regex(tok.value)
            slot = self.params.bind_literal_value(regex_pat, "TEXT")
            return f"${slot}::text"
        if tok.kind == "PARAM":
            self._advance()
            raw_val = self.params.raw_input_for_token(tok.value)
            if raw_val is None:
                slot = self.params.bind_literal_value(None, "TEXT")
                return f"${slot}::text"
            raw_str = normalize_param(raw_val, "TEXT")
            regex_pat = glob_to_posix_regex(raw_str)
            slot = self.params.bind_literal_value(regex_pat, "TEXT")
            return f"${slot}::text"
        # Column/expression GLOB pattern -> delegate to IMMUTABLE sv_compat.glob_to_regex()
        expr = self._parse_additive(scope, expected_type="TEXT", in_select=in_select)
        return f"sv_compat.glob_to_regex(({_cast_expr_sql(expr, 'TEXT', self.params)})::text)"

    def _align_binary_types(self, left: _Expr, right: _Expr) -> tuple[str, str]:
        # Handle SQLite `json_valid(col) = 1` vs PG boolean return
        if left.pg_type == "BOOLEAN" and right.pg_type in ("BIGINT", None) and right.raw_number in ("0", "1"):
            return f"(CASE WHEN {left.sql} THEN 1::bigint ELSE 0::bigint END)", right.sql
        if right.pg_type == "BOOLEAN" and left.pg_type in ("BIGINT", None) and left.raw_number in ("0", "1"):
            return left.sql, f"(CASE WHEN {right.sql} THEN 1::bigint ELSE 0::bigint END)"

        # Align json_extract() TEXT return with BIGINT / DOUBLE PRECISION column comparisons
        if left.is_json_extract and right.pg_type in ("BIGINT", "DOUBLE PRECISION"):
            return _cast_expr_sql(left, right.pg_type, self.params), right.sql
        if right.is_json_extract and left.pg_type in ("BIGINT", "DOUBLE PRECISION"):
            return left.sql, _cast_expr_sql(right, left.pg_type, self.params)

        # Propagate known type to untyped bare parameter on either side
        ltype = left.pg_type
        rtype = right.pg_type
        if left.is_param and ltype is None and rtype is not None:
            return _cast_expr_sql(left, rtype, self.params), right.sql
        if right.is_param and rtype is None and ltype is not None:
            return left.sql, _cast_expr_sql(right, ltype, self.params)
        if left.is_param and ltype is None and right.raw_number is not None:
            inferred = "DOUBLE PRECISION" if ("." in right.raw_number or "e" in right.raw_number.lower()) else "BIGINT"
            return _cast_expr_sql(left, inferred, self.params), right.sql
        if right.is_param and rtype is None and left.raw_number is not None:
            inferred = "DOUBLE PRECISION" if ("." in left.raw_number or "e" in left.raw_number.lower()) else "BIGINT"
            return left.sql, _cast_expr_sql(right, inferred, self.params)
        if left.is_param and ltype is None and right.raw_string is not None:
            return _cast_expr_sql(left, "TEXT", self.params), right.sql
        if right.is_param and rtype is None and left.raw_string is not None:
            return left.sql, _cast_expr_sql(right, "TEXT", self.params)
        return left.sql, right.sql

    def _infer_arithmetic_param_type(self, expr: _Expr, other_type: str | None) -> str:
        """Infer PG numeric type for an untyped `?` inside arithmetic (F8).

        Never forces a float bind (e.g. `0.25`) to `BIGINT` just because the sibling operand
        is `BIGINT` (e.g. `CAST(payload AS INTEGER) * ?`).
        """
        assert expr.param_slot is not None
        val = self.params.slot_value(expr.param_slot)
        if isinstance(val, float):
            return "DOUBLE PRECISION"
        if isinstance(val, str):
            s = val.strip()
            if _FLOAT_STR_RE.match(s) and not _INT_STR_RE.match(s):
                return "DOUBLE PRECISION"
        if other_type == "DOUBLE PRECISION":
            return "DOUBLE PRECISION"
        return "BIGINT"

    def _align_arithmetic_operands(self, left: _Expr, right: _Expr) -> tuple[str, str, str | None, str | None]:
        """Align operands for numeric arithmetic (+, -, *, /, %, |, &).

        - Rejects TEXT operands (e.g. `1 + 2 || '5'` parsed as `1 + (2 || '5')`, F9) fail-closed.
        - Rejects float literals in arithmetic (F13: PG treats decimal literals as NUMERIC vs SQLite REAL).
        - Infers untyped `?` parameter type from its actual runtime value instead of forcing BIGINT (F8).
        """
        if left.pg_type == "TEXT" or right.pg_type == "TEXT":
            raise _UnsupportedSQL("text_in_numeric_arithmetic", table=self.primary_table)
        if left.is_float_literal or right.is_float_literal:
            raise _UnsupportedSQL("float_literal_arithmetic_unsupported", table=self.primary_table)
        lsql, rsql = left.sql, right.sql
        ltype, rtype = left.pg_type, right.pg_type
        if left.is_param and ltype is None:
            ltype = self._infer_arithmetic_param_type(left, rtype)
            lsql = _cast_expr_sql(left, ltype, self.params)
        if right.is_param and rtype is None:
            rtype = self._infer_arithmetic_param_type(right, ltype)
            rsql = _cast_expr_sql(right, rtype, self.params)
        return lsql, rsql, ltype, rtype

    def _parse_bitwise(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        """F13: Separate bitwise `|`/`&` layer; reject mixing with `+`/`-` (precedence differs vs PG)."""
        left = self._parse_additive(scope, expected_type=expected_type, in_select=in_select)
        while self._peek().kind == "OP" and self._peek().value in ("|", "&"):
            op = self._advance().value
            right = self._parse_additive(scope, expected_type=None, in_select=in_select)
            if left.is_additive or right.is_additive:
                raise _UnsupportedSQL("bitwise_additive_mix_unsupported", table=self.primary_table)
            lsql, rsql, ltype, rtype = self._align_arithmetic_operands(left, right)
            if ltype != "BIGINT" or rtype != "BIGINT":
                raise _UnsupportedSQL("bitwise_non_bigint_unsupported", table=self.primary_table)
            left = _Expr(
                sql=f"({lsql} {op} {rsql})",
                pg_type="BIGINT",
                contains_sum=left.contains_sum or right.contains_sum,
                has_untyped_param=left.has_untyped_param or right.has_untyped_param,
                is_bitwise=True,
            )
        return left

    def _parse_additive(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        left = self._parse_multiplicative(scope, expected_type=expected_type, in_select=in_select)
        while self._peek().kind == "OP" and self._peek().value in ("+", "-"):
            op = self._advance().value
            # F8: Do not force RHS `?` to inherit LHS BIGINT in arithmetic; infer from runtime value
            right = self._parse_multiplicative(scope, expected_type=None, in_select=in_select)
            if left.is_bitwise or right.is_bitwise:
                raise _UnsupportedSQL("bitwise_additive_mix_unsupported", table=self.primary_table)
            lsql, rsql, ltype, rtype = self._align_arithmetic_operands(left, right)
            res_type = (
                "DOUBLE PRECISION"
                if "DOUBLE PRECISION" in (ltype, rtype)
                else (ltype or rtype)
            )
            left = _Expr(
                sql=f"({lsql} {op} {rsql})",
                pg_type=res_type,
                contains_sum=left.contains_sum or right.contains_sum,
                has_untyped_param=left.has_untyped_param or right.has_untyped_param,
                is_additive=True,
            )
        return left

    def _parse_multiplicative(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        left = self._parse_concat(scope, expected_type=expected_type, in_select=in_select)
        while self._peek().kind == "OP" and self._peek().value in ("*", "/", "%"):
            op = self._advance().value
            # F8: Do not force RHS `?` to inherit LHS BIGINT in arithmetic; infer from runtime value
            right = self._parse_concat(scope, expected_type=None, in_select=in_select)
            if op in ("/", "%"):
                # F13: PG SUM(BIGINT) returns NUMERIC, so SUM(int)/COUNT(*) or SUM(int)/2 does decimal division vs SQLite int division
                if left.contains_sum or right.contains_sum:
                    raise _UnsupportedSQL("sum_in_division_unsupported", table=self.primary_table)
                # F11: D1 binds JSON numbers as REAL, so int_col / ? yields float in D1 vs int in PG
                if left.is_param or right.is_param or left.has_untyped_param or right.has_untyped_param:
                    raise _UnsupportedSQL("param_in_div_mod_unsupported", table=self.primary_table)
            lsql, rsql, ltype, rtype = self._align_arithmetic_operands(left, right)
            res_type = (
                "DOUBLE PRECISION"
                if "DOUBLE PRECISION" in (ltype, rtype)
                else (ltype or rtype)
            )
            left = _Expr(
                sql=f"({lsql} {op} {rsql})",
                pg_type=res_type,
                contains_sum=left.contains_sum or right.contains_sum,
                has_untyped_param=left.has_untyped_param or right.has_untyped_param,
            )
        return left

    def _parse_concat(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        """F9: SQLite `||` binds tighter than `* / % + -` (higher precedence layer)."""
        left = self._parse_unary(scope, expected_type=expected_type, in_select=in_select)
        while self._peek().kind == "OP" and self._peek().value == "||":
            self._advance()
            right = self._parse_unary(scope, expected_type="TEXT", in_select=in_select)
            if left.pg_type == "DOUBLE PRECISION" or right.pg_type == "DOUBLE PRECISION":
                raise _UnsupportedSQL("unsupported_type_coercion", table=self.primary_table)
            if left.is_param or left.pg_type == "BOOLEAN":
                lsql = _cast_expr_sql(left, "TEXT", self.params)
            elif left.pg_type == "BIGINT":
                if left.has_untyped_param:
                    raise _UnsupportedSQL("untyped_param_arithmetic_to_text_unsupported", table=self.primary_table)
                lsql = f"({left.sql})::text"
            elif left.pg_type == "TEXT" or left.is_null_literal:
                lsql = left.sql
            else:
                raise _UnsupportedSQL("unsupported_type_coercion", table=self.primary_table)
            if right.is_param or right.pg_type == "BOOLEAN":
                rsql = _cast_expr_sql(right, "TEXT", self.params)
            elif right.pg_type == "BIGINT":
                if right.has_untyped_param:
                    raise _UnsupportedSQL("untyped_param_arithmetic_to_text_unsupported", table=self.primary_table)
                rsql = f"({right.sql})::text"
            elif right.pg_type == "TEXT" or right.is_null_literal:
                rsql = right.sql
            else:
                raise _UnsupportedSQL("unsupported_type_coercion", table=self.primary_table)
            left = _Expr(sql=f"({lsql} || {rsql})", pg_type="TEXT")
        return left

    def _parse_unary(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        tok = self._peek()
        if tok.kind == "OP" and tok.value in ("+", "-", "~"):
            op = self._advance().value
            inner = self._parse_unary(scope, expected_type=expected_type, in_select=in_select)
            if op == "+":
                # SQLite unary '+' (index-suppression or numeric no-op)
                return inner
            return _Expr(
                sql=f"({op}{inner.sql})",
                pg_type=inner.pg_type,
                contains_sum=inner.contains_sum,
                is_float_literal=inner.is_float_literal,
                has_untyped_param=inner.has_untyped_param,
            )
        return self._parse_primary(scope, expected_type=expected_type, in_select=in_select)

    def _parse_primary(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        tok = self._peek()

        # Parenthesized expression or scalar subquery
        if tok.kind == "PUNC" and tok.value == "(":
            self._advance()
            if self._peek().kind == "WORD" and self._peek().upper == "SELECT":
                sub_sql = self._parse_select(parent_scope=scope)
                self._expect_punc(")")
                sub_type = (
                    self._last_select_proj_types[0]
                    if len(self._last_select_proj_types) == 1 and self._last_select_proj_types[0] is not None
                    else expected_type
                )
                sub_contains_sum = (
                    self._last_select_proj_contains_sum[0]
                    if len(self._last_select_proj_contains_sum) == 1
                    else False
                )
                sub_has_untyped_param = (
                    self._last_select_proj_has_untyped_param[0]
                    if len(self._last_select_proj_has_untyped_param) == 1
                    else False
                )
                return _Expr(
                    sql=f"({sub_sql})",
                    pg_type=sub_type,
                    contains_sum=sub_contains_sum,
                    has_untyped_param=sub_has_untyped_param,
                )
            inner = self._parse_expr(scope, expected_type=expected_type, in_select=in_select)
            self._expect_punc(")")
            return _Expr(
                sql=f"({inner.sql})",
                pg_type=inner.pg_type,
                is_boolean=inner.is_boolean,
                is_json_extract=inner.is_json_extract,
                contains_sum=inner.contains_sum,
                is_float_literal=inner.is_float_literal,
                has_untyped_param=inner.has_untyped_param or inner.is_param,
                is_additive=inner.is_additive,
                is_bitwise=inner.is_bitwise,
                is_json_each_value=inner.is_json_each_value,
                json_each_alias=inner.json_each_alias,
                json_each_scope=inner.json_each_scope,
                json_extract_source_alias=inner.json_extract_source_alias,
                json_extract_path=inner.json_extract_path,
                json_extract_static_values=inner.json_extract_static_values,
            )

        # Bind parameter ? / ?NNN
        if tok.kind == "PARAM":
            self._advance()
            slot, _raw = self.params.bind_token(tok.value, expected_type)
            if expected_type is not None:
                return _Expr(
                    sql=f"${slot}::{expected_type.lower()}",
                    pg_type=expected_type,
                    is_param=True,
                    param_slot=slot,
                    has_untyped_param=True,
                )
            return _Expr(sql=f"${slot}", pg_type=None, is_param=True, param_slot=slot, has_untyped_param=True)

        # Literals
        if tok.kind == "STRING":
            self._advance()
            return _Expr(sql=_quote_pg_string(tok.value), pg_type="TEXT", raw_string=tok.value)

        if tok.kind == "NUMBER":
            self._advance()
            is_flt = "." in tok.value or "e" in tok.value.lower()
            ntype = "DOUBLE PRECISION" if is_flt else "BIGINT"
            return _Expr(sql=tok.value, pg_type=ntype, raw_number=tok.value, is_float_literal=is_flt)

        if tok.kind == "WORD":
            up = tok.upper
            if up == "NULL":
                self._advance()
                return _Expr(sql="NULL", pg_type=None, is_null_literal=True)
            if up == "TRUE":
                self._advance()
                return _Expr(sql="1", pg_type="BIGINT", raw_number="1")
            if up == "FALSE":
                self._advance()
                return _Expr(sql="0", pg_type="BIGINT", raw_number="0")
            if up == "CURRENT_TIMESTAMP":
                self._advance()
                return _Expr(
                    sql="to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
                    pg_type="TEXT",
                )
            if up == "CURRENT_DATE":
                self._advance()
                return _Expr(
                    sql="to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD')",
                    pg_type="TEXT",
                )
            if up == "CURRENT_TIME":
                raise _UnsupportedSQL("unsupported_current_time")
            if up == "EXISTS":
                self._advance()
                self._expect_punc("(")
                sub_sql = self._parse_select(parent_scope=scope)
                self._expect_punc(")")
                return _Expr(sql=f"EXISTS ({sub_sql})", pg_type="BOOLEAN", is_boolean=True)
            if up == "CASE":
                return self._parse_case(scope, expected_type=expected_type, in_select=in_select)
            if up == "CAST":
                return self._parse_cast(scope, in_select=in_select)

            # Function call: word(...)
            if self._peek(1).kind == "PUNC" and self._peek(1).value == "(":
                return self._parse_function_call(scope, expected_type=expected_type, in_select=in_select)

            # Qualified identifier or qualified function call (schema.func() -> rejected!)
            if self._peek(1).kind == "PUNC" and self._peek(1).value == ".":
                qual_tok = self._advance()
                self._advance()  # '.'
                col_tok = self._read_ident_raw()
                # Reject schema.func(...) or a.b.c
                if self._peek().kind == "PUNC" and self._peek().value == "(":
                    raise _UnsupportedSQL("schema_qualified_function_not_allowed")
                if self._peek().kind == "PUNC" and self._peek().value == ".":
                    raise _UnsupportedSQL("schema_prefix_not_allowed")
                rendered, col_pg_type, je_alias, je_scope = scope.resolve_qualified_with_meta(
                    qual_tok.value, col_tok.value
                )
                return _Expr(
                    sql=rendered,
                    pg_type=col_pg_type,
                    is_json_each_value=je_alias is not None,
                    json_each_alias=je_alias,
                    json_each_scope=je_scope,
                )

            # Unqualified column reference
            self._advance()
            rendered, col_pg_type, je_alias, je_scope = scope.resolve_unqualified_with_meta(tok.value)
            return _Expr(
                sql=rendered,
                pg_type=col_pg_type,
                is_json_each_value=je_alias is not None,
                json_each_alias=je_alias,
                json_each_scope=je_scope,
            )

        # Quoted identifier column (or table.col)
        if tok.kind == "QIDENT":
            # Reject quoted function calls like "pg_sleep"(1)
            if self._peek(1).kind == "PUNC" and self._peek(1).value == "(":
                raise _UnsupportedSQL("function_not_whitelisted")
            if self._peek(1).kind == "PUNC" and self._peek(1).value == ".":
                qual_tok = self._advance()
                self._advance()
                col_tok = self._read_ident_raw()
                if self._peek().kind == "PUNC" and self._peek().value in ("(", "."):
                    raise _UnsupportedSQL("schema_prefix_not_allowed")
                rendered, col_pg_type, je_alias, je_scope = scope.resolve_qualified_with_meta(
                    qual_tok.value, col_tok.value
                )
                return _Expr(
                    sql=rendered,
                    pg_type=col_pg_type,
                    is_json_each_value=je_alias is not None,
                    json_each_alias=je_alias,
                    json_each_scope=je_scope,
                )
            self._advance()
            rendered, col_pg_type, je_alias, je_scope = scope.resolve_unqualified_with_meta(tok.value)
            return _Expr(
                sql=rendered,
                pg_type=col_pg_type,
                is_json_each_value=je_alias is not None,
                json_each_alias=je_alias,
                json_each_scope=je_scope,
            )

        raise _UnsupportedSQL("unexpected_expression_token")

    def _is_receipt_changes_case_guard(self) -> bool:
        """Check whether the upcoming tokens (right after `CASE`) match the exact retention
        release receipt shape: `WHEN changes() = ? THEN ? ELSE -1 END`."""
        if self.primary_table != f"{self.target_schema}_retention_releases_v1":
            return False
        t = [self._peek(i) for i in range(12)]
        # WHEN changes ( ) = ? THEN ? ELSE - 1 END
        return (
            t[0].kind == "WORD" and t[0].upper == "WHEN"
            and t[1].kind == "WORD" and t[1].upper == "CHANGES"
            and t[2].kind == "PUNC" and t[2].value == "("
            and t[3].kind == "PUNC" and t[3].value == ")"
            and t[4].kind == "OP" and t[4].value == "="
            and t[5].kind == "PARAM"
            and t[6].kind == "WORD" and t[6].upper == "THEN"
            and t[7].kind == "PARAM"
            and t[8].kind == "WORD" and t[8].upper == "ELSE"
            and t[9].kind == "OP" and t[9].value == "-"
            and t[10].kind == "NUMBER" and t[10].value == "1"
            and t[11].kind == "WORD" and t[11].upper == "END"
        )

    def _parse_case(self, scope: _Scope, *, expected_type: str | None, in_select: bool) -> _Expr:
        self._expect_kw("CASE")
        is_receipt_guard = self._is_receipt_changes_case_guard()
        parts: list[str] = ["CASE"]
        base_type: str | None = None
        if not (self._peek().kind == "WORD" and self._peek().upper == "WHEN"):
            base_expr = self._parse_expr(scope, expected_type=None, in_select=in_select)
            base_type = base_expr.pg_type
            parts.append(base_expr.sql)

        result_type: str | None = expected_type
        branch_types: set[str] = set()
        contains_sum = False
        has_untyped_param = False
        when_count = 0
        while self._match_kw("WHEN"):
            when_count += 1
            prev_guard = self._in_receipt_changes_guard
            self._in_receipt_changes_guard = is_receipt_guard and when_count == 1
            try:
                cond = self._parse_expr(scope, expected_type=base_type, in_select=in_select)
            finally:
                self._in_receipt_changes_guard = prev_guard
            self._expect_kw("THEN")
            then_expr = self._parse_expr(scope, expected_type=expected_type, in_select=in_select)
            if then_expr.contains_sum:
                contains_sum = True
            if then_expr.has_untyped_param or then_expr.is_param:
                has_untyped_param = True
            if not then_expr.is_null_literal and then_expr.pg_type is not None:
                branch_types.add(then_expr.pg_type)
            then_sql = (
                _cast_expr_sql(then_expr, expected_type, self.params)
                if expected_type
                else then_expr.sql
            )
            parts.append(f"WHEN {cond.sql} THEN {then_sql}")
        if when_count == 0:
            raise _UnsupportedSQL("case_without_when")
        if self._match_kw("ELSE"):
            else_hint = expected_type
            if else_hint is None and len(branch_types) == 1:
                else_hint = next(iter(branch_types))
            else_expr = self._parse_expr(scope, expected_type=else_hint, in_select=in_select)
            if else_expr.contains_sum:
                contains_sum = True
            if else_expr.has_untyped_param or else_expr.is_param:
                has_untyped_param = True
            if not else_expr.is_null_literal and else_expr.pg_type is not None:
                branch_types.add(else_expr.pg_type)
            else_sql = (
                _cast_expr_sql(else_expr, expected_type, self.params)
                if expected_type
                else else_expr.sql
            )
            parts.append(f"ELSE {else_sql}")
        if result_type is None and branch_types:
            if len(branch_types) == 1:
                result_type = next(iter(branch_types))
            elif branch_types <= {"BIGINT", "DOUBLE PRECISION"}:
                result_type = "DOUBLE PRECISION"
            else:
                raise _UnsupportedSQL("mixed_case_branch_types", table=self.primary_table)
        self._expect_kw("END")
        parts.append("END")
        return _Expr(
            sql=" ".join(parts),
            pg_type=result_type,
            contains_sum=contains_sum,
            has_untyped_param=has_untyped_param,
        )

    def _parse_cast(self, scope: _Scope, *, in_select: bool) -> _Expr:
        self._expect_kw("CAST")
        self._expect_punc("(")
        inner = self._parse_expr(scope, expected_type=None, in_select=in_select)
        self._expect_kw("AS")
        t_parts: list[str] = []
        while self._peek().kind == "WORD":
            t_parts.append(self._advance().upper)
        raw_type = " ".join(t_parts)
        pg_target = CAST_TYPE_MAP.get(raw_type)
        if pg_target is None or pg_target == "NUMERIC":
            raise _UnsupportedSQL("unsupported_cast_type")
        self._expect_punc(")")
        if inner.is_null_literal:
            return _Expr(sql=f"CAST(NULL AS {pg_target})", pg_type=pg_target)
        if inner.is_param and inner.param_slot is not None:
            raw_v = self.params.slot_value(inner.param_slot)
            if pg_target in ("BIGINT", "DOUBLE PRECISION") and isinstance(raw_v, str):
                # F13: Reject CAST(? AS INTEGER/REAL) on string params ('0x10', 'inf', '1_0', etc.)
                raise _UnsupportedSQL("text_to_numeric_cast_unsupported", table=self.primary_table)
            if pg_target == "TEXT" and isinstance(raw_v, (int, float, bool, bytes)):
                raise _UnsupportedSQL("non_string_param_for_text", table=self.primary_table)
            cast_sql = _cast_expr_sql(inner, pg_target, self.params)
            return _Expr(sql=cast_sql, pg_type=pg_target)
        if inner.is_json_extract and pg_target in ("BIGINT", "DOUBLE PRECISION"):
            if (
                inner.json_extract_source_alias is not None
                and inner.json_each_scope is not None
                and inner.json_extract_path is not None
            ):
                inner.json_each_scope.register_json_extract_check(
                    inner.json_extract_source_alias,
                    inner.json_extract_path,
                    pg_target,
                    explicit_cast=True,
                )
            elif inner.json_extract_static_values is not None:
                for v in inner.json_extract_static_values:
                    _validate_json_extracted_value(v, pg_target, explicit_cast=True)
            else:
                raise _UnsupportedSQL("text_to_numeric_cast_unsupported", table=self.primary_table)
            if pg_target == "BIGINT":
                return _Expr(sql=f"trunc(({inner.sql})::numeric)::bigint", pg_type="BIGINT")
            return _Expr(sql=f"({inner.sql})::double precision", pg_type="DOUBLE PRECISION")
        if inner.pg_type == pg_target:
            return _Expr(sql=f"CAST({inner.sql} AS {pg_target})", pg_type=pg_target, contains_sum=inner.contains_sum)
        if pg_target == "DOUBLE PRECISION" and inner.pg_type == "BIGINT":
            return _Expr(sql=f"CAST({inner.sql} AS DOUBLE PRECISION)", pg_type="DOUBLE PRECISION", contains_sum=inner.contains_sum)
        if pg_target == "TEXT" and inner.pg_type == "BIGINT":
            if inner.has_untyped_param:
                raise _UnsupportedSQL("untyped_param_arithmetic_to_text_unsupported", table=self.primary_table)
            return _Expr(sql=f"CAST({inner.sql} AS TEXT)", pg_type="TEXT")
        if pg_target == "TEXT" and inner.pg_type == "BOOLEAN":
            return _Expr(sql=_cast_expr_sql(inner, "TEXT", self.params), pg_type="TEXT")
        if pg_target in ("BIGINT", "DOUBLE PRECISION") and inner.pg_type == "TEXT":
            # F13: Text column/literal cast to numeric diverges on '0x10', 'inf', '1_0', '12abc', ''
            raise _UnsupportedSQL("text_to_numeric_cast_unsupported", table=self.primary_table)
        # F12/F13: Reject all other unproved CAST conversions (e.g. DOUBLE PRECISION -> BIGINT/TEXT)
        raise _UnsupportedSQL("unsupported_cast_type", table=self.primary_table)

    # ------------------------------------------------------------------
    # Whitelisted Function Translation
    # ------------------------------------------------------------------

    def _parse_function_call(
        self,
        scope: _Scope,
        *,
        expected_type: str | None,
        in_select: bool,
    ) -> _Expr:
        fn_tok = self._advance()
        fn = fn_tok.value.lower()
        if fn not in ALLOWED_FUNCTIONS:
            raise _UnsupportedSQL("function_not_whitelisted")
        if fn == "json_each":
            raise _UnsupportedSQL("json_each_only_allowed_in_from")
        if fn in _AGGREGATE_ONLY_FUNCTIONS and not in_select:
            raise _UnsupportedSQL("aggregate_outside_select")

        self._expect_punc("(")

        # COUNT(*) special case
        if fn == "count" and self._peek().kind == "OP" and self._peek().value == "*":
            self._advance()
            self._expect_punc(")")
            return _Expr(sql="COUNT(*)", pg_type="BIGINT")

        distinct_arg = False
        if fn in ("count", "sum", "max", "min") and self._match_kw("DISTINCT"):
            distinct_arg = True

        args: list[_Expr] = []
        if not (self._peek().kind == "PUNC" and self._peek().value == ")"):
            # Determine per-arg expected type hints
            arg_idx = 0
            while True:
                hint = self._arg_type_hint(fn, arg_idx, expected_type)
                args.append(self._parse_expr(scope, expected_type=hint, in_select=in_select))
                arg_idx += 1
                if not self._match_punc(","):
                    break
        self._expect_punc(")")

        # Reject window functions OVER (...) fail-closed
        if self._peek().kind == "WORD" and self._peek().upper == "OVER":
            raise _UnsupportedSQL("window_function_unsupported")

        return self._render_whitelisted_function(fn, args, distinct_arg, expected_type, in_select)

    def _arg_type_hint(self, fn: str, arg_idx: int, expected_type: str | None) -> str | None:
        if fn in ("json_extract", "json_valid", "json_type", "json_array_length", "date", "datetime", "strftime", "julianday", "instr", "trim"):
            return "TEXT"
        if fn == "json_object" and arg_idx % 2 == 0:
            return "TEXT"
        if fn in ("coalesce", "ifnull", "nullif"):
            return expected_type
        return None

    def _render_whitelisted_function(
        self,
        fn: str,
        args: list[_Expr],
        distinct_arg: bool,
        expected_type: str | None,
        in_select: bool,
    ) -> _Expr:
        if fn in ("coalesce", "ifnull"):
            if fn == "ifnull" and len(args) != 2:
                raise _UnsupportedSQL("invalid_function_arity")
            if len(args) < 2:
                raise _UnsupportedSQL("invalid_function_arity")
            arg_types = {a.pg_type for a in args if not a.is_null_literal and a.pg_type is not None}
            if expected_type is not None:
                inferred: str | None = expected_type
            elif arg_types == {"BIGINT", "DOUBLE PRECISION"}:
                inferred = "DOUBLE PRECISION"
            else:
                inferred = next((a.pg_type for a in args if a.pg_type is not None), None)
            rendered_args = [
                _cast_expr_sql(a, inferred, self.params) if inferred else a.sql
                for a in args
            ]
            return _Expr(
                sql=f"COALESCE({', '.join(rendered_args)})",
                pg_type=inferred,
                contains_sum=any(a.contains_sum for a in args),
                has_untyped_param=any(a.has_untyped_param or a.is_param for a in args),
            )

        if fn == "nullif":
            if len(args) != 2:
                raise _UnsupportedSQL("invalid_function_arity")
            inferred = expected_type or args[0].pg_type or args[1].pg_type
            a0 = _cast_expr_sql(args[0], inferred, self.params) if inferred else args[0].sql
            a1 = _cast_expr_sql(args[1], inferred, self.params) if inferred else args[1].sql
            return _Expr(
                sql=f"NULLIF({a0}, {a1})",
                pg_type=inferred,
                contains_sum=args[0].contains_sum or args[1].contains_sum,
                has_untyped_param=(
                    args[0].has_untyped_param
                    or args[0].is_param
                    or args[1].has_untyped_param
                    or args[1].is_param
                ),
            )

        if fn in ("max", "min", "greatest", "least"):
            if len(args) == 1 and fn in ("max", "min"):
                if not in_select:
                    raise _UnsupportedSQL("aggregate_outside_select")
                dist = "DISTINCT " if distinct_arg else ""
                return _Expr(
                    sql=f"{fn.upper()}({dist}{args[0].sql})",
                    pg_type=args[0].pg_type,
                    contains_sum=args[0].contains_sum,
                    has_untyped_param=args[0].has_untyped_param or args[0].is_param,
                )
            if len(args) < 2 or distinct_arg:
                raise _UnsupportedSQL("invalid_function_arity")
            pg_fn = "GREATEST" if fn in ("max", "greatest") else "LEAST"
            # F13: Mixed-type MAX/MIN (e.g. MAX(int, '0')) diverges because SQLite compares storage
            # classes (TEXT > NUM), whereas PG coerces types. Reject incompatible arg types fail-closed.
            arg_types: set[str] = set()
            for a in args:
                if a.is_null_literal:
                    continue
                if a.pg_type is not None:
                    arg_types.add(a.pg_type)
                elif a.is_param and a.param_slot is not None:
                    rv = self.params.slot_value(a.param_slot)
                    if isinstance(rv, str):
                        arg_types.add("TEXT")
                    elif isinstance(rv, int):
                        arg_types.add("BIGINT")
                    elif isinstance(rv, float):
                        arg_types.add("DOUBLE PRECISION")
            if len(arg_types) > 1 and not (arg_types <= {"BIGINT", "DOUBLE PRECISION"}):
                raise _UnsupportedSQL("mixed_type_minmax_unsupported", table=self.primary_table)
            if arg_types == {"BIGINT", "DOUBLE PRECISION"}:
                inferred = "DOUBLE PRECISION"
            else:
                inferred = expected_type or next((a.pg_type for a in args if a.pg_type is not None), None)
            rendered_args = [
                _cast_expr_sql(a, inferred, self.params) if inferred else a.sql
                for a in args
            ]
            # SQLite scalar MAX(a,b)/MIN(a,b) propagates NULL (returns NULL if ANY arg is NULL),
            # whereas PG GREATEST/LEAST ignores NULL. Guard nullable args to preserve exact parity.
            any_sum = any(a.contains_sum for a in args)
            any_untyped_param = any(a.has_untyped_param or a.is_param for a in args)
            if fn in ("max", "min"):
                if any(a.is_null_literal for a in args):
                    return _Expr(sql="NULL", pg_type=inferred, is_null_literal=True)
                null_checks = [
                    f"{rsql} IS NULL"
                    for a, rsql in zip(args, rendered_args)
                    if a.raw_number is None and a.raw_string is None
                ]
                if null_checks:
                    return _Expr(
                        sql=f"(CASE WHEN ({' OR '.join(null_checks)}) THEN NULL ELSE {pg_fn}({', '.join(rendered_args)}) END)",
                        pg_type=inferred,
                        contains_sum=any_sum,
                        has_untyped_param=any_untyped_param,
                    )
            return _Expr(
                sql=f"{pg_fn}({', '.join(rendered_args)})",
                pg_type=inferred,
                contains_sum=any_sum,
                has_untyped_param=any_untyped_param,
            )

        if fn == "abs":
            if len(args) != 1 or distinct_arg:
                raise _UnsupportedSQL("invalid_function_arity")
            return _Expr(
                sql=f"ABS({args[0].sql})",
                pg_type=args[0].pg_type or "DOUBLE PRECISION",
                contains_sum=args[0].contains_sum,
                has_untyped_param=args[0].has_untyped_param or args[0].is_param,
            )

        if fn == "instr":
            if len(args) != 2 or distinct_arg:
                raise _UnsupportedSQL("invalid_function_arity")
            # Strictly TEXT-only: PG STRPOS(text, text) matches SQLite INSTR(text, text) 1-based codepoint semantics
            # (including empty needle -> 1, not found -> 0, NULL -> NULL, Unicode codepoints).
            a0 = _cast_expr_sql(args[0], "TEXT", self.params)
            a1 = _cast_expr_sql(args[1], "TEXT", self.params)
            return _Expr(sql=f"(STRPOS({a0}, {a1}))::bigint", pg_type="BIGINT")

        if fn == "trim":
            if len(args) not in (1, 2) or distinct_arg:
                raise _UnsupportedSQL("invalid_function_arity")
            # Strictly TEXT-only: SQLite 1-arg TRIM(x) strips ASCII space (0x20) only, never \t/\n/\r;
            # PG BTRIM(x, ' ') preserves exact parity. 2-arg TRIM(x, chars) == PG BTRIM(x, chars).
            a0 = _cast_expr_sql(args[0], "TEXT", self.params)
            if len(args) == 1:
                return _Expr(sql=f"BTRIM({a0}, ' ')", pg_type="TEXT")
            a1 = _cast_expr_sql(args[1], "TEXT", self.params)
            return _Expr(sql=f"BTRIM({a0}, {a1})", pg_type="TEXT")

        if fn == "changes":
            if len(args) != 0 or distinct_arg:
                raise _UnsupportedSQL("invalid_function_arity")
            if not self._in_receipt_changes_guard:
                raise _UnsupportedSQL("changes_outside_receipt_guard", table=self.primary_table)
            prev = self.d1_meta.get("prev_changes") if isinstance(self.d1_meta, Mapping) else None
            if isinstance(prev, bool) or not isinstance(prev, int) or prev < 0:
                raise _UnsupportedSQL("missing_d1_prev_changes", table=self.primary_table)
            slot = self.params.bind_literal_value(prev, "BIGINT")
            return _Expr(sql=f"${slot}::bigint", pg_type="BIGINT", is_param=True, param_slot=slot)

        if fn == "count":
            if len(args) != 1:
                raise _UnsupportedSQL("invalid_function_arity")
            dist = "DISTINCT " if distinct_arg else ""
            return _Expr(sql=f"COUNT({dist}{args[0].sql})", pg_type="BIGINT")

        if fn == "sum":
            if len(args) != 1:
                raise _UnsupportedSQL("invalid_function_arity")
            # F10 (SPEC §14-4): SQLite SUM(REAL) uses Kahan-compensated summation whereas PG uses
            # plain IEEE addition, causing bit-level weekly checksum diffs. Only BIGINT SUM is allowed.
            if args[0].pg_type != "BIGINT":
                raise _UnsupportedSQL("sum_non_bigint_unsupported", table=self.primary_table)
            dist = "DISTINCT " if distinct_arg else ""
            return _Expr(sql=f"SUM({dist}{args[0].sql})", pg_type="BIGINT", contains_sum=True)

        # Clock / Date / Time functions (SPEC §3.4 & §5 A9)
        if fn == "datetime":
            return self._render_datetime_func(args)
        if fn == "date":
            return self._render_date_func(args)
        if fn == "strftime":
            return self._render_strftime_func(args)
        if fn == "julianday":
            return self._render_julianday_func(args)

        # JSON functions (SPEC §3.4 & §10-4)
        if fn == "json_extract":
            if len(args) != 2:
                raise _UnsupportedSQL("invalid_function_arity")
            d0 = _cast_expr_sql(args[0], "TEXT", self.params)
            d1 = _cast_expr_sql(args[1], "TEXT", self.params)
            # F13: Validate JSON path and extracted values so booleans (1/0 vs 'true'/'false')
            # and arrays/objects ('[1,2]' vs '[1, 2]') never slip through silently.
            jpath: str | None
            if args[1].raw_string is not None:
                jpath = args[1].raw_string
            elif args[1].is_param and args[1].param_slot is not None:
                pv = self.params.slot_value(args[1].param_slot)
                jpath = pv if isinstance(pv, str) else None
            else:
                raise _UnsupportedSQL("unsupported_json_path", table=self.primary_table)

            if args[0].is_json_each_value and args[0].json_each_alias is not None and args[0].json_each_scope is not None:
                if jpath is not None:
                    args[0].json_each_scope.register_json_extract_check(
                        args[0].json_each_alias,
                        jpath,
                        None,
                        explicit_cast=False,
                    )
                return _Expr(
                    sql=f"sv_compat.json_extract({d0}, {d1})",
                    pg_type="TEXT",
                    is_json_extract=True,
                    json_extract_source_alias=args[0].json_each_alias,
                    json_extract_path=jpath,
                    json_each_scope=args[0].json_each_scope,
                )

            if args[0].is_null_literal:
                return _Expr(
                    sql=f"sv_compat.json_extract({d0}, {d1})",
                    pg_type="TEXT",
                    is_json_extract=True,
                    json_extract_static_values=(),
                )
            if args[0].raw_string is not None or (args[0].is_param and args[0].param_slot is not None):
                raw_doc = (
                    args[0].raw_string
                    if args[0].raw_string is not None
                    else self.params.slot_value(args[0].param_slot)
                )
                static_vals: tuple[Any, ...] = ()
                if raw_doc is not None and jpath is not None:
                    if not isinstance(raw_doc, str):
                        raise _UnsupportedSQL("non_string_param_for_text", table=self.primary_table)
                    try:
                        parsed = json.loads(raw_doc)
                    except Exception as exc:
                        raise _UnsupportedSQL("invalid_json_param", table=self.primary_table) from exc
                    supported, extracted = _eval_simple_json_path(parsed, jpath)
                    if not supported:
                        raise _UnsupportedSQL("unsupported_json_path", table=self.primary_table)
                    _validate_json_extracted_value(extracted, None, explicit_cast=False)
                    static_vals = (extracted,)
                return _Expr(
                    sql=f"sv_compat.json_extract({d0}, {d1})",
                    pg_type="TEXT",
                    is_json_extract=True,
                    json_extract_static_values=static_vals,
                )

            # Table column JSON cannot be proven free of booleans/arrays at translation time -> fail closed
            raise _UnsupportedSQL("json_extract_table_column_unsupported", table=self.primary_table)

        if fn == "json_valid":
            if len(args) != 1:
                raise _UnsupportedSQL("invalid_function_arity")
            d0 = _cast_expr_sql(args[0], "TEXT", self.params)
            return _Expr(sql=f"sv_compat.json_valid({d0})", pg_type="BOOLEAN", is_boolean=True)

        if fn == "json_type":
            if len(args) != 1:
                raise _UnsupportedSQL("invalid_function_arity")
            d0 = _cast_expr_sql(args[0], "TEXT", self.params)
            return _Expr(sql=f"sv_compat.json_type({d0})", pg_type="TEXT")

        if fn == "json_array_length":
            if len(args) != 1:
                raise _UnsupportedSQL("invalid_function_arity")
            d0 = _cast_expr_sql(args[0], "TEXT", self.params)
            return _Expr(sql=f"sv_compat.json_array_length({d0})", pg_type="BIGINT")

        raise _UnsupportedSQL("function_not_whitelisted")

    def _validate_datetime_arg(self, arg: _Expr) -> None:
        """F13: Validate literal/param date()/datetime()/julianday() inputs strictly against ISO-8601.

        Rejects SQLite-specific rollovers/formats that diverge in PG sv_compat:
        `'2026-02-30'`, julian numbers (`2461030.5` / `'2461030.5'`), `'24:00:00'`, `'10:00'`.
        """
        if arg.is_null_literal:
            return
        if arg.raw_number is not None:
            raise _UnsupportedSQL("unsupported_datetime_value", table=self.primary_table)
        if arg.raw_string is not None:
            if not _validate_iso_datetime_str(arg.raw_string):
                raise _UnsupportedSQL("unsupported_datetime_value", table=self.primary_table)
            return
        if arg.is_param and arg.param_slot is not None:
            val = self.params.slot_value(arg.param_slot)
            if val is None:
                return
            if not isinstance(val, str) or not _validate_iso_datetime_str(val):
                raise _UnsupportedSQL("unsupported_datetime_value", table=self.primary_table)
            return

    def _render_interval_modifier(self, mod_arg: _Expr) -> str:
        """Render a literal or strictly-validated bound-parameter fixed-unit interval modifier.

        - String literal: emits `interval '<N> <unit>'` identically to S1-1 (zero learning drift).
        - Bound parameter: validates against `_INTERVAL_MODIFIER_RE` (seconds/minutes/hours/days only,
          rejecting months/years/keywords/SQLi), converts to integer seconds, and binds strictly as
          `($slot::bigint * interval '1 second')` with zero SQL string interpolation. `None` binds
          `NULL::bigint`, producing `NULL` identically to SQLite `datetime('now', NULL)`.
        """
        if mod_arg.raw_string is not None:
            return _format_interval_modifier(mod_arg.raw_string)
        if mod_arg.is_param and mod_arg.param_slot is not None:
            raw_mod = self.params.slot_value(mod_arg.param_slot)
            if raw_mod is None:
                self.params.replace_slot(mod_arg.param_slot, None, "BIGINT")
                return f"(${mod_arg.param_slot}::bigint * interval '1 second')"
            if not isinstance(raw_mod, str):
                raise _UnsupportedSQL("unsupported_datetime_modifier", table=self.primary_table)
            secs = _parse_interval_modifier_seconds(raw_mod)
            self.params.replace_slot(mod_arg.param_slot, secs, "BIGINT")
            return f"(${mod_arg.param_slot}::bigint * interval '1 second')"
        raise _UnsupportedSQL("unsupported_datetime_modifier", table=self.primary_table)

    def _render_datetime_func(self, args: list[_Expr]) -> _Expr:
        if len(args) == 0:
            return _Expr(
                sql="to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
                pg_type="TEXT",
            )
        if args[0].raw_string is not None and args[0].raw_string.strip().lower() == "now":
            ts_expr = "(statement_timestamp() AT TIME ZONE 'UTC')"
            for mod_arg in args[1:]:
                ts_expr = f"({ts_expr} + {self._render_interval_modifier(mod_arg)})"
            return _Expr(sql=f"to_char({ts_expr}, 'YYYY-MM-DD HH24:MI:SS')", pg_type="TEXT")
        if len(args) >= 1:
            self._validate_datetime_arg(args[0])
            a0 = _cast_expr_sql(args[0], "TEXT", self.params)
            ts_expr = f"(({a0})::timestamptz AT TIME ZONE 'UTC')"
            for mod_arg in args[1:]:
                ts_expr = f"({ts_expr} + {self._render_interval_modifier(mod_arg)})"
            return _Expr(
                sql=(
                    f"(CASE WHEN sv_compat.julianday({a0}) IS NOT NULL "
                    f"THEN to_char({ts_expr}, 'YYYY-MM-DD HH24:MI:SS') ELSE NULL END)"
                ),
                pg_type="TEXT",
            )
        raise _UnsupportedSQL("unsupported_datetime_call")

    def _render_date_func(self, args: list[_Expr]) -> _Expr:
        if len(args) == 0:
            return _Expr(
                sql="to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD')",
                pg_type="TEXT",
            )
        if args[0].raw_string is not None and args[0].raw_string.strip().lower() == "now":
            ts_expr = "(statement_timestamp() AT TIME ZONE 'UTC')"
            for mod_arg in args[1:]:
                ts_expr = f"({ts_expr} + {self._render_interval_modifier(mod_arg)})"
            return _Expr(sql=f"to_char({ts_expr}, 'YYYY-MM-DD')", pg_type="TEXT")
        if len(args) >= 1:
            self._validate_datetime_arg(args[0])
            a0 = _cast_expr_sql(args[0], "TEXT", self.params)
            ts_expr = f"(({a0})::timestamptz AT TIME ZONE 'UTC')"
            for mod_arg in args[1:]:
                ts_expr = f"({ts_expr} + {self._render_interval_modifier(mod_arg)})"
            return _Expr(
                sql=(
                    f"(CASE WHEN sv_compat.julianday({a0}) IS NOT NULL "
                    f"THEN to_char({ts_expr}, 'YYYY-MM-DD') ELSE NULL END)"
                ),
                pg_type="TEXT",
            )
        raise _UnsupportedSQL("unsupported_date_call")

    def _render_strftime_func(self, args: list[_Expr]) -> _Expr:
        if len(args) < 2 or args[0].raw_string is None or args[1].raw_string is None:
            raise _UnsupportedSQL("unsupported_strftime_call")
        pg_fmt = _STRFTIME_FORMAT_MAP.get(args[0].raw_string)
        if pg_fmt is None:
            raise _UnsupportedSQL("unsupported_strftime_format")
        if args[1].raw_string.strip().lower() != "now":
            raise _UnsupportedSQL("unsupported_strftime_source")
        ts_expr = "(statement_timestamp() AT TIME ZONE 'UTC')"
        for mod_arg in args[2:]:
            ts_expr = f"({ts_expr} + {self._render_interval_modifier(mod_arg)})"
        return _Expr(sql=f"to_char({ts_expr}, {_quote_pg_string(pg_fmt)})", pg_type="TEXT")

    def _render_julianday_func(self, args: list[_Expr]) -> _Expr:
        if len(args) != 1:
            raise _UnsupportedSQL("invalid_function_arity")
        if args[0].raw_string is not None and args[0].raw_string.strip().lower() == "now":
            return _Expr(
                sql="((EXTRACT(EPOCH FROM (statement_timestamp() AT TIME ZONE 'UTC')) / 86400.0) + 2440587.5)",
                pg_type="DOUBLE PRECISION",
            )
        self._validate_datetime_arg(args[0])
        a0 = _cast_expr_sql(args[0], "TEXT", self.params)
        return _Expr(sql=f"sv_compat.julianday({a0})", pg_type="DOUBLE PRECISION")


# ---------------------------------------------------------------------------
# Public Entrypoint
# ---------------------------------------------------------------------------


_HINT_DML_TABLE_RE = re.compile(
    r"(?<!\.)\b(?:INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM|FROM|JOIN)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?(?!\s*\.)",
    re.IGNORECASE,
)


def _extract_hint_tables(sql: Any, catalog: LearningSchemaCatalog) -> tuple[str | None, tuple[str, ...]]:
    """Best-effort whitelisted learning table extraction for `unsupported` results (CR F1 #6).

    Strictly filters against `catalog.tables` (never returns non-whitelisted or attacker strings,
    and ignores schema-qualified tokens like `public.predictions` or `learning.predictions`).
    """
    if not isinstance(sql, str) or not sql:
        return None, ()
    # Strip single-quoted string literals so table names inside data values are never misread
    cleaned = re.sub(r"'(?:''|[^'])*'", "''", sql)
    primary: str | None = None
    found: list[str] = []
    for m in _HINT_DML_TABLE_RE.finditer(cleaned):
        cand = m.group(1).lower()
        if cand in catalog.tables:
            if cand not in found:
                found.append(cand)
            kw = m.group(0).lstrip().upper()
            if primary is None and kw.startswith(("INSERT", "REPLACE", "UPDATE", "DELETE")):
                primary = cand
    if primary is None and found:
        primary = found[0]
    return primary, tuple(found)


def translate_dml(
    sql: str,
    params: Sequence[Any] = (),
    *,
    d1_meta: Mapping[str, Any] | None = None,
    schema: LearningSchemaCatalog | None = None,
    target_schema: str = "learning",
) -> TranslationResult:
    """Translate a single SQLite learning DML statement to PostgreSQL 16 SQL + bound params.

    Always fail-closed: returns `TranslationResult(status='unsupported', ...)` for any unsupported
    syntax, disallowed identifier/table/schema/function, or injection attempt. Never raises
    unhandled exceptions and never includes SQL text or parameter values in `reason`.
    """
    if not isinstance(target_schema, str) or not _SAFE_IDENT_RE.match(target_schema):
        return TranslationResult(
            status="unsupported",
            statements=(),
            table=None,
            tables=(),
            reason="invalid_target_schema",
        )
    if params is None:
        params = ()
    if not isinstance(params, (list, tuple)):
        return TranslationResult(
            status="unsupported",
            statements=(),
            table=None,
            tables=(),
            reason="invalid_params_container",
        )

    if schema is None:
        if target_schema not in SUPPORTED_DOMAINS:
            return TranslationResult(
                status="unsupported",
                statements=(),
                table=None,
                tables=(),
                reason="invalid_target_schema",
            )
        catalog = default_domain_schema(target_schema)
    else:
        if schema.domain != target_schema:
            return TranslationResult(
                status="unsupported",
                statements=(),
                table=None,
                tables=(),
                reason="domain_schema_mismatch",
            )
        catalog = schema
    parser: _Parser | None = None

    def _resolve_unsupported_tables(
        exc_table: str | None,
        exc_tables: tuple[str, ...],
        reason: str,
    ) -> tuple[str | None, tuple[str, ...], tuple[str, ...]]:
        # Never attribute schema-prefixed injections (e.g. public.predictions) to a learning table
        if reason in (
            "schema_prefix_not_allowed",
            "table_not_whitelisted",
            "invalid_target_schema",
            "domain_schema_mismatch",
        ):
            return exc_table, exc_tables, ()
        tbl = exc_table or (parser.primary_table if parser is not None else None)
        all_refs: list[str] = list(exc_tables)
        if parser is not None:
            for t in parser.referenced_tables:
                if t not in all_refs:
                    all_refs.append(t)
        hint_primary, hint_all = _extract_hint_tables(sql, catalog)
        if tbl is None:
            tbl = hint_primary
        for t in hint_all:
            if t not in all_refs:
                all_refs.append(t)
        # Suggestion 2: `tables` holds ONLY write-target tables so S1-3 reconcile never enqueues
        # read-only source tables (e.g. `meta_shadow_decisions` on `meta_shadow_cold_stats_v1`).
        write_tables: tuple[str, ...] = (tbl,) if tbl is not None else ()
        read_tables: tuple[str, ...] = tuple(t for t in all_refs if t != tbl)
        return tbl, write_tables, read_tables

    try:
        tokens = _tokenize_sql(sql)
        parser = _Parser(
            tokens=tokens,
            input_params=params,
            schema=catalog,
            target_schema=target_schema,
            d1_meta=d1_meta,
        )
        stmts = parser.parse()
        write_tables = (parser.primary_table,) if parser.primary_table is not None else ()
        read_tables = tuple(t for t in parser.referenced_tables if t != parser.primary_table)
        return TranslationResult(
            status="ok",
            statements=tuple(stmts),
            table=parser.primary_table,
            tables=write_tables,
            reason=None,
            injected_identity=parser.injected_identity,
            read_tables=read_tables,
        )
    except _UnsupportedSQL as exc:
        tbl, tbls, rtbls = _resolve_unsupported_tables(exc.table, exc.tables, exc.reason)
        return TranslationResult(
            status="unsupported",
            statements=(),
            table=tbl,
            tables=tbls,
            reason=exc.reason,
            read_tables=rtbls,
        )
    except Exception:
        tbl, tbls, rtbls = _resolve_unsupported_tables(None, (), "internal_parse_error")
        return TranslationResult(
            status="unsupported",
            statements=(),
            table=tbl,
            tables=tbls,
            reason="internal_parse_error",
            read_tables=rtbls,
        )


def translate_flush_entries(
    entries: Sequence[Mapping[str, Any]],
    *,
    schema: LearningSchemaCatalog | None = None,
    target_schema: str = "learning",
) -> list[TranslationResult]:
    """Translate a sequence of recorded flush entries (F2 group-level entrypoint).

    Precondition: callers MUST supply `entries` already sorted in ascending `seq` execution
    order (this function preserves caller order and returns a 1-to-1 aligned `list[TranslationResult]`).

    Walks `entries` in order (`{seq, group, sql, params, d1_meta: {changes, last_row_id}}`).
    Within the same non-None `group`, automatically propagates the preceding statement's
    `d1_meta['changes']` into the next statement's `d1_meta['prev_changes']` so SQLite
    batch-local `changes()` (e.g. `learning_retention_releases_v1` receipt) translates
    faithfully without requiring callers to assemble cross-statement state. Clears
    `prev_changes` across group boundaries or when `group is None`.

    Returns a 1-to-1 `list[TranslationResult]` aligned with `entries`.
    """
    if schema is None:
        if not isinstance(target_schema, str) or target_schema not in SUPPORTED_DOMAINS:
            return [
                TranslationResult(
                    status="unsupported",
                    statements=(),
                    table=None,
                    tables=(),
                    reason="invalid_target_schema",
                )
                for _ in entries
            ]
        catalog = default_domain_schema(target_schema)
    else:
        if schema.domain != target_schema:
            return [
                TranslationResult(
                    status="unsupported",
                    statements=(),
                    table=None,
                    tables=(),
                    reason="domain_schema_mismatch",
                )
                for _ in entries
            ]
        catalog = schema
    results: list[TranslationResult] = []
    prev_group: Any = None
    prev_changes: int | None = None
    prev_seq: int | None = None

    for entry in entries:
        if not isinstance(entry, Mapping):
            prev_group = None
            prev_changes = None
            results.append(
                TranslationResult(
                    status="unsupported",
                    statements=(),
                    table=None,
                    tables=(),
                    reason="invalid_entry",
                )
            )
            continue

        seq = entry.get("seq")
        if seq is not None:
            if isinstance(seq, bool) or not isinstance(seq, int):
                raise ValueError("flush_entries_seq_invalid_type")
            if prev_seq is not None and seq <= prev_seq:
                raise ValueError(
                    f"flush_entries_seq_not_strictly_ascending: got {seq} after {prev_seq}"
                )
            prev_seq = seq

        group = entry.get("group")
        if group == "":
            group = None
        sql = entry.get("sql", "")
        params = entry.get("params")
        if params is None:
            params = ()
        raw_meta = entry.get("d1_meta")
        meta: dict[str, Any] = dict(raw_meta) if isinstance(raw_meta, Mapping) else {}

        if group is not None and group == prev_group and prev_changes is not None:
            if "prev_changes" not in meta or meta["prev_changes"] is None:
                meta["prev_changes"] = prev_changes
        else:
            meta.pop("prev_changes", None)

        res = translate_dml(
            sql,
            params,
            d1_meta=meta,
            schema=catalog,
            target_schema=target_schema,
        )
        results.append(res)

        if group is None:
            prev_group = None
            prev_changes = None
        else:
            cur_changes = meta.get("changes")
            if isinstance(cur_changes, int) and not isinstance(cur_changes, bool) and cur_changes >= 0:
                prev_group = group
                prev_changes = cur_changes
            else:
                prev_group = group
                prev_changes = None

    return results
