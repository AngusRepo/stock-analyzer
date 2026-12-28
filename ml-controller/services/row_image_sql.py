"""Zero-dependency `row_image` SQL annotation for dual-write `RETURNING` capture.

Lives under `services/` with zero external or mirror-package dependencies so
Modal-mounted service modules can annotate untranslatable SQLite DML statements
without importing runtime mirror packages (preserving the Modal isolation contract).

When dual-write is OFF (or no mirror hook is installed), `RowImageSql` behaves
byte-for-byte identically to a plain `str` (same value, equality, JSON encoding,
zero SQL rewrite).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Sequence

VALID_ROW_IMAGE_OPS = frozenset({"insert", "update", "delete"})
_SAFE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FORBIDDEN_ROW_IMAGE_PREFIXES = ("pg_", "sqlite_", "_cf_")


def is_safe_row_image_ident(value: Any, *, allow_system_prefix: bool = False) -> bool:
    if not isinstance(value, str) or not _SAFE_SQL_IDENT_RE.fullmatch(value):
        return False
    if not allow_system_prefix and value.lower().startswith(_FORBIDDEN_ROW_IMAGE_PREFIXES):
        return False
    return True


@dataclass(frozen=True)
class RowImageSpec:
    """Explicit annotation for a DML statement that captures D1 `RETURNING` rows
    when dual-write is enabled and replays them directly as `type='row_image'`.
    """

    op: str  # "insert" | "update" | "delete"
    table: str
    pk: tuple[str, ...]
    columns: tuple[str, ...] = ()
    conflict_keys: tuple[str, ...] | None = None


class RowImageSql(str):
    """`str` subclass carrying `RowImageSpec` metadata without altering string value."""

    row_image_spec: RowImageSpec

    def __new__(cls, sql: str, spec: RowImageSpec) -> "RowImageSql":
        obj = super().__new__(cls, sql)
        obj.row_image_spec = spec
        return obj


def mark_row_image_sql(
    sql: str,
    *,
    op: str,
    table: str,
    pk: Sequence[str],
    columns: Sequence[str] = (),
    conflict_keys: Sequence[str] | None = None,
) -> RowImageSql:
    """Annotate a SQL string with its `row_image` dual-write spec (no-op when dual-write is OFF)."""
    op_norm = str(op).strip().lower()
    if op_norm not in VALID_ROW_IMAGE_OPS:
        raise ValueError(f"Unsupported row_image op: {op!r}")
    table_norm = str(table).strip()
    if not is_safe_row_image_ident(table_norm):
        raise ValueError(f"Unsafe row_image table identifier: {table!r}")
    pk_tuple = tuple(str(c).strip() for c in pk)
    if not pk_tuple or not all(is_safe_row_image_ident(c, allow_system_prefix=True) for c in pk_tuple):
        raise ValueError(f"Unsafe row_image pk columns: {pk!r}")
    col_tuple = tuple(str(c).strip() for c in columns)
    if any(not is_safe_row_image_ident(c, allow_system_prefix=True) for c in col_tuple):
        raise ValueError(f"Unsafe row_image columns: {columns!r}")
    if op_norm == "delete" and col_tuple:
        raise ValueError("row_image delete spec must not specify non-PK columns")
    if op_norm in ("insert", "update") and not col_tuple:
        raise ValueError(f"row_image {op_norm} spec must specify columns")
    ck_tuple: tuple[str, ...] | None = None
    if conflict_keys is not None:
        if op_norm != "insert":
            raise ValueError("row_image conflict_keys is only valid for op='insert'")
        ck_tuple = tuple(str(c).strip() for c in conflict_keys)
        if not ck_tuple or not all(is_safe_row_image_ident(c, allow_system_prefix=True) for c in ck_tuple):
            raise ValueError(f"Unsafe row_image conflict_keys: {conflict_keys!r}")
        available = set(pk_tuple) | set(col_tuple)
        if any(c not in available for c in ck_tuple):
            raise ValueError("row_image conflict_keys must be included in pk or columns")
    return RowImageSql(
        sql,
        RowImageSpec(
            op=op_norm,
            table=table_norm,
            pk=pk_tuple,
            columns=col_tuple,
            conflict_keys=ck_tuple,
        ),
    )
