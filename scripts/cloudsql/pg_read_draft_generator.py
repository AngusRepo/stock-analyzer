#!/usr/bin/env python3
"""Card #953 (P0, Deliverable 3): Read-SQL PG16 Draft Generator built on PR #880's translator.

Generates PostgreSQL 16 draft SQL from SQLite `SELECT` / `WITH ... SELECT` queries
for human review and check-in (SPEC: "PR #880 的翻譯器只用來產生初稿，產出後進版控、逐句驗。
翻不成的由人寫。" — NOT runtime SQL translation!).

Reuses `ml-controller/pg_mirror/translate.py` directly (`_tokenize_sql`, `default_domain_schema`,
`glob_to_posix_regex`, `CAST_TYPE_MAP`, `_STRFTIME_FORMAT_MAP`, `_INTERVAL_MODIFIER_RE`,
`_FORBIDDEN_IDENT_EXACT`, `_FORBIDDEN_IDENT_PREFIXES`) WITHOUT altering any Stage 1 write-translator
behavior or `learning` golden tests.

Fail-closed rule:
  Any unsupported construct (`rowid`, `PRAGMA`, `sqlite_master`, `sqlite_sequence`, `INDEXED BY`,
  `typeof`, dynamic SQL template markers, unknown functions, cross-domain tables, etc.) returns
  `ReadDraftResult(status='manual_pg_rewrite', pg_sql=None, reason='<static_code>', ...)` rather
  than emitting broken SQL.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from pg_mirror import translate as _tr  # noqa: E402
from pg_mirror.translate import (  # noqa: E402
    CAST_TYPE_MAP,
    SUPPORTED_DOMAINS,
    LearningSchemaCatalog,
    _FORBIDDEN_IDENT_EXACT,
    _FORBIDDEN_IDENT_PREFIXES,
    _INTERVAL_MODIFIER_RE,
    _INTERVAL_UNIT_SECONDS,
    _MAX_INTERVAL_MODIFIER_SECONDS,
    _STRFTIME_FORMAT_MAP,
    _Token,
    _UnsupportedSQL,
    _tokenize_sql,
    default_domain_schema,
    glob_to_posix_regex,
)

# Allowed SQLite read-side functions (lowercase).
# Anything outside this whitelist returns `manual_pg_rewrite`.
READ_ALLOWED_FUNCTIONS: frozenset[str] = frozenset(
    {
        # Null / conditional / comparison
        "coalesce",
        "ifnull",
        "nullif",
        "max",
        "min",
        "greatest",
        "least",
        # Math
        "abs",
        "round",
        # Aggregates
        "count",
        "sum",
        "avg",
        "total",
        "group_concat",
        # Window functions
        "row_number",
        "rank",
        "dense_rank",
        "lag",
        "lead",
        "first_value",
        "last_value",
        "ntile",
        # String functions
        "lower",
        "upper",
        "trim",
        "ltrim",
        "rtrim",
        "length",
        "substr",
        "substring",
        "replace",
        "instr",
        "printf",
        # Clock / date functions (A9 UTC rules)
        "datetime",
        "date",
        "strftime",
        "julianday",
        # JSON helpers (sv_compat / jsonb)
        "json_extract",
        "json_valid",
        "json_type",
        "json_array_length",
    }
)

_WINDOW_ONLY_FUNCS: frozenset[str] = frozenset(
    {"row_number", "rank", "dense_rank", "lag", "lead", "first_value", "last_value", "ntile"}
)

_DYNAMIC_SQL_MARKER_RE = re.compile(r"\$\{[^}]+\}|\{[A-Za-z_][^}]*\}|\{EXPR\}")
_CLAUSE_STOP_KEYWORDS: frozenset[str] = frozenset(
    {
        "FROM",
        "WHERE",
        "GROUP",
        "HAVING",
        "WINDOW",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "NATURAL",
        "ON",
        "USING",
        "AS",
        "SET",
        "VALUES",
        "INTO",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
    }
)


@dataclass(frozen=True)
class ReadDraftResult:
    status: Literal["ok", "manual_pg_rewrite"]
    pg_sql: str | None
    domain: str
    tables: tuple[str, ...]
    param_count: int
    reason: str | None = None
    review_notes: tuple[str, ...] = ()


class _ManualRewrite(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _quote_pg_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _format_ident(ident: str, quoted: bool = False) -> str:
    if quoted:
        return '"' + ident.replace('"', '""') + '"'
    return ident


def _check_forbidden_ident(name: str) -> None:
    low = name.lower()
    if low in _FORBIDDEN_IDENT_EXACT:
        if low in ("rowid", "_rowid_", "oid"):
            raise _ManualRewrite("rowid_reference_manual_rewrite")
        raise _ManualRewrite(f"forbidden_identifier:{low}")
    for pref in _FORBIDDEN_IDENT_PREFIXES:
        if low.startswith(pref):
            raise _ManualRewrite(f"forbidden_identifier_prefix:{pref}")


def _parse_interval_seconds(mod_str: str) -> int:
    m = _INTERVAL_MODIFIER_RE.match(mod_str)
    if not m:
        raise _ManualRewrite("unsupported_datetime_modifier")
    amount = int(m.group(1))
    unit = m.group(2).lower()
    secs = amount * _INTERVAL_UNIT_SECONDS[unit]
    if abs(secs) > _MAX_INTERVAL_MODIFIER_SECONDS:
        raise _ManualRewrite("datetime_modifier_out_of_range")
    return secs


class _ReadParser:
    """Recursive-descent SQLite SELECT / WITH-SELECT -> PG16 draft translator."""

    def __init__(
        self,
        tokens: list[_Token],
        schema: LearningSchemaCatalog,
        target_schema: str,
    ) -> None:
        self.tokens = tokens
        self.pos = 0
        self.schema = schema
        self.target_schema = target_schema
        self.param_counter = 0
        self.saw_unnumbered_param = False
        self.saw_numbered_param = False
        self.max_param_idx = 0
        self.referenced_tables: list[str] = []
        self.review_notes: list[str] = []
        self.cte_scopes: list[set[str]] = []
        # Each scope: (tables, alias->table, outer_nullable_aliases_or_tables)
        self.table_scopes: list[tuple[list[str], dict[str, str], set[str]]] = []

    def _note(self, code: str) -> None:
        if code not in self.review_notes:
            self.review_notes.append(code)

    def _in_cte(self, name: str) -> bool:
        low = name.lower()
        return any(low in scope for scope in self.cte_scopes)

    def _register_from_table(self, table_name: str, alias: str | None, *, outer_nullable: bool = False) -> None:
        if not self.table_scopes:
            return
        tables, aliases, outer_nulls = self.table_scopes[-1]
        low = table_name.lower()
        if low not in tables:
            tables.append(low)
        aliases[low] = low
        if alias:
            aliases[alias.lower()] = low
        if outer_nullable:
            outer_nulls.add(low)
            if alias:
                outer_nulls.add(alias.lower())

    def _mark_existing_scope_outer_nullable(self) -> None:
        if not self.table_scopes:
            return
        tables, aliases, outer_nulls = self.table_scopes[-1]
        for t in tables:
            outer_nulls.add(t)
        for a in aliases:
            outer_nulls.add(a)

    def _resolve_order_expr_not_null(self, expr_tokens: list[_Token]) -> tuple[bool | None, bool]:
        """Determine whether an ORDER BY expression refers to a known NOT NULL column.

        Returns `(not_null, from_outer_join)`:
          - `(True, False)`: proven NOT NULL (or primary key) in a non-outer-joined table.
          - `(False, True)`: column comes from a LEFT/RIGHT/FULL OUTER JOIN nullable side!
          - `(False, False)`: proven nullable in domain schema.
          - `(None, False)`: cannot prove non-nullability (expression, alias, CTE, or ambiguous).
        """
        if not expr_tokens:
            return None, False
        qual: str | None = None
        col_name: str | None = None
        if len(expr_tokens) == 1 and expr_tokens[0].kind in ("WORD", "QIDENT"):
            col_name = expr_tokens[0].value.lower()
        elif (
            len(expr_tokens) == 3
            and expr_tokens[0].kind in ("WORD", "QIDENT")
            and expr_tokens[1].kind == "PUNC"
            and expr_tokens[1].value == "."
            and expr_tokens[2].kind in ("WORD", "QIDENT")
        ):
            qual = expr_tokens[0].value.lower()
            col_name = expr_tokens[2].value.lower()
        else:
            return None, False

        # Search innermost table scope first
        for tables, aliases, outer_nulls in reversed(self.table_scopes):
            if qual is not None:
                if qual in outer_nulls:
                    return False, True
                tbl_name = aliases.get(qual)
                if tbl_name is None:
                    continue
                if tbl_name in outer_nulls:
                    return False, True
                tschema = self.schema.tables.get(tbl_name)
                if tschema is None:
                    return None, False
                cschema = tschema.columns_by_name.get(col_name)
                if cschema is None:
                    return None, False
                return bool(cschema.not_null or cschema.pk_order > 0), False
            else:
                matches = []
                any_outer = False
                for tbl_name in tables:
                    tschema = self.schema.tables.get(tbl_name)
                    if tschema and col_name in tschema.columns_by_name:
                        matches.append(tschema.columns_by_name[col_name])
                        if tbl_name in outer_nulls:
                            any_outer = True
                if any_outer:
                    return False, True
                if len(matches) == 1:
                    cschema = matches[0]
                    return bool(cschema.not_null or cschema.pk_order > 0), False
                if len(matches) > 1:
                    if all(c.not_null or c.pk_order > 0 for c in matches):
                        return True, False
                    return False, False
        return None, False

    def _format_order_item(self, expr_sql: str, expr_tokens: list[_Token], dir_kw: str | None, nulls_kw: str | None) -> str:
        """Render ORDER BY item preserving SQLite NULL ordering semantics in PostgreSQL.

        SQLite orders NULLs first on ASC and last on DESC; PostgreSQL defaults to the opposite.
        - Explicit NULLS FIRST/LAST is preserved verbatim.
        - Proven NOT NULL columns (not on nullable outer-join side) omit redundant NULLS clause.
        - Nullable / outer-joined columns automatically emit `ASC NULLS FIRST` or `DESC NULLS LAST`.
        - Unknown expressions/aliases/CTE columns emit `ASC NULLS FIRST` / `DESC NULLS LAST`
          and attach a `nullable_order_by_review` note.
        """
        if nulls_kw is not None:
            dir_part = f" {dir_kw}" if dir_kw else ""
            return f"{expr_sql}{dir_part} {nulls_kw}"

        is_desc = dir_kw == "DESC"
        not_null, from_outer_join = self._resolve_order_expr_not_null(expr_tokens)
        if not_null is True:
            dir_part = f" {dir_kw}" if dir_kw else ""
            return f"{expr_sql}{dir_part}"

        effective_dir = "DESC" if is_desc else "ASC"
        effective_nulls = "NULLS LAST" if is_desc else "NULLS FIRST"
        if from_outer_join:
            self._note(f"outer_join_nullable_order_by:{expr_sql}")
        elif not_null is None:
            self._note(f"nullable_order_by_review:{expr_sql}")
        else:
            self._note(f"nullable_order_by_nulls_added:{expr_sql}")
        return f"{expr_sql} {effective_dir} {effective_nulls}"

    def peek(self, offset: int = 0) -> _Token:
        idx = self.pos + offset
        if idx >= len(self.tokens):
            return self.tokens[-1]
        return self.tokens[idx]

    def advance(self) -> _Token:
        tok = self.peek()
        if tok.kind != "EOF":
            self.pos += 1
        return tok

    def match_word(self, word: str) -> bool:
        tok = self.peek()
        if tok.kind == "WORD" and tok.upper == word:
            self.pos += 1
            return True
        return False

    def expect_word(self, word: str) -> _Token:
        tok = self.peek()
        if tok.kind == "WORD" and tok.upper == word:
            self.pos += 1
            return tok
        raise _ManualRewrite(f"expected_keyword_{word.lower()}")

    def match_punc(self, ch: str) -> bool:
        tok = self.peek()
        if tok.kind == "PUNC" and tok.value == ch:
            self.pos += 1
            return True
        return False

    def expect_punc(self, ch: str) -> _Token:
        tok = self.peek()
        if tok.kind == "PUNC" and tok.value == ch:
            self.pos += 1
            return tok
        raise _ManualRewrite("unexpected_syntax")

    def parse_statement(self) -> str:
        tok = self.peek()
        if tok.kind == "WORD" and tok.upper == "PRAGMA":
            raise _ManualRewrite("pragma_not_supported_in_pg")
        if tok.kind == "WORD" and tok.upper == "WITH":
            sql = self._parse_with_select()
        elif tok.kind == "WORD" and tok.upper == "SELECT":
            sql = self._parse_compound_select()
        else:
            raise _ManualRewrite("not_a_read_select")
        if self.peek().kind != "EOF":
            raise _ManualRewrite("trailing_tokens_unsupported")
        return sql

    def _parse_with_select(self) -> str:
        self.expect_word("WITH")
        parts = ["WITH"]
        if self.match_word("RECURSIVE"):
            parts.append("RECURSIVE")
        cte_names: set[str] = set()
        self.cte_scopes.append(cte_names)
        try:
            ctes: list[str] = []
            while True:
                name_tok = self.advance()
                if name_tok.kind not in ("WORD", "QIDENT"):
                    raise _ManualRewrite("invalid_cte_name")
                _check_forbidden_ident(name_tok.value)
                cte_names.add(name_tok.value.lower())
                cte_head = _format_ident(name_tok.value, name_tok.kind == "QIDENT")
                if self.match_punc("("):
                    cols: list[str] = []
                    while True:
                        c_tok = self.advance()
                        if c_tok.kind not in ("WORD", "QIDENT"):
                            raise _ManualRewrite("invalid_cte_column")
                        _check_forbidden_ident(c_tok.value)
                        cols.append(_format_ident(c_tok.value, c_tok.kind == "QIDENT"))
                        if not self.match_punc(","):
                            break
                    self.expect_punc(")")
                    cte_head += f" ({', '.join(cols)})"
                self.expect_word("AS")
                mat_clause = ""
                if self.match_word("NOT"):
                    self.expect_word("MATERIALIZED")
                    mat_clause = " NOT MATERIALIZED"
                elif self.match_word("MATERIALIZED"):
                    mat_clause = " MATERIALIZED"
                self.expect_punc("(")
                body = self._parse_compound_select()
                self.expect_punc(")")
                ctes.append(f"{cte_head} AS{mat_clause} ({body})")
                if not self.match_punc(","):
                    break
            parts.append(", ".join(ctes))
            parts.append(self._parse_compound_select())
            return " ".join(parts)
        finally:
            self.cte_scopes.pop()

    def _parse_compound_select(self) -> str:
        sql = self._parse_select_core()
        while self.peek().kind == "WORD" and self.peek().upper in ("UNION", "INTERSECT", "EXCEPT"):
            op = self.advance().upper
            if op == "UNION" and self.match_word("ALL"):
                op = "UNION ALL"
            rhs = self._parse_select_core()
            sql = f"{sql} {op} {rhs}"
        # Trailing ORDER BY / LIMIT after compound
        tail = self._parse_order_limit()
        if tail:
            sql = f"{sql} {tail}"
        return sql

    def _parse_select_core(self) -> str:
        self.expect_word("SELECT")
        self.table_scopes.append(([], {}, set()))
        try:
            parts = ["SELECT"]
            if self.match_word("DISTINCT"):
                parts.append("DISTINCT")
            elif self.match_word("ALL"):
                parts.append("ALL")

            # Select list
            items: list[str] = []
            while True:
                items.append(self._parse_select_item())
                if not self.match_punc(","):
                    break
            parts.append(", ".join(items))

            if self.match_word("FROM"):
                parts.append("FROM " + self._parse_from_clause())

            if self.match_word("WHERE"):
                parts.append("WHERE " + self._parse_expr())

            if self.match_word("GROUP"):
                self.expect_word("BY")
                g_exprs: list[str] = []
                while True:
                    g_exprs.append(self._parse_expr())
                    if not self.match_punc(","):
                        break
                parts.append("GROUP BY " + ", ".join(g_exprs))
                if self.match_word("HAVING"):
                    parts.append("HAVING " + self._parse_expr())

            tail = self._parse_order_limit()
            if tail:
                parts.append(tail)
            return " ".join(parts)
        finally:
            self.table_scopes.pop()

    def _parse_select_item(self) -> str:
        if self.peek().kind == "OP" and self.peek().value == "*":
            self.advance()
            return "*"
        # table.*
        if (
            self.peek().kind in ("WORD", "QIDENT")
            and self.peek(1).kind == "PUNC"
            and self.peek(1).value == "."
            and self.peek(2).kind == "OP"
            and self.peek(2).value == "*"
        ):
            qual = self.advance()
            _check_forbidden_ident(qual.value)
            self.advance()  # .
            self.advance()  # *
            return f"{_format_ident(qual.value, qual.kind == 'QIDENT')}.*"

        expr_sql = self._parse_expr()
        if self.match_word("AS"):
            alias_tok = self.advance()
            if alias_tok.kind not in ("WORD", "QIDENT", "STRING"):
                raise _ManualRewrite("invalid_column_alias")
            _check_forbidden_ident(alias_tok.value)
            alias_txt = _format_ident(alias_tok.value, alias_tok.kind != "WORD")
            return f"{expr_sql} AS {alias_txt}"
        # Bare alias (e.g. `SELECT COUNT(*) count FROM ...`)
        nxt = self.peek()
        if nxt.kind in ("WORD", "QIDENT") and (nxt.kind == "QIDENT" or nxt.upper not in _CLAUSE_STOP_KEYWORDS):
            alias_tok = self.advance()
            _check_forbidden_ident(alias_tok.value)
            alias_txt = _format_ident(alias_tok.value, alias_tok.kind == "QIDENT")
            return f"{expr_sql} AS {alias_txt}"
        return expr_sql

    def _parse_from_clause(self) -> str:
        parts = [self._parse_table_or_subquery(outer_nullable=False)]
        while True:
            if self.match_punc(","):
                parts.append(", " + self._parse_table_or_subquery(outer_nullable=False))
                continue
            join_kw = self._try_parse_join_op()
            if join_kw is None:
                break
            rhs_outer_nullable = join_kw.startswith("LEFT") or join_kw.startswith("FULL")
            if join_kw.startswith("RIGHT") or join_kw.startswith("FULL"):
                self._mark_existing_scope_outer_nullable()
            rhs = self._parse_table_or_subquery(outer_nullable=rhs_outer_nullable)
            constraint = ""
            if self.match_word("ON"):
                constraint = " ON " + self._parse_expr()
            elif self.match_word("USING"):
                self.expect_punc("(")
                cols: list[str] = []
                while True:
                    c = self.advance()
                    if c.kind not in ("WORD", "QIDENT"):
                        raise _ManualRewrite("invalid_using_column")
                    _check_forbidden_ident(c.value)
                    cols.append(_format_ident(c.value, c.kind == "QIDENT"))
                    if not self.match_punc(","):
                        break
                self.expect_punc(")")
                constraint = f" USING ({', '.join(cols)})"
            parts.append(f" {join_kw} {rhs}{constraint}")
        return "".join(parts)

    def _try_parse_join_op(self) -> str | None:
        tok = self.peek()
        if tok.kind != "WORD":
            return None
        up = tok.upper
        if up == "JOIN":
            self.advance()
            return "JOIN"
        if up == "INNER":
            self.advance()
            self.expect_word("JOIN")
            return "INNER JOIN"
        if up == "CROSS":
            self.advance()
            self.expect_word("JOIN")
            return "CROSS JOIN"
        if up in ("LEFT", "RIGHT", "FULL"):
            self.advance()
            outer = " OUTER" if self.match_word("OUTER") else ""
            self.expect_word("JOIN")
            return f"{up}{outer} JOIN"
        if up == "NATURAL":
            raise _ManualRewrite("natural_join_manual_rewrite")
        return None

    def _parse_table_or_subquery(self, *, outer_nullable: bool = False) -> str:
        if self.match_punc("("):
            if self.peek().kind == "WORD" and self.peek().upper == "WITH":
                sub = self._parse_with_select()
            else:
                sub = self._parse_compound_select()
            self.expect_punc(")")
            alias = self._parse_optional_table_alias()
            if outer_nullable and alias.strip() and self.table_scopes:
                raw_a = alias.strip()
                if raw_a.upper().startswith("AS "):
                    raw_a = raw_a[3:].strip()
                self.table_scopes[-1][2].add(raw_a.strip('"').lower())
            return f"({sub}){alias}"

        tbl_tok = self.advance()
        if tbl_tok.kind not in ("WORD", "QIDENT"):
            raise _ManualRewrite("invalid_table_reference")
        _check_forbidden_ident(tbl_tok.value)

        # Reject table-valued functions like json_each(...) or pragma_table_info(...)
        if self.peek().kind == "PUNC" and self.peek().value == "(":
            raise _ManualRewrite(f"table_valued_function_manual_rewrite:{tbl_tok.value.lower()}")

        # Reject schema-qualified input tables (must be unqualified domain tables)
        if self.peek().kind == "PUNC" and self.peek().value == ".":
            raise _ManualRewrite("schema_prefix_not_allowed")

        low = tbl_tok.value.lower()
        if self._in_cte(low):
            rendered = _format_ident(tbl_tok.value, tbl_tok.kind == "QIDENT")
        else:
            if low not in self.schema.tables:
                raise _ManualRewrite(f"table_not_in_domain_schema:{low}")
            if low not in self.referenced_tables:
                self.referenced_tables.append(low)
            rendered = f"{self.target_schema}.{low}"

        # Check for SQLite INDEXED BY / NOT INDEXED
        if self.peek().kind == "WORD" and self.peek().upper == "INDEXED":
            raise _ManualRewrite("indexed_by_manual_rewrite")
        if (
            self.peek().kind == "WORD"
            and self.peek().upper == "NOT"
            and self.peek(1).kind == "WORD"
            and self.peek(1).upper == "INDEXED"
        ):
            raise _ManualRewrite("not_indexed_manual_rewrite")

        alias = self._parse_optional_table_alias()
        raw_alias = alias.strip()
        if raw_alias.upper().startswith("AS "):
            raw_alias = raw_alias[3:].strip()
        raw_alias = raw_alias.strip('"')
        if not self._in_cte(low):
            self._register_from_table(low, raw_alias or None, outer_nullable=outer_nullable)
        elif outer_nullable and self.table_scopes:
            self.table_scopes[-1][2].add(low)
            if raw_alias:
                self.table_scopes[-1][2].add(raw_alias.lower())
        # Check again after alias for INDEXED BY
        if self.peek().kind == "WORD" and self.peek().upper == "INDEXED":
            raise _ManualRewrite("indexed_by_manual_rewrite")
        return f"{rendered}{alias}"

    def _parse_optional_table_alias(self) -> str:
        if self.match_word("AS"):
            a = self.advance()
            if a.kind not in ("WORD", "QIDENT"):
                raise _ManualRewrite("invalid_table_alias")
            _check_forbidden_ident(a.value)
            return f" AS {_format_ident(a.value, a.kind == 'QIDENT')}"
        nxt = self.peek()
        if nxt.kind in ("WORD", "QIDENT") and (
            nxt.kind == "QIDENT"
            or nxt.upper not in (_CLAUSE_STOP_KEYWORDS | {"INDEXED", "NOT"})
        ):
            a = self.advance()
            _check_forbidden_ident(a.value)
            return f" {_format_ident(a.value, a.kind == 'QIDENT')}"
        return ""

    def _parse_order_limit(self) -> str:
        parts: list[str] = []
        if self.match_word("ORDER"):
            self.expect_word("BY")
            items: list[str] = []
            while True:
                start_pos = self.pos
                e = self._parse_expr()
                expr_tokens = self.tokens[start_pos:self.pos]
                dir_kw: str | None = None
                if self.match_word("ASC"):
                    dir_kw = "ASC"
                elif self.match_word("DESC"):
                    dir_kw = "DESC"
                nulls_kw: str | None = None
                if self.match_word("NULLS"):
                    if self.match_word("FIRST"):
                        nulls_kw = "NULLS FIRST"
                    elif self.match_word("LAST"):
                        nulls_kw = "NULLS LAST"
                    else:
                        raise _ManualRewrite("invalid_nulls_order")
                items.append(self._format_order_item(e, expr_tokens, dir_kw, nulls_kw))
                if not self.match_punc(","):
                    break
            parts.append("ORDER BY " + ", ".join(items))

        if self.match_word("LIMIT"):
            lim_a = self._parse_expr()
            if self.match_punc(","):
                # SQLite `LIMIT offset, count` -> PG `LIMIT count OFFSET offset`
                lim_b = self._parse_expr()
                parts.append(f"LIMIT {lim_b} OFFSET {lim_a}")
            elif self.match_word("OFFSET"):
                off = self._parse_expr()
                parts.append(f"LIMIT {lim_a} OFFSET {off}")
            else:
                parts.append(f"LIMIT {lim_a}")
        return " ".join(parts)

    # ---- Expressions (precedence climbing) ----

    def _parse_expr(self) -> str:
        return self._parse_or()

    def _parse_or(self) -> str:
        left = self._parse_and()
        while self.match_word("OR"):
            right = self._parse_and()
            left = f"{left} OR {right}"
        return left

    def _parse_and(self) -> str:
        left = self._parse_not()
        while self.match_word("AND"):
            right = self._parse_not()
            left = f"{left} AND {right}"
        return left

    def _parse_not(self) -> str:
        if self.match_word("NOT"):
            return f"NOT {self._parse_not()}"
        return self._parse_comparison()

    def _parse_comparison(self) -> str:
        left = self._parse_additive()
        while True:
            tok = self.peek()
            # IS [NOT] NULL / IS [NOT] DISTINCT FROM / IS [NOT] expr
            if tok.kind == "WORD" and tok.upper == "IS":
                self.advance()
                neg = self.match_word("NOT")
                if self.match_word("NULL"):
                    left = f"{left} IS {'NOT ' if neg else ''}NULL"
                    continue
                if self.match_word("DISTINCT"):
                    self.expect_word("FROM")
                    rhs = self._parse_additive()
                    left = f"{left} IS {'NOT ' if neg else ''}DISTINCT FROM {rhs}"
                    continue
                rhs = self._parse_additive()
                # SQLite `a IS b` == PG `a IS NOT DISTINCT FROM b`
                left = f"{left} IS {'DISTINCT FROM' if neg else 'NOT DISTINCT FROM'} {rhs}"
                continue

            # [NOT] IN / BETWEEN / LIKE / GLOB
            neg_pred = False
            if (
                tok.kind == "WORD"
                and tok.upper == "NOT"
                and self.peek(1).kind == "WORD"
                and self.peek(1).upper in ("IN", "BETWEEN", "LIKE", "GLOB", "REGEXP", "MATCH")
            ):
                self.advance()
                neg_pred = True
                tok = self.peek()

            if tok.kind == "WORD" and tok.upper == "IN":
                self.advance()
                self.expect_punc("(")
                if self.peek().kind == "WORD" and self.peek().upper in ("SELECT", "WITH"):
                    sub = self._parse_with_select() if self.peek().upper == "WITH" else self._parse_compound_select()
                    self.expect_punc(")")
                    left = f"{left} {'NOT ' if neg_pred else ''}IN ({sub})"
                else:
                    vals: list[str] = []
                    if not (self.peek().kind == "PUNC" and self.peek().value == ")"):
                        while True:
                            vals.append(self._parse_expr())
                            if not self.match_punc(","):
                                break
                    self.expect_punc(")")
                    left = f"{left} {'NOT ' if neg_pred else ''}IN ({', '.join(vals)})"
                continue

            if tok.kind == "WORD" and tok.upper == "BETWEEN":
                self.advance()
                lo = self._parse_additive()
                self.expect_word("AND")
                hi = self._parse_additive()
                left = f"{left} {'NOT ' if neg_pred else ''}BETWEEN {lo} AND {hi}"
                continue

            if tok.kind == "WORD" and tok.upper == "LIKE":
                self.advance()
                rhs = self._parse_additive()
                esc = ""
                if self.match_word("ESCAPE"):
                    esc = " ESCAPE " + self._parse_additive()
                self._note("like_case_sensitivity_review")
                left = f"{left} {'NOT ' if neg_pred else ''}LIKE {rhs}{esc}"
                continue

            if tok.kind == "WORD" and tok.upper == "GLOB":
                self.advance()
                pat_tok = self.peek()
                if pat_tok.kind != "STRING":
                    raise _ManualRewrite("glob_non_literal_pattern_manual_rewrite")
                self.advance()
                try:
                    posix_re = glob_to_posix_regex(pat_tok.value)
                except _UnsupportedSQL as exc:
                    raise _ManualRewrite(exc.reason) from None
                op = "!~" if neg_pred else "~"
                left = f"{left} {op} {_quote_pg_string(posix_re)}"
                continue

            if tok.kind == "WORD" and tok.upper in ("REGEXP", "MATCH"):
                raise _ManualRewrite(f"{tok.upper.lower()}_manual_rewrite")

            if tok.kind == "OP" and tok.value in ("=", "==", "!=", "<>", "<", "<=", ">", ">="):
                self.advance()
                op = "=" if tok.value == "==" else tok.value
                rhs = self._parse_additive()
                left = f"{left} {op} {rhs}"
                continue

            break
        return left

    def _parse_additive(self) -> str:
        left = self._parse_multiplicative()
        while self.peek().kind == "OP" and self.peek().value in ("+", "-", "||"):
            op = self.advance().value
            rhs = self._parse_multiplicative()
            left = f"{left} {op} {rhs}"
        return left

    def _parse_multiplicative(self) -> str:
        left = self._parse_unary()
        while self.peek().kind == "OP" and self.peek().value in ("*", "/", "%"):
            op = self.advance().value
            rhs = self._parse_unary()
            if op == "/":
                # CR r2 F4: SQLite integer division truncates; PG SUM(bigint)/COUNT(*) returns numeric!
                self._note("division_integer_vs_numeric_review")
                if re.search(r"\b(?:SUM|COUNT|AVG)\s*\(", f"{left} {rhs}", re.IGNORECASE):
                    self._note("aggregate_division_numeric_cast_review")
            left = f"{left} {op} {rhs}"
        return left

    def _parse_unary(self) -> str:
        tok = self.peek()
        if tok.kind == "OP" and tok.value in ("+", "-", "~"):
            self.advance()
            return f"{tok.value}{self._parse_unary()}"
        return self._parse_primary()

    def _parse_primary(self) -> str:
        tok = self.peek()

        if tok.kind == "PARAM":
            self.advance()
            if tok.value == "?":
                if self.saw_numbered_param:
                    raise _ManualRewrite("mixed_numbered_and_positional_params")
                self.saw_unnumbered_param = True
                self.param_counter += 1
                self.max_param_idx = max(self.max_param_idx, self.param_counter)
                return f"${self.param_counter}"
            idx = int(tok.value[1:])
            if idx <= 0:
                raise _ManualRewrite("invalid_numbered_param")
            if self.saw_unnumbered_param:
                raise _ManualRewrite("mixed_numbered_and_positional_params")
            self.saw_numbered_param = True
            self.max_param_idx = max(self.max_param_idx, idx)
            return f"${idx}"

        if tok.kind == "NUMBER":
            self.advance()
            return tok.value

        if tok.kind == "STRING":
            self.advance()
            return _quote_pg_string(tok.value)

        if tok.kind == "WORD":
            up = tok.upper
            if up == "NULL":
                self.advance()
                return "NULL"
            if up in ("TRUE", "FALSE"):
                self.advance()
                return up
            if up == "CURRENT_TIMESTAMP":
                self.advance()
                return "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
            if up == "CURRENT_DATE":
                self.advance()
                return "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD')"
            if up == "CURRENT_TIME":
                self.advance()
                return "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'HH24:MI:SS')"
            if up == "EXISTS":
                self.advance()
                self.expect_punc("(")
                sub = self._parse_with_select() if self.peek().upper == "WITH" else self._parse_compound_select()
                self.expect_punc(")")
                return f"EXISTS ({sub})"
            if up == "CASE":
                return self._parse_case()
            if up == "CAST":
                return self._parse_cast()
            if up == "COLLATE":
                raise _ManualRewrite("collate_manual_rewrite")

            # Function call
            if self.peek(1).kind == "PUNC" and self.peek(1).value == "(":
                return self._parse_function_call()

        if tok.kind in ("WORD", "QIDENT"):
            first = self.advance()
            _check_forbidden_ident(first.value)
            if self.match_punc("."):
                second = self.advance()
                if second.kind == "OP" and second.value == "*":
                    return f"{_format_ident(first.value, first.kind == 'QIDENT')}.*"
                if second.kind not in ("WORD", "QIDENT"):
                    raise _ManualRewrite("invalid_qualified_column")
                _check_forbidden_ident(second.value)
                if self.peek().kind == "PUNC" and self.peek().value == ".":
                    raise _ManualRewrite("schema_prefix_not_allowed")
                return f"{_format_ident(first.value, first.kind == 'QIDENT')}.{_format_ident(second.value, second.kind == 'QIDENT')}"
            return _format_ident(first.value, first.kind == "QIDENT")

        if self.match_punc("("):
            if self.peek().kind == "WORD" and self.peek().upper in ("SELECT", "WITH"):
                sub = self._parse_with_select() if self.peek().upper == "WITH" else self._parse_compound_select()
                self.expect_punc(")")
                return f"({sub})"
            inner = self._parse_expr()
            if self.match_punc(","):
                # Row value constructor `(a, b)`
                elems = [inner]
                while True:
                    elems.append(self._parse_expr())
                    if not self.match_punc(","):
                        break
                self.expect_punc(")")
                return f"({', '.join(elems)})"
            self.expect_punc(")")
            return f"({inner})"

        raise _ManualRewrite("unexpected_expression_token")

    def _parse_case(self) -> str:
        self.expect_word("CASE")
        parts = ["CASE"]
        if not (self.peek().kind == "WORD" and self.peek().upper == "WHEN"):
            parts.append(self._parse_expr())
        while self.match_word("WHEN"):
            cond = self._parse_expr()
            self.expect_word("THEN")
            val = self._parse_expr()
            parts.append(f"WHEN {cond} THEN {val}")
        if self.match_word("ELSE"):
            parts.append("ELSE " + self._parse_expr())
        self.expect_word("END")
        parts.append("END")
        return " ".join(parts)

    def _parse_cast(self) -> str:
        self.expect_word("CAST")
        self.expect_punc("(")
        inner = self._parse_expr()
        self.expect_word("AS")
        type_parts: list[str] = []
        while self.peek().kind == "WORD":
            type_parts.append(self.advance().upper)
        raw_type = " ".join(type_parts)
        pg_type = CAST_TYPE_MAP.get(raw_type)
        if pg_type is None:
            raise _ManualRewrite(f"unsupported_cast_type:{raw_type.lower() or 'empty'}")
        self.expect_punc(")")
        # CR r2 F4: SQLite CAST(x AS INTEGER) truncates toward zero (1.9 -> 1, -1.9 -> -1),
        # whereas PG CAST(float AS BIGINT) rounds half away from zero (1.9 -> 2, -1.9 -> -2)!
        if pg_type in ("BIGINT", "INTEGER", "SMALLINT"):
            self._note("cast_integer_trunc_toward_zero")
            return f"CAST(TRUNC(({inner})::numeric) AS {pg_type})"
        return f"CAST({inner} AS {pg_type})"

    def _parse_function_call(self) -> str:
        fn_tok = self.advance()
        fn_low = fn_tok.value.lower()
        _check_forbidden_ident(fn_low)
        if fn_low == "typeof":
            raise _ManualRewrite("typeof_manual_rewrite")
        if fn_low not in READ_ALLOWED_FUNCTIONS:
            raise _ManualRewrite(f"unsupported_function:{fn_low}")

        self.expect_punc("(")
        distinct = False
        raw_args: list[tuple[str, str | None]] = []  # (rendered_sql, raw_string_literal_or_None)

        if self.peek().kind == "OP" and self.peek().value == "*":
            self.advance()
            raw_args.append(("*", None))
        elif not (self.peek().kind == "PUNC" and self.peek().value == ")"):
            if self.match_word("DISTINCT"):
                distinct = True
            while True:
                # Capture bare string literal for datetime/date/strftime/json_extract inspection
                start_tok = self.peek()
                is_single_string = (
                    start_tok.kind == "STRING"
                    and self.peek(1).kind == "PUNC"
                    and self.peek(1).value in (",", ")")
                )
                raw_str = start_tok.value if is_single_string else None
                arg_sql = self._parse_expr()
                raw_args.append((arg_sql, raw_str))
                if not self.match_punc(","):
                    break
        self.expect_punc(")")

        rendered = self._emit_function(fn_low, distinct, raw_args)

        # Optional FILTER (WHERE ...)
        if self.match_word("FILTER"):
            self.expect_punc("(")
            self.expect_word("WHERE")
            filt = self._parse_expr()
            self.expect_punc(")")
            rendered = f"{rendered} FILTER (WHERE {filt})"

        # Optional OVER (...)
        if self.match_word("OVER"):
            rendered = f"{rendered} {self._parse_over_clause()}"
        elif fn_low in _WINDOW_ONLY_FUNCS:
            raise _ManualRewrite("window_func_missing_over")

        return rendered

    def _parse_over_clause(self) -> str:
        self.expect_punc("(")
        parts: list[str] = []
        if self.match_word("PARTITION"):
            self.expect_word("BY")
            p_exprs: list[str] = []
            while True:
                p_exprs.append(self._parse_expr())
                if not self.match_punc(","):
                    break
            parts.append("PARTITION BY " + ", ".join(p_exprs))
        if self.match_word("ORDER"):
            self.expect_word("BY")
            o_items: list[str] = []
            while True:
                start_pos = self.pos
                e = self._parse_expr()
                expr_tokens = self.tokens[start_pos:self.pos]
                dir_kw: str | None = None
                if self.match_word("ASC"):
                    dir_kw = "ASC"
                elif self.match_word("DESC"):
                    dir_kw = "DESC"
                nulls_kw: str | None = None
                if self.match_word("NULLS"):
                    if self.match_word("FIRST"):
                        nulls_kw = "NULLS FIRST"
                    elif self.match_word("LAST"):
                        nulls_kw = "NULLS LAST"
                    else:
                        raise _ManualRewrite("invalid_nulls_order")
                o_items.append(self._format_order_item(e, expr_tokens, dir_kw, nulls_kw))
                if not self.match_punc(","):
                    break
            parts.append("ORDER BY " + ", ".join(o_items))
        if self.peek().kind == "WORD" and self.peek().upper in ("ROWS", "RANGE", "GROUPS"):
            # Consume simple window frame until closing ')'
            frame_toks: list[str] = []
            depth = 0
            while self.peek().kind != "EOF":
                t = self.peek()
                if t.kind == "PUNC" and t.value == "(":
                    depth += 1
                elif t.kind == "PUNC" and t.value == ")":
                    if depth == 0:
                        break
                    depth -= 1
                frame_toks.append(self.advance().value)
            parts.append(" ".join(frame_toks))
        self.expect_punc(")")
        return f"OVER ({' '.join(parts)})"

    def _emit_function(
        self,
        fn: str,
        distinct: bool,
        args: list[tuple[str, str | None]],
    ) -> str:
        arg_sqls = [a[0] for a in args]
        dist_pfx = "DISTINCT " if distinct else ""

        if fn == "ifnull":
            if len(args) != 2:
                raise _ManualRewrite("invalid_ifnull_arity")
            return f"COALESCE({arg_sqls[0]}, {arg_sqls[1]})"

        if fn == "instr":
            if len(args) != 2:
                raise _ManualRewrite("invalid_instr_arity")
            return f"STRPOS({arg_sqls[0]}, {arg_sqls[1]})"

        if fn == "max" and len(args) >= 2 and not distinct:
            # CR r2 F4: SQLite scalar MAX(a, b, ...) returns NULL if ANY arg is NULL,
            # whereas PG GREATEST(a, b, ...) ignores NULLs! Emit NULL-preserving CASE.
            null_checks = " OR ".join(f"({a}) IS NULL" for a in arg_sqls)
            self._note("scalar_max_min_null_preserving_case")
            return f"(CASE WHEN {null_checks} THEN NULL ELSE GREATEST({', '.join(arg_sqls)}) END)"

        if fn == "min" and len(args) >= 2 and not distinct:
            null_checks = " OR ".join(f"({a}) IS NULL" for a in arg_sqls)
            self._note("scalar_max_min_null_preserving_case")
            return f"(CASE WHEN {null_checks} THEN NULL ELSE LEAST({', '.join(arg_sqls)}) END)"

        if fn == "total":
            if len(args) != 1:
                raise _ManualRewrite("invalid_total_arity")
            return f"COALESCE(SUM({dist_pfx}{arg_sqls[0]}), 0.0)"

        if fn == "group_concat":
            if len(args) == 1:
                return f"STRING_AGG({dist_pfx}({arg_sqls[0]})::text, ',')"
            if len(args) == 2:
                return f"STRING_AGG({dist_pfx}({arg_sqls[0]})::text, {arg_sqls[1]})"
            raise _ManualRewrite("invalid_group_concat_arity")

        if fn == "datetime":
            return self._emit_datetime_or_date("YYYY-MM-DD HH24:MI:SS", args)

        if fn == "date":
            return self._emit_datetime_or_date("YYYY-MM-DD", args)

        if fn == "strftime":
            if len(args) < 2 or args[0][1] is None or args[1][1] is None:
                raise _ManualRewrite("unsupported_strftime_call")
            pg_fmt = _STRFTIME_FORMAT_MAP.get(args[0][1])
            if pg_fmt is None:
                raise _ManualRewrite("unsupported_strftime_format")
            if args[1][1].strip().lower() != "now":
                raise _ManualRewrite("unsupported_strftime_source")
            ts_expr = "(statement_timestamp() AT TIME ZONE 'UTC')"
            for _, mod_str in args[2:]:
                if mod_str is None:
                    raise _ManualRewrite("unsupported_datetime_modifier")
                secs = _parse_interval_seconds(mod_str)
                ts_expr = f"({ts_expr} + interval '{secs} seconds')"
            return f"to_char({ts_expr}, {_quote_pg_string(pg_fmt)})"

        if fn == "julianday":
            if len(args) != 1:
                raise _ManualRewrite("invalid_julianday_arity")
            if args[0][1] is not None and args[0][1].strip().lower() == "now":
                return "((EXTRACT(EPOCH FROM (statement_timestamp() AT TIME ZONE 'UTC')) / 86400.0) + 2440587.5)"
            return f"sv_compat.julianday(({arg_sqls[0]})::text)"

        if fn == "json_extract":
            if len(args) != 2:
                raise _ManualRewrite("invalid_json_extract_arity")
            return f"sv_compat.json_extract({arg_sqls[0]}, {arg_sqls[1]})"

        if fn == "json_valid":
            if len(args) != 1:
                raise _ManualRewrite("invalid_json_valid_arity")
            return f"sv_compat.json_valid({arg_sqls[0]})"

        if fn == "json_array_length":
            if len(args) == 1:
                return f"jsonb_array_length(({arg_sqls[0]})::jsonb)"
            raise _ManualRewrite("json_array_length_with_path_manual_rewrite")

        if fn == "json_type":
            raise _ManualRewrite("json_type_manual_rewrite")

        if fn == "printf":
            raise _ManualRewrite("printf_manual_rewrite")

        if fn == "avg":
            self._note("avg_numeric_type_review")

        return f"{fn.upper()}({dist_pfx}{', '.join(arg_sqls)})"

    def _emit_datetime_or_date(
        self,
        pg_fmt: str,
        args: list[tuple[str, str | None]],
    ) -> str:
        if len(args) == 0:
            return f"to_char(statement_timestamp() AT TIME ZONE 'UTC', '{pg_fmt}')"
        if args[0][1] is not None and args[0][1].strip().lower() == "now":
            ts_expr = "(statement_timestamp() AT TIME ZONE 'UTC')"
            for _, mod_str in args[1:]:
                if mod_str is None:
                    raise _ManualRewrite("unsupported_datetime_modifier")
                secs = _parse_interval_seconds(mod_str)
                ts_expr = f"({ts_expr} + interval '{secs} seconds')"
            return f"to_char({ts_expr}, '{pg_fmt}')"
        # Column / bound parameter date(x) / datetime(x, mod...)
        a0 = f"({args[0][0]})::text"
        if pg_fmt == "YYYY-MM-DD" and len(args) == 1:
            return f"sv_compat.sqlite_date({a0})"
        ts_expr = f"(({a0})::timestamptz AT TIME ZONE 'UTC')"
        for _, mod_str in args[1:]:
            if mod_str is None:
                raise _ManualRewrite("unsupported_datetime_modifier")
            secs = _parse_interval_seconds(mod_str)
            ts_expr = f"({ts_expr} + interval '{secs} seconds')"
        return f"(CASE WHEN sv_compat.julianday({a0}) IS NOT NULL THEN to_char({ts_expr}, '{pg_fmt}') ELSE NULL END)"


def generate_read_pg_draft(
    sql: str,
    *,
    domain: str,
    schema: LearningSchemaCatalog | None = None,
) -> ReadDraftResult:
    """Generate a PostgreSQL 16 draft for a SQLite read query (`SELECT` / `WITH ... SELECT`).

    Fail-closed: returns `status='manual_pg_rewrite'` whenever a query uses dynamic SQL,
    unsupported SQLite constructs, or references tables outside `domain`.
    """
    if not isinstance(domain, str) or domain not in SUPPORTED_DOMAINS:
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=str(domain),
            tables=(),
            param_count=0,
            reason="invalid_domain",
        )
    if not isinstance(sql, str) or not sql.strip():
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=domain,
            tables=(),
            param_count=0,
            reason="empty_sql",
        )

    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].rstrip()

    if _DYNAMIC_SQL_MARKER_RE.search(cleaned):
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=domain,
            tables=(),
            param_count=0,
            reason="dynamic_sql_template",
        )

    catalog = schema if schema is not None else default_domain_schema(domain)
    if catalog.domain != domain:
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=domain,
            tables=(),
            param_count=0,
            reason="domain_schema_mismatch",
        )

    try:
        tokens = _tokenize_sql(cleaned)
    except _UnsupportedSQL as exc:
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=domain,
            tables=(),
            param_count=0,
            reason=exc.reason,
        )

    parser = _ReadParser(tokens=tokens, schema=catalog, target_schema=domain)
    try:
        pg_sql = parser.parse_statement()
        return ReadDraftResult(
            status="ok",
            pg_sql=pg_sql,
            domain=domain,
            tables=tuple(parser.referenced_tables),
            param_count=parser.max_param_idx,
            reason=None,
            review_notes=tuple(parser.review_notes),
        )
    except _ManualRewrite as exc:
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=domain,
            tables=tuple(parser.referenced_tables),
            param_count=parser.max_param_idx,
            reason=exc.reason,
            review_notes=tuple(parser.review_notes),
        )
    except Exception:
        return ReadDraftResult(
            status="manual_pg_rewrite",
            pg_sql=None,
            domain=domain,
            tables=tuple(parser.referenced_tables),
            param_count=parser.max_param_idx,
            reason="internal_read_parse_error",
            review_notes=tuple(parser.review_notes),
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--domain", required=True, choices=SUPPORTED_DOMAINS)
    parser.add_argument("--sql", required=True, help="SQLite SELECT / WITH-SELECT query")
    args = parser.parse_args(argv)
    res = generate_read_pg_draft(args.sql, domain=args.domain)
    print(
        json.dumps(
            {
                "status": res.status,
                "domain": res.domain,
                "tables": list(res.tables),
                "param_count": res.param_count,
                "reason": res.reason,
                "review_notes": list(res.review_notes),
                "pg_sql": res.pg_sql,
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    return 0 if res.status == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
