#!/usr/bin/env python3
"""S0-2 (Card #681): SQLite expression -> PostgreSQL 16 expression translator (CR r2).

Exports:
  - Untranslatable(Exception): raised fail-closed on any unsupported SQLite construct/function.
  - glob_to_posix_regex(pattern: str) -> str: converts SQLite GLOB pattern to anchored POSIX regex
    (SQLite GLOB uses [^...] for negation; [!...] treats '!' as a literal character — F5).
  - translate_expr(sql: str, ctx: dict | None = None) -> str: translates CHECK / partial-index WHERE /
    expression-index / trigger WHEN expressions to PG 16 SQL.

SPEC §3 #7 & Card #681 (CR r2 F2, F5):
  - json_valid(x)       -> pg_input_is_valid(x, 'jsonb') (or sv_compat.json_valid(x) when ctx['in_index']=True)
  - GLOB 'pat'          -> ~ '^...$' (anchored POSIX regex; NOT GLOB -> !~)
  - LIKE                -> ILIKE (unless column is listed in ctx['lowercase_only_cols'])
  - ifnull(a, b)        -> coalesce(a, b)
  - instr(a, b)         -> strpos(a, b)
  - json_extract/type/array_length & SQLite date/datetime/julianday -> sv_compat.* (IMMUTABLE)
  - length(CAST(x AS BLOB)) -> octet_length(x)
  - SQLite index-suppression unary '+' before identifier (+col = 'x') -> col = 'x'
  - F2 fail-closed:
      * Volatile 'now' argument to date()/datetime()/julianday() -> Untranslatable
      * Bare CURRENT_TIMESTAMP / CURRENT_DATE / CURRENT_TIME -> Untranslatable
      * strftime() / typeof() (unimplemented in sv_compat) -> Untranslatable
      * Every sv_compat.* symbol emitted here MUST exist in build_pg_ddl.SCHEMA_COMPAT_SQL_BODY.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any


class Untranslatable(Exception):
    """Raised fail-closed whenever a SQLite expression cannot be safely translated to PG 16."""


@dataclass(frozen=True)
class _Tok:
    kind: str  # WORD, STRING, QIDENT, NUMBER, OP, PUNC, SPACE
    text: str


_TOKEN_RE = re.compile(
    r"""
    (?P<SPACE>\s+)
    | (?P<STRING>'(?:''|[^'])*')
    | (?P<QIDENT>"(?:""|[^"])*"|`(?:``|[^`])*`|\[[^\]]+\])
    | (?P<NUMBER>\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)
    | (?P<WORD>[A-Za-z_][A-Za-z0-9_]*)
    | (?P<OP><=|>=|<>|!=|\|\||==|::|[=<>+\-*/%&|~^])
    | (?P<PUNC>[(),.;])
    """,
    re.VERBOSE,
)

# Functions safe to emit directly in PG 16 (lowercase names)
_PG_NATIVE_FUNCS: frozenset[str] = frozenset(
    {
        "coalesce",
        "nullif",
        "length",
        "octet_length",
        "char_length",
        "character_length",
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
        "pg_input_is_valid",
        "convert_to",
        "least",
        "greatest",
    }
)

# SQLite functions mapped to PG native or sv_compat.* equivalents.
# F2: Every sv_compat.* target here MUST be defined in build_pg_ddl.SCHEMA_COMPAT_SQL_BODY!
# (strftime & typeof intentionally omitted -> fail-closed Untranslatable).
_FUNC_RENAME: dict[str, str] = {
    "ifnull": "coalesce",
    "instr": "strpos",
    "json_extract": "sv_compat.json_extract",
    "json_type": "sv_compat.json_type",
    "json_array_length": "sv_compat.json_array_length",
    "julianday": "sv_compat.julianday",
    "date": "sv_compat.sqlite_date",
    "datetime": "sv_compat.sqlite_datetime",
}

_DATE_TIME_FUNCS: frozenset[str] = frozenset({"date", "datetime", "julianday"})
_FORBIDDEN_BARE_TIME_KEYWORDS: frozenset[str] = frozenset(
    {"CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME"}
)
_FORBIDDEN_KEYWORDS: frozenset[str] = frozenset({"MATCH", "REGEXP"})

_CAST_TYPE_MAP: dict[str, str] = {
    "INTEGER": "BIGINT",
    "INT": "BIGINT",
    "BIGINT": "BIGINT",
    "REAL": "DOUBLE PRECISION",
    "FLOAT": "DOUBLE PRECISION",
    "DOUBLE": "DOUBLE PRECISION",
    "DOUBLE PRECISION": "DOUBLE PRECISION",
    "TEXT": "TEXT",
    "NUMERIC": "NUMERIC",
    "BLOB": "BYTEA",
    "BYTEA": "BYTEA",
}


def glob_to_posix_regex(pattern: str) -> str:
    """Convert a SQLite GLOB pattern (*, ?, [...], [^...]) into an anchored POSIX ERE (^...$).

    F5: In SQLite GLOB, '^' at the start of '[...]' is negation, whereas '!' is a literal character.
    """
    out: list[str] = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch == "*":
            out.append(".*")
            i += 1
        elif ch == "?":
            out.append(".")
            i += 1
        elif ch == "[":
            # Scan character class until closing ']'
            j = i + 1
            neg = False
            if j < n and pattern[j] == "^":
                neg = True
                j += 1
            if j < n and pattern[j] == "]":
                # Literal ']' as first char inside [...] or [^...]
                j += 1
            while j < n and pattern[j] != "]":
                j += 1
            if j >= n:
                # Unclosed '[' -> treat as literal
                out.append(r"\[")
                i += 1
            else:
                inner_start = i + 1 + (1 if neg else 0)
                inner = pattern[inner_start:j]
                out.append("[" + ("^" if neg else "") + inner + "]")
                i = j + 1
        elif ch in r"\.^$+(){}|":
            out.append("\\" + ch)
            i += 1
        else:
            out.append(ch)
            i += 1
    out.append("$")
    return "".join(out)


def _tokenize(sql: str) -> list[_Tok]:
    toks: list[_Tok] = []
    pos = 0
    n = len(sql)
    while pos < n:
        if sql.startswith("--", pos):
            nl = sql.find("\n", pos)
            pos = n if nl < 0 else nl + 1
            toks.append(_Tok("SPACE", " "))
            continue
        if sql.startswith("/*", pos):
            end = sql.find("*/", pos + 2)
            if end < 0:
                raise Untranslatable(f"Unclosed block comment in expression: {sql[:80]}")
            pos = end + 2
            toks.append(_Tok("SPACE", " "))
            continue
        m = _TOKEN_RE.match(sql, pos)
        if not m:
            raise Untranslatable(f"Unexpected character {sql[pos]!r} at offset {pos} in expression: {sql[:120]}")
        kind = m.lastgroup or "OP"
        toks.append(_Tok(kind, m.group(0)))
        pos = m.end()
    return toks


def _find_matching_paren_tok(toks: list[_Tok], open_idx: int) -> int:
    depth = 0
    for i in range(open_idx, len(toks)):
        if toks[i].kind == "PUNC":
            if toks[i].text == "(":
                depth += 1
            elif toks[i].text == ")":
                depth -= 1
                if depth == 0:
                    return i
    raise Untranslatable("Unbalanced parentheses in SQL expression")


def _split_arg_toks(arg_toks: list[_Tok]) -> list[list[_Tok]]:
    args: list[list[_Tok]] = []
    cur: list[_Tok] = []
    depth = 0
    for t in arg_toks:
        if t.kind == "PUNC":
            if t.text == "(":
                depth += 1
                cur.append(t)
            elif t.text == ")":
                depth -= 1
                cur.append(t)
            elif t.text == "," and depth == 0:
                args.append(cur)
                cur = []
            else:
                cur.append(t)
        else:
            cur.append(t)
    if cur or args:
        args.append(cur)
    return args


def _strip_outer_space(toks: list[_Tok]) -> list[_Tok]:
    s = 0
    e = len(toks)
    while s < e and toks[s].kind == "SPACE":
        s += 1
    while e > s and toks[e - 1].kind == "SPACE":
        e -= 1
    return toks[s:e]


def _next_non_space(toks: list[_Tok], idx: int) -> int:
    j = idx
    while j < len(toks) and toks[j].kind == "SPACE":
        j += 1
    return j


def _prev_non_space(toks: list[_Tok], idx: int) -> int:
    j = idx
    while j >= 0 and toks[j].kind == "SPACE":
        j -= 1
    return j


def _unquote_sql_string(tok_text: str) -> str:
    return tok_text[1:-1].replace("''", "'")


def _quote_sql_string(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _has_now_literal_arg(arg_lists: list[list[_Tok]]) -> bool:
    """Return True if any argument is a SQLite 'now' time-value string literal."""
    for raw_arg in arg_lists:
        stripped = _strip_outer_space(raw_arg)
        if len(stripped) == 1 and stripped[0].kind == "STRING":
            if _unquote_sql_string(stripped[0].text).strip().lower() == "now":
                return True
    return False


def _translate_tokens(toks: list[_Tok], ctx: dict[str, Any]) -> str:
    in_index = bool(ctx.get("in_index", False))
    lc_cols: set[str] = {c.lower() for c in (ctx.get("lowercase_only_cols") or ())}

    out: list[str] = []
    i = 0
    n = len(toks)

    while i < n:
        t = toks[i]

        if t.kind == "SPACE":
            out.append(" ")
            i += 1
            continue

        if t.kind == "OP":
            if t.text == "==":
                out.append("=")
                i += 1
                continue
            # Strip SQLite unary '+' index-suppression hint on identifiers (e.g. (+access_tier='report'))
            if t.text == "+":
                prev_i = _prev_non_space(toks, i - 1)
                next_i = _next_non_space(toks, i + 1)
                prev_is_boundary = (
                    prev_i < 0
                    or (toks[prev_i].kind == "PUNC" and toks[prev_i].text in ("(", ","))
                    or toks[prev_i].kind == "OP"
                    or (
                        toks[prev_i].kind == "WORD"
                        and toks[prev_i].text.upper() in ("AND", "OR", "NOT", "WHERE", "WHEN", "THEN", "ELSE", "CASE")
                    )
                )
                if prev_is_boundary and next_i < n and toks[next_i].kind in ("WORD", "QIDENT"):
                    i = next_i
                    continue
            out.append(t.text)
            i += 1
            continue

        if t.kind == "WORD":
            up = t.text.upper()
            low = t.text.lower()

            if up in _FORBIDDEN_KEYWORDS:
                raise Untranslatable(f"Unsupported SQLite operator {up!r}")

            if up in _FORBIDDEN_BARE_TIME_KEYWORDS:
                raise Untranslatable(
                    f"Bare SQLite {up} returns timestamptz in PG (not D1 TEXT format); fail-closed"
                )

            if up == "COLLATE":
                nxt = _next_non_space(toks, i + 1)
                if nxt < n and toks[nxt].kind == "WORD":
                    coll = toks[nxt].text.upper()
                    if coll == "BINARY":
                        out.append('COLLATE "C"')
                        i = nxt + 1
                        continue
                    raise Untranslatable(f"Unsupported SQLite collation COLLATE {coll}")
                raise Untranslatable("Malformed COLLATE clause")

            # NOT GLOB / GLOB -> !~ / ~ (anchored POSIX regex)
            if up == "NOT":
                nxt = _next_non_space(toks, i + 1)
                if nxt < n and toks[nxt].kind == "WORD" and toks[nxt].text.upper() == "GLOB":
                    rhs_i = _next_non_space(toks, nxt + 1)
                    if rhs_i >= n:
                        raise Untranslatable("NOT GLOB missing right-hand operand")
                    if toks[rhs_i].kind == "STRING":
                        regex_pat = glob_to_posix_regex(_unquote_sql_string(toks[rhs_i].text))
                        out.append(f"!~ {_quote_sql_string(regex_pat)}")
                        i = rhs_i + 1
                        continue
                    out.append(f"!~ sv_compat.glob_to_regex({toks[rhs_i].text})")
                    i = rhs_i + 1
                    continue
                if nxt < n and toks[nxt].kind == "WORD" and toks[nxt].text.upper() == "LIKE":
                    prev_i = _prev_non_space(toks, i - 1)
                    lhs_name = toks[prev_i].text.strip('"`[]').lower() if prev_i >= 0 else ""
                    op = "NOT LIKE" if lhs_name in lc_cols else "NOT ILIKE"
                    out.append(op)
                    i = nxt + 1
                    continue

            if up == "GLOB":
                rhs_i = _next_non_space(toks, i + 1)
                if rhs_i >= n:
                    raise Untranslatable("GLOB missing right-hand operand")
                if toks[rhs_i].kind == "STRING":
                    regex_pat = glob_to_posix_regex(_unquote_sql_string(toks[rhs_i].text))
                    out.append(f"~ {_quote_sql_string(regex_pat)}")
                    i = rhs_i + 1
                    continue
                out.append(f"~ sv_compat.glob_to_regex({toks[rhs_i].text})")
                i = rhs_i + 1
                continue

            if up == "LIKE":
                prev_i = _prev_non_space(toks, i - 1)
                lhs_name = toks[prev_i].text.strip('"`[]').lower() if prev_i >= 0 else ""
                out.append("LIKE" if lhs_name in lc_cols else "ILIKE")
                i += 1
                continue

            # Function call: WORD followed by '(' (excluding SQL keywords like IN (...), AND (...))
            nxt = _next_non_space(toks, i + 1)
            if (
                nxt < n
                and toks[nxt].kind == "PUNC"
                and toks[nxt].text == "("
                and up not in ("IN", "NOT", "AND", "OR", "WHEN", "CASE", "THEN", "ELSE", "EXISTS", "BETWEEN")
            ):
                close_i = _find_matching_paren_tok(toks, nxt)
                inner_toks = toks[nxt + 1 : close_i]

                # Handle CAST(expr AS type)
                if up == "CAST":
                    as_idx = -1
                    depth = 0
                    for k, kt in enumerate(inner_toks):
                        if kt.kind == "PUNC" and kt.text == "(":
                            depth += 1
                        elif kt.kind == "PUNC" and kt.text == ")":
                            depth -= 1
                        elif depth == 0 and kt.kind == "WORD" and kt.text.upper() == "AS":
                            as_idx = k
                            break
                    if as_idx < 0:
                        raise Untranslatable("Malformed CAST expression")
                    lhs_sql = _translate_tokens(_strip_outer_space(inner_toks[:as_idx]), ctx)
                    type_raw = " ".join(
                        kt.text.upper() for kt in inner_toks[as_idx + 1 :] if kt.kind != "SPACE"
                    )
                    if type_raw not in _CAST_TYPE_MAP:
                        raise Untranslatable(f"Unsupported CAST target type: {type_raw!r}")
                    pg_type = _CAST_TYPE_MAP[type_raw]
                    if type_raw == "BLOB":
                        out.append(f"convert_to({lhs_sql}, 'UTF8')")
                    else:
                        out.append(f"CAST({lhs_sql} AS {pg_type})")
                    i = close_i + 1
                    continue

                arg_lists = _split_arg_toks(inner_toks)

                # F2: Fail-closed on volatile 'now' passed to date/datetime/julianday
                if low in _DATE_TIME_FUNCS and _has_now_literal_arg(arg_lists):
                    raise Untranslatable(
                        f"Volatile 'now' argument in {low}() cannot be translated to IMMUTABLE sv_compat.* (F2 fail-closed)"
                    )

                # Special case: length(CAST(x AS BLOB)) -> octet_length(x)
                if low == "length" and len(arg_lists) == 1:
                    a0 = _strip_outer_space(arg_lists[0])
                    if (
                        len(a0) >= 4
                        and a0[0].kind == "WORD"
                        and a0[0].text.upper() == "CAST"
                        and a0[1].kind == "PUNC"
                        and a0[1].text == "("
                        and a0[-1].kind == "PUNC"
                        and a0[-1].text == ")"
                    ):
                        cast_inner = a0[2:-1]
                        as_pos = next(
                            (k for k, kt in enumerate(cast_inner) if kt.kind == "WORD" and kt.text.upper() == "AS"),
                            -1,
                        )
                        if as_pos > 0:
                            t_str = " ".join(
                                kt.text.upper() for kt in cast_inner[as_pos + 1 :] if kt.kind != "SPACE"
                            )
                            if t_str == "BLOB":
                                inner_expr = _translate_tokens(_strip_outer_space(cast_inner[:as_pos]), ctx)
                                out.append(f"octet_length({inner_expr})")
                                i = close_i + 1
                                continue

                # Translate arguments recursively
                rendered_args = [_translate_tokens(_strip_outer_space(a), ctx) for a in arg_lists]

                if low == "json_valid":
                    if len(rendered_args) != 1:
                        raise Untranslatable(f"json_valid expects 1 argument, got {len(rendered_args)}")
                    if in_index:
                        out.append(f"sv_compat.json_valid({rendered_args[0]})")
                    else:
                        out.append(f"pg_input_is_valid({rendered_args[0]}, 'jsonb')")
                    i = close_i + 1
                    continue

                if low in ("min", "max") and len(rendered_args) >= 2:
                    pg_fn = "LEAST" if low == "min" else "GREATEST"
                    out.append(f"{pg_fn}({', '.join(rendered_args)})")
                    i = close_i + 1
                    continue

                if low in ("coalesce", "ifnull") and len(arg_lists) >= 2:
                    # In SQLite, comparison predicates return 0/1/NULL, so `COALESCE(a > 0, 0)`
                    # is idiomatic. In PostgreSQL, comparisons return boolean/NULL, so the
                    # fallback literal 0/1 must be emitted as FALSE/TRUE to avoid DatatypeMismatch.
                    first_toks = _strip_outer_space(arg_lists[0])
                    depth = 0
                    first_is_bool = False
                    for ft in first_toks:
                        if ft.kind == "PUNC":
                            if ft.text == "(":
                                depth += 1
                            elif ft.text == ")":
                                depth -= 1
                        elif depth == 0 and (
                            (ft.kind == "OP" and ft.text in ("=", "==", "!=", "<>", "<", "<=", ">", ">="))
                            or (ft.kind == "WORD" and ft.text.upper() in ("IS", "IN", "BETWEEN", "LIKE", "GLOB", "AND", "OR"))
                        ):
                            first_is_bool = True
                            break
                    if first_is_bool:
                        coerced_args = [rendered_args[0]]
                        for ra in rendered_args[1:]:
                            s_ra = ra.strip()
                            if s_ra == "0":
                                coerced_args.append("FALSE")
                            elif s_ra == "1":
                                coerced_args.append("TRUE")
                            else:
                                coerced_args.append(ra)
                        out.append(f"coalesce({', '.join(coerced_args)})")
                        i = close_i + 1
                        continue

                if low in _FUNC_RENAME:
                    out.append(f"{_FUNC_RENAME[low]}({', '.join(rendered_args)})")
                    i = close_i + 1
                    continue

                if low in _PG_NATIVE_FUNCS:
                    out.append(f"{low}({', '.join(rendered_args)})")
                    i = close_i + 1
                    continue

                raise Untranslatable(f"Unsupported SQLite function: {t.text}()")

            out.append(t.text)
            i += 1
            continue

        # QIDENT, STRING, NUMBER, PUNC
        if t.kind == "QIDENT":
            raw_q = t.text
            if raw_q.startswith("`") or raw_q.startswith("["):
                ident = raw_q[1:-1].replace("``", "`")
                out.append('"' + ident.replace('"', '""') + '"')
            else:
                out.append(raw_q)
            i += 1
            continue

        out.append(t.text)
        i += 1

    return "".join(out).strip()


def translate_expr(sql: str, ctx: dict[str, Any] | None = None) -> str:
    """Translate a SQLite SQL expression to PostgreSQL 16; raises Untranslatable on unknown constructs."""
    if not isinstance(sql, str) or not sql.strip():
        raise Untranslatable("Empty SQL expression")
    toks = _tokenize(sql)
    res = _translate_tokens(toks, ctx or {})
    return re.sub(r" {2,}", " ", res).strip()
