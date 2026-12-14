#!/usr/bin/env python3
"""Card #682 (S0-3): A2b Trigger Translation (SQLite -> PostgreSQL 16 PL/pgSQL).

Translates all triggers from S0-1 logical schema JSONs (`logical_repo/<domain>.json`) into
PostgreSQL 16 PL/pgSQL functions + `CREATE TRIGGER` statements written to
`/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl/<domain>/40_triggers.sql`
(plus a 167-row traceability table at `triggers_mapping.md` and deterministic contract
generator for committed `scripts/cloudsql/trigger_error_contract.json`).

Key PostgreSQL 16 fidelity rules enforced:
  1. `RAISE(ABORT|FAIL|ROLLBACK, 'msg')` -> `RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'msg'`
     with verbatim error string preservation.
  2. `RAISE(IGNORE)` -> `RETURN NULL;` inside BEFORE row triggers (skips row without error).
  3. `LIKE` -> `ILIKE` (SPEC §3 #7, case-insensitive ASCII parity; critical for #631 floor markers).
  4. `GLOB 'pat'` -> anchored POSIX regex `~ '^...$'` (translating `*`, `?`, `[...]`, escaping metachars).
  5. Negative-index 2-arg `substr(expr, -N)` -> `right(expr, N)` (SQLite counts from end; PG does not).
  6. SQLite null-safe `a IS b` / `a IS NOT b` (non-NULL/BOOL right operand) -> `IS NOT DISTINCT FROM` /
     `IS DISTINCT FROM`.
  7. Subquery `WHEN` clauses (forbidden in PG `CREATE TRIGGER ... WHEN`) are safely hoisted into
     the top of the PL/pgSQL trigger function (`IF <when> THEN ... END IF;`), while pure scalar
     `WHEN` clauses stay directly on `CREATE TRIGGER ... WHEN (...)`.
  8. `UPDATE OF col1, col2` column lists, `BEFORE`/`AFTER`, and `FOR EACH ROW` are preserved verbatim.
  9. `CURRENT_TIMESTAMP` inside AFTER trigger DML -> `to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`
     (A9 TEXT timestamp parity with D1), and table references are schema-qualified (`<domain>.<table>`).
  10. Imports `translate_expr` from S0-2's `sqlite_expr_to_pg` when available on `sys.path`, with a
      self-contained equivalent fallback so S0-3 runs standalone prior to S0-2 merge.
  11. Any unrecognized trigger statement or untranslatable expression raises `Untranslatable`
      (fail-closed; never silently drops a trigger or predicate).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any

DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "paper",
    "ops",
    "core",
    "execution",
    "research",
)

DEFAULT_LOGICAL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo")
DEFAULT_DDL_ROOT = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl")
DEFAULT_MAPPING_MD = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/triggers_mapping.md")
DEFAULT_CONTRACT_JSON = Path(__file__).resolve().parent / "trigger_error_contract.json"

D1_WORKER_ACTUAL_FORMAT_TEMPLATE = "D1_ERROR: {message}: SQLITE_CONSTRAINT"
D1_REST_CONTROLLER_FORMAT_TEMPLATE = 'D1 request unsuccessful: [{{"code":7500,"message":"{message}: SQLITE_CONSTRAINT"}}]'

# Optional integration with S0-2's sqlite_expr_to_pg.py when available on sys.path.
try:
    import sqlite_expr_to_pg as _s02_expr  # type: ignore

    Untranslatable = _s02_expr.Untranslatable
    _S02_TRANSLATE_EXPR = _s02_expr.translate_expr
    _S02_GLOB_TO_POSIX = _s02_expr.glob_to_posix_regex
except Exception:
    _S02_TRANSLATE_EXPR = None
    _S02_GLOB_TO_POSIX = None

    class Untranslatable(Exception):
        """Raised when a SQLite trigger expression or statement cannot be translated safely to PG16."""


def _quote_ident(ident: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise Untranslatable(f"Invalid SQL identifier: {ident!r}")
    return f'"{ident}"'


def _escape_pg_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def glob_to_posix_regex(pattern: str) -> str:
    """Convert a SQLite GLOB pattern to an anchored PostgreSQL POSIX regex (`^...$`)."""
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
            j = i + 1
            if j < n and pattern[j] == "^":
                j += 1
            if j < n and pattern[j] == "]":
                j += 1
            while j < n and pattern[j] != "]":
                j += 1
            if j < n:
                cls_body = pattern[i + 1 : j]
                if cls_body.startswith("!"):
                    cls_body = "^" + cls_body[1:]
                out.append("[" + cls_body + "]")
                i = j + 1
            else:
                out.append(r"\[")
                i += 1
        elif ch in r".^$+(){}|\-":
            if ch == "-":
                out.append("-")
            else:
                out.append("\\" + ch)
            i += 1
        else:
            out.append(ch)
            i += 1
    out.append("$")
    return "".join(out)


def _split_sql_with_strings(sql: str) -> list[tuple[bool, str]]:
    """Split SQL into `(is_single_quoted_string, segment)` chunks preserving literals verbatim."""
    parts: list[tuple[bool, str]] = []
    buf: list[str] = []
    i = 0
    n = len(sql)
    in_str = False
    while i < n:
        ch = sql[i]
        if not in_str:
            if ch == "'":
                if buf:
                    parts.append((False, "".join(buf)))
                    buf = []
                in_str = True
                buf.append(ch)
                i += 1
            else:
                buf.append(ch)
                i += 1
        else:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    buf.append(sql[i + 1])
                    i += 2
                    continue
                parts.append((True, "".join(buf)))
                buf = []
                in_str = False
            i += 1
    if buf:
        parts.append((in_str, "".join(buf)))
    return parts


def _transform_outside_strings(sql: str, fn) -> str:
    return "".join(seg if is_str else fn(seg) for is_str, seg in _split_sql_with_strings(sql))


def _rewrite_negative_substr(sql: str) -> str:
    """Translate 2-arg SQLite `substr(expr, -N)` to PG `right(expr, N)`."""
    out: list[str] = []
    i = 0
    n = len(sql)
    pat = re.compile(r"\bsubstr\s*\(", re.IGNORECASE)
    while i < n:
        m = pat.search(sql, i)
        if not m:
            out.append(sql[i:])
            break
        out.append(sql[i : m.start()])
        # Parse balanced arguments inside substr(...)
        pos = m.end()
        depth = 1
        in_str = False
        args: list[str] = []
        arg_start = pos
        while pos < n and depth > 0:
            ch = sql[pos]
            if in_str:
                if ch == "'":
                    if pos + 1 < n and sql[pos + 1] == "'":
                        pos += 2
                        continue
                    in_str = False
            else:
                if ch == "'":
                    in_str = True
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        args.append(sql[arg_start:pos])
                        break
                elif ch == "," and depth == 1:
                    args.append(sql[arg_start:pos])
                    arg_start = pos + 1
            pos += 1
        if depth != 0:
            raise Untranslatable(f"Unbalanced substr() call in: {sql}")
        # Recursively rewrite nested substr calls inside arguments
        args = [_rewrite_negative_substr(a) for a in args]
        if len(args) == 2:
            m_neg = re.fullmatch(r"\s*-\s*(\d+)\s*", args[1])
            if m_neg:
                out.append(f"right({args[0].strip()}, {int(m_neg.group(1))})")
            else:
                out.append(f"substr({', '.join(a.strip() for a in args)})")
        else:
            out.append(f"substr({', '.join(a.strip() for a in args)})")
        i = pos + 1
    return "".join(out)


def _rewrite_glob_operators(sql: str) -> str:
    """Translate `<expr> GLOB 'pattern'` -> `<expr> ~ '^...$'`."""
    conv = _S02_GLOB_TO_POSIX if _S02_GLOB_TO_POSIX is not None else glob_to_posix_regex

    def _repl(m: re.Match[str]) -> str:
        raw_pat = m.group(1).replace("''", "'")
        posix = conv(raw_pat)
        return f"~ {_escape_pg_string(posix)}"

    return re.sub(r"\bGLOB\s+'((?:[^']|'')*)'", _repl, sql, flags=re.IGNORECASE)


def _rewrite_sqlite_is_operator(sql: str) -> str:
    """Translate SQLite `a IS NOT b` / `a IS b` (non-NULL/BOOL/DISTINCT rhs) to PG `IS [NOT] DISTINCT FROM`."""
    reserved_rhs = r"(?:NULL|TRUE|FALSE|UNKNOWN|DISTINCT|NOT)\b"

    def _fn(seg: str) -> str:
        # First: IS NOT <expr> (excluding IS NOT NULL/TRUE/FALSE/UNKNOWN/DISTINCT)
        seg = re.sub(
            rf"\bIS\s+NOT\s+(?!{reserved_rhs})",
            "IS DISTINCT FROM ",
            seg,
            flags=re.IGNORECASE,
        )
        # Second: IS <expr> (excluding IS NULL/TRUE/FALSE/UNKNOWN/DISTINCT/NOT)
        seg = re.sub(
            rf"\bIS\s+(?!{reserved_rhs})",
            "IS NOT DISTINCT FROM ",
            seg,
            flags=re.IGNORECASE,
        )
        return seg

    return _transform_outside_strings(sql, _fn)


def _qualify_domain_tables(sql: str, domain: str, domain_tables: set[str]) -> str:
    """Schema-qualify unqualified domain table references inside trigger SQL (`<domain>.<table>`)."""
    if not domain_tables:
        return sql
    ordered = sorted(domain_tables, key=len, reverse=True)
    tbl_union = "|".join(re.escape(t) for t in ordered)
    q_dom = _quote_ident(domain)

    def _fn(seg: str) -> str:
        # Match FROM/JOIN/UPDATE/INTO followed by unqualified table name (not already preceded by a dot)
        def _repl(m: re.Match[str]) -> str:
            kw = m.group(1)
            tbl = m.group(2)
            return f"{kw} {q_dom}.{_quote_ident(tbl)}"

        return re.sub(
            rf"\b(FROM|JOIN|UPDATE|INTO)\s+(?![`\"']?[A-Za-z_][A-Za-z0-9_]*[`\"']?\.)[`\"']?({tbl_union})[`\"']?(?=\b|\s|\(|;|$)",
            _repl,
            seg,
            flags=re.IGNORECASE,
        )

    return _transform_outside_strings(sql, _fn)


def _fallback_translate_expr(expr: str) -> str:
    """Standalone fallback SQLite -> PG16 expression translator (SPEC §3 #7 + S0-2 rules)."""
    res = expr
    # GLOB -> anchored POSIX ~
    res = _rewrite_glob_operators(res)
    # LIKE -> ILIKE (SPEC §3 #7)
    res = _transform_outside_strings(
        res,
        lambda s: re.sub(r"\bLIKE\b", "ILIKE", s, flags=re.IGNORECASE),
    )
    # json_valid(x) -> pg_input_is_valid(x, 'jsonb')
    res = _transform_outside_strings(
        res,
        lambda s: re.sub(
            r"\bjson_valid\s*\(([^()]+)\)",
            r"pg_input_is_valid(\1, 'jsonb')",
            s,
            flags=re.IGNORECASE,
        ),
    )
    # ifnull -> coalesce, instr -> strpos
    res = _transform_outside_strings(
        res,
        lambda s: re.sub(r"\bifnull\s*\(", "coalesce(", s, flags=re.IGNORECASE),
    )
    res = _transform_outside_strings(
        res,
        lambda s: re.sub(r"\binstr\s*\(", "strpos(", s, flags=re.IGNORECASE),
    )
    # Reject unknown / unsupported SQLite functions in trigger expressions (fail-closed)
    allowed_funcs = {
        "coalesce", "nullif", "length", "octet_length", "char_length", "character_length",
        "trim", "ltrim", "rtrim", "btrim", "lower", "upper", "abs", "round",
        "substr", "substring", "right", "left", "replace", "strpos", "pg_input_is_valid",
        "least", "greatest", "count", "min", "max", "sum", "avg", "exists", "to_char", "now",
        "values", "conflict",
    }
    for is_str, seg in _split_sql_with_strings(res):
        if is_str:
            continue
        for m_fn in re.finditer(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(", seg):
            fn_low = m_fn.group(1).lower()
            # Skip SQL keywords & table names followed by column list in INSERT INTO tbl(...)
            if fn_low in allowed_funcs or fn_low in {
                "in", "not", "and", "or", "when", "case", "where", "from", "select", "on", "set", "as",
            }:
                continue
            # Skip `INSERT INTO <table>(` column-list syntax
            before = seg[: m_fn.start()].rstrip().upper()
            if before.endswith("INTO") or before.endswith("CONFLICT") or before.endswith("EXISTS"):
                continue
            raise Untranslatable(f"Unsupported SQLite function `{m_fn.group(1)}()` in trigger expression: {expr}")
    return res


def translate_trigger_expr(
    expr: str,
    domain: str,
    domain_tables: set[str],
    ctx: dict[str, Any] | None = None,
) -> str:
    """Translate a SQLite trigger expression (WHEN or body predicate/DML) into PG16 SQL."""
    work = expr.strip()
    if not work:
        raise Untranslatable("Empty trigger expression")

    # Pre-rewrite SQLite negative-index substr(x, -N) -> right(x, N) and null-safe IS/IS NOT
    # before delegating pure scalar expressions to S0-2's translate_expr.
    work = _rewrite_negative_substr(work)
    work = _rewrite_sqlite_is_operator(work)

    has_query_or_dml = any(
        not is_str and re.search(r"\b(?:SELECT|INSERT|UPDATE|DELETE|EXISTS)\b", seg, re.IGNORECASE)
        for is_str, seg in _split_sql_with_strings(work)
    )
    if _S02_TRANSLATE_EXPR is not None and not has_query_or_dml:
        work = _S02_TRANSLATE_EXPR(work, ctx or {"domain": domain, "surface": "trigger"})
    else:
        work = _fallback_translate_expr(work)

    # Guarantee trigger-critical PG16 transforms in BOTH integrated and standalone modes:
    work = _rewrite_glob_operators(work)
    work = _transform_outside_strings(
        work,
        lambda s: re.sub(r"\bLIKE\b", "ILIKE", s, flags=re.IGNORECASE),
    )
    work = _transform_outside_strings(
        work,
        lambda s: re.sub(
            r"\bCURRENT_TIMESTAMP\b",
            "to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
            s,
            flags=re.IGNORECASE,
        ),
    )
    work = _qualify_domain_tables(work, domain, domain_tables)
    return work


def _split_top_level_statements(body: str) -> list[str]:
    """Split a trigger body into semicolon-delimited SQL statements outside quotes/parens."""
    stmts: list[str] = []
    buf: list[str] = []
    in_str = False
    depth = 0
    i = 0
    n = len(body)
    while i < n:
        ch = body[i]
        if in_str:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and body[i + 1] == "'":
                    buf.append(body[i + 1])
                    i += 2
                    continue
                in_str = False
        else:
            if ch == "'":
                in_str = True
                buf.append(ch)
            elif ch == "(":
                depth += 1
                buf.append(ch)
            elif ch == ")":
                depth = max(0, depth - 1)
                buf.append(ch)
            elif ch == ";" and depth == 0:
                stmt = "".join(buf).strip()
                if stmt:
                    stmts.append(stmt)
                buf = []
            else:
                buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def _strip_begin_end(body: str) -> str:
    s = body.strip()
    m = re.fullmatch(r"BEGIN\s+(.*)\s+END\s*;?", s, flags=re.IGNORECASE | re.DOTALL)
    return m.group(1).strip() if m else s


def _translate_statement(
    stmt: str,
    domain: str,
    domain_tables: set[str],
    timing: str,
) -> tuple[str, list[str]]:
    """Translate one statement inside a SQLite trigger body to PL/pgSQL.

    Returns `(plpgsql_snippet, raised_messages)`.
    """
    s = stmt.strip()

    # 1. `SELECT RAISE(ABORT|FAIL|ROLLBACK, 'msg')`
    m_raise = re.fullmatch(
        r"SELECT\s+RAISE\s*\(\s*(?:ABORT|FAIL|ROLLBACK)\s*,\s*'((?:[^']|'')*)'\s*\)",
        s,
        flags=re.IGNORECASE,
    )
    if m_raise:
        msg = m_raise.group(1).replace("''", "'")
        return f"RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = {_escape_pg_string(msg)};", [msg]

    # 2. `SELECT RAISE(IGNORE)` (unconditional)
    if re.fullmatch(r"SELECT\s+RAISE\s*\(\s*IGNORE\s*\)", s, flags=re.IGNORECASE):
        if timing.upper() != "BEFORE":
            raise Untranslatable(f"RAISE(IGNORE) only supported on BEFORE triggers, got {timing}: {s}")
        return "RETURN NULL;", []

    # 3. `SELECT RAISE(IGNORE) WHERE <cond>`
    m_ign_where = re.fullmatch(
        r"SELECT\s+RAISE\s*\(\s*IGNORE\s*\)\s+WHERE\s+(.*)",
        s,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if m_ign_where:
        if timing.upper() != "BEFORE":
            raise Untranslatable(f"RAISE(IGNORE) WHERE only supported on BEFORE triggers: {s}")
        cond_pg = translate_trigger_expr(m_ign_where.group(1), domain, domain_tables)
        return f"IF {cond_pg} THEN\n    RETURN NULL;\n  END IF;", []

    # 4. `SELECT CASE WHEN <cond> THEN RAISE(IGNORE) ELSE RAISE(ABORT|FAIL|ROLLBACK, 'msg') END`
    m_case = re.fullmatch(
        r"SELECT\s+CASE\s+WHEN\s+(.*?)\s+THEN\s+RAISE\s*\(\s*IGNORE\s*\)\s+ELSE\s+RAISE\s*\(\s*(?:ABORT|FAIL|ROLLBACK)\s*,\s*'((?:[^']|'')*)'\s*\)\s+END",
        s,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if m_case:
        if timing.upper() != "BEFORE":
            raise Untranslatable(f"CASE RAISE(IGNORE) only supported on BEFORE triggers: {s}")
        cond_pg = translate_trigger_expr(m_case.group(1), domain, domain_tables)
        msg = m_case.group(2).replace("''", "'")
        code = (
            f"IF {cond_pg} THEN\n"
            f"    RETURN NULL;\n"
            f"  ELSE\n"
            f"    RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = {_escape_pg_string(msg)};\n"
            f"  END IF;"
        )
        return code, [msg]

    # 5. DML statement (`INSERT INTO ...`, `UPDATE ...`, `DELETE FROM ...`) — e.g. AFTER triggers
    if re.match(r"^(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\b", s, flags=re.IGNORECASE):
        if re.search(r"\bRAISE\s*\(", s, flags=re.IGNORECASE):
            raise Untranslatable(f"Unexpected RAISE() inside DML statement: {s}")
        dml_pg = translate_trigger_expr(s, domain, domain_tables)
        # In PG `INSERT INTO <dom>.<tbl> ... ON CONFLICT(...) DO UPDATE SET col = col + 1`,
        # qualify self-referenced column on RHS for unambiguous clarity.
        m_ins = re.match(r'^INSERT\s+INTO\s+("[^"]+"\."[^"]+")', dml_pg, flags=re.IGNORECASE)
        if m_ins and re.search(r"\bON\s+CONFLICT\b", dml_pg, flags=re.IGNORECASE):
            qual_tbl = m_ins.group(1)
            dml_pg = re.sub(
                r"(\bDO\s+UPDATE\s+SET\b.*?revision\s*=\s*)revision(\s*\+\s*1)",
                rf"\1{qual_tbl}.revision\2",
                dml_pg,
                flags=re.IGNORECASE | re.DOTALL,
            )
        return dml_pg + ";", []

    raise Untranslatable(f"Unrecognized SQLite trigger statement: {s}")


def translate_trigger(
    trig: dict[str, Any],
    domain: str,
    domain_tables: set[str],
) -> dict[str, Any]:
    """Translate one logical-schema trigger dict into PG16 function + CREATE TRIGGER DDL."""
    name = str(trig["name"])
    table = str(trig["table"])
    timing = str(trig["timing"]).upper()
    event = str(trig["event"]).upper()
    update_of = list(trig.get("update_of") or [])
    when_raw = trig.get("when")
    body_raw = _strip_begin_end(str(trig["body"]))

    if timing not in {"BEFORE", "AFTER"}:
        raise Untranslatable(f"Unsupported trigger timing {timing!r} on {domain}.{table}.{name}")
    if event not in {"INSERT", "UPDATE", "DELETE"}:
        raise Untranslatable(f"Unsupported trigger event {event!r} on {domain}.{table}.{name}")

    stmts = _split_top_level_statements(body_raw)
    if not stmts:
        raise Untranslatable(f"Empty trigger body on {domain}.{table}.{name}")

    translated_stmts: list[str] = []
    raised_messages: list[str] = []
    for st in stmts:
        pg_st, msgs = _translate_statement(st, domain, domain_tables, timing)
        translated_stmts.append(pg_st)
        raised_messages.extend(msgs)

    # Determine WHEN placement: PG forbids subqueries (`SELECT`) inside CREATE TRIGGER ... WHEN (...)
    when_pg: str | None = None
    when_placement = "none"
    if when_raw and str(when_raw).strip():
        when_pg = translate_trigger_expr(str(when_raw), domain, domain_tables)
        if re.search(r"\bSELECT\b", when_pg, flags=re.IGNORECASE):
            when_placement = "function_body_if"
        else:
            when_placement = "create_trigger_when"

    default_return = "RETURN NULL;" if timing == "AFTER" else ("RETURN OLD;" if event == "DELETE" else "RETURN NEW;")
    inner_body = "\n  ".join(translated_stmts)
    if when_placement == "function_body_if" and when_pg is not None:
        indented = "\n    ".join(line for st in translated_stmts for line in st.splitlines())
        fn_body = f"  IF {when_pg} THEN\n    {indented}\n  END IF;\n  {default_return}"
    else:
        fn_body = f"  {inner_body}\n  {default_return}"

    q_dom = _quote_ident(domain)
    q_tbl = _quote_ident(table)
    q_trg = _quote_ident(name)
    fn_name = f"trgfn_{name}"
    q_fn = _quote_ident(fn_name)

    event_sql = event
    if event == "UPDATE" and update_of:
        cols_sql = ", ".join(_quote_ident(str(c)) for c in update_of)
        event_sql = f"UPDATE OF {cols_sql}"

    when_clause = f"\n  WHEN ({when_pg})" if (when_placement == "create_trigger_when" and when_pg) else ""

    ddl_sql = (
        f"-- Trigger: {domain}.{table}.{name} ({timing} {event_sql})\n"
        f"CREATE OR REPLACE FUNCTION {q_dom}.{q_fn}()\n"
        f"RETURNS trigger\n"
        f"LANGUAGE plpgsql\n"
        f"AS $trg$\n"
        f"BEGIN\n"
        f"{fn_body}\n"
        f"END;\n"
        f"$trg$;\n\n"
        f"DROP TRIGGER IF EXISTS {q_trg} ON {q_dom}.{q_tbl};\n"
        f"CREATE TRIGGER {q_trg}\n"
        f"  {timing} {event_sql} ON {q_dom}.{q_tbl}\n"
        f"  FOR EACH ROW{when_clause}\n"
        f"  EXECUTE FUNCTION {q_dom}.{q_fn}();\n"
    )

    return {
        "domain": domain,
        "table": table,
        "trigger_name": name,
        "pg_function": f"{domain}.{fn_name}",
        "timing": timing,
        "event": event,
        "update_of": update_of,
        "has_when": bool(when_raw and str(when_raw).strip()),
        "when_placement": when_placement,
        "raised_messages": raised_messages,
        "ddl_sql": ddl_sql,
    }


def translate_domain_triggers(logical_schema: dict[str, Any]) -> dict[str, Any]:
    """Translate all triggers for one domain's logical schema dict."""
    domain = str(logical_schema["domain"])
    domain_tables = {str(t["name"]) for t in logical_schema.get("tables", [])}
    triggers = list(logical_schema.get("triggers", []))

    records: list[dict[str, Any]] = []
    for trig in triggers:
        records.append(translate_trigger(trig, domain, domain_tables))

    header = (
        f"-- Generated by scripts/cloudsql/translate_triggers.py (Card #682 / S0-3)\n"
        f"-- Domain: {domain} | Triggers: {len(records)} | Source: {logical_schema.get('source', 'unknown')}\n"
        f"DO $$\n"
        f"DECLARE db_coll text;\n"
        f"BEGIN\n"
        f"  SELECT datcollate INTO db_coll FROM pg_database WHERE datname = current_database();\n"
        f"  IF db_coll <> 'C' THEN\n"
        f"    RAISE EXCEPTION 'GUARDRAIL-NEW collation mismatch: expected C, got %', db_coll;\n"
        f"  END IF;\n"
        f"END $$;\n\n"
    )
    sql_text = header + "\n".join(r["ddl_sql"] for r in records)
    return {
        "domain": domain,
        "trigger_count": len(records),
        "records": records,
        "sql": sql_text,
    }


def render_triggers_mapping_md(all_records: list[dict[str, Any]]) -> str:
    by_dom = Counter(r["domain"] for r in all_records)
    by_te = Counter((r["timing"], r["event"]) for r in all_records)
    lines = [
        "# Card #682 (S0-3): Trigger Translation Traceability Table (SQLite -> PG16)",
        "",
        f"- Total triggers translated: **`{len(all_records)}`** across **`{len({(r['domain'], r['table']) for r in all_records})}`** tables",
        "- By domain: " + ", ".join(f"`{d}={by_dom.get(d, 0)}`" for d in DOMAINS),
        "- By timing/event: " + ", ".join(f"`{t} {e}={c}`" for (t, e), c in sorted(by_te.items())),
        f"- Triggers with `WHEN`: `{sum(1 for r in all_records if r['has_when'])}` "
        f"(scalar `CREATE TRIGGER WHEN`: `{sum(1 for r in all_records if r['when_placement'] == 'create_trigger_when')}`, "
        f"subquery hoisted into PL/pgSQL `IF`: `{sum(1 for r in all_records if r['when_placement'] == 'function_body_if')}`)",
        "",
        "| # | Domain | Table | Trigger | Timing / Event | WHEN Placement | PG Function | Raised Messages |",
        "|---:|---|---|---|---|---|---|---|",
    ]
    for idx, r in enumerate(all_records, 1):
        upd = f" OF {','.join(r['update_of'])}" if r["update_of"] else ""
        msgs = ", ".join(f"`{m}`" for m in r["raised_messages"]) if r["raised_messages"] else "*(AFTER DML)*"
        lines.append(
            f"| {idx} | `{r['domain']}` | `{r['table']}` | `{r['trigger_name']}` | "
            f"`{r['timing']} {r['event']}{upd}` | `{r['when_placement']}` | `{r['pg_function']}` | {msgs} |"
        )
    lines.append("")
    return "\n".join(lines)


def _scan_prod_code_for_error_sites(
    repo_root: Path,
    messages: set[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    """Scan non-test prod files for occurrences of trigger error messages and `SQLITE_CONSTRAINT`."""
    by_msg: dict[str, list[dict[str, Any]]] = {m: [] for m in messages}
    global_constraint_sites: list[dict[str, Any]] = []

    if not (repo_root / ".git").exists():
        return by_msg, global_constraint_sites

    tracked = subprocess.check_output(
        ["git", "-C", str(repo_root), "ls-tree", "-r", "--name-only", "HEAD"],
        text=True,
        timeout=30,
    ).splitlines()
    prod_files = [
        f
        for f in sorted(tracked)
        if f.startswith(("worker/src/", "ml-controller/", "ml-service/", "tools/", "scripts/"))
        and not f.startswith("scripts/cloudsql/")
        and not any(
            tok in f.lower()
            for tok in ("/tests/", "/__tests__/", ".test.", ".spec.", ".testsupport.", "/test_", "_test.py")
        )
        and not Path(f).name.lower().startswith("test_")
        and f.endswith((".ts", ".tsx", ".py", ".js", ".mjs"))
    ]

    for rel in prod_files:
        text = (repo_root / rel).read_text(encoding="utf-8", errors="replace")
        surface = "worker" if rel.startswith("worker/") else "controller"
        lines = text.splitlines()
        for idx, raw in enumerate(lines, 1):
            stripped = raw.strip()
            if "SQLITE_CONSTRAINT" in stripped:
                global_constraint_sites.append(
                    {
                        "file": rel,
                        "line": idx,
                        "surface": surface,
                        "match_kind": "regex" if "/SQLITE_CONSTRAINT" in stripped else "substring",
                        "pattern": "SQLITE_CONSTRAINT|constraint failed" if "constraint failed" in stripped else "SQLITE_CONSTRAINT",
                        "flags": "i" if "/i" in stripped else "",
                        "snippet": stripped[:160],
                    }
                )
            for msg in messages:
                if msg not in stripped:
                    continue
                if rel == "worker/src/lib/marketScreener.ts" and "artifact_delete_in_progress_or_done" in stripped:
                    match_kind = "regex"
                    pattern = "artifact_r2_binding_missing|artifact_delete_in_progress_or_done"
                    purpose = "runtime_error_catch"
                elif "throw new Error(" in stripped:
                    match_kind = "substring"
                    pattern = msg
                    purpose = "application_throw_same_code"
                elif "re.search(" in stripped or "RAISE" in stripped.upper():
                    match_kind = "substring"
                    pattern = msg
                    purpose = "schema_trigger_audit"
                else:
                    match_kind = "substring"
                    pattern = msg
                    purpose = "schema_or_error_constant"
                by_msg[msg].append(
                    {
                        "file": rel,
                        "line": idx,
                        "surface": surface,
                        "match_kind": match_kind,
                        "pattern": pattern,
                        "flags": "",
                        "purpose": purpose,
                        "snippet": stripped[:160],
                    }
                )
    return by_msg, global_constraint_sites


def build_trigger_error_contract(
    logical_dir: Path,
    repo_root: Path,
    domains: tuple[str, ...] = DOMAINS,
) -> dict[str, Any]:
    """Build deterministic `trigger_error_contract.json` payload across all domains."""
    pair_sources: dict[tuple[str, str], list[dict[str, Any]]] = {}
    all_messages: set[str] = set()
    total_triggers = 0
    tables_seen: set[tuple[str, str]] = set()

    for dom in domains:
        schema = json.loads((logical_dir / f"{dom}.json").read_text(encoding="utf-8"))
        dom_tables = {str(t["name"]) for t in schema.get("tables", [])}
        res = translate_domain_triggers(schema)
        total_triggers += res["trigger_count"]
        for rec in res["records"]:
            tables_seen.add((dom, rec["table"]))
            for msg in rec["raised_messages"]:
                all_messages.add(msg)
                pair_sources.setdefault((dom, msg), []).append(
                    {
                        "table": rec["table"],
                        "trigger_name": rec["trigger_name"],
                        "timing": rec["timing"],
                        "event": rec["event"],
                        "update_of": rec["update_of"],
                        "has_when": rec["has_when"],
                    }
                )

    code_sites_by_msg, global_constraint_sites = _scan_prod_code_for_error_sites(repo_root, all_messages)

    rev = "unknown"
    if (repo_root / ".git").exists():
        try:
            rev = subprocess.check_output(
                ["git", "-C", str(repo_root), "rev-parse", "--short=8", "HEAD"],
                text=True,
                timeout=15,
            ).strip()
        except Exception:
            rev = "unknown"

    contracts: list[dict[str, Any]] = []
    for dom, msg in sorted(pair_sources.keys()):
        contracts.append(
            {
                "domain": dom,
                "message": msg,
                "pg_sqlstate": "P0001",
                "source_triggers": sorted(pair_sources[(dom, msg)], key=lambda x: (x["table"], x["trigger_name"])),
                "code_match_sites": code_sites_by_msg.get(msg, []),
                "d1_worker_actual_format": D1_WORKER_ACTUAL_FORMAT_TEMPLATE.format(message=msg),
                "d1_worker_format_evidence": "【已證實】wrangler d1 execute --local (v4.100.0): `<msg>: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_TRIGGER)`",
                "d1_rest_controller_format": D1_REST_CONTROLLER_FORMAT_TEMPLATE.format(message=msg),
                "d1_rest_controller_format_evidence": (
                    "【已證實-fixture / 待證實-遠端trigger前綴】"
                    "ml-controller/services/d1_client.py:271 + ml-controller/tests/test_premarket_pipeline.py:286 "
                    "confirm `D1 request unsuccessful: [{\"code\":7500,\"message\":\"SQLITE_CONSTRAINT\"}]`; "
                    "remote D1 REST trigger message prefix tagged 【待證實】 until live remote D1 REST probe."
                ),
            }
        )

    return {
        "schema_version": "cloudsql-s0-3-trigger-error-contract-v1",
        "git_rev": rev,
        "summary": {
            "domains": list(domains),
            "total_triggers": total_triggers,
            "total_trigger_tables": len(tables_seen),
            "distinct_error_messages": len(all_messages),
            "domain_message_pairs": len(contracts),
            "messages_with_code_match_sites": sum(1 for m in all_messages if code_sites_by_msg.get(m)),
            "global_sqlite_constraint_match_sites": len(global_constraint_sites),
        },
        "d1_surface_formats": {
            "worker": {
                "template": D1_WORKER_ACTUAL_FORMAT_TEMPLATE,
                "status": "【已證實】",
                "repro": "wrangler d1 execute --local v4.100.0 -> `<message>: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_TRIGGER)`",
            },
            "controller": {
                "template": D1_REST_CONTROLLER_FORMAT_TEMPLATE,
                "status": "【已證實-fixture / 待證實-遠端trigger前綴】",
                "repro": "ml-controller/services/d1_client.py:271 & ml-controller/tests/test_premarket_pipeline.py:286",
            },
        },
        "global_constraint_match_sites": global_constraint_sites,
        "contracts": contracts,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #682 (S0-3): Translate SQLite triggers to PostgreSQL 16 PL/pgSQL."
    )
    parser.add_argument("--logical-dir", type=Path, default=DEFAULT_LOGICAL_DIR)
    parser.add_argument("--ddl-root", type=Path, default=DEFAULT_DDL_ROOT)
    parser.add_argument("--mapping-md", type=Path, default=DEFAULT_MAPPING_MD)
    parser.add_argument("--domains", nargs="+", default=list(DOMAINS))
    parser.add_argument(
        "--write-contract",
        type=Path,
        default=None,
        help="Optional path to write/update trigger_error_contract.json.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
    )
    args = parser.parse_args(argv)

    all_records: list[dict[str, Any]] = []
    for dom in args.domains:
        schema_path = args.logical_dir / f"{dom}.json"
        if not schema_path.is_file():
            print(f"ERROR: missing logical schema {schema_path}", file=sys.stderr)
            return 1
        schema = json.loads(schema_path.read_text(encoding="utf-8"))
        res = translate_domain_triggers(schema)
        out_dir = args.ddl_root / dom
        out_dir.mkdir(parents=True, exist_ok=True)
        out_sql = out_dir / "40_triggers.sql"
        out_sql.write_text(res["sql"], encoding="utf-8")
        all_records.extend(res["records"])

    args.mapping_md.parent.mkdir(parents=True, exist_ok=True)
    args.mapping_md.write_text(render_triggers_mapping_md(all_records), encoding="utf-8")

    if args.write_contract is not None:
        contract = build_trigger_error_contract(
            args.logical_dir,
            args.repo_root,
            domains=tuple(args.domains),
        )
        args.write_contract.write_text(
            json.dumps(contract, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        print(
            f"CONTRACT_OK: pairs={contract['summary']['domain_message_pairs']} "
            f"distinct={contract['summary']['distinct_error_messages']} out={args.write_contract}"
        )

    print(
        f"TRIGGERS_OK: domains={len(args.domains)} triggers={len(all_records)} "
        f"ddl_root={args.ddl_root} mapping={args.mapping_md}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
