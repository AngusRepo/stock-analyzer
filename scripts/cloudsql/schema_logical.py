#!/usr/bin/env python3
"""S0-1 (Card #680): Logical SQLite schema extractor (v2) & prod-vs-repo diff engine (SPEC §3 #3, A1, CR r2).

Logical Schema JSON v2 extensions (SA Supplements F2 & F3):
  - Every table carries: `autoincrement: bool`, `strict: bool` (in addition to `without_rowid`, `rowid_alias`).
  - Every column carries: `collate: str | None` (e.g. "NOCASE", "BINARY", or None).
  - Every FK carries: `deferrable: bool`, `initially_deferred: bool`.
  - Every trigger carries: `creation_order: int` (1-based sequence number in SQLite creation / `sqlite_master.rowid`
    order; note SQLite fires same-table same-event triggers in reverse `creation_order`, whereas PG fires in
    alphabetical trigger name order).

Modes:
  1. --source repo [--rev c655b4b6] [--domains learning,...] --out-dir <dir>
  2. --source prod --prod-file <path> --domain <domain> --out <path>
  3. --diff --prod-file <path> --domain <domain> [--rev c655b4b6 | --repo-logical <path>]
     [--exclusions s1_exclusions.json] [--fail-on-diff] [--out <diff.json>] [--md-out <diff.md>]
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

LOGICAL_SCHEMA_VERSION = "stockvision-cloudsql-logical-v2"

EXPECTED_DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)
DEFAULT_EXCLUSIONS_PATH = Path(__file__).resolve().parent / "s1_exclusions.json"
DEFAULT_LOGICAL_REPO_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo")


def find_repo_root(start: Path | None = None) -> Path:
    cur = (start or Path(__file__).resolve()).parent
    for cand in (cur, *cur.parents):
        if (cand / "worker" / "domain-schemas").is_dir():
            return cand
    raise FileNotFoundError("Unable to locate repo root containing worker/domain-schemas")


def load_exclusions(path: Path | None = None) -> dict[str, Any]:
    p = path or DEFAULT_EXCLUSIONS_PATH
    return json.loads(p.read_text(encoding="utf-8"))


def _strip_sql_comments(sql: str) -> str:
    """Strip -- line comments and /* */ block comments while preserving string literals and quoted identifiers."""
    out: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
            i += 1
            while i < n:
                c = sql[i]
                out.append(c)
                if c == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        out.append(sql[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "[":
            out.append(ch)
            i += 1
            while i < n:
                c = sql[i]
                out.append(c)
                i += 1
                if c == "]":
                    break
            continue
        if ch == "-" and nxt == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            continue
        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(n, i + 2)
            out.append(" ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _find_matching_paren(sql: str, open_idx: int) -> int:
    depth = 0
    i = open_idx
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch in ("'", '"', "`"):
            q = ch
            i += 1
            while i < n:
                if sql[i] == q:
                    if i + 1 < n and sql[i + 1] == q:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "[":
            i += 1
            while i < n and sql[i] != "]":
                i += 1
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError(f"Unbalanced parentheses starting at index {open_idx}")


def _split_top_level_csv(text: str) -> list[str]:
    parts: list[str] = []
    cur: list[str] = []
    depth = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch in ("'", '"', "`"):
            q = ch
            cur.append(ch)
            i += 1
            while i < n:
                cur.append(text[i])
                if text[i] == q:
                    if i + 1 < n and text[i + 1] == q:
                        cur.append(text[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "[":
            cur.append(ch)
            i += 1
            while i < n:
                cur.append(text[i])
                if text[i] == "]":
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
            cur.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            cur.append(ch)
        elif ch == "," and depth == 0:
            part = "".join(cur).strip()
            if part:
                parts.append(part)
            cur = []
        else:
            cur.append(ch)
        i += 1
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _unquote_ident(ident: str) -> str:
    s = ident.strip()
    if len(s) >= 2:
        if (s[0] == '"' and s[-1] == '"') or (s[0] == "`" and s[-1] == "`"):
            return s[1:-1].replace(s[0] * 2, s[0])
        if s[0] == "[" and s[-1] == "]":
            return s[1:-1]
    return s


def _split_table_body_and_tail(table_sql: str) -> tuple[str, str]:
    clean = _strip_sql_comments(table_sql or "")
    open_idx = clean.find("(")
    if open_idx < 0:
        return "", ""
    close_idx = _find_matching_paren(clean, open_idx)
    return clean[open_idx + 1 : close_idx], clean[close_idx + 1 :]


def _mask_string_literals(sql: str) -> str:
    """Replace single-quoted string literals with '' so keyword scans never match inside strings."""
    return re.sub(r"'(?:''|[^'])*'", "''", sql)


def detect_without_rowid(table_sql: str) -> bool:
    _, tail = _split_table_body_and_tail(table_sql)
    return bool(re.search(r"\bWITHOUT\s+ROWID\b", tail, re.IGNORECASE))


def detect_strict_table(table_sql: str) -> bool:
    _, tail = _split_table_body_and_tail(table_sql)
    return bool(re.search(r"\bSTRICT\b", tail, re.IGNORECASE))


def detect_autoincrement_table(table_sql: str) -> bool:
    body, _ = _split_table_body_and_tail(table_sql)
    return bool(re.search(r"\bAUTOINCREMENT\b", _mask_string_literals(body), re.IGNORECASE))


def _strip_top_level_parens(text: str) -> str:
    """Replace (...) subexpressions with spaces so column-level COLLATE/REFERENCES scans ignore CHECK(...)."""
    out: list[str] = []
    depth = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch in ("'", '"', "`"):
            q = ch
            if depth == 0:
                out.append(ch)
            i += 1
            while i < n:
                if depth == 0:
                    out.append(text[i])
                if text[i] == q:
                    if i + 1 < n and text[i + 1] == q:
                        if depth == 0:
                            out.append(text[i + 1])
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
            out.append(" ")
        elif ch == ")":
            depth = max(0, depth - 1)
            out.append(" ")
        elif depth == 0:
            out.append(ch)
        i += 1
    return "".join(out)


def extract_column_collates(table_sql: str) -> dict[str, str]:
    """Extract explicit COLLATE <name> per column from CREATE TABLE SQL (F2)."""
    body, _ = _split_table_body_and_tail(table_sql)
    if not body:
        return {}
    table_constraint_starts = {"CONSTRAINT", "PRIMARY", "UNIQUE", "CHECK", "FOREIGN"}
    collates: dict[str, str] = {}
    for item in _split_top_level_csv(body):
        m_head = re.match(r'^("[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)\b', item)
        if not m_head:
            continue
        raw_first = m_head.group(1)
        if raw_first.upper() in table_constraint_starts and not raw_first[0] in ('"', "`", "["):
            continue
        col_name = _unquote_ident(raw_first)
        # Mask string literals and parens so COLLATE inside CHECK(...) is not attributed to the column
        col_clause = _mask_string_literals(_strip_top_level_parens(item[m_head.end() :]))
        mc = re.search(r'\bCOLLATE\s+("[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)', col_clause, re.IGNORECASE)
        if mc:
            collates[col_name] = _unquote_ident(mc.group(1)).upper()
    return collates


def _parse_deferrable_flags(clause: str) -> tuple[bool, bool]:
    masked = _mask_string_literals(clause)
    if re.search(r"\bNOT\s+DEFERRABLE\b", masked, re.IGNORECASE):
        return False, False
    m = re.search(
        r"\bDEFERRABLE\b(?:\s+INITIALLY\s+(DEFERRED|IMMEDIATE))?",
        masked,
        re.IGNORECASE,
    )
    if not m:
        return False, False
    init_mode = (m.group(1) or "IMMEDIATE").upper()
    return True, (init_mode == "DEFERRED")


def extract_fk_deferrability(table_sql: str) -> dict[tuple[tuple[str, ...], str], tuple[bool, bool]]:
    """Extract (deferrable, initially_deferred) for both column-level and table-level FKs (F2)."""
    body, _ = _split_table_body_and_tail(table_sql)
    if not body:
        return {}
    table_constraint_starts = {"CONSTRAINT", "PRIMARY", "UNIQUE", "CHECK", "FOREIGN"}
    fk_flags: dict[tuple[tuple[str, ...], str], tuple[bool, bool]] = {}

    for item in _split_top_level_csv(body):
        # 1. Table-level: [CONSTRAINT name] FOREIGN KEY (c1, c2) REFERENCES ref_tbl ...
        m_tbl_fk = re.match(
            r'^(?:CONSTRAINT\s+(?:"[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)\s+)?'
            r'FOREIGN\s+KEY\s*\(([^)]+)\)\s*REFERENCES\s+("[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)(.*)$',
            item,
            re.IGNORECASE | re.DOTALL,
        )
        if m_tbl_fk:
            cols = tuple(_unquote_ident(c).lower() for c in _split_top_level_csv(m_tbl_fk.group(1)))
            ref_tbl = _unquote_ident(m_tbl_fk.group(2)).lower()
            fk_flags[(cols, ref_tbl)] = _parse_deferrable_flags(m_tbl_fk.group(3))
            continue

        # 2. Column-level: col_name ... REFERENCES ref_tbl ...
        m_head = re.match(r'^("[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)\b', item)
        if not m_head:
            continue
        raw_first = m_head.group(1)
        if raw_first.upper() in table_constraint_starts and raw_first[0] not in ('"', "`", "["):
            continue
        col_name = _unquote_ident(raw_first).lower()
        rest = item[m_head.end() :]
        m_ref = re.search(
            r'\bREFERENCES\s+("[^"]+"|`[^`]+`|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)(.*)$',
            rest,
            re.IGNORECASE | re.DOTALL,
        )
        if m_ref:
            ref_tbl = _unquote_ident(m_ref.group(1)).lower()
            fk_flags[((col_name,), ref_tbl)] = _parse_deferrable_flags(m_ref.group(2))

    return fk_flags


def extract_checks(table_sql: str) -> list[str]:
    """Extract raw expression strings inside every CHECK (...) in a CREATE TABLE statement."""
    body, _ = _split_table_body_and_tail(table_sql)
    if not body:
        return []

    checks: list[str] = []
    i = 0
    n = len(body)
    while i < n:
        ch = body[i]
        if ch in ("'", '"', "`"):
            q = ch
            i += 1
            while i < n:
                if body[i] == q:
                    if i + 1 < n and body[i + 1] == q:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "[":
            i += 1
            while i < n and body[i] != "]":
                i += 1
            i += 1
            continue
        if (
            body[i : i + 5].upper() == "CHECK"
            and (i == 0 or not (body[i - 1].isalnum() or body[i - 1] == "_"))
            and (i + 5 == n or not (body[i + 5].isalnum() or body[i + 5] == "_"))
        ):
            j = i + 5
            while j < n and body[j].isspace():
                j += 1
            if j < n and body[j] == "(":
                end_p = _find_matching_paren(body, j)
                expr = body[j + 1 : end_p].strip()
                checks.append(expr)
                i = end_p + 1
                continue
        i += 1
    return checks


def _detect_pk_desc(table_sql: str, col_name: str) -> bool:
    clean = _strip_sql_comments(table_sql or "")
    pat = re.compile(
        rf"""(?:^|[,(\s])(?:"{re.escape(col_name)}"|`{re.escape(col_name)}`|\b{re.escape(col_name)}\b)\s+INTEGER\b[^,)]*\bPRIMARY\s+KEY\s+DESC\b""",
        re.IGNORECASE,
    )
    return bool(pat.search(clean))


def parse_create_index(index_sql: str, fallback_table: str = "") -> dict[str, Any]:
    clean = _strip_sql_comments(index_sql or "").strip().rstrip(";")
    m = re.match(
        r"""^CREATE\s+(UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:[A-Za-z0-9_"`\[\]]+\.)?([A-Za-z0-9_"`\[\]]+)\s+ON\s+([A-Za-z0-9_"`\[\]]+)\s*\(""",
        clean,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        raise ValueError(f"Unable to parse CREATE INDEX SQL: {clean[:160]}")
    is_unique = bool(m.group(1))
    name = _unquote_ident(m.group(2))
    tbl = _unquote_ident(m.group(3)) or fallback_table
    open_idx = m.end() - 1
    close_idx = _find_matching_paren(clean, open_idx)
    cols = _split_top_level_csv(clean[open_idx + 1 : close_idx])
    tail = clean[close_idx + 1 :].strip()
    where_clause: str | None = None
    mw = re.match(r"^WHERE\s+(.+)$", tail, re.IGNORECASE | re.DOTALL)
    if mw:
        where_clause = mw.group(1).strip()
    return {
        "name": name,
        "table": tbl,
        "unique": is_unique,
        "cols": cols,
        "where": where_clause,
        "sql": index_sql,
    }


def parse_create_trigger(trigger_sql: str, fallback_table: str = "") -> dict[str, Any]:
    clean = _strip_sql_comments(trigger_sql or "").strip()
    header_pat = re.compile(
        r"""^CREATE\s+(?:TEMP(?:ORARY)?\s+)?TRIGGER\s+(?:IF\s+NOT\s+EXISTS\s+)?"""
        r"""(?:[A-Za-z0-9_"`\[\]]+\.)?([A-Za-z0-9_"`\[\]]+)\s+"""
        r"""(BEFORE|AFTER|INSTEAD\s+OF)?\s*"""
        r"""(INSERT|DELETE|UPDATE)(?:\s+OF\s+(.+?))?\s+"""
        r"""ON\s+([A-Za-z0-9_"`\[\]]+)\s*"""
        r"""(?:FOR\s+EACH\s+ROW\s*)?""",
        re.IGNORECASE | re.DOTALL,
    )
    m = header_pat.match(clean)
    if not m:
        raise ValueError(f"Unable to parse CREATE TRIGGER SQL: {clean[:180]}")

    name = _unquote_ident(m.group(1))
    timing = re.sub(r"\s+", " ", (m.group(2) or "BEFORE").strip().upper())
    event = m.group(3).strip().upper()
    update_of_raw = m.group(4)
    update_of = [_unquote_ident(c) for c in _split_top_level_csv(update_of_raw)] if update_of_raw else []
    table = _unquote_ident(m.group(5)) or fallback_table
    rest = clean[m.end() :].strip()

    begin_idx = -1
    depth = 0
    i = 0
    n = len(rest)
    while i < n:
        ch = rest[i]
        if ch in ("'", '"', "`"):
            q = ch
            i += 1
            while i < n:
                if rest[i] == q:
                    if i + 1 < n and rest[i + 1] == q:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "[":
            i += 1
            while i < n and rest[i] != "]":
                i += 1
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and rest[i : i + 5].upper() == "BEGIN":
            prev_ok = i == 0 or not (rest[i - 1].isalnum() or rest[i - 1] == "_")
            next_ok = i + 5 == n or not (rest[i + 5].isalnum() or rest[i + 5] == "_")
            if prev_ok and next_ok:
                begin_idx = i
                break
        i += 1

    if begin_idx < 0:
        raise ValueError(f"Unable to locate BEGIN in CREATE TRIGGER {name}: {clean[:180]}")

    before_begin = rest[:begin_idx].strip()
    when_clause: str | None = None
    if before_begin:
        mw = re.match(r"^WHEN\s+(.+)$", before_begin, re.IGNORECASE | re.DOTALL)
        if not mw:
            raise ValueError(f"Unexpected pre-BEGIN clause in trigger {name}: {before_begin!r}")
        when_clause = mw.group(1).strip()

    after_begin = rest[begin_idx + 5 :].strip()
    me = re.search(r"\bEND\s*;?\s*$", after_begin, re.IGNORECASE)
    if not me:
        raise ValueError(f"Unable to locate trailing END in trigger {name}")
    body = after_begin[: me.start()].strip()

    return {
        "name": name,
        "table": table,
        "timing": timing,
        "event": event,
        "update_of": update_of,
        "when": when_clause,
        "body": body,
        "sql": trigger_sql,
    }


def _extract_logical_from_conn(
    conn: sqlite3.Connection,
    *,
    domain: str,
    source: str,
    captured_at: str,
    sqlite_sequence: list[dict[str, Any]] | None = None,
    raw_sqlite_master_meta: dict[str, Any] | None = None,
    trigger_order_override: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Build SPEC §3 #3 v2 logical schema JSON from a live/in-memory SQLite connection."""
    master_tables = conn.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' AND name != 'sqlite_sequence' ORDER BY name"
    ).fetchall()

    pk_map: dict[str, list[str]] = {}
    for tbl_name, _ in master_tables:
        q = tbl_name.replace('"', '""')
        ti = conn.execute(f'PRAGMA table_info("{q}")').fetchall()
        pks = sorted([(r[5], r[1]) for r in ti if r[5] > 0], key=lambda x: x[0])
        pk_map[tbl_name] = [c for _, c in pks]

    tables_out: list[dict[str, Any]] = []
    for tbl_name, tbl_sql in master_tables:
        tbl_sql = tbl_sql or ""
        q = tbl_name.replace('"', '""')
        ti_rows = conn.execute(f'PRAGMA table_info("{q}")').fetchall()
        col_collates = extract_column_collates(tbl_sql)
        columns = [
            {
                "name": str(r[1]),
                "decl_type": str(r[2] or ""),
                "notnull": bool(r[3]),
                "default": r[4],
                "pk_pos": int(r[5]),
                "collate": col_collates.get(str(r[1])),
            }
            for r in ti_rows
        ]
        without_rowid = detect_without_rowid(tbl_sql)
        autoincrement = detect_autoincrement_table(tbl_sql)
        strict_tbl = detect_strict_table(tbl_sql)
        pk_cols = [c for c in sorted(columns, key=lambda c: c["pk_pos"]) if c["pk_pos"] > 0]
        rowid_alias: str | None = None
        if (
            not without_rowid
            and len(pk_cols) == 1
            and pk_cols[0]["decl_type"].strip().upper() == "INTEGER"
            and not _detect_pk_desc(tbl_sql, pk_cols[0]["name"])
        ):
            rowid_alias = pk_cols[0]["name"]

        uniques: list[dict[str, Any]] = []
        idx_list = conn.execute(f'PRAGMA index_list("{q}")').fetchall()
        has_pk_unique = False
        for idx_row in idx_list:
            idx_name = str(idx_row[1])
            is_unique = bool(idx_row[2])
            origin = str(idx_row[3] or "c")
            is_partial = bool(idx_row[4]) if len(idx_row) > 4 else False
            if not is_unique or is_partial:
                continue
            qi = idx_name.replace('"', '""')
            xinfo = conn.execute(f'PRAGMA index_xinfo("{qi}")').fetchall()
            key_cols = [r for r in xinfo if int(r[5]) == 1]
            key_cols.sort(key=lambda r: int(r[0]))
            col_names = [str(r[2]) if r[2] is not None else "<expr>" for r in key_cols]
            if origin == "pk":
                has_pk_unique = True
            uniques.append({"name": idx_name, "cols": col_names, "origin": origin})

        if pk_cols and not has_pk_unique:
            uniques.append(
                {
                    "name": f"pk_{tbl_name}",
                    "cols": [c["name"] for c in pk_cols],
                    "origin": "pk",
                }
            )
        uniques.sort(key=lambda u: (u["origin"], u["name"]))

        checks = extract_checks(tbl_sql)

        fk_defer_map = extract_fk_deferrability(tbl_sql)
        fk_rows = conn.execute(f'PRAGMA foreign_key_list("{q}")').fetchall()
        fk_groups: dict[int, list[Any]] = {}
        for fr in fk_rows:
            fk_groups.setdefault(int(fr[0]), []).append(fr)
        fks: list[dict[str, Any]] = []
        for fk_id in sorted(fk_groups):
            grp = sorted(fk_groups[fk_id], key=lambda r: int(r[1]))
            ref_table = str(grp[0][2])
            cols = [str(r[3]) for r in grp]
            raw_ref_cols = [r[4] for r in grp]
            if all(rc is None for rc in raw_ref_cols):
                ref_cols = list(pk_map.get(ref_table, []))
            else:
                ref_cols = [str(rc) if rc is not None else "" for rc in raw_ref_cols]
            fk_key = (tuple(c.lower() for c in cols), ref_table.lower())
            deferrable, initially_deferred = fk_defer_map.get(fk_key, (False, False))
            fks.append(
                {
                    "cols": cols,
                    "ref_table": ref_table,
                    "ref_cols": ref_cols,
                    "on_update": str(grp[0][5] or "NO ACTION"),
                    "on_delete": str(grp[0][6] or "NO ACTION"),
                    "deferrable": deferrable,
                    "initially_deferred": initially_deferred,
                }
            )

        tables_out.append(
            {
                "name": tbl_name,
                "without_rowid": without_rowid,
                "autoincrement": autoincrement,
                "strict": strict_tbl,
                "rowid_alias": rowid_alias,
                "columns": columns,
                "uniques": uniques,
                "checks": checks,
                "fks": fks,
                "sql": tbl_sql,
            }
        )

    indexes_out: list[dict[str, Any]] = []
    for idx_name, tbl_name, idx_sql in conn.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL ORDER BY name"
    ).fetchall():
        parsed = parse_create_index(idx_sql, fallback_table=tbl_name or "")
        parsed["name"] = idx_name
        if tbl_name:
            parsed["table"] = tbl_name
        indexes_out.append(parsed)

    # F3: Order triggers by sqlite_master.rowid (exact SQLite creation order) and assign 1-based creation_order
    triggers_raw = conn.execute(
        "SELECT rowid, name, tbl_name, sql FROM sqlite_master WHERE type='trigger' AND sql IS NOT NULL ORDER BY rowid"
    ).fetchall()
    triggers_out: list[dict[str, Any]] = []
    for seq_idx, (_rowid, trg_name, tbl_name, trg_sql) in enumerate(triggers_raw, start=1):
        parsed_t = parse_create_trigger(trg_sql, fallback_table=tbl_name or "")
        parsed_t["name"] = trg_name
        if tbl_name:
            parsed_t["table"] = tbl_name
        parsed_t["creation_order"] = (
            trigger_order_override[trg_name]
            if (trigger_order_override and trg_name in trigger_order_override)
            else seq_idx
        )
        triggers_out.append(parsed_t)
    triggers_out.sort(key=lambda t: (t["creation_order"], t["name"]))

    views_out: list[dict[str, Any]] = [
        {"name": str(vname), "sql": str(vsql or "")}
        for vname, vsql in conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='view' AND sql IS NOT NULL ORDER BY name"
        ).fetchall()
    ]

    seq_out: list[dict[str, Any]] = []
    if sqlite_sequence is not None:
        seq_out = [
            {"name": str(r["name"]), "seq": int(r.get("seq") or 0)}
            for r in sorted(sqlite_sequence, key=lambda x: str(x["name"]))
        ]
    else:
        has_seq = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
        ).fetchone()
        if has_seq:
            seq_out = [
                {"name": str(r[0]), "seq": int(r[1] or 0)}
                for r in conn.execute("SELECT name, seq FROM sqlite_sequence ORDER BY name").fetchall()
            ]

    out: dict[str, Any] = {
        "schema_version": LOGICAL_SCHEMA_VERSION,
        "domain": domain,
        "source": source,
        "captured_at": captured_at,
        "tables": tables_out,
        "indexes": indexes_out,
        "triggers": triggers_out,
        "views": views_out,
        "sqlite_sequence": seq_out,
        "prod_only_objects": [],
        "repo_only_objects": [],
    }
    if raw_sqlite_master_meta is not None:
        out["capture_meta"] = raw_sqlite_master_meta
    return out


def extract_logical_from_repo(
    domain: str,
    *,
    rev: str = "HEAD",
    repo_root: Path | None = None,
) -> dict[str, Any]:
    root = repo_root or find_repo_root()
    full_sha = subprocess.check_output(
        ["git", "-C", str(root), "rev-parse", "--short=8", rev],
        text=True,
    ).strip()
    sql_text = subprocess.check_output(
        ["git", "-C", str(root), "show", f"{rev}:worker/domain-schemas/{domain}.sql"],
        text=True,
    )
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.executescript(sql_text)
        captured_at = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        return _extract_logical_from_conn(
            conn,
            domain=domain,
            source=f"repo@{full_sha}",
            captured_at=captured_at,
        )
    finally:
        conn.close()


def _load_prod_capture_rows(
    prod_file: Path,
    *,
    expected_domain: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str, dict[str, Any]]:
    """Load capture_prod_schema.py v1/v2 JSON OR legacy 12/10 & 12/11 wrangler JSON array."""
    raw = json.loads(prod_file.read_text(encoding="utf-8"))
    if isinstance(raw, dict) and "sqlite_master" in raw:
        file_dom = str(raw.get("domain") or "").strip()
        if expected_domain and file_dom and file_dom != expected_domain:
            raise ValueError(
                f"Domain mismatch: --domain {expected_domain!r} does not match capture file domain {file_dom!r} ({prod_file.name})"
            )
        rows = list(raw.get("sqlite_master") or [])
        seqs = list(raw.get("sqlite_sequence") or [])
        captured_at = str(raw.get("captured_at") or "")
        present_types = sorted({str(r.get("type") or "") for r in rows if r.get("type")})
        meta = {
            "format": str(raw.get("schema_version") or "capture_prod_schema_v1"),
            "types_captured": ["table", "index", "trigger", "view"],
            "present_types": present_types,
            "raw_autoindexes": sorted(
                str(r["name"]) for r in rows
                if r.get("type") == "index" and str(r.get("name") or "").startswith("sqlite_autoindex_")
            ),
            "has_sqlite_sequence_table": any(
                r.get("type") == "table" and r.get("name") == "sqlite_sequence" for r in rows
            ),
        }
        return rows, seqs, captured_at, meta

    if isinstance(raw, list) and raw and isinstance(raw[0], dict) and "results" in raw[0]:
        rows = list(raw[0].get("results") or [])
        present_types = sorted({str(r.get("type") or "") for r in rows if r.get("type")})
        meta = {
            "format": "legacy_wrangler_json",
            "types_captured": present_types,
            "present_types": present_types,
            "raw_autoindexes": sorted(
                str(r["name"]) for r in rows
                if r.get("type") == "index" and str(r.get("name") or "").startswith("sqlite_autoindex_")
            ),
            "has_sqlite_sequence_table": any(
                r.get("type") == "table" and r.get("name") == "sqlite_sequence" for r in rows
            ),
        }
        captured_at = dt.datetime.fromtimestamp(prod_file.stat().st_mtime, tz=dt.timezone.utc).isoformat(timespec="seconds")
        return rows, [], captured_at, meta

    raise ValueError(f"Unrecognized prod sqlite_master JSON format in {prod_file}")


def extract_logical_from_prod(prod_file: Path, *, domain: str) -> dict[str, Any]:
    rows, seqs, captured_at, meta = _load_prod_capture_rows(prod_file, expected_domain=domain)
    # Sort rows by explicit rowid if present, otherwise preserve capture order
    has_rowid = bool(rows and all(isinstance(r.get("rowid"), int) for r in rows))
    meta["has_trigger_creation_order"] = has_rowid
    if has_rowid:
        ordered_rows = sorted(rows, key=lambda r: int(r["rowid"]))
    else:
        ordered_rows = list(rows)

    trigger_order_override: dict[str, int] = {}
    t_seq = 0
    for r in ordered_rows:
        if str(r.get("type") or "") == "trigger" and r.get("sql"):
            t_seq += 1
            trigger_order_override[str(r.get("name") or "")] = t_seq

    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        for obj_type in ("table", "index", "view", "trigger"):
            for r in ordered_rows:
                if str(r.get("type") or "") != obj_type:
                    continue
                name = str(r.get("name") or "")
                sql = r.get("sql")
                if not sql or name.startswith("sqlite_"):
                    continue
                conn.execute(sql)
        return _extract_logical_from_conn(
            conn,
            domain=domain,
            source="prod",
            captured_at=captured_at,
            sqlite_sequence=seqs,
            raw_sqlite_master_meta=meta,
            trigger_order_override=trigger_order_override,
        )
    finally:
        conn.close()


def _norm_ws(text: str | None) -> str | None:
    if text is None:
        return None
    s = re.sub(r"\s+", " ", text.strip())
    return re.sub(r"\s*,\s*", ", ", s)


def _is_system_table(name: str, exclusions: dict[str, Any]) -> bool:
    if name in set(exclusions.get("allowed_system_tables") or []):
        return True
    for pref in exclusions.get("allowed_system_table_prefixes") or []:
        if name.startswith(pref):
            return True
    return False


def _is_system_index(name: str, exclusions: dict[str, Any]) -> bool:
    for pref in exclusions.get("allowed_system_index_prefixes") or []:
        if name.startswith(pref):
            return True
    return False


def _is_excluded_table(domain: str, name: str, exclusions: dict[str, Any]) -> bool:
    return any(
        e.get("domain") == domain and e.get("table") == name
        for e in (exclusions.get("excluded_tables") or [])
    )


def _is_excluded_index(domain: str, name: str, exclusions: dict[str, Any]) -> bool:
    return any(
        e.get("domain") == domain and e.get("index") == name
        for e in (exclusions.get("excluded_indexes") or [])
    )


def diff_logical_schemas(
    prod_logical: dict[str, Any],
    repo_logical: dict[str, Any],
    *,
    exclusions: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compare prod logical schema vs repo logical schema item-by-item (SPEC §3 #3 v2, F2, F3)."""
    excl = exclusions if exclusions is not None else load_exclusions()
    domain = prod_logical["domain"]
    capture_meta = prod_logical.get("capture_meta") or {}
    types_captured = set(capture_meta.get("types_captured") or ["table", "index", "trigger", "view"])

    prod_tables = {t["name"]: t for t in prod_logical.get("tables") or []}
    repo_tables = {t["name"]: t for t in repo_logical.get("tables") or []}

    prod_only_objects: list[dict[str, Any]] = []
    repo_only_objects: list[dict[str, Any]] = []

    def _classify_prod_only(obj_type: str, name: str) -> str:
        if obj_type == "table":
            if _is_system_table(name, excl):
                return "allowed_system"
            if _is_excluded_table(domain, name, excl):
                return "excluded_by_policy"
            return "needs_sa_decision"
        if obj_type == "index":
            if _is_system_index(name, excl):
                return "allowed_system"
            if _is_excluded_index(domain, name, excl):
                return "excluded_by_policy"
            return "needs_sa_decision"
        return "needs_sa_decision"

    def _classify_repo_only(obj_type: str, name: str) -> str:
        if obj_type == "table" and _is_excluded_table(domain, name, excl):
            return "excluded_by_policy"
        if obj_type == "index" and _is_excluded_index(domain, name, excl):
            return "excluded_by_policy"
        if obj_type not in types_captured:
            return "not_captured_in_prod_snapshot"
        return "repo_ahead_or_drift"

    # 1. Tables presence
    for tname in sorted(set(prod_tables) - set(repo_tables)):
        prod_only_objects.append(
            {"type": "table", "name": tname, "classification": _classify_prod_only("table", tname)}
        )
    if capture_meta.get("has_sqlite_sequence_table"):
        prod_only_objects.append(
            {"type": "table", "name": "sqlite_sequence", "classification": "allowed_system"}
        )
    for tname in sorted(set(repo_tables) - set(prod_tables)):
        repo_only_objects.append(
            {"type": "table", "name": tname, "classification": _classify_repo_only("table", tname)}
        )

    # 2. Common tables item-by-item diff (incl. F2: autoincrement, strict, collate, FK deferrable/initially_deferred)
    table_diffs: list[dict[str, Any]] = []
    for tname in sorted(set(prod_tables) & set(repo_tables)):
        pt = prod_tables[tname]
        rt = repo_tables[tname]
        tdiff: dict[str, Any] = {"table": tname}

        for tbl_attr in ("without_rowid", "autoincrement", "strict", "rowid_alias"):
            if pt.get(tbl_attr) != rt.get(tbl_attr):
                tdiff[tbl_attr] = {"prod": pt.get(tbl_attr), "repo": rt.get(tbl_attr)}

        p_cols = pt["columns"]
        r_cols = rt["columns"]
        p_col_names = [c["name"] for c in p_cols]
        r_col_names = [c["name"] for c in r_cols]
        p_col_map = {c["name"]: c for c in p_cols}
        r_col_map = {c["name"]: c for c in r_cols}

        p_only_cols = [c for c in p_col_names if c not in r_col_map]
        r_only_cols = [c for c in r_col_names if c not in p_col_map]
        if p_only_cols:
            tdiff["prod_only_columns"] = p_only_cols
        if r_only_cols:
            tdiff["repo_only_columns"] = r_only_cols
        if not p_only_cols and not r_only_cols and p_col_names != r_col_names:
            tdiff["column_order_diff"] = {"prod": p_col_names, "repo": r_col_names}

        col_attr_diffs: list[dict[str, Any]] = []
        for cname in [c for c in p_col_names if c in r_col_map]:
            pc, rc = p_col_map[cname], r_col_map[cname]
            diffs: dict[str, Any] = {}
            for field in ("decl_type", "notnull", "default", "pk_pos", "collate"):
                if pc.get(field) != rc.get(field):
                    diffs[field] = {"prod": pc.get(field), "repo": rc.get(field)}
            if diffs:
                col_attr_diffs.append({"column": cname, "diffs": diffs})
        if col_attr_diffs:
            tdiff["column_diffs"] = col_attr_diffs

        p_uniq = sorted({(u["origin"], tuple(u["cols"])) for u in pt.get("uniques") or []})
        r_uniq = sorted({(u["origin"], tuple(u["cols"])) for u in rt.get("uniques") or []})
        if p_uniq != r_uniq:
            tdiff["uniques_diff"] = {
                "prod_only": [{"origin": o, "cols": list(c)} for o, c in p_uniq if (o, c) not in r_uniq],
                "repo_only": [{"origin": o, "cols": list(c)} for o, c in r_uniq if (o, c) not in p_uniq],
            }

        p_chk = sorted({_norm_ws(c) for c in pt.get("checks") or []})
        r_chk = sorted({_norm_ws(c) for c in rt.get("checks") or []})
        if p_chk != r_chk:
            tdiff["checks_diff"] = {
                "prod_only": [c for c in p_chk if c not in r_chk],
                "repo_only": [c for c in r_chk if c not in p_chk],
            }

        def _fk_key(fk: dict[str, Any]) -> tuple[Any, ...]:
            return (
                tuple(fk["cols"]),
                fk["ref_table"],
                tuple(fk["ref_cols"]),
                fk["on_delete"],
                fk["on_update"],
                bool(fk.get("deferrable", False)),
                bool(fk.get("initially_deferred", False)),
            )

        p_fks = sorted({_fk_key(f) for f in pt.get("fks") or []})
        r_fks = sorted({_fk_key(f) for f in rt.get("fks") or []})
        if p_fks != r_fks:
            tdiff["fks_diff"] = {
                "prod_only": [list(x) for x in p_fks if x not in r_fks],
                "repo_only": [list(x) for x in r_fks if x not in p_fks],
            }

        if len(tdiff) > 1:
            table_diffs.append(tdiff)

    # 3. Indexes
    prod_idxs = {i["name"]: i for i in prod_logical.get("indexes") or []}
    repo_idxs = {i["name"]: i for i in repo_logical.get("indexes") or []}
    for iname in sorted(set(prod_idxs) - set(repo_idxs)):
        prod_only_objects.append(
            {"type": "index", "name": iname, "table": prod_idxs[iname]["table"], "classification": _classify_prod_only("index", iname)}
        )
    for iname in sorted(set(repo_idxs) - set(prod_idxs)):
        repo_only_objects.append(
            {"type": "index", "name": iname, "table": repo_idxs[iname]["table"], "classification": _classify_repo_only("index", iname)}
        )
    for ai in capture_meta.get("raw_autoindexes") or []:
        if ai.startswith("sqlite_autoindex__cf_") or ai.startswith("sqlite_autoindex_d1_migrations"):
            prod_only_objects.append(
                {"type": "index", "name": ai, "classification": "allowed_system"}
            )

    index_diffs: list[dict[str, Any]] = []
    for iname in sorted(set(prod_idxs) & set(repo_idxs)):
        pi, ri = prod_idxs[iname], repo_idxs[iname]
        idiff: dict[str, Any] = {"index": iname}
        if pi["table"] != ri["table"]:
            idiff["table"] = {"prod": pi["table"], "repo": ri["table"]}
        if pi["unique"] != ri["unique"]:
            idiff["unique"] = {"prod": pi["unique"], "repo": ri["unique"]}
        if [_norm_ws(c) for c in pi["cols"]] != [_norm_ws(c) for c in ri["cols"]]:
            idiff["cols"] = {"prod": pi["cols"], "repo": ri["cols"]}
        if _norm_ws(pi["where"]) != _norm_ws(ri["where"]):
            idiff["where"] = {"prod": pi["where"], "repo": ri["where"]}
        if len(idiff) > 1:
            index_diffs.append(idiff)

    # 4. Triggers (incl. same-table same-event relative creation order drift check)
    prod_trgs = {t["name"]: t for t in prod_logical.get("triggers") or []}
    repo_trgs = {t["name"]: t for t in repo_logical.get("triggers") or []}
    for tr_name in sorted(set(prod_trgs) - set(repo_trgs)):
        prod_only_objects.append(
            {"type": "trigger", "name": tr_name, "table": prod_trgs[tr_name]["table"], "classification": "needs_sa_decision"}
        )
    for tr_name in sorted(set(repo_trgs) - set(prod_trgs)):
        repo_only_objects.append(
            {"type": "trigger", "name": tr_name, "table": repo_trgs[tr_name]["table"], "classification": _classify_repo_only("trigger", tr_name)}
        )
    trigger_diffs: list[dict[str, Any]] = []
    for tr_name in sorted(set(prod_trgs) & set(repo_trgs)):
        pt, rt = prod_trgs[tr_name], repo_trgs[tr_name]
        trdiff: dict[str, Any] = {"trigger": tr_name}
        for field in ("table", "timing", "event", "update_of"):
            if pt[field] != rt[field]:
                trdiff[field] = {"prod": pt[field], "repo": rt[field]}
        for field in ("when", "body"):
            if _norm_ws(pt[field]) != _norm_ws(rt[field]):
                trdiff[field] = {"prod": pt[field], "repo": rt[field]}
        if len(trdiff) > 1:
            trigger_diffs.append(trdiff)

    # F3: Check relative creation_order among common triggers sharing (table, timing, event)
    # Only compare when prod capture preserved creation order (explicit rowid or repo source)
    trigger_order_diffs: list[dict[str, Any]] = []
    if capture_meta.get("has_trigger_creation_order", True):
        common_trg_groups: dict[tuple[str, str, str], list[str]] = {}
        for tr_name in set(prod_trgs) & set(repo_trgs):
            pt, rt = prod_trgs[tr_name], repo_trgs[tr_name]
            if (pt["table"], pt["timing"], pt["event"]) == (rt["table"], rt["timing"], rt["event"]):
                key = (pt["table"], pt["timing"], pt["event"])
                common_trg_groups.setdefault(key, []).append(tr_name)
        for (tbl_name, timing, event), names in sorted(common_trg_groups.items()):
            if len(names) < 2:
                continue
            p_ord = sorted(names, key=lambda n: int(prod_trgs[n].get("creation_order", 0)))
            r_ord = sorted(names, key=lambda n: int(repo_trgs[n].get("creation_order", 0)))
            if p_ord != r_ord:
                trigger_order_diffs.append(
                    {
                        "table": tbl_name,
                        "timing": timing,
                        "event": event,
                        "prod_order": p_ord,
                        "repo_order": r_ord,
                    }
                )

    # 5. Views
    prod_views = {v["name"]: v for v in prod_logical.get("views") or []}
    repo_views = {v["name"]: v for v in repo_logical.get("views") or []}
    for vname in sorted(set(prod_views) - set(repo_views)):
        prod_only_objects.append({"type": "view", "name": vname, "classification": "needs_sa_decision"})
    for vname in sorted(set(repo_views) - set(prod_views)):
        repo_only_objects.append({"type": "view", "name": vname, "classification": _classify_repo_only("view", vname)})

    needs_sa = [o for o in prod_only_objects if o["classification"] == "needs_sa_decision"]
    allowed_sys = [o for o in prod_only_objects if o["classification"] == "allowed_system"]
    excluded_objs = [o for o in prod_only_objects if o["classification"] == "excluded_by_policy"]

    return {
        "schema_version": "stockvision-cloudsql-s0-1-diff-v2",
        "domain": domain,
        "prod_source": prod_logical["source"],
        "repo_source": repo_logical["source"],
        "types_captured_in_prod": sorted(types_captured),
        "counts": {
            "prod_tables_total": len(prod_tables),
            "prod_tables_non_system": len([t for t in prod_tables if not _is_system_table(t, excl)]),
            "repo_tables": len(repo_tables),
            "prod_indexes": len(prod_idxs),
            "repo_indexes": len(repo_idxs),
            "prod_triggers": len(prod_trgs),
            "repo_triggers": len(repo_trgs),
            "table_diffs": len(table_diffs),
            "index_diffs": len(index_diffs),
            "trigger_diffs": len(trigger_diffs),
            "trigger_order_diffs": len(trigger_order_diffs),
            "prod_only_allowed_system": len(allowed_sys),
            "prod_only_excluded_by_policy": len(excluded_objs),
            "prod_only_needs_sa_decision": len(needs_sa),
            "repo_only_total": len(repo_only_objects),
        },
        "prod_only_objects": prod_only_objects,
        "repo_only_objects": repo_only_objects,
        "table_diffs": table_diffs,
        "index_diffs": index_diffs,
        "trigger_diffs": trigger_diffs,
        "trigger_order_diffs": trigger_order_diffs,
    }


def has_blocking_diff(diff: dict[str, Any]) -> bool:
    c = diff["counts"]
    return bool(
        c["prod_only_needs_sa_decision"] > 0
        or c["table_diffs"] > 0
        or c["index_diffs"] > 0
        or c["trigger_diffs"] > 0
        or c.get("trigger_order_diffs", 0) > 0
    )


def render_diff_markdown(diff: dict[str, Any]) -> str:
    c = diff["counts"]
    lines = [
        f"# SQLite Schema Diff: `{diff['domain']}` ({diff['prod_source']} vs {diff['repo_source']})",
        "",
        f"- **Prod tables**: {c['prod_tables_non_system']} non-system ({c['prod_tables_total']} total) vs **Repo tables**: {c['repo_tables']}",
        f"- **Prod indexes**: {c['prod_indexes']} vs **Repo indexes**: {c['repo_indexes']}",
        f"- **Prod triggers**: {c['prod_triggers']} vs **Repo triggers**: {c['repo_triggers']} (prod captured types: `{', '.join(diff['types_captured_in_prod'])}`)",
        f"- **Table diffs**: {c['table_diffs']} | **Index diffs**: {c['index_diffs']} | **Trigger diffs**: {c['trigger_diffs']}",
        f"- **Prod-only objects**: allowed_system={c['prod_only_allowed_system']}, excluded_by_policy={c['prod_only_excluded_by_policy']}, **needs_sa_decision={c['prod_only_needs_sa_decision']}**",
        "",
    ]
    needs_sa = [o for o in diff["prod_only_objects"] if o["classification"] == "needs_sa_decision"]
    if needs_sa:
        lines.append("## Prod-Only Objects Requiring SA Decision")
        for o in needs_sa:
            extra = f" (table `{o['table']}`)" if o.get("table") else ""
            lines.append(f"- `{o['type']}` `{o['name']}`{extra}")
        lines.append("")
    if diff["table_diffs"]:
        lines.append("## Common Table Diffs")
        for td in diff["table_diffs"]:
            keys = [k for k in td if k != "table"]
            lines.append(f"- `{td['table']}`: {', '.join(keys)}")
        lines.append("")
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="S0-1 logical SQLite schema extractor (v2) & prod-vs-repo diff.")
    p.add_argument("--source", choices=("repo", "prod"), help="Extract logical schema from repo or prod capture.")
    p.add_argument("--diff", action="store_true", help="Run prod-vs-repo item-by-item diff.")
    p.add_argument("--fail-on-diff", action="store_true", help="Exit 1 in --diff mode if any needs_sa or table/index/trigger diff exists.")
    p.add_argument("--domain", help="Single domain name (for --source prod or --diff).")
    p.add_argument("--domains", default=",".join(EXPECTED_DOMAINS), help="Comma-separated domains for --source repo.")
    p.add_argument("--rev", default="HEAD", help="Git revision for repo replay (e.g. c655b4b6).")
    p.add_argument("--repo-root", type=Path, default=None)
    p.add_argument("--prod-file", type=Path, default=None, help="Prod sqlite_master JSON path.")
    p.add_argument("--repo-logical", type=Path, default=None, help="Precomputed repo logical schema JSON for --diff.")
    p.add_argument("--exclusions", type=Path, default=DEFAULT_EXCLUSIONS_PATH)
    p.add_argument("--out", type=Path, default=None, help="Single JSON output path.")
    p.add_argument("--out-dir", type=Path, default=DEFAULT_LOGICAL_REPO_DIR, help="Output dir for --source repo.")
    p.add_argument("--md-out", type=Path, default=None, help="Optional Markdown summary output for --diff.")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if args.diff:
        if not args.prod_file or not args.domain:
            print("ERROR: --diff requires --prod-file and --domain", file=sys.stderr)
            return 1
        prod_logical = extract_logical_from_prod(args.prod_file, domain=args.domain)
        if args.repo_logical:
            repo_logical = json.loads(args.repo_logical.read_text(encoding="utf-8"))
        else:
            repo_logical = extract_logical_from_repo(args.domain, rev=args.rev, repo_root=args.repo_root)
        excl = load_exclusions(args.exclusions)
        diff = diff_logical_schemas(prod_logical, repo_logical, exclusions=excl)
        text = json.dumps(diff, indent=2, ensure_ascii=False) + "\n"
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text, encoding="utf-8")
        else:
            print(text)
        if args.md_out:
            args.md_out.parent.mkdir(parents=True, exist_ok=True)
            args.md_out.write_text(render_diff_markdown(diff), encoding="utf-8")
        if args.fail_on_diff and has_blocking_diff(diff):
            return 1
        return 0

    if args.source == "repo":
        selected = [d.strip() for d in args.domains.split(",") if d.strip()]
        args.out_dir.mkdir(parents=True, exist_ok=True)
        summary: list[dict[str, Any]] = []
        for dom in selected:
            logical = extract_logical_from_repo(dom, rev=args.rev, repo_root=args.repo_root)
            out_path = args.out if (args.out and len(selected) == 1) else (args.out_dir / f"{dom}.json")
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(logical, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            summary.append(
                {
                    "domain": dom,
                    "tables": len(logical["tables"]),
                    "without_rowid": sum(1 for t in logical["tables"] if t["without_rowid"]),
                    "autoincrement": sum(1 for t in logical["tables"] if t["autoincrement"]),
                    "rowid_alias": sum(1 for t in logical["tables"] if t["rowid_alias"] is not None),
                    "indexes": len(logical["indexes"]),
                    "triggers": len(logical["triggers"]),
                    "views": len(logical["views"]),
                    "out": str(out_path),
                }
            )
        print(json.dumps({"schema_version": LOGICAL_SCHEMA_VERSION, "source": f"repo@{args.rev}", "domains": summary}, indent=2, ensure_ascii=False))
        return 0

    if args.source == "prod":
        if not args.prod_file or not args.domain:
            print("ERROR: --source prod requires --prod-file and --domain", file=sys.stderr)
            return 1
        logical = extract_logical_from_prod(args.prod_file, domain=args.domain)
        text = json.dumps(logical, indent=2, ensure_ascii=False) + "\n"
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text, encoding="utf-8")
        else:
            print(text)
        return 0

    print("ERROR: Specify --source repo|prod or --diff", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
