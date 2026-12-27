#!/usr/bin/env python3
"""Card #955 Closure Item A (P2 `market+core` + uncovered `paper` stmts in `haltedHoldings.ts`):
Single-source, stdlib-only loader for ALL Closure Item A PG-native SQL constants & builders
alongside their untouched production D1 SQL literals (ZERO copy-pasted SQL in catalog or tests).

Extracts directly from the live production source files:
  1. `worker/src/lib/haltedHoldings.ts` (12 inventory stmts: 1 core + 6 market + 5 uncovered paper -> 15 live parity pairs)
  2. `worker/src/lib/rotcToListedAudit.ts` (3 inventory stmts: 1 core + 2 market -> 3 live parity pairs)
  3. `ml-controller/services/news_sentiment_buckets.py` (1 market stmt -> 2 live parity pairs: unscoped + scoped)
  4. `worker/src/lib/twNewsIngest.ts` (1 market write stmt -> 1 live parity pair)

`d1_sql` is byte-for-byte what production sends (leading/trailing whitespace and the `IN (?,?)`
separator included), because the cut-over registry looks PG SQL up by the full D1 text. Every runtime
fragment (placeholders, parameter numbers, optional clauses) is evaluated from the production source,
never retyped here.

  5. `ml-controller/services/screener_core_replay.py` (7 stmts: 4 core + 3 system_meta -> strictly local
     in-memory `sqlite3.connect(':memory:')` sandbox, ZERO D1/Cloud SQL connections; tracked in
     `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS` per SPEC Rule #3 and PG010, NEVER translated to PG).
"""
from __future__ import annotations

import hashlib
import importlib.util
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

CLOUDSQL_DIR = Path(__file__).resolve().parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import inventory_all_sql as inv  # noqa: E402

CLOSURE_A_FILES: tuple[str, ...] = (
    "worker/src/lib/haltedHoldings.ts",
    "worker/src/lib/rotcToListedAudit.ts",
    "ml-controller/services/news_sentiment_buckets.py",
    "worker/src/lib/twNewsIngest.ts",
    "ml-controller/services/screener_core_replay.py",
)

CLOSURE_A_D1_FILES: tuple[str, ...] = (
    "worker/src/lib/haltedHoldings.ts",
    "worker/src/lib/rotcToListedAudit.ts",
    "ml-controller/services/news_sentiment_buckets.py",
    "worker/src/lib/twNewsIngest.ts",
)

EXEMPT_LOCAL_SQLITE_ONLY_FILES: tuple[str, ...] = (
    "ml-controller/services/screener_core_replay.py",
)

# 7 statements in `ml-controller/services/screener_core_replay.py` (4 core + 3 system_meta)
# executing strictly inside ephemeral `sqlite3.connect(':memory:')` with `sqlite3.set_authorizer`
# and `sqlite_sequence` (zero remote D1/Cloud SQL connections; aligned verbatim with PR #945).
EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS: dict[str, dict[str, str]] = {
    "core:write:2c082f876e6efddc": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Contract prefix check `'INSERT INTO DAILY_RECOMMENDATIONS'` for in-memory sqlite3.connect(':memory:') replay.",
    },
    "core:write:df92868df30af596": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Seeds ephemeral `stocks` table in local `sqlite3.connect(':memory:')` sandbox (zero D1/PG writes).",
    },
    "core:write:28317979392fb3f6": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Seeds ephemeral `daily_recommendations` rows in local `sqlite3.connect(':memory:')` sandbox (zero D1/PG writes).",
    },
    "system_meta:write:98491b0f3b72e74d": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Updates ephemeral `sqlite_sequence` in local `sqlite3.connect(':memory:')` sandbox (zero D1/PG writes).",
    },
    "system_meta:read:0a1186aafae2eec1": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Probes ephemeral `sqlite_sequence` in local `sqlite3.connect(':memory:')` sandbox (zero D1/PG reads).",
    },
    "system_meta:write:fd477f529e4b24b2": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Inserts ephemeral `sqlite_sequence` row in local `sqlite3.connect(':memory:')` sandbox (zero D1/PG writes).",
    },
    "core:read:1312b00a3fc77c36": {
        "file": "ml-controller/services/screener_core_replay.py",
        "function": "replay_core_upsert",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Reads replayed rows from ephemeral `sqlite3.connect(':memory:')` sandbox (zero D1/PG reads).",
    },
}


@dataclass(frozen=True)
class ClosureASqlPair:
    statement_id: str
    inventory_key: str
    domain: str
    domains: tuple[str, ...]
    file: str
    pg_symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str


# ---------------------------------------------------------------------------
# Deterministic TS constant & template builder extractors (stdlib-only)
# ---------------------------------------------------------------------------

def _decode_ts_literal(raw: str) -> str:
    q = raw[0]
    inner = raw[1:-1]
    if q == "`":
        return inner.replace("\\`", "`").replace("\\$", "$").replace("\\\\", "\\")
    if q == "'":
        return inner.replace("\\'", "'").replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")
    return inner.replace('\\"', '"').replace("\\'", "'").replace("\\n", "\n").replace("\\\\", "\\")


def _scan_ts_template_end(s: str, start: int) -> int:
    i = start + 1
    n = len(s)
    while i < n:
        ch = s[i]
        if ch == "\\":
            i += 2
            continue
        if ch == "`":
            return i
        if ch == "$" and i + 1 < n and s[i + 1] == "{":
            i += 2
            depth = 1
            while i < n and depth > 0:
                c2 = s[i]
                if c2 == "\\":
                    i += 2
                    continue
                if c2 == "`":
                    i = _scan_ts_template_end(s, i) + 1
                    continue
                if c2 in ("'", '"'):
                    q = c2
                    i += 1
                    while i < n:
                        if s[i] == "\\":
                            i += 2
                            continue
                        if s[i] == q:
                            i += 1
                            break
                        i += 1
                    continue
                if c2 == "{":
                    depth += 1
                elif c2 == "}":
                    depth -= 1
                i += 1
            continue
        i += 1
    raise ValueError(f"Unterminated TS template literal near: {s[start:start+40]!r}")


def _eval_ts_string_expr(expr: str, env: dict[str, str]) -> str:
    s = expr.strip().rstrip(";").strip()
    parts: list[str] = []
    i = 0
    n = len(s)
    while i < n:
        while i < n and s[i] in " \t\r\n+()":
            i += 1
        if i >= n:
            break
        ch = s[i]
        if ch == "`":
            j = _scan_ts_template_end(s, i)
            decoded = _decode_ts_literal(s[i : j + 1])
            for k, v in env.items():
                decoded = decoded.replace(f"${{{k}}}", v)
            parts.append(decoded)
            i = j + 1
        elif ch in ("'", '"'):
            j = i + 1
            while j < n:
                if s[j] == "\\":
                    j += 2
                    continue
                if s[j] == ch:
                    break
                j += 1
            if j >= n or s[j] != ch:
                raise ValueError(f"Unterminated TS string literal near: {s[i:i+40]!r}")
            parts.append(_decode_ts_literal(s[i : j + 1]))
            i = j + 1
        else:
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", s[i:])
            if not m:
                raise ValueError(f"Unsupported TS string expr token near: {s[i:i+40]!r}")
            ident = m.group(0)
            if ident not in env:
                raise ValueError(f"Unknown TS string constant reference: {ident}")
            parts.append(env[ident])
            i += len(ident)
    return "".join(parts)


_TS_CONST_DECL_RE = re.compile(
    r"^(?:export\s+)?const\s+([A-Z][A-Z0-9_]*(?:_PG_SQL|_SQL))\s*=\s*([\s\S]*?)(?=\n\n|\n//|\n/\*\*|\n(?:export\s+)?(?:const|function|type|interface|import)\b|\Z)",
    re.MULTILINE,
)


def extract_ts_pg_constants(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    consts: dict[str, str] = {}
    for m in _TS_CONST_DECL_RE.finditer(text):
        name = m.group(1)
        rhs = m.group(2).strip()
        try:
            consts[name] = _eval_ts_string_expr(rhs, consts).strip()
        except ValueError:
            continue
    return consts


def _extract_ts_function_body(text: str, fn_name: str) -> str:
    m = re.search(rf"export\s+function\s+{re.escape(fn_name)}\s*\(", text)
    if not m:
        raise ValueError(f"TS function {fn_name} not found")
    # Walk past balanced parameter list (...) so inline object types like `{ includeInactive?: boolean }` don't match.
    i = m.end()
    n = len(text)
    pdepth = 1
    while i < n and pdepth > 0:
        ch = text[i]
        if ch == "(":
            pdepth += 1
        elif ch == ")":
            pdepth -= 1
        i += 1
    brace = text.find("{", i)
    if brace < 0:
        raise ValueError(f"TS function {fn_name} opening brace not found")
    i = brace + 1
    depth = 1
    while i < n and depth > 0:
        ch = text[i]
        if ch == "`":
            i = _scan_ts_template_end(text, i) + 1
            continue
        if ch in ("'", '"'):
            q = ch
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                    continue
                if text[i] == q:
                    i += 1
                    break
                i += 1
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        i += 1
    return text[brace + 1 : i - 1]


_TS_CONST_LINE_RE = re.compile(r"^  const (\w+) = (.+)$", re.MULTILINE)
_TS_PLACEHOLDER_LIST_RE = re.compile(
    r"Array\.from\(\{ length: (\w+) \}, (?:\(\) => '\?'|\(_, idx\) => `\$\$\{idx \+ (\d+)\}`)\)\.join\('([^']*)'\)"
)
_TS_PARAM_NUMBER_RE = re.compile(r"`\$\$\{(\w+) \+ (\d+)\}`")
_TS_OPTION_CLAUSE_RE = re.compile(r"options\.(\w+) \? ('(?:[^'\\]|\\.)*') : ('(?:[^'\\]|\\.)*')")
_TS_INLINE_PLACEHOLDERS_RE = re.compile(r"const placeholders = \w+\.map\(\(\) => '\?'\)\.join\('([^']*)'\)")


def _eval_ts_builder_consts(body: str, count: int, options: dict[str, bool]) -> dict[str, str]:
    """Evaluate the `const x = ...` lines of a SQL builder. Any other form raises (fail closed)."""
    env: dict[str, str] = {}
    for name, rhs in _TS_CONST_LINE_RE.findall(body):
        if m := _TS_PLACEHOLDER_LIST_RE.fullmatch(rhs):
            first = m.group(2)
            items = ["?"] * count if first is None else [f"${i + int(first)}" for i in range(count)]
            env[name] = m.group(3).join(items)
        elif m := _TS_PARAM_NUMBER_RE.fullmatch(rhs):
            env[name] = f"${count + int(m.group(2))}"
        elif m := _TS_OPTION_CLAUSE_RE.fullmatch(rhs):
            env[name] = _decode_ts_literal(m.group(2) if options[m.group(1)] else m.group(3))
        else:
            raise ValueError(f"Unsupported TS builder const: {name} = {rhs}")
    return env


def _expand_inline_placeholders(rel_path: str, d1_sql: str, count: int, repo_root: Path = REPO_ROOT) -> str:
    """Fill `${placeholders}` of an inline D1 statement with the separator production uses for it."""
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    pos = text.find(d1_sql)
    seps = _TS_INLINE_PLACEHOLDERS_RE.findall(text[:pos]) if pos >= 0 else []
    if not seps:
        raise ValueError(f"Inline placeholders not found before D1 SQL in {rel_path}")
    return d1_sql.replace("${placeholders}", seps[-1].join(["?"] * count))


def _payload_builder_stock_placeholders(count: int, repo_root: Path = REPO_ROOT) -> str:
    """`stock_placeholders` exactly as `payload_builder._bulk_load_sentiment` passes it."""
    text = (repo_root / "ml-controller/services/payload_builder.py").read_text(encoding="utf-8-sig")
    m = re.search(r'sentiment_group_sql\("([^"]*)"\.join\("\?" \* len\(chunk\)\)\)', text)
    if not m:
        raise ValueError("payload_builder.py no longer calls sentiment_group_sql(<sep>.join(...))")
    return m.group(1).join(["?"] * count)


def _extract_ts_return_template(
    rel_path: str, fn_name: str, count: int, repo_root: Path = REPO_ROOT, **options: bool
) -> str:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    subs = _eval_ts_builder_consts(body, count, options)
    m = re.search(r"return\s*`", body)
    if not m:
        raise ValueError(f"Return template literal not found in {rel_path}:{fn_name}")
    tick = m.end() - 1
    end_tick = _scan_ts_template_end(body, tick)
    tpl = _decode_ts_literal(body[tick : end_tick + 1])
    for k, v in subs.items():
        tpl = tpl.replace(f"${{{k}}}", v)
    leftover = re.findall(r"\$\{[^}]+\}", tpl)
    if leftover:
        raise ValueError(f"Unresolved template placeholders in {rel_path}:{fn_name}: {leftover}")
    return tpl


def _extract_ts_core_queries_array(rel_path: str, repo_root: Path = REPO_ROOT) -> list[str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m_limit = re.search(r"const\s+MARKET_CLOSE_SAMPLE_LIMIT\s*=\s*(\d+)", text)
    if not m_limit:
        raise ValueError("MARKET_CLOSE_SAMPLE_LIMIT not found")
    limit_val = m_limit.group(1)
    m_arr = re.search(r"const\s+coreQueries\s*=\s*\[([\s\S]*?)\]", text)
    if not m_arr:
        raise ValueError("coreQueries array not found")
    arr_body = m_arr.group(1)
    items: list[str] = []
    i = 0
    n = len(arr_body)
    while i < n:
        if arr_body[i] == "`":
            j = _scan_ts_template_end(arr_body, i)
            raw = _decode_ts_literal(arr_body[i : j + 1])
            items.append(raw.replace("${MARKET_CLOSE_SAMPLE_LIMIT}", limit_val))
            i = j + 1
        else:
            i += 1
    return items


def _extract_d1_by_inventory_key(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract live D1 SQL literals directly from `rel_path` keyed by exact `inventory_all_sql` statement_key."""
    from collections import Counter

    tbd, dbt = inv.load_all_domain_tables(repo_root)
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    extracted = (
        inv._extract_ts_sql_literals(text, rel_path)
        if rel_path.endswith(".ts")
        else inv._extract_python_sql_literals(text, rel_path)
    )
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, str] = {}
    for fn_name, raw_sql in extracted:
        norm = inv._normalize_sql_whitespace(raw_sql)
        if inv._is_pg_native_sql(norm):
            continue
        direction, verb = inv._determine_direction_and_verb(norm)
        dom, _, _, _ = inv._extract_tables_and_domains(rel_path, norm, tbd, dbt)
        if dom == "non_domain":
            continue
        sig_base = (rel_path, fn_name, direction, norm)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn_name}|{direction}|{verb}|{norm}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        key = f"{dom}:{direction}:{digest}"
        out[key] = raw_sql
    return out


def _load_python_module(rel_path: str, module_name: str, repo_root: Path = REPO_ROOT) -> Any:
    full = repo_root / rel_path
    spec = importlib.util.spec_from_file_location(module_name, full)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load {full}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_all_closure_a_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, ClosureASqlPair]:
    """Load all 21 Closure Item A live parity pairs directly from production files (zero hand-copied SQL)."""
    pairs: dict[str, ClosureASqlPair] = {}

    def _add(pair: ClosureASqlPair) -> None:
        if pair.statement_id in pairs:
            raise ValueError(f"Duplicate statement_id: {pair.statement_id}")
        pairs[pair.statement_id] = pair

    # ── 1. worker/src/lib/haltedHoldings.ts (12 inventory stmts -> 15 live parity pairs) ──
    hh_file = "worker/src/lib/haltedHoldings.ts"
    hh_d1 = _extract_d1_by_inventory_key(hh_file, repo_root)
    hh_pg = extract_ts_pg_constants(hh_file, repo_root)
    hh_core_arr = _extract_ts_core_queries_array(hh_file, repo_root)
    if len(hh_core_arr) != 3:
        raise ValueError(f"Expected 3 fallback queries in coreQueries, got {len(hh_core_arr)}")

    # 1a/1b. buildActiveHaltLookupSql (live active=1 vs historical includeInactive=true)
    _add(
        ClosureASqlPair(
            statement_id="halted.active_halt_lookup.live_2sym",
            inventory_key="market:read:a5caa2a3c09b23b3",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="buildActiveHaltLookupPgSql(2, { includeInactive: false })",
            direction="read",
            d1_sql=_extract_ts_return_template(
                hh_file,
                "buildActiveHaltLookupSql",
                2,
                repo_root,
                includeInactive=False,
            ),
            pg_sql=_extract_ts_return_template(
                hh_file,
                "buildActiveHaltLookupPgSql",
                2,
                repo_root,
                includeInactive=False,
            ),
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.active_halt_lookup.hist_2sym",
            inventory_key="market:read:a5caa2a3c09b23b3",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="buildActiveHaltLookupPgSql(2, { includeInactive: true })",
            direction="read",
            d1_sql=_extract_ts_return_template(
                hh_file,
                "buildActiveHaltLookupSql",
                2,
                repo_root,
                includeInactive=True,
            ),
            pg_sql=_extract_ts_return_template(
                hh_file,
                "buildActiveHaltLookupPgSql",
                2,
                repo_root,
                includeInactive=True,
            ),
        )
    )

    # 1c. hasSessionPriceOrVolumeInMarketDb (stock_prices)
    _add(
        ClosureASqlPair(
            statement_id="halted.session_stock_price",
            inventory_key="market:read:d55a05483ca6359a",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_SESSION_STOCK_PRICE_PG_SQL",
            direction="read",
            d1_sql=hh_d1["market:read:d55a05483ca6359a"],
            pg_sql=hh_pg["HALTED_HOLDINGS_SESSION_STOCK_PRICE_PG_SQL"],
        )
    )

    # 1d. hasSessionPriceOrVolumeInMarketDb (canonical_market_daily)
    _add(
        ClosureASqlPair(
            statement_id="halted.session_canonical_price",
            inventory_key="market:read:81e120f398a942e4",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_SESSION_CANONICAL_PRICE_PG_SQL",
            direction="read",
            d1_sql=hh_d1["market:read:81e120f398a942e4"],
            pg_sql=hh_pg["HALTED_HOLDINGS_SESSION_CANONICAL_PRICE_PG_SQL"],
        )
    )

    # 1e. hasMarketSessionCloseWritten (anyOnDate)
    _add(
        ClosureASqlPair(
            statement_id="halted.any_session_close",
            inventory_key="market:read:f78eb7aa20cac4f3",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_ANY_SESSION_CLOSE_PG_SQL",
            direction="read",
            d1_sql=hh_d1["market:read:f78eb7aa20cac4f3"],
            pg_sql=hh_pg["HALTED_HOLDINGS_ANY_SESSION_CLOSE_PG_SQL"],
        )
    )

    # 1f/1g/1h. hasMarketSessionCloseWritten (core.stocks sample). Production sends all three queries in
    # order and moves on only on SQLite `no such column`. `in_current_universe` is not in core.stocks, so on
    # D1 the first query always falls through to the second: its PG version is the second query's.
    _add(
        ClosureASqlPair(
            statement_id="halted.market_close_sample_core_universe",
            inventory_key="core:read:70ce41f39ff8490f",
            domain="core",
            domains=("core",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_MARKET_CLOSE_SAMPLE_CORE_PG_SQL",
            direction="read",
            d1_sql=hh_core_arr[0],
            pg_sql=hh_pg["HALTED_HOLDINGS_MARKET_CLOSE_SAMPLE_CORE_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.market_close_sample_core",
            inventory_key="core:read:70ce41f39ff8490f",
            domain="core",
            domains=("core",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_MARKET_CLOSE_SAMPLE_CORE_PG_SQL",
            direction="read",
            d1_sql=hh_core_arr[1],
            pg_sql=hh_pg["HALTED_HOLDINGS_MARKET_CLOSE_SAMPLE_CORE_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.market_close_sample_core_legacy",
            inventory_key="core:read:70ce41f39ff8490f",
            domain="core",
            domains=("core",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_MARKET_CLOSE_SAMPLE_CORE_LEGACY_MARKET_PG_SQL",
            direction="read",
            d1_sql=hh_core_arr[2],
            pg_sql=hh_pg["HALTED_HOLDINGS_MARKET_CLOSE_SAMPLE_CORE_LEGACY_MARKET_PG_SQL"],
        )
    )

    # 1h. hasMarketSessionCloseWritten (COUNT(*) stock_id IN (...))
    _add(
        ClosureASqlPair(
            statement_id="halted.market_close_count_3ids",
            inventory_key="market:read:1e150705bb22b444",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="buildHaltedHoldingsMarketCloseCountPgSql(3)",
            direction="read",
            d1_sql=_expand_inline_placeholders(hh_file, hh_d1["market:read:1e150705bb22b444"], 3, repo_root),
            pg_sql=_extract_ts_return_template(
                hh_file,
                "buildHaltedHoldingsMarketCloseCountPgSql",
                3,
                repo_root,
            ),
        )
    )

    # 1i. resolveConfirmedHaltedHoldings (prior last close)
    _add(
        ClosureASqlPair(
            statement_id="halted.prior_last_close",
            inventory_key="market:read:79d0464e90c24b59",
            domain="market",
            domains=("market",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_PRIOR_LAST_CLOSE_PG_SQL",
            direction="read",
            d1_sql=hh_d1["market:read:79d0464e90c24b59"],
            pg_sql=hh_pg["HALTED_HOLDINGS_PRIOR_LAST_CLOSE_PG_SQL"],
        )
    )

    # 1j..1n. 5 uncovered `paper` statements in `haltedHoldings.ts` (zero coverage in 957-*)
    _add(
        ClosureASqlPair(
            statement_id="halted.share_conversions_2sym",
            inventory_key="paper:read:1f216b5dbe4671e4",
            domain="paper",
            domains=("paper",),
            file=hh_file,
            pg_symbol="buildHaltedHoldingsShareConversionsPgSql(2)",
            direction="read",
            d1_sql=_expand_inline_placeholders(hh_file, hh_d1["paper:read:1f216b5dbe4671e4"], 2, repo_root),
            pg_sql=_extract_ts_return_template(
                hh_file,
                "buildHaltedHoldingsShareConversionsPgSql",
                2,
                repo_root,
            ),
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.opening_basis",
            inventory_key="paper:read:20c9b91f120a9194",
            domain="paper",
            domains=("paper",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_OPENING_BASIS_PG_SQL",
            direction="read",
            d1_sql=hh_d1["paper:read:20c9b91f120a9194"],
            pg_sql=hh_pg["HALTED_HOLDINGS_OPENING_BASIS_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.corporate_entitlements",
            inventory_key="paper:read:6934dbd411f6996f",
            domain="paper",
            domains=("paper",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_CORPORATE_ENTITLEMENTS_PG_SQL",
            direction="read",
            d1_sql=hh_d1["paper:read:6934dbd411f6996f"],
            pg_sql=hh_pg["HALTED_HOLDINGS_CORPORATE_ENTITLEMENTS_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.suspension_conversions",
            inventory_key="paper:read:b1e744470fe43633",
            domain="paper",
            domains=("paper",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_SUSPENSION_CONVERSIONS_PG_SQL",
            direction="read",
            d1_sql=hh_d1["paper:read:b1e744470fe43633"],
            pg_sql=hh_pg["HALTED_HOLDINGS_SUSPENSION_CONVERSIONS_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="halted.no_order_dedup_lookup",
            inventory_key="paper:read:2f371582e35d11b9",
            domain="paper",
            domains=("paper",),
            file=hh_file,
            pg_symbol="HALTED_HOLDINGS_NO_ORDER_DEDUP_LOOKUP_PG_SQL",
            direction="read",
            d1_sql=hh_d1["paper:read:2f371582e35d11b9"],
            pg_sql=hh_pg["HALTED_HOLDINGS_NO_ORDER_DEDUP_LOOKUP_PG_SQL"],
        )
    )

    # ── 2. worker/src/lib/rotcToListedAudit.ts (3 inventory stmts -> 3 live parity pairs) ──
    rotc_file = "worker/src/lib/rotcToListedAudit.ts"
    rotc_d1 = _extract_d1_by_inventory_key(rotc_file, repo_root)
    rotc_pg = extract_ts_pg_constants(rotc_file, repo_root)

    _add(
        ClosureASqlPair(
            statement_id="rotc_audit.active_symbols",
            inventory_key="core:read:b418a30afe8424c4",
            domain="core",
            domains=("core",),
            file=rotc_file,
            pg_symbol="ROTC_LISTED_AUDIT_ACTIVE_SYMBOLS_PG_SQL",
            direction="read",
            d1_sql=rotc_d1["core:read:b418a30afe8424c4"],
            pg_sql=rotc_pg["ROTC_LISTED_AUDIT_ACTIVE_SYMBOLS_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="rotc_audit.recent_sessions",
            inventory_key="market:read:04fa0e3649fd9e3b",
            domain="market",
            domains=("market",),
            file=rotc_file,
            pg_symbol="ROTC_LISTED_AUDIT_RECENT_SESSIONS_PG_SQL",
            direction="read",
            d1_sql=rotc_d1["market:read:04fa0e3649fd9e3b"],
            pg_sql=rotc_pg["ROTC_LISTED_AUDIT_RECENT_SESSIONS_PG_SQL"],
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="rotc_audit.traded_symbols_2sym",
            inventory_key="market:read:39e54f742870348c",
            domain="market",
            domains=("market",),
            file=rotc_file,
            pg_symbol="buildRotcListedAuditTradedSymbolsPgSql(2)",
            direction="read",
            d1_sql=_expand_inline_placeholders(rotc_file, rotc_d1["market:read:39e54f742870348c"], 2, repo_root),
            pg_sql=_extract_ts_return_template(
                rotc_file,
                "buildRotcListedAuditTradedSymbolsPgSql",
                2,
                repo_root,
            ),
        )
    )

    # ── 3. ml-controller/services/news_sentiment_buckets.py (1 market stmt -> 2 live parity pairs) ──
    nsb_file = "ml-controller/services/news_sentiment_buckets.py"
    nsb_mod = _load_python_module(nsb_file, "_sv_news_sentiment_buckets_catalog", repo_root)
    _add(
        ClosureASqlPair(
            statement_id="news_sentiment.group_all",
            inventory_key="market:read:cfa97634d3a2b854",
            domain="market",
            domains=("market",),
            file=nsb_file,
            pg_symbol="sentiment_group_pg_sql(0)",
            direction="read",
            d1_sql=nsb_mod.sentiment_group_sql(None),
            pg_sql=nsb_mod.sentiment_group_pg_sql(0),
        )
    )
    _add(
        ClosureASqlPair(
            statement_id="news_sentiment.group_scoped_2",
            inventory_key="market:read:cfa97634d3a2b854",
            domain="market",
            domains=("market",),
            file=nsb_file,
            pg_symbol="sentiment_group_pg_sql(2)",
            direction="read",
            d1_sql=nsb_mod.sentiment_group_sql(_payload_builder_stock_placeholders(2, repo_root)),
            pg_sql=nsb_mod.sentiment_group_pg_sql(2),
        )
    )

    # ── 4. worker/src/lib/twNewsIngest.ts (1 market write -> 1 live parity pair) ──
    twn_file = "worker/src/lib/twNewsIngest.ts"
    twn_d1 = _extract_d1_by_inventory_key(twn_file, repo_root)
    twn_pg = extract_ts_pg_constants(twn_file, repo_root)
    _add(
        ClosureASqlPair(
            statement_id="tw_news.insert",
            inventory_key="market:write:2be7a2eb6241bc97",
            domain="market",
            domains=("market",),
            file=twn_file,
            pg_symbol="TW_NEWS_INSERT_PG_SQL",
            direction="write",
            d1_sql=twn_d1["market:write:2be7a2eb6241bc97"],
            pg_sql=twn_pg["TW_NEWS_INSERT_PG_SQL"],
        )
    )

    return pairs


def compute_pair_sha256(pair: ClosureASqlPair) -> dict[str, str]:
    return {
        "d1_sha256": hashlib.sha256(pair.d1_sql.strip().encode("utf-8")).hexdigest(),
        "pg_sha256": hashlib.sha256(pair.pg_sql.strip().encode("utf-8")).hexdigest(),
    }


if __name__ == "__main__":
    loaded = load_all_closure_a_sql_pairs()
    inv_keys = {p.inventory_key for p in loaded.values()}
    print(
        f"Closure Item A catalog: {len(loaded)} parity pairs covering "
        f"{len(inv_keys)} D1 inventory keys + {len(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS)} exempt local-SQLite keys"
    )
    for sid, p in sorted(loaded.items()):
        print(f"  {sid:40s} [{p.domain:6s} {p.direction:5s}] {p.inventory_key} -> {p.pg_symbol}")
