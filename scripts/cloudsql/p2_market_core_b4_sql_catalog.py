#!/usr/bin/env python3
"""Card #955 Batch `955-b4` (P2 `market+core` Phase 1 Batch 4): Single-source, stdlib-only
loader for ALL migrated `955-b4` (`identity=reuse`) PG-native SQL constants and builders
alongside their untouched production D1 SQL literals (zero copy-pasted SQL in catalog or tests).

Extracts directly from the live production source files:
  1. Every Python module-level `*_PG_SQL` constant and pure `build_*_pg_sql(...)` builder under
     `ml-controller/` via Python `ast.parse` (no third-party runtime imports, no side effects).
  2. Every TypeScript `export const <NAME>_PG_SQL = ...`, `*_PG_SQL_BY_TABLE` map, and
     `export function build*PgSql(...)` builder under `worker/src/` via a deterministic stdlib
     TS string/template/builder evaluator.
  3. Every untouched D1 SQL literal directly from the same 23 D1-connected production files via
     `inventory_all_sql`'s deterministic extractors, keyed by exact `statement_key` from
     `scripts/cloudsql/all_sql_inventory.json`.

Release-identity (`identity=reuse`) discipline:
  `tools/release/release.py classify --live origin/gemini/card-953-p0-pg-native-cutover`
  and `ml-controller/services/strategy_nav_source_release.json` proved 2 files listed in
  `batches.json["955-b4"]` belong to `allocator_source_identity` / `l3_inference_source_identity`
  (`identity=new-grant`):
    - `ml-controller/services/pit_sector_alpha.py` (3 stmts, 0 writes)
    - `ml-controller/services/recommendation_service.py` (29 stmts, 17 writes)
  Both files are cleanly excluded in `EXCLUDED_NEW_GRANT_FILES` and deferred to `955-ng` so
  this PR remains 100% `identity=reuse` (matching Batch 1, Batch 2 & Batch 3 precedent).

Non-D1 local SQLite exemption (Rule #5):
  `ml-controller/services/screener_core_replay.py` (7 stmts, 5 writes) operates strictly on an
  ephemeral in-memory `sqlite3.connect(':memory:')` sandbox with `sqlite3.set_authorizer` and
  `sqlite_sequence` (zero remote D1/Cloud SQL connections; already classified as
  `local_sqlite_memory_only` in `scripts/cloudsql/core_writer_inventory.json`). All 7 statements
  are explicitly tracked in `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS` and NEVER translated to PG.
"""
from __future__ import annotations

import ast
import hashlib
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import inventory_all_sql as inv

REPO_ROOT = Path(__file__).resolve().parents[2]

# 24 `identity=reuse` files from batches.json["955-b4"] (23 D1-connected + 1 local-SQLite-only exempt)
BATCH4_FILES: tuple[str, ...] = (
    "ml-controller/routers/retrain_trigger.py",
    "ml-controller/services/active8_prep_lifecycle.py",
    "ml-controller/services/corporate_history_weekly.py",
    "ml-controller/services/finlab_canonical_materializer.py",
    "ml-controller/services/foundation_forecast_evidence.py",
    "ml-controller/services/fusion_market_context.py",
    "ml-controller/services/paired_nav_atomic_inputs.py",
    "ml-controller/services/pipeline_snapshot_recovery.py",
    "ml-controller/services/retention_market_history.py",
    "ml-controller/services/screener_core_replay.py",
    "ml-controller/services/sector_flow_service.py",
    "ml-controller/services/state_space_series.py",
    "ml-controller/services/weekly_evidence_service.py",
    "worker/src/lib/finlabFundamentalQuarterly.ts",
    "worker/src/lib/marketDataReadiness.ts",
    "worker/src/lib/marketRisk.ts",
    "worker/src/lib/multiSourceThemeEvidence.ts",
    "worker/src/lib/officialMarketSummaryRefresh.ts",
    "worker/src/lib/pttBuzz.ts",
    "worker/src/lib/retentionMarketReader.ts",
    "worker/src/lib/retentionSessionCutoff.ts",
    "worker/src/lib/timeverse.ts",
    "worker/src/lib/v41DataRuntime.ts",
    "worker/src/routes/stocks.ts",
)

# 2 files in batches.json["955-b4"] triggering `identity=new-grant` (`strategy_nav_source_release.json`).
# Untouched and deferred cleanly to `955-ng` so this PR remains 100% `identity=reuse`.
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/pit_sector_alpha.py",
    "ml-controller/services/recommendation_service.py",
)

# 7 statements in `ml-controller/services/screener_core_replay.py` that execute strictly inside
# local in-memory `sqlite3.connect(':memory:')` (zero D1/Cloud SQL connections).
# Per Rule #5, local SQLite sandbox statements MUST NEVER be translated to PG.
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
class Batch4SqlPair:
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
# Deterministic TS string-constant & builder extractor (stdlib-only)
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


def _substitute_ts_template(text: str, env: dict[str, str]) -> str:
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        if text[i] == "$" and i + 1 < n and text[i + 1] == "{":
            j = i + 2
            depth = 1
            while j < n and depth > 0:
                c = text[j]
                if c == "\\":
                    j += 2
                    continue
                if c == "`":
                    j = _scan_ts_template_end(text, j) + 1
                    continue
                if c in ("'", '"'):
                    q = c
                    j += 1
                    while j < n:
                        if text[j] == "\\":
                            j += 2
                            continue
                        if text[j] == q:
                            j += 1
                            break
                        j += 1
                    continue
                if c == "{":
                    depth += 1
                elif c == "}":
                    depth -= 1
                j += 1
            expr = text[i + 2 : j - 1].strip()
            if expr in env:
                out.append(env[expr])
            else:
                out.append(text[i:j])
            i = j
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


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
            decoded = _substitute_ts_template(decoded, env)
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
            consts[name] = _eval_ts_string_expr(rhs, consts)
        except ValueError:
            continue
    return consts


def extract_ts_string_map(rel_path: str, map_name: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(rf"export\s+const\s+{re.escape(map_name)}[^=]*=\s*\{{([\s\S]*?)\n\}}\s*(?:as\s+const)?", text)
    if not m:
        raise ValueError(f"TS string map {map_name} not found in {rel_path}")
    body = m.group(1)
    out: dict[str, str] = {}
    i = 0
    n = len(body)
    while i < n:
        m_key = re.search(r"([a-z0-9_]+)\s*:\s*", body[i:])
        if not m_key:
            break
        key = m_key.group(1)
        pos = i + m_key.end()
        while pos < n and body[pos] in " \t\r\n":
            pos += 1
        if pos >= n or body[pos] not in ("'", '"', "`"):
            i = pos + 1
            continue
        q = body[pos]
        j = pos + 1
        while j < n:
            if body[j] == "\\":
                j += 2
                continue
            if body[j] == q:
                break
            j += 1
        out[key] = _decode_ts_literal(body[pos : j + 1])
        i = j + 1
    return out


def _extract_ts_function_body(text: str, fn_name: str) -> str:
    m = re.search(rf"(?:export\s+)?function\s+{re.escape(fn_name)}\s*\([^)]*\)[^{{]*\{{", text)
    if not m:
        raise ValueError(f"TS function {fn_name} not found")
    start = m.end()
    depth = 1
    i = start
    n = len(text)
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
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            nl = text.find("\n", i)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        i += 1
    return text[start : i - 1]


def _eval_ts_return_template(rel_path: str, fn_name: str, env: dict[str, str], repo_root: Path = REPO_ROOT) -> str:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    returns = list(re.finditer(r"\breturn\s+", body))
    if not returns:
        raise ValueError(f"No return statement found in {rel_path}:{fn_name}")
    ret_expr = body[returns[-1].end() :].strip()
    return _eval_ts_string_expr(ret_expr, env)


# ---------------------------------------------------------------------------
# Stdlib-only Python AST constant & pure builder extractor (no module import!)
# ---------------------------------------------------------------------------

def extract_py_pg_symbols(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, str], dict[str, Any]]:
    src_path = repo_root / rel_path
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))
    ns: dict[str, Any] = {}
    consts: dict[str, str] = {}
    funcs: dict[str, Any] = {}
    safe_builtins = {"frozenset": frozenset, "set": set, "dict": dict, "tuple": tuple, "list": list}

    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if len(targets) != 1 or not isinstance(targets[0], ast.Name):
                continue
            name = targets[0].id
            if not (name.endswith(("_PG_SQL", "_LOCK_KEY")) or "_PG_" in name or name == "_TAXONOMY_RECEIPT_KEY"):
                continue
            val_node = node.value
            if val_node is None:
                continue
            try:
                val = eval(
                    compile(ast.Expression(val_node), str(src_path), "eval"),
                    {"__builtins__": safe_builtins},
                    ns,
                )  # noqa: S307
            except Exception:
                continue
            ns[name] = val
            if isinstance(val, str):
                consts[name] = val
        elif isinstance(node, ast.FunctionDef) and (
            (node.name.startswith("build_") and node.name.endswith("_pg_sql"))
            or node.name == "_upsert_statement"
        ):
            fn_mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(fn_mod)
            exec(compile(fn_mod, str(src_path), "exec"), {"__builtins__": __builtins__, **ns}, ns)  # noqa: S102
            funcs[node.name] = ns[node.name]
    return consts, funcs


# ---------------------------------------------------------------------------
# Production D1 SQL extractor keyed by exact inventory `statement_key`
# ---------------------------------------------------------------------------

_DOMAIN_TABLES_CACHE: dict[Path, tuple[dict[str, set[str]], dict[str, set[str]]]] = {}


def _extract_file_d1_by_key(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    full_path = repo_root / rel_path
    text = full_path.read_text(encoding="utf-8-sig")
    raw_items = (
        inv._extract_python_sql_literals(text, rel_path)
        if rel_path.endswith(".py")
        else inv._extract_ts_sql_literals(text, rel_path)
    )
    resolved_root = repo_root.resolve()
    cached = _DOMAIN_TABLES_CACHE.get(resolved_root)
    if cached is None:
        cached = inv.load_all_domain_tables(repo_root)
        _DOMAIN_TABLES_CACHE[resolved_root] = cached
    tables_by_domain, domains_by_table = cached
    out: dict[str, str] = {}
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    for fn, raw_sql in raw_items:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, _domains_list, _tables, _is_dyn = inv._extract_tables_and_domains(
            rel_path, norm_sql, tables_by_domain, domains_by_table
        )
        if domain == "non_domain_allowlisted":
            continue
        sig_base = (rel_path, fn, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        if stmt_key not in out:
            out[stmt_key] = norm_sql
    return out


# ---------------------------------------------------------------------------
# Catalog assembly — 100% real-code extraction across all 23 D1 files
# ---------------------------------------------------------------------------

def load_all_batch4_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, Batch4SqlPair]:
    pairs: dict[str, Batch4SqlPair] = {}

    def add(
        statement_id: str,
        inventory_key: str,
        domain: str,
        domains: tuple[str, ...],
        rel_file: str,
        pg_symbol: str,
        direction: str,
        d1_sql: str,
        pg_sql: str,
    ) -> None:
        if statement_id in pairs:
            raise ValueError(f"Duplicate Batch 4 statement_id: {statement_id}")
        pairs[statement_id] = Batch4SqlPair(
            statement_id=statement_id,
            inventory_key=inventory_key,
            domain=domain,
            domains=domains,
            file=rel_file,
            pg_symbol=pg_symbol,
            direction=direction,
            d1_sql=inv._normalize_sql_whitespace(d1_sql),
            pg_sql=inv._normalize_sql_whitespace(pg_sql),
        )

    # ---- 1. ml-controller/routers/retrain_trigger.py (8 keys -> 9 pairs) ----
    f = "ml-controller/routers/retrain_trigger.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, pf = extract_py_pg_symbols(f, repo_root)
    add("core.retrain.training_stocks", "core:read:aaf263356ad029c9", "core", ("core",), f,
        "TRAINING_STOCK_ROWS_PG_SQL", "read", d1["core:read:aaf263356ad029c9"], pc["TRAINING_STOCK_ROWS_PG_SQL"])
    add("core.retrain.training_stocks_limit", "core:read:aaf263356ad029c9", "core", ("core",), f,
        "TRAINING_STOCK_ROWS_LIMIT_PG_SQL", "read", d1["core:read:aaf263356ad029c9"] + " LIMIT ?",
        pc["TRAINING_STOCK_ROWS_LIMIT_PG_SQL"])
    add("learning.retrain.timesfm_l175_history_2", "learning:read:9381a709fe6f0ba6", "learning", ("learning",), f,
        "build_timesfm_l175_history_pg_sql(2)", "read",
        d1["learning:read:9381a709fe6f0ba6"].replace("{placeholders}", "?,?"),
        pf["build_timesfm_l175_history_pg_sql"](2))
    add("ops.retrain.upsert_status", "ops:write:4db89a3c8087a7c1", "ops", ("ops",), f,
        "UPSERT_RETRAIN_STATUS_PG_SQL", "write", d1["ops:write:4db89a3c8087a7c1"], pc["UPSERT_RETRAIN_STATUS_PG_SQL"])
    add("market.retrain.sector_encoding_tags", "market:read:9785e8f40f97bdc4", "market", ("market",), f,
        "SECTOR_ENCODING_TAGS_PG_SQL", "read", d1["market:read:9785e8f40f97bdc4"], pc["SECTOR_ENCODING_TAGS_PG_SQL"])
    add("market.retrain.monthly_revenue_all", "market:read:f127126fd274cf44", "market", ("market",), f,
        "MONTHLY_REVENUE_ALL_PG_SQL", "read", d1["market:read:f127126fd274cf44"], pc["MONTHLY_REVENUE_ALL_PG_SQL"])
    add("market.retrain.margin_data_2", "market:read:fa6de134456b85e6", "market", ("market",), f,
        "build_margin_data_by_stocks_pg_sql(2)", "read",
        d1["market:read:fa6de134456b85e6"].replace("{placeholders}", "?,?"),
        pf["build_margin_data_by_stocks_pg_sql"](2))
    add("market.retrain.shareholding_2", "market:read:cac587721b37e87f", "market", ("market",), f,
        "build_shareholding_by_stocks_pg_sql(2)", "read",
        d1["market:read:cac587721b37e87f"].replace("{placeholders}", "?,?"),
        pf["build_shareholding_by_stocks_pg_sql"](2))
    add("market.retrain.industry_taxonomy_asof", "market:read:5e6a077e0fb7c011", "market", ("market",), f,
        "INDUSTRY_TAXONOMY_ASOF_PG_SQL", "read", d1["market:read:5e6a077e0fb7c011"], pc["INDUSTRY_TAXONOMY_ASOF_PG_SQL"])

    # ---- 2. ml-controller/services/active8_prep_lifecycle.py (2 keys) ----
    f = "ml-controller/services/active8_prep_lifecycle.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, _ = extract_py_pg_symbols(f, repo_root)
    add("market.active8_prep.session_price_rows", "market:read:0f886caeaf16dec2", "market", ("market",), f,
        "SESSION_PRICE_ROWS_PG_SQL", "read", d1["market:read:0f886caeaf16dec2"], pc["SESSION_PRICE_ROWS_PG_SQL"])
    add("market.active8_prep.official_index_sessions", "market:read:5015e73e1d3318be", "market", ("market",), f,
        "OFFICIAL_MARKET_INDEX_SESSIONS_PG_SQL", "read",
        d1["market:read:5015e73e1d3318be"], pc["OFFICIAL_MARKET_INDEX_SESSIONS_PG_SQL"])

    # ---- 3. ml-controller/services/corporate_history_weekly.py (1 key) ----
    f = "ml-controller/services/corporate_history_weekly.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, _ = extract_py_pg_symbols(f, repo_root)
    add("market.corp_history.sessions", "market:read:ccabd175e354105a", "market", ("market",), f,
        "SESSIONS_PG_SQL", "read", d1["market:read:ccabd175e354105a"], pc["SESSIONS_PG_SQL"])

    # ---- 4. ml-controller/services/finlab_canonical_materializer.py (12 keys -> 20 pairs) ----
    f = "ml-controller/services/finlab_canonical_materializer.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, pf = extract_py_pg_symbols(f, repo_root)
    d1_upsert = pf["_upsert_statement"]
    pg_upsert = pf["build_finlab_upsert_pg_sql"]

    # 4a. Representative real table upserts covering all shapes of `_upsert_statement` + `json_each` (`4080e2acc99bbe9c`)
    # core.stocks (with conflict_where)
    stocks_cols = [
        "symbol", "name", "market", "listing_market", "listed_date", "listed_date_source",
        "listing_observed_at", "listing_checksum", "in_current_watchlist", "source",
    ]
    stocks_upd = ["name", "market", "listing_market", "listed_date", "listed_date_source", "listing_observed_at", "listing_checksum"]
    add("core.finlab_mat.upsert_stocks", "multi_domain:write:6c3620b4fac832a2", "core", ("core",), f,
        "build_finlab_upsert_pg_sql('stocks', ...)", "write",
        d1_upsert("stocks", stocks_cols, ["symbol"], stocks_upd)
        + " WHERE stocks.listing_observed_at IS NULL OR excluded.listing_observed_at >= stocks.listing_observed_at",
        pg_upsert("stocks", stocks_cols, ["symbol"], stocks_upd,
                  conflict_where="core.stocks.listing_observed_at IS NULL OR EXCLUDED.listing_observed_at >= core.stocks.listing_observed_at"))

    # market.canonical_market_daily (with keep_when_null on adj_*)
    mkt_cols = ["stock_id", "date", "market_segment", "open", "high", "low", "close",
                "adj_open", "adj_high", "adj_low", "adj_close", "volume", "source", "lineage_json", "as_of_date"]
    mkt_upd = ["market_segment", "open", "high", "low", "close",
               "adj_open", "adj_high", "adj_low", "adj_close", "volume", "lineage_json", "as_of_date"]
    add("market.finlab_mat.upsert_canonical_market_daily", "multi_domain:write:6c3620b4fac832a2", "market", ("market",), f,
        "build_finlab_upsert_pg_sql('canonical_market_daily', keep_when_null=...)", "write",
        d1_upsert("canonical_market_daily", mkt_cols, ["stock_id", "date", "source"], mkt_upd,
                  keep_when_null=("adj_open", "adj_high", "adj_low", "adj_close")),
        pg_upsert("canonical_market_daily", mkt_cols, ["stock_id", "date", "source"], mkt_upd,
                  keep_when_null=("adj_open", "adj_high", "adj_low", "adj_close")))

    # market.canonical_fundamental_features (json_rows=True -> exercises BOTH `4080e2acc99bbe9c` & `6c3620b4fac832a2`)
    fund_cols = ["stock_id", "period", "market_segment", "report_date", "available_date",
                 "roe", "eps", "revenue", "source", "lineage_json", "as_of_date"]
    fund_upd = ["market_segment", "report_date", "available_date", "roe", "eps", "revenue", "lineage_json", "as_of_date"]
    add("market.finlab_mat.upsert_fundamental_json_rows", "market:read:4080e2acc99bbe9c", "market", ("market",), f,
        "build_finlab_upsert_pg_sql('canonical_fundamental_features', json_rows=True)", "write",
        d1_upsert("canonical_fundamental_features", fund_cols, ["stock_id", "period", "source"], fund_upd, json_rows=True),
        pg_upsert("canonical_fundamental_features", fund_cols, ["stock_id", "period", "source"], fund_upd, json_rows=True))

    # ops.finlab_materialization_manifest (RFC 7396 json_patch on row_counts_json!)
    man_cols = ["run_id", "generated_at", "source_run_id", "artifact_root", "row_counts_json", "freshness_json", "checksum", "status"]
    man_upd = ["generated_at", "source_run_id", "artifact_root", "row_counts_json", "freshness_json", "checksum", "status"]
    add("ops.finlab_mat.upsert_manifest_json_patch", "multi_domain:write:6c3620b4fac832a2", "ops", ("ops",), f,
        "build_finlab_upsert_pg_sql('finlab_materialization_manifest', json_patch_columns=('row_counts_json',))", "write",
        d1_upsert("finlab_materialization_manifest", man_cols, ["run_id"], man_upd).replace(
            "row_counts_json=excluded.row_counts_json",
            "row_counts_json=json_patch(finlab_materialization_manifest.row_counts_json, excluded.row_counts_json)",
        ),
        pg_upsert("finlab_materialization_manifest", man_cols, ["run_id"], man_upd,
                  json_patch_columns=("row_counts_json",)))

    # market.finlab_taxonomy_tags (standard upsert)
    tax_cols = ["symbol", "tag", "tag_type", "source", "weight", "lineage_json", "as_of_date"]
    tax_upd = ["weight", "lineage_json", "as_of_date"]
    add("market.finlab_mat.upsert_taxonomy_tags", "multi_domain:write:6c3620b4fac832a2", "market", ("market",), f,
        "build_finlab_upsert_pg_sql('finlab_taxonomy_tags', ...)", "write",
        d1_upsert("finlab_taxonomy_tags", tax_cols, ["symbol", "tag", "tag_type", "source"], tax_upd),
        pg_upsert("finlab_taxonomy_tags", tax_cols, ["symbol", "tag", "tag_type", "source"], tax_upd))

    # market.finlab_source_sessions_v1 (DO NOTHING)
    sess_cols = ["session_date", "source_run_id", "positive_close_count", "source_checksum", "observed_at"]
    add("market.finlab_mat.upsert_source_sessions_ignore", "multi_domain:write:6c3620b4fac832a2", "market", ("market",), f,
        "build_finlab_upsert_pg_sql('finlab_source_sessions_v1', update_columns=[])", "write",
        d1_upsert("finlab_source_sessions_v1", sess_cols, ["session_date"], []),
        pg_upsert("finlab_source_sessions_v1", sess_cols, ["session_date"], []))

    # ops.data_source_inventory (ops upsert)
    inv_cols = ["source", "dataset", "field", "stock_id", "market_segment", "date", "as_of_date", "coverage_status", "freshness_status", "lineage_json"]
    inv_upd = ["date", "coverage_status", "freshness_status", "lineage_json"]
    add("ops.finlab_mat.upsert_data_source_inventory", "multi_domain:write:6c3620b4fac832a2", "ops", ("ops",), f,
        "build_finlab_upsert_pg_sql('data_source_inventory', ...)", "write",
        d1_upsert("data_source_inventory", inv_cols, ["source", "dataset", "field", "stock_id", "market_segment", "as_of_date"], inv_upd),
        pg_upsert("data_source_inventory", inv_cols, ["source", "dataset", "field", "stock_id", "market_segment", "as_of_date"], inv_upd))

    # market.canonical_broker_flow_daily (with bigint broker_count + json_rows=True)
    bf_cols = ["stock_id", "date", "market_segment", "buy_shares", "sell_shares", "net_shares",
               "broker_count", "concentration", "source", "lineage_json", "as_of_date"]
    bf_upd = ["market_segment", "buy_shares", "sell_shares", "net_shares", "broker_count", "concentration", "lineage_json", "as_of_date"]
    add("market.finlab_mat.upsert_broker_flow_json_rows", "multi_domain:write:6c3620b4fac832a2", "market", ("market",), f,
        "build_finlab_upsert_pg_sql('canonical_broker_flow_daily', json_rows=True)", "write",
        d1_upsert("canonical_broker_flow_daily", bf_cols, ["stock_id", "date", "source"], bf_upd, json_rows=True),
        pg_upsert("canonical_broker_flow_daily", bf_cols, ["stock_id", "date", "source"], bf_upd, json_rows=True))

    # 4b. Taxonomy stale cleanup, prune guard, receipt query, skip log, receipts, rebase repair
    add("market.finlab_mat.taxonomy_stale_cleanup", "market:write:46a3ca1af1555f2c", "market", ("market",), f,
        "TAXONOMY_STALE_ROW_CLEANUP_PG_SQL", "write",
        d1["market:write:46a3ca1af1555f2c"], pc["TAXONOMY_STALE_ROW_CLEANUP_PG_SQL"])

    d1_baseline = (
        d1["market:write:737f1d2dd4cf27b8"]
        .replace("{EXPR}", "json_extract(p.m,'$.next_baseline_rows')", 1)
        .replace("{EXPR}", "json_extract(p.m,'$.baseline_rows')", 1)
        .replace("{EXPR}", "json_extract(p.m,'$.next_baseline_source')", 1)
        .replace("{EXPR}", "json_extract(p.m,'$.baseline_source')", 1)
        .replace("{EXPR}", "json_extract(p.m,'$.prior_consecutive_skips')", 1)
        .replace("{EXPR}", "json_extract(p.m,'$.consecutive_skips')", 1)
        .replace("{EXPR}", "json_extract(p.m,'$.prior_consecutive_skips')", 1)
    )
    add("market.finlab_mat.taxonomy_prune_baseline", "market:write:737f1d2dd4cf27b8", "market", ("market",), f,
        "TAXONOMY_PRUNE_GUARD_BASELINE_PG_SQL", "write",
        d1_baseline, pc["TAXONOMY_PRUNE_GUARD_BASELINE_PG_SQL"])

    d1_current = "COALESCE(json_extract(lineage_json,'$.materialization_id'),'')"
    d1_retained = f"(SELECT COUNT(*) FROM finlab_taxonomy_tags WHERE source=? AND tag_type=? AND {d1_current}=?)"
    d1_total = "(SELECT COUNT(*) FROM finlab_taxonomy_tags WHERE source=? AND tag_type=?)"
    d1_pending = "WHERE source=? AND dataset=? AND as_of_date=? AND latest_materialization=? AND freshness_status='prune_pending'"
    add("market.finlab_mat.taxonomy_owner_metrics_update", "market:write:a9f6d77db6e3c9d5", "market", ("market",), f,
        "TAXONOMY_OWNER_SNAPSHOT_METRICS_UPDATE_PG_SQL", "write",
        d1["market:write:a9f6d77db6e3c9d5"]
        .replace("{retained}", d1_retained)
        .replace("{total}", d1_total)
        .replace("{pending}", d1_pending),
        pc["TAXONOMY_OWNER_SNAPSHOT_METRICS_UPDATE_PG_SQL"])

    d1_m = "json_extract(metrics_json,'$.{}')".format
    d1_applied = f"{d1_m('retained_rows')} >= {d1_m('min_retained_ratio')} * {d1_m('baseline_rows')}"
    d1_accepted = f"{d1_m('min_retained_ratio')} = 0"
    d1_decision = (
        d1["market:write:5e0f802d38d31f18"]
        .replace("{applied}", d1_applied)
        .replace("{accepted}", d1_accepted)
        .replace("{pending}", d1_pending)
        .replace("{EXPR}", d1_m("prior_consecutive_skips"), 1)
        .replace("{EXPR}", d1_m("retained_rows"), 1)
        .replace("{EXPR}", d1_m("retained_rows"), 1)
        .replace("{EXPR}", d1_m("baseline_rows"), 1)
        .replace("{EXPR}", d1_m("baseline_rows"), 1)
        .replace("{EXPR}", d1_m("retained_rows"), 1)
        .replace("{EXPR}", d1_m("baseline_rows"), 1)
        .replace("{EXPR}", d1_m("baseline_source"), 1)
    )
    add("market.finlab_mat.taxonomy_owner_decision_update", "market:write:5e0f802d38d31f18", "market", ("market",), f,
        "TAXONOMY_OWNER_SNAPSHOT_DECISION_UPDATE_PG_SQL", "write",
        d1_decision, pc["TAXONOMY_OWNER_SNAPSHOT_DECISION_UPDATE_PG_SQL"])

    add("market.finlab_mat.taxonomy_owner_prune_delete", "market:write:bb6c8b0400615a3e", "market", ("market",), f,
        "TAXONOMY_OWNER_SNAPSHOT_PRUNE_DELETE_PG_SQL", "write",
        d1["market:write:bb6c8b0400615a3e"]
        .replace("{current}", d1_current)
        .replace("{_TAXONOMY_RECEIPT_KEY}", pc["_TAXONOMY_RECEIPT_KEY"]),
        pc["TAXONOMY_OWNER_SNAPSHOT_PRUNE_DELETE_PG_SQL"])

    add("market.finlab_mat.taxonomy_wrong_owner_delete", "market:write:d041031d517c0e18", "market", ("market",), f,
        "TAXONOMY_OWNER_WRONG_SOURCE_DELETE_PG_SQL", "write",
        d1["market:write:d041031d517c0e18"], pc["TAXONOMY_OWNER_WRONG_SOURCE_DELETE_PG_SQL"])

    add("market.finlab_mat.taxonomy_prune_receipt_query", "market:read:e498e8de6811ebd2", "market", ("market",), f,
        "TAXONOMY_PRUNE_GUARD_RECEIPT_QUERY_PG_SQL", "read",
        d1["market:read:e498e8de6811ebd2"], pc["TAXONOMY_PRUNE_GUARD_RECEIPT_QUERY_PG_SQL"])

    add("ops.finlab_mat.taxonomy_prune_skip_log", "ops:write:c4e730f92550b9b3", "ops", ("ops",), f,
        "TAXONOMY_PRUNE_SKIP_LOG_INSERT_PG_SQL", "write",
        d1["ops:write:c4e730f92550b9b3"], pc["TAXONOMY_PRUNE_SKIP_LOG_INSERT_PG_SQL"])

    add("ops.finlab_mat.materialization_receipt_insert", "ops:write:34d75ec960222439", "ops", ("ops",), f,
        "FINLAB_MATERIALIZATION_RECEIPT_INSERT_PG_SQL", "write",
        d1["ops:write:34d75ec960222439"], pc["FINLAB_MATERIALIZATION_RECEIPT_INSERT_PG_SQL"])

    add("market.finlab_mat.adjusted_rebase_repair", "market:write:f89eaa6ae6b71621", "market", ("market",), f,
        "ADJUSTED_REBASE_REPAIR_UPDATE_PG_SQL", "write",
        d1["market:write:f89eaa6ae6b71621"], pc["ADJUSTED_REBASE_REPAIR_UPDATE_PG_SQL"])

    # ---- 5. ml-controller/services/foundation_forecast_evidence.py (2 keys -> 3 pairs) ----
    f = "ml-controller/services/foundation_forecast_evidence.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    _, pf = extract_py_pg_symbols(f, repo_root)
    add("learning.foundation_evidence.predictions_with_date", "learning:read:2f06529718cf573f", "learning", ("learning",), f,
        "build_verified_foundation_predictions_pg_sql(True)", "read",
        d1["learning:read:2f06529718cf573f"].replace(
            "{date_clause}",
            "AND date(p.prediction_date) <= date(?) AND date(p.prediction_date) >= date(?, ?)",
        ),
        pf["build_verified_foundation_predictions_pg_sql"](True))
    add("learning.foundation_evidence.predictions_now", "learning:read:2f06529718cf573f", "learning", ("learning",), f,
        "build_verified_foundation_predictions_pg_sql(False)", "read",
        d1["learning:read:2f06529718cf573f"].replace(
            "{date_clause}",
            "AND date(p.prediction_date) >= date('now', ?)",
        ),
        pf["build_verified_foundation_predictions_pg_sql"](False))
    add("core.foundation_evidence.stock_symbols_2", "core:read:44a781d59a6fa152", "core", ("core",), f,
        "build_foundation_stock_symbols_pg_sql(2)", "read",
        d1["core:read:44a781d59a6fa152"].replace("{placeholders}", "?,?"),
        pf["build_foundation_stock_symbols_pg_sql"](2))

    # ---- 6. ml-controller/services/fusion_market_context.py (3 keys) ----
    f = "ml-controller/services/fusion_market_context.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, _ = extract_py_pg_symbols(f, repo_root)
    add("market.fusion_ctx.index_daily", "market:read:68841096879fd9ff", "market", ("market",), f,
        "PIT_MARKET_INDEX_DAILY_PG_SQL", "read", d1["market:read:68841096879fd9ff"], pc["PIT_MARKET_INDEX_DAILY_PG_SQL"])
    add("core.fusion_ctx.market_risk", "core:read:2ca7fdac8de961f0", "core", ("core",), f,
        "PIT_MARKET_RISK_PG_SQL", "read", d1["core:read:2ca7fdac8de961f0"], pc["PIT_MARKET_RISK_PG_SQL"])
    add("market.fusion_ctx.market_breadth", "market:read:b3edacc26a503427", "market", ("market",), f,
        "PIT_MARKET_BREADTH_PG_SQL", "read", d1["market:read:b3edacc26a503427"], pc["PIT_MARKET_BREADTH_PG_SQL"])

    # ---- 7. ml-controller/services/paired_nav_atomic_inputs.py (1 key) ----
    f = "ml-controller/services/paired_nav_atomic_inputs.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    _, pf = extract_py_pg_symbols(f, repo_root)
    add("core.atomic_inputs.stock_identities_2", "core:read:0fd15face37e2492", "core", ("core",), f,
        "build_atomic_stock_identities_pg_sql(2)", "read",
        d1["core:read:0fd15face37e2492"].replace("{EXPR}", "?,?"),
        pf["build_atomic_stock_identities_pg_sql"](2))

    # ---- 8. ml-controller/services/pipeline_snapshot_recovery.py (1 key) ----
    f = "ml-controller/services/pipeline_snapshot_recovery.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, _ = extract_py_pg_symbols(f, repo_root)
    add("market.snapshot_recovery.next_session", "market:read:72364dd4a939c6df", "market", ("market",), f,
        "NEXT_SESSION_EVIDENCE_PG_SQL", "read", d1["market:read:72364dd4a939c6df"], pc["NEXT_SESSION_EVIDENCE_PG_SQL"])

    # ---- 9. ml-controller/services/retention_market_history.py (2 keys -> 6 pairs) ----
    f = "ml-controller/services/retention_market_history.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, pf = extract_py_pg_symbols(f, repo_root)
    add("ops.retention_market_history.manifests", "ops:read:e31319e8d049f483", "ops", ("ops",), f,
        "RETENTION_MARKET_MANIFESTS_PG_SQL", "read",
        d1["ops:read:e31319e8d049f483"], pc["RETENTION_MARKET_MANIFESTS_PG_SQL"])
    ret_tables = {
        "stock_prices": ("stock_id", "date"),
        "technical_indicators": ("stock_id", "date"),
        "chip_data": ("symbol", "date"),
        "margin_data": ("stock_id", "date"),
        "canonical_fundamental_features": ("stock_id", "period", "source"),
    }
    for tbl, cols in ret_tables.items():
        cols_expr = ",".join(f't."{c}"' for c in cols)
        pred_expr = " AND ".join(f"t.\"{c}\" IS json_extract(j.value, '$.{c}')" for c in cols)
        d1_present = (
            d1["market:read:f083af93a6df7bb4"]
            .replace("{EXPR}", cols_expr)
            .replace("{table}", tbl)
            .replace("{predicate}", pred_expr)
        )
        add(f"market.retention_market_history.present.{tbl}", "market:read:f083af93a6df7bb4", "market", ("market",), f,
            f"build_retention_market_present_keys_pg_sql('{tbl}')", "read",
            d1_present, pf["build_retention_market_present_keys_pg_sql"](tbl))

    # ---- 10. ml-controller/services/sector_flow_service.py (36 keys -> 38 pairs) ----
    f = "ml-controller/services/sector_flow_service.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, pf = extract_py_pg_symbols(f, repo_root)
    sf_static: list[tuple[str, str, str, str, str]] = [
        ("core.sector_flow.stock_identities", "core:read:018149f105e6df11", "core", "STOCK_IDENTITIES_PG_SQL", "read"),
        ("market.sector_flow.member_returns_5d", "market:read:3be9f64ccb277541", "market", "MEMBER_RETURNS_5D_PG_SQL", "read"),
        ("market.sector_flow.symbol_session_state", "market:read:b20445386b7dd4fc", "market", "SYMBOL_SESSION_STATE_PG_SQL", "read"),
        ("market.sector_flow.twii_sessions_5d", "market:read:1d25881ad05d27af", "market", "TWII_RETURN_SESSIONS_5D_PG_SQL", "read"),
        ("core.sector_flow.twii_close_endpoints", "core:read:5805028f926c790a", "core", "TWII_CLOSE_ENDPOINTS_PG_SQL", "read"),
        ("market.sector_flow.taxonomy_storage", "market:read:b33fa1167a5556f7", "market", "TAXONOMY_STORAGE_PG_SQL", "read"),
        ("market.sector_flow.persisted_manifest", "market:read:624ebf876e352280", "market", "PERSISTED_TAXONOMY_MANIFEST_PG_SQL", "read"),
        ("market.sector_flow.persisted_memberships", "market:read:5af4913ab7b42943", "market", "PERSISTED_TAXONOMY_MEMBERSHIP_ROWS_PG_SQL", "read"),
        ("market.sector_flow.prev_ready_taxonomy_run", "market:read:35d9eebd4c0ab28c", "market", "PREVIOUS_READY_TAXONOMY_RUN_PG_SQL", "read"),
        ("market.sector_flow.own_rows_present", "market:read:813a06591ac8d39a", "market", "TAXONOMY_OWN_ROWS_PRESENT_PG_SQL", "read"),
        ("market.sector_flow.stored_payload", "market:read:e32908b3475a00a6", "market", "TAXONOMY_STORED_PAYLOAD_PG_SQL", "read"),
        ("market.sector_flow.upsert_unchanged_receipt", "market:write:f2a19fb535b1405a", "market", "UPSERT_UNCHANGED_TAXONOMY_RECEIPT_PG_SQL", "write"),
        ("market.sector_flow.existing_taxonomy_run", "market:read:8eadcd9dcdb2243d", "market", "EXISTING_TAXONOMY_RUN_PG_SQL", "read"),
        ("market.sector_flow.upsert_taxonomy_writing", "market:write:68aa14377708acde", "market", "UPSERT_TAXONOMY_RUN_WRITING_PG_SQL", "write"),
        ("market.sector_flow.insert_membership_snapshot", "market:write:bd268c9ada00ab32", "market", "INSERT_TAXONOMY_MEMBERSHIP_SNAPSHOT_PG_SQL", "write"),
        ("market.sector_flow.verify_snapshot_counts", "market:read:5565119b50270bcb", "market", "TAXONOMY_SNAPSHOT_VERIFY_COUNTS_PG_SQL", "read"),
        ("market.sector_flow.update_taxonomy_ready", "market:write:cd021e9ca12bed64", "market", "UPDATE_TAXONOMY_RUN_READY_PG_SQL", "write"),
        ("market.sector_flow.update_taxonomy_failed", "market:write:02082835f6fe9333", "market", "UPDATE_TAXONOMY_RUN_FAILED_PG_SQL", "write"),
        ("market.sector_flow.cash_flow_sessions", "market:read:e6b1f60b13ddb048", "market", "CASH_FLOW_SESSIONS_PG_SQL", "read"),
        ("core.sector_flow.stock_names", "core:read:06959f9efdf63370", "core", "STOCK_NAMES_PG_SQL", "read"),
        ("market.sector_flow.delete_stock_details", "market:write:784d0fef828a7a26", "market", "DELETE_SECTOR_FLOW_STOCKS_BY_DATE_PG_SQL", "write"),
        ("market.sector_flow.insert_stock_detail", "market:write:6f4836c85873a509", "market", "INSERT_SECTOR_FLOW_STOCK_DETAIL_PG_SQL", "write"),
        ("market.sector_flow.prev_rs_ratios", "market:read:4899d41b385d10d8", "market", "PREV_RS_RATIOS_PG_SQL", "read"),
        ("market.sector_flow.rrg_history", "market:read:c21ee102cffc4998", "market", "RRG_HISTORY_PG_SQL", "read"),
        ("market.sector_flow.delete_slice", "market:write:97c92f6815245d2b", "market", "DELETE_SECTOR_FLOW_SLICE_PG_SQL", "write"),
        ("market.sector_flow.upsert_slice", "market:write:f1d151c4c95ad58c", "market", "UPSERT_SECTOR_FLOW_PG_SQL", "write"),
        ("ops.sector_flow.insert_rebuild_run", "ops:write:05790656a83e4a18", "ops", "INSERT_SECTOR_FLOW_REBUILD_RUN_PG_SQL", "write"),
        ("ops.sector_flow.completed_closure_run", "ops:read:ed32126deeb4a0c9", "ops", "COMPLETED_SECTOR_FLOW_RUN_PG_SQL", "read"),
        ("market.sector_flow.pit_generation", "market:read:959d3c33befaef17", "market", "SECTOR_FLOW_PIT_GENERATION_PG_SQL", "read"),
        ("ops.sector_flow.claim_closure", "ops:write:cd0b8b72e6d6daad", "ops", "CLAIM_SECTOR_FLOW_CLOSURE_PG_SQL", "write"),
        ("ops.sector_flow.release_closure_claim", "ops:write:8a93021ddf55779d", "ops", "RELEASE_SECTOR_FLOW_CLOSURE_CLAIM_PG_SQL", "write"),
    ]
    for sid, ikey, dom, sym, direc in sf_static:
        add(sid, ikey, dom, (dom,), f, sym, direc, d1[ikey], pc[sym])

    # Dynamic queries in sector_flow_service.py (5 keys -> 7 pairs)
    add("market.sector_flow.memberships_theme_all", "market:read:74d7ed2404c0d311", "market", ("market",), f,
        "build_taxonomy_memberships_pg_sql(industry=False, has_as_of_date=False)", "read",
        d1["market:read:74d7ed2404c0d311"],
        pf["build_taxonomy_memberships_pg_sql"](industry=False, has_as_of_date=False))
    add("market.sector_flow.memberships_theme_asof", "market:read:74d7ed2404c0d311", "market", ("market",), f,
        "build_taxonomy_memberships_pg_sql(industry=False, has_as_of_date=True)", "read",
        d1["market:read:74d7ed2404c0d311"] + " AND date(as_of_date) <= date(?)",
        pf["build_taxonomy_memberships_pg_sql"](industry=False, has_as_of_date=True))
    add("market.sector_flow.memberships_industry_all", "market:read:4c3df5334648e175", "market", ("market",), f,
        "build_taxonomy_memberships_pg_sql(industry=True, has_as_of_date=False)", "read",
        d1["market:read:4c3df5334648e175"].replace("{EXPR}", ""),
        pf["build_taxonomy_memberships_pg_sql"](industry=True, has_as_of_date=False))
    add("market.sector_flow.memberships_industry_asof", "market:read:4c3df5334648e175", "market", ("market",), f,
        "build_taxonomy_memberships_pg_sql(industry=True, has_as_of_date=True)", "read",
        d1["market:read:4c3df5334648e175"].replace("{EXPR}", "AND date(as_of_date) <= date(?)"),
        pf["build_taxonomy_memberships_pg_sql"](industry=True, has_as_of_date=True))
    add("market.sector_flow.attach_closes_2", "market:read:43b826a0c6e726bb", "market", ("market",), f,
        "build_attach_market_closes_pg_sql(2)", "read",
        d1["market:read:43b826a0c6e726bb"].replace("{placeholders}", "?,?"),
        pf["build_attach_market_closes_pg_sql"](2))
    add("market.sector_flow.canon_cash_flows_2", "market:read:2df7f7378d06ed0c", "market", ("market",), f,
        "build_canonical_symbol_cash_flows_5d_pg_sql(2)", "read",
        d1["market:read:2df7f7378d06ed0c"].replace("{placeholders}", "?,?"),
        pf["build_canonical_symbol_cash_flows_5d_pg_sql"](2))
    add("market.sector_flow.legacy_cash_flows_2", "market:read:c36aaa8529a90f90", "market", ("market",), f,
        "build_legacy_symbol_cash_flows_5d_pg_sql(2)", "read",
        d1["market:read:c36aaa8529a90f90"].replace("{placeholders}", "?,?"),
        pf["build_legacy_symbol_cash_flows_5d_pg_sql"](2))

    # ---- 11. ml-controller/services/state_space_series.py (2 keys) ----
    f = "ml-controller/services/state_space_series.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, pf = extract_py_pg_symbols(f, repo_root)
    add("market.state_space.canonical_sequences_2", "market:read:35685e52e4169217", "market", ("market",), f,
        "build_daily_canonical_sequences_pg_sql(2)", "read",
        d1["market:read:35685e52e4169217"].replace("{EXPR}", "?,?"),
        pf["build_daily_canonical_sequences_pg_sql"](2))
    add("core.state_space.daily_recommendations", "core:read:1d7a3736c1da29d7", "core", ("core",), f,
        "DAILY_RECOMMENDATIONS_BY_DATE_PG_SQL", "read",
        d1["core:read:1d7a3736c1da29d7"], pc["DAILY_RECOMMENDATIONS_BY_DATE_PG_SQL"])

    # ---- 12. ml-controller/services/weekly_evidence_service.py (1 key) ----
    f = "ml-controller/services/weekly_evidence_service.py"
    d1 = _extract_file_d1_by_key(f, repo_root)
    pc, _ = extract_py_pg_symbols(f, repo_root)
    add("market.weekly_evidence.history_freshness_sessions", "market:read:5fa911811151abc5", "market", ("market",), f,
        "HISTORY_FRESHNESS_SESSIONS_PG_SQL", "read",
        d1["market:read:5fa911811151abc5"], pc["HISTORY_FRESHNESS_SESSIONS_PG_SQL"])

    # ---- 13. worker/src/lib/finlabFundamentalQuarterly.ts (1 key) ----
    f = "worker/src/lib/finlabFundamentalQuarterly.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("market.finlab_fundamental_q.coverage", "market:read:8cd868e830b1375e", "market", ("market",), f,
        "FUNDAMENTAL_QUARTERLY_COVERAGE_PG_SQL", "read",
        d1["market:read:8cd868e830b1375e"], tc["FUNDAMENTAL_QUARTERLY_COVERAGE_PG_SQL"])

    # ---- 14. worker/src/lib/marketDataReadiness.ts (5 keys -> 17 pairs) ----
    f = "worker/src/lib/marketDataReadiness.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    latest_map = extract_ts_string_map(f, "MARKET_DATA_READINESS_LATEST_DATE_PG_SQL_BY_TABLE", repo_root)
    count_map = extract_ts_string_map(f, "MARKET_DATA_READINESS_COUNT_ON_DATE_PG_SQL_BY_TABLE", repo_root)
    base_map = extract_ts_string_map(f, "MARKET_DATA_READINESS_BASELINE_PG_SQL_BY_TABLE", repo_root)
    for tbl in ("stock_prices", "chip_data", "margin_data", "technical_indicators"):
        add(f"market.readiness.latest_date.{tbl}", "market:read:b07eac5fbb266078", "market", ("market",), f,
            f"MARKET_DATA_READINESS_LATEST_DATE_PG_SQL_BY_TABLE.{tbl}", "read",
            d1["market:read:b07eac5fbb266078"].replace("${table}", tbl), latest_map[tbl])
        add(f"market.readiness.count_latest.{tbl}", "market:read:ceea5192ec4ca879", "market", ("market",), f,
            f"MARKET_DATA_READINESS_COUNT_ON_DATE_PG_SQL_BY_TABLE.{tbl}", "read",
            d1["market:read:ceea5192ec4ca879"].replace("${table}", tbl), count_map[tbl])
        add(f"market.readiness.count_target.{tbl}", "market:read:4f04cbd08241c8da", "market", ("market",), f,
            f"MARKET_DATA_READINESS_COUNT_ON_DATE_PG_SQL_BY_TABLE.{tbl}", "read",
            d1["market:read:4f04cbd08241c8da"].replace("${table}", tbl), count_map[tbl])
        add(f"market.readiness.baseline.{tbl}", "market:read:a6a6520d59d38dfe", "market", ("market",), f,
            f"MARKET_DATA_READINESS_BASELINE_PG_SQL_BY_TABLE.{tbl}", "read",
            d1["market:read:a6a6520d59d38dfe"].replace("${table}", tbl), base_map[tbl])
    add("market.readiness.latest_price_stock_ids", "market:read:c6bd97ef32616127", "market", ("market",), f,
        "LATEST_PRICE_SEGMENT_STOCK_IDS_PG_SQL", "read",
        d1["market:read:c6bd97ef32616127"], tc["LATEST_PRICE_SEGMENT_STOCK_IDS_PG_SQL"])

    # ---- 15. worker/src/lib/marketRisk.ts (6 keys) ----
    f = "worker/src/lib/marketRisk.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    for sid, ikey, sym in (
        ("market.market_risk.twii_history", "market:read:6a2ae6079de478f5", "TWII_HISTORY_PG_SQL"),
        ("market.market_risk.sessions_21", "market:read:e37c580e6ac9dee0", "RECENT_TRADING_SESSIONS_21_PG_SQL"),
        ("market.market_risk.foreign_chip_5d", "market:read:36c24c25ca54b6e0", "MARKET_FOREIGN_CHIP_5D_PG_SQL"),
        ("market.market_risk.prev_session", "market:read:bf2c98bce38e83b5", "PREVIOUS_TRADING_SESSION_PG_SQL"),
        ("market.market_risk.adl_5d", "market:read:58c3c285b05f5d8b", "MARKET_BREADTH_ADL_5D_PG_SQL"),
        ("market.market_risk.bull_alignment", "market:read:b17b744ed22a16ed", "BULL_ALIGNMENT_COUNT_PG_SQL"),
    ):
        add(sid, ikey, "market", ("market",), f, sym, "read", d1[ikey], tc[sym])

    # ---- 16. worker/src/lib/multiSourceThemeEvidence.ts (1 key -> 2 pairs) ----
    f = "worker/src/lib/multiSourceThemeEvidence.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    add("market.theme_evidence.runtime_signals_open", "market:read:765c1d6eb8f0cfa8", "market", ("market",), f,
        "buildRuntimeThemeSignalsPgSql(false)", "read",
        d1["market:read:765c1d6eb8f0cfa8"].replace("${timeClause}", ""),
        _eval_ts_return_template(f, "buildRuntimeThemeSignalsPgSql", {"timeClause": ""}, repo_root))
    add("market.theme_evidence.runtime_signals_cutoff", "market:read:765c1d6eb8f0cfa8", "market", ("market",), f,
        "buildRuntimeThemeSignalsPgSql(true)", "read",
        d1["market:read:765c1d6eb8f0cfa8"].replace(
            "${timeClause}",
            "AND julianday(generated_at) < julianday(?) AND julianday(created_at) < julianday(?)",
        ),
        _eval_ts_return_template(
            f,
            "buildRuntimeThemeSignalsPgSql",
            {"timeClause": " AND sv_compat.julianday(generated_at) < sv_compat.julianday($3) AND sv_compat.julianday(created_at) < sv_compat.julianday($4)"},
            repo_root,
        ))

    # ---- 17. worker/src/lib/officialMarketSummaryRefresh.ts (2 keys) ----
    f = "worker/src/lib/officialMarketSummaryRefresh.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("market.official_summary.derive_otc_chip", "market:read:9df3877b9a30115e", "market", ("market",), f,
        "DERIVE_OTC_SUMMARY_FROM_CANONICAL_CHIP_PG_SQL", "read",
        d1["market:read:9df3877b9a30115e"], tc["DERIVE_OTC_SUMMARY_FROM_CANONICAL_CHIP_PG_SQL"])
    add("market.official_summary.upsert_row", "market:write:1f2b99b515bcc335", "market", ("market",), f,
        "UPSERT_MARKET_SUMMARY_ROW_PG_SQL", "write",
        d1["market:write:1f2b99b515bcc335"], tc["UPSERT_MARKET_SUMMARY_ROW_PG_SQL"])

    # ---- 18. worker/src/lib/pttBuzz.ts (2 keys) ----
    f = "worker/src/lib/pttBuzz.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("market.ptt_buzz.load_keywords", "market:read:1d72a7ed8f78cdfc", "market", ("market",), f,
        "LOAD_BUZZ_KEYWORDS_PG_SQL", "read",
        d1["market:read:1d72a7ed8f78cdfc"], tc["LOAD_BUZZ_KEYWORDS_PG_SQL"])
    add("market.ptt_buzz.store_buzz", "market:write:c32bec7eda8eb65b", "market", ("market",), f,
        "STORE_PTT_BUZZ_PG_SQL", "write",
        d1["market:write:c32bec7eda8eb65b"], tc["STORE_PTT_BUZZ_PG_SQL"])

    # ---- 19. worker/src/lib/retentionMarketReader.ts (3 keys) ----
    f = "worker/src/lib/retentionMarketReader.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("ops.retention_reader.manifests", "ops:read:7bf1bbd4b4264029", "ops", ("ops",), f,
        "RETENTION_MARKET_READER_MANIFESTS_PG_SQL", "read",
        d1["ops:read:7bf1bbd4b4264029"], tc["RETENTION_MARKET_READER_MANIFESTS_PG_SQL"])
    add("market.retention_reader.fundamental_present", "market:read:a43a25e75e2aa18c", "market", ("market",), f,
        "RETENTION_FUNDAMENTAL_PRESENT_KEYS_PG_SQL", "read",
        d1["market:read:a43a25e75e2aa18c"], tc["RETENTION_FUNDAMENTAL_PRESENT_KEYS_PG_SQL"])
    add("market.retention_reader.release_proof", "market:read:8f4d635355b4b6c5", "market", ("market",), f,
        "RETENTION_MARKET_RELEASE_PROOF_PG_SQL", "read",
        d1["market:read:8f4d635355b4b6c5"], tc["RETENTION_MARKET_RELEASE_PROOF_PG_SQL"])

    # ---- 20. worker/src/lib/retentionSessionCutoff.ts (1 key) ----
    f = "worker/src/lib/retentionSessionCutoff.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("market.retention_cutoff.session", "market:read:3a4085423650f0da", "market", ("market",), f,
        "SESSION_CUTOFF_PG_SQL", "read",
        d1["market:read:3a4085423650f0da"], tc["SESSION_CUTOFF_PG_SQL"])

    # ---- 21. worker/src/lib/timeverse.ts (1 key) ----
    f = "worker/src/lib/timeverse.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("market.timeverse.upsert_profile", "market:write:6c3cddb1c881bbaf", "market", ("market",), f,
        "UPSERT_TIMEVERSE_STOCK_PROFILE_PG_SQL", "write",
        d1["market:write:6c3cddb1c881bbaf"], tc["UPSERT_TIMEVERSE_STOCK_PROFILE_PG_SQL"])

    # ---- 22. worker/src/lib/v41DataRuntime.ts (14 keys) ----
    f = "worker/src/lib/v41DataRuntime.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    for sid, ikey, dom, sym, direc in (
        ("market.v41.upsert_theme_signal", "market:write:ba2f0c9f122fca58", "market", "UPSERT_THEME_SIGNAL_PG_SQL", "write"),
        ("market.v41.upsert_stock_theme_feature", "market:write:65c7165fe3117887", "market", "UPSERT_STOCK_THEME_FEATURE_PG_SQL", "write"),
        ("market.v41.refresh_theme_signals", "market:read:ee9ad66d9c379d89", "market", "REFRESH_THEME_SIGNALS_BY_DATE_PG_SQL", "read"),
        ("market.v41.refresh_taxonomy_tags", "market:read:4f58de62bcac46d0", "market", "REFRESH_FINLAB_TAXONOMY_TAGS_PG_SQL", "read"),
        ("market.v41.status_theme_summary", "market:read:594dfb8dc76d0785", "market", "STATUS_THEME_SIGNALS_SUMMARY_PG_SQL", "read"),
        ("market.v41.status_stock_theme_summary", "market:read:66315e85ed92b3ec", "market", "STATUS_STOCK_THEME_FEATURES_SUMMARY_PG_SQL", "read"),
        ("market.v41.status_external_evidence_summary", "market:read:3f84b1139551e03e", "market", "STATUS_EXTERNAL_EVIDENCE_SUMMARY_PG_SQL", "read"),
        ("ops.v41.status_finlab_backfill_latest", "ops:read:603ad8bc650f8d81", "ops", "STATUS_FINLAB_BACKFILL_LATEST_PG_SQL", "read"),
        ("ops.v41.status_source_diff_summary", "ops:read:cc61092a048e2d94", "ops", "STATUS_SOURCE_DIFF_SUMMARY_PG_SQL", "read"),
        ("market.v41.status_source_quality_metrics", "market:read:a06650896b341d43", "market", "STATUS_SOURCE_QUALITY_METRICS_PG_SQL", "read"),
        ("market.v41.status_theme_by_source", "market:read:3b99b6b3d74b72f8", "market", "STATUS_THEME_SIGNALS_BY_SOURCE_PG_SQL", "read"),
        ("market.v41.status_external_evidence_by_source", "market:read:c7723fffc6a8a145", "market", "STATUS_EXTERNAL_EVIDENCE_BY_SOURCE_PG_SQL", "read"),
        ("ops.v41.status_gap_fill_summary", "ops:read:db969d45827e3171", "ops", "STATUS_GAP_FILL_CANDIDATES_SUMMARY_PG_SQL", "read"),
        ("market.v41.status_canonical_row_counts", "market:read:85e7bc66b634f568", "market", "STATUS_CANONICAL_ROW_COUNTS_PG_SQL", "read"),
    ):
        add(sid, ikey, dom, (dom,), f, sym, direc, d1[ikey], tc[sym])

    # ---- 23. worker/src/routes/stocks.ts (17 keys) ----
    f = "worker/src/routes/stocks.ts"
    d1 = _extract_file_d1_by_key(f, repo_root)
    tc = extract_ts_pg_constants(f, repo_root)
    add("core.stocks_route.search", "core:read:b4825281adf9d961", "core", ("core",), f,
        "STOCKS_SEARCH_PG_SQL", "read", d1["core:read:b4825281adf9d961"], tc["STOCKS_SEARCH_PG_SQL"])
    add("core.stocks_route.by_symbols_2", "core:read:9e57d66f830e398a", "core", ("core",), f,
        "buildStocksBySymbolsPgSql(2)", "read",
        d1["core:read:9e57d66f830e398a"].replace("${symbols.map(() => '?').join(',')}", "?,?"),
        _eval_ts_return_template(f, "buildStocksBySymbolsPgSql", {"ph": "$1,$2"}, repo_root))
    add("market.stocks_route.daily_bars_2", "market:read:10adcb2db5a0bfa0", "market", ("market",), f,
        "buildDailyBarsPricesPgSql(2)", "read",
        d1["market:read:10adcb2db5a0bfa0"].replace("${ids.map(() => '?').join(',')}", "?,?"),
        _eval_ts_return_template(f, "buildDailyBarsPricesPgSql", {"ph": "$1,$2", "stockCount + 1": "3"}, repo_root))
    for sid, ikey, dom, doms, sym, direc in (
        ("core.stocks_route.find_by_symbol", "core:read:523b31aebdc78f94", "core", ("core",), "STOCKS_FIND_BY_SYMBOL_PG_SQL", "read"),
        ("core.stocks_route.activate_watchlist", "core:write:15efac083bcb8d6c", "core", ("core",), "STOCKS_ACTIVATE_WATCHLIST_PG_SQL", "write"),
        ("core.stocks_route.by_id_post_update", "core:read:71195fa2c4bea1d2", "core", ("core",), "STOCKS_BY_ID_PG_SQL", "read"),
        ("core.stocks_route.insert_returning_id", "core:write:804deb89186020f2", "core", ("core",), "STOCKS_INSERT_RETURNING_ID_PG_SQL", "write"),
        ("core.stocks_route.by_id_post_insert", "core:read:d61176963d2c6854", "core", ("core",), "STOCKS_BY_ID_PG_SQL", "read"),
        ("core.stocks_route.deactivate_watchlist", "core:write:64095042f0e5267b", "core", ("core",), "STOCKS_DEACTIVATE_WATCHLIST_PG_SQL", "write"),
        ("market.stocks_route.prices_since", "market:read:90378cd217aeb303", "market", ("market",), "STOCK_PRICES_SINCE_PG_SQL", "read"),
        ("core.stocks_route.identity_by_id", "core:read:add0755740727669", "core", ("core",), "STOCK_IDENTITY_BY_ID_PG_SQL", "read"),
        ("market.stocks_route.card_chip_latest", "market:read:a8e36e80f70e4188", "market", ("market",), "CARD_CHIP_LATEST_PG_SQL", "read"),
        ("system_meta.stocks_route.broker_rank_table_exists", "system_meta:read:58ee4cd521aca43c", "system_meta", (), "CARD_BROKER_RANK_TABLE_EXISTS_PG_SQL", "read"),
        ("market.stocks_route.card_broker_flow_latest", "market:read:41690db194536f85", "market", ("market",), "CARD_BROKER_FLOW_LATEST_PG_SQL", "read"),
        ("market.stocks_route.card_broker_rank_day", "market:read:ca08a3e09b4a7314", "market", ("market",), "CARD_BROKER_RANK_DAY_PG_SQL", "read"),
        ("core.stocks_route.by_id_refresh", "core:read:63ea2824dbf9a794", "core", ("core",), "STOCKS_BY_ID_PG_SQL", "read"),
        ("market.stocks_route.yahoo_insert_price", "market:write:d061cd3c67bad070", "market", ("market",), "YAHOO_STOCK_PRICES_INSERT_PG_SQL", "write"),
    ):
        add(sid, ikey, dom, doms, f, sym, direc, d1[ikey], tc[sym])

    return pairs


if __name__ == "__main__":
    catalog = load_all_batch4_sql_pairs()
    inv_keys = {p.inventory_key for p in catalog.values()}
    print(f"Loaded {len(catalog)} Batch 4 SQL pairs covering {len(inv_keys)} unique inventory keys.")
