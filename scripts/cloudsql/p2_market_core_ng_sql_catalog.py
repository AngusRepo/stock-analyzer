#!/usr/bin/env python3
"""Card #955 Batch `955-ng` (P2 `market+core` Phase 1 `new-grant` Batch): Single-source,
stdlib-only loader for ALL migrated `955-ng` PG-native SQL constants and builders alongside
their untouched production D1 SQL literals (zero copy-pasted SQL in catalog or tests).

Scope (29 files total = 25 manifest files in `batches.json["955-ng"]` + 4 `new-grant` files
cleanly deferred from `955-b3` PR #936 and `955-b4` PR #945):
  - 28 D1-connected production files (19 TS under `worker/src/lib/` + 9 Python under
    `ml-controller/services/`) -> 167 inventory statements (expanded across dynamic branches).
  - 1 local-SQLite-only exempt file (`ml-controller/services/native_paper_state.py`, 10 stmts)
    + 1 local-SQLite-only statement in `ml-controller/services/native_paper_bootstrap.py`
    (`multi_domain:write:823e3d5ac3cea14c`) -> 11 explicitly tracked `exempt_non_d1_local_sqlite`
    statements (total 167 + 11 = 178 / 178 inventory statements, missing=0, extra=0, overlap=0).

Extracts directly from the live production source files (works identically WITH and WITHOUT
`worker/node_modules`):
  1. Every Python module-level `*_PG_SQL` constant and pure `build_*_pg_sql(...)` builder under
     `ml-controller/services/` via Python `ast.parse` (stdlib-only, no third-party imports).
  2. Every TypeScript `export const <NAME>_PG_SQL = ...`, `*_PG_SQL_BY_TABLE` map, and
     `export function build*PgSql(...)` builder under `worker/src/lib/` via deterministic stdlib
     TS expression/template evaluation.
  3. Every untouched D1 SQL literal directly from the same 28 D1-connected production files via
     `inventory_all_sql`'s deterministic extractors, keyed by exact `statement_key` from
     `scripts/cloudsql/all_sql_inventory.json`.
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

# All 29 files in Batch `955-ng` (25 manifest + 4 deferred from 955-b3 / 955-b4)
BATCH_NG_FILES: tuple[str, ...] = (
    # 25 manifest files from batches.json["955-ng"]
    "worker/src/lib/dataQualityMonitor.ts",
    "worker/src/lib/tradingRestrictions.ts",
    "ml-controller/services/native_paper_state.py",
    "worker/src/lib/paperMarketData.ts",
    "worker/src/lib/twseApi.ts",
    "worker/src/lib/marketRegimeState.ts",
    "worker/src/lib/s12RuntimeBars.ts",
    "ml-controller/services/native_paper_bootstrap.py",
    "worker/src/lib/marketRegimeFactorPacket.ts",
    "worker/src/lib/paperMarketDomainData.ts",
    "worker/src/lib/stockIdentityMarketBridge.ts",
    "worker/src/lib/marketRiskRuntime.ts",
    "worker/src/lib/newsAnalyst.ts",
    "worker/src/lib/paperPortfolioRisk.ts",
    "worker/src/lib/momentumZone.ts",
    "worker/src/lib/ohlcvTradePlanLevels.ts",
    "worker/src/lib/paperTwiiMark.ts",
    "worker/src/lib/positionRiskDistribution.ts",
    "worker/src/lib/news.ts",
    "worker/src/lib/newsEvidence.ts",
    "worker/src/lib/usLeading.ts",
    "ml-controller/services/forward_net_return.py",
    "ml-controller/services/l4_risk_history.py",
    "ml-controller/services/screener_seed_domain_shadow.py",
    "ml-controller/services/sector_flow_pit_history.py",
    # 4 new-grant files deferred from 955-b3 (PR #936) & 955-b4 (PR #945)
    "ml-controller/services/pipeline_persona_context.py",
    "ml-controller/services/r33_serving_inputs.py",
    "ml-controller/services/pit_sector_alpha.py",
    "ml-controller/services/recommendation_service.py",
    "ml-controller/services/hmm_v4_inputs.py",
)

EXEMPT_LOCAL_SQLITE_ONLY_FILES: tuple[str, ...] = (
    "ml-controller/services/native_paper_state.py",
)

# 11 statements executing strictly against ephemeral local in-memory `sqlite3.connect(':memory:')`
# sandboxes (`PrivatePaperStore` in `native_paper_state.py` + local snapshot hydration in
# `native_paper_bootstrap.py`). Per Rule #5, local SQLite sandbox SQL is NEVER translated to PG.
EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS: dict[str, dict[str, str]] = {
    "core:read:21a8991331afe8cc": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Reads local in-memory PrivatePaperStore sqlite3.connect(':memory:') stocks table (zero D1/PG).",
    },
    "core:read:5d8f7f109f6a25a3": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Reads local in-memory PrivatePaperStore sqlite3.connect(':memory:') stocks.symbol (zero D1/PG).",
    },
    "core:read:f97441f450624f68": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Reads local in-memory PrivatePaperStore sqlite3.connect(':memory:') daily_recommendations (zero D1/PG).",
    },
    "core:write:13f96ef079cfa7f8": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Updates local in-memory PrivatePaperStore sqlite3.connect(':memory:') stocks row (zero D1/PG).",
    },
    "core:write:40a6206e1bf56499": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Inserts into local in-memory PrivatePaperStore sqlite3.connect(':memory:') daily_recommendations (zero D1/PG).",
    },
    "core:write:7b782ffdbbe57685": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Inserts into local in-memory PrivatePaperStore sqlite3.connect(':memory:') stocks (zero D1/PG).",
    },
    "core:write:c7a04186339eb9fe": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Deletes from local in-memory PrivatePaperStore sqlite3.connect(':memory:') daily_recommendations (zero D1/PG).",
    },
    "paper:write:748c593fa45f760c": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Inserts into local in-memory PrivatePaperStore sqlite3.connect(':memory:') l4_portfolio_head_v1 (zero D1/PG).",
    },
    "system_meta:read:4f51f40bdfe7b236": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "PRAGMA table_info(stocks) on local in-memory PrivatePaperStore sqlite3.connect(':memory:') (zero D1/PG).",
    },
    "system_meta:read:93573bb5e8de617f": {
        "file": "ml-controller/services/native_paper_state.py",
        "function": "prepare_native_state",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "PRAGMA table_info(daily_recommendations) on local in-memory PrivatePaperStore sqlite3.connect(':memory:') (zero D1/PG).",
    },
    "multi_domain:write:823e3d5ac3cea14c": {
        "file": "ml-controller/services/native_paper_bootstrap.py",
        "function": "capture_native_bootstrap",
        "status": "exempt_non_d1_local_sqlite",
        "reason": "Hydrates ephemeral local sqlite3.connect(':memory:') snapshot dump (zero Cloud SQL/D1 writes).",
    },
}


@dataclass(frozen=True)
class BatchNgSqlPair:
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
    if s.endswith(".trim()"):
        s = s[:-7].strip()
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
    return "".join(parts).strip()


_TS_SCALAR_CONST_RE = re.compile(
    r"^(?:export\s+)?const\s+([A-Z][A-Z0-9_]*)\s*(?::[^=]+)?=\s*(.+?)(?=\n\n|\n//|\n/\*\*|\n(?:export\s+)?(?:const|function|type|interface|import|async)\b|\Z)",
    re.MULTILINE | re.DOTALL,
)


def extract_ts_pg_constants(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    env: dict[str, str] = {}
    consts: dict[str, str] = {}
    for m in _TS_SCALAR_CONST_RE.finditer(text):
        name = m.group(1)
        rhs = m.group(2).strip().rstrip(";").strip()
        if re.fullmatch(r"\d+", rhs):
            env[name] = rhs
            continue
        if not (rhs.startswith(("`", "'", '"')) or name.endswith(("_PG_SQL", "_PG_CTE", "_SQL", "_CTE"))):
            continue
        try:
            val = _eval_ts_string_expr(rhs, env)
        except ValueError:
            continue
        env[name] = val
        if name.endswith(("_PG_SQL", "_PG_CTE", "_SQL", "_CTE")):
            consts[name] = val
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


def _ts_file_env(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Module-level string/number constants of a production TS file (exported or not)."""
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    env: dict[str, Any] = dict(extract_ts_pg_constants(rel_path, repo_root))
    for m in _TS_SCALAR_CONST_RE.finditer(text):
        name = m.group(1)
        rhs = m.group(2).strip().rstrip(";").strip()
        if name in env:
            continue
        if re.fullmatch(r"\d+", rhs):
            env[name] = rhs
        elif rhs.startswith(("`", "'", '"')):
            try:
                env[name] = _eval_ts_string_expr(rhs, env)
            except ValueError:
                pass
    return env


_TS_INT_EXPR_RE = re.compile(r"[\dA-Za-z_+*\- ]+")
_TS_ARRAY_FROM_RE = re.compile(
    r"Array\.from\(\{\s*length:\s*(\w+)\s*\},\s*\(\s*(?:_,\s*i)?\s*\)\s*=>\s*(`[^`]*`|'[^']*')\s*\)\.join\(('[^']*')\)"
)


def _eval_ts_int(expr: str, env: dict[str, Any]) -> int:
    if not _TS_INT_EXPR_RE.fullmatch(expr):
        raise ValueError(f"Unsupported TS integer expr: {expr!r}")
    return int(eval(expr, {"__builtins__": {}}, {k: v for k, v in env.items() if isinstance(v, int)}))  # noqa: S307


def _fill_ts_template(text: str, env: dict[str, Any]) -> str:
    """Fill `${...}`; anything that is not a known string or integer expression raises."""

    def one(m: re.Match[str]) -> str:
        expr = m.group(1).strip()
        return env[expr] if isinstance(env.get(expr), str) else str(_eval_ts_int(expr, env))

    return re.sub(r"\$\{([^{}]*)\}", one, text)


def _eval_ts_value(expr: str, env: dict[str, Any]) -> Any:
    """Evaluate the few expression shapes the production SQL builders use."""
    s = expr.strip()
    m = re.match(r"(\w+)(?:\s*===\s*'([^']*)')?\s*\?\s*(`[^`]*`|'[^']*')\s*:\s*(.+)\Z", s, re.DOTALL)
    if m:
        left = env[m.group(1)]
        hit = left == m.group(2) if m.group(2) is not None else bool(left)
        return _eval_ts_value(m.group(3) if hit else m.group(4), env)
    if s[:1] in ("`", "'"):
        return _fill_ts_template(_decode_ts_literal(s), env) if s[0] == "`" else _decode_ts_literal(s)
    m = _TS_ARRAY_FROM_RE.fullmatch(s)
    if m:
        cell = m.group(2)
        return _decode_ts_literal(m.group(3)).join(
            _eval_ts_value(cell, {**env, "i": i}) for i in range(_eval_ts_int(m.group(1), env))
        )
    m = re.fullmatch(r"Math\.floor\((\w+)\)", s)
    return _eval_ts_int(m.group(1) if m else s, env)


def eval_ts_function_locals(
    rel_path: str, fn_name: str, args: dict[str, Any], names: tuple[str, ...] | None = None, repo_root: Path = REPO_ROOT
) -> dict[str, Any]:
    """Compute the `const` locals of a production TS function from its own source for the given arguments."""
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    env: dict[str, Any] = {**_ts_file_env(rel_path, repo_root), **args}
    body = _extract_ts_function_body(text, fn_name)
    found: set[str] = set()
    for m in re.finditer(r"^\s*const (\w+)\s*=\s*(.+?)(?=\n\s*(?:const|return|if|let|try|for)\b)", body, re.MULTILINE | re.DOTALL):
        if names is not None and m.group(1) not in names:
            continue
        env[m.group(1)] = _eval_ts_value(m.group(2), env)
        found.add(m.group(1))
    if names is not None and found != set(names):
        raise ValueError(f"{rel_path}:{fn_name} locals missing: {sorted(set(names) - found)}")
    return env


def _run_ts_builder(rel_path: str, fn_name: str, args: dict[str, Any], repo_root: Path = REPO_ROOT) -> str:
    """Run a production `build*PgSql` / `*Sql` builder: its locals and its template both come from the source."""
    env = eval_ts_function_locals(rel_path, fn_name, args, repo_root=repo_root)
    body = _extract_ts_function_body((repo_root / rel_path).read_text(encoding="utf-8-sig"), fn_name)
    returns = list(re.finditer(r"\breturn\s+(`)", body))
    if len(returns) != 1:
        raise ValueError(f"{rel_path}:{fn_name} must have exactly one template return")
    start = returns[0].start(1)
    return _fill_ts_template(_decode_ts_literal(body[start : _scan_ts_template_end(body, start) + 1]), env).strip()


# ---------------------------------------------------------------------------
# Stdlib-only Python AST constant & pure builder extractor (no module import!)
# ---------------------------------------------------------------------------

def _extract_predictions_schema_cols(repo_root: Path) -> dict[str, str]:
    schema_path = repo_root / "ml-controller/services/_predictions_schema.py"
    tree = ast.parse(schema_path.read_text(encoding="utf-8-sig"), filename=str(schema_path))
    cols: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name.startswith("COL_") and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                cols[name] = node.value.value
    return cols


def extract_py_pg_symbols(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, str], dict[str, Any]]:
    src_path = repo_root / rel_path
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))
    ns: dict[str, Any] = {"re": re}
    if rel_path == "ml-controller/services/recommendation_service.py":
        ns.update(_extract_predictions_schema_cols(repo_root))
    consts: dict[str, str] = {}
    funcs: dict[str, Any] = {}
    safe_builtins = {
        "frozenset": frozenset,
        "set": set,
        "dict": dict,
        "tuple": tuple,
        "list": list,
        "int": int,
        "str": str,
        "range": range,
        "any": any,
        "ValueError": ValueError,
    }

    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if len(targets) != 1 or not isinstance(targets[0], ast.Name):
                continue
            name = targets[0].id
            if not (
                name.endswith(("_PG_SQL", "_LOCK_KEY"))
                or "_PG_" in name
                or name in ("IDENTIFIER", "_NATIVE_BOOTSTRAP_ALLOWED_DOMAINS")
            ):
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
            or node.name == "inspect_native_bootstrap_pg_catalog"
        ):
            fn_mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(fn_mod)
            exec(compile(fn_mod, str(src_path), "exec"), {"__builtins__": __builtins__, **ns}, ns)  # noqa: S102
            funcs[node.name] = ns[node.name]
    return consts, funcs


# ---------------------------------------------------------------------------
# Production D1 SQL extractor keyed by exact inventory `statement_key`
# ---------------------------------------------------------------------------

_DOMAIN_TABLES_CACHE: dict[Path, tuple[dict[str, set[str]], dict[str, list[str]]]] = {}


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
# Catalog assembly — 100% real-code extraction across all 28 D1-connected files
# ---------------------------------------------------------------------------

def load_all_batch_ng_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, BatchNgSqlPair]:
    pairs: dict[str, BatchNgSqlPair] = {}
    pred_cols = _extract_predictions_schema_cols(repo_root)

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
            raise ValueError(f"Duplicate Batch 955-ng statement_id: {statement_id}")
        pairs[statement_id] = BatchNgSqlPair(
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

    def add_static_ts(
        rel_file: str,
        entries: list[tuple[str, str, str, tuple[str, ...], str, str]],
    ) -> tuple[dict[str, str], dict[str, str]]:
        d1_map = _extract_file_d1_by_key(rel_file, repo_root)
        pg_consts = extract_ts_pg_constants(rel_file, repo_root)
        for sid, inv_key, dom, doms, pg_sym, direction in entries:
            add(sid, inv_key, dom, doms, rel_file, pg_sym, direction, d1_map[inv_key], pg_consts[pg_sym])
        return d1_map, pg_consts

    def add_static_py(
        rel_file: str,
        entries: list[tuple[str, str, str, tuple[str, ...], str, str]],
    ) -> tuple[dict[str, str], dict[str, str], dict[str, Any]]:
        d1_map = _extract_file_d1_by_key(rel_file, repo_root)
        pg_consts, pg_fns = extract_py_pg_symbols(rel_file, repo_root)
        for sid, inv_key, dom, doms, pg_sym, direction in entries:
            add(sid, inv_key, dom, doms, rel_file, pg_sym, direction, d1_map[inv_key], pg_consts[pg_sym])
        return d1_map, pg_consts, pg_fns

    # 1. worker/src/lib/news.ts (1)
    add_static_ts("worker/src/lib/news.ts", [
        ("market.news.insert_crawled", "market:write:94d13be9d24b238a", "market", ("market",), "INSERT_CRAWLED_NEWS_PG_SQL", "write"),
    ])

    # 2. worker/src/lib/newsEvidence.ts (1)
    add_static_ts("worker/src/lib/newsEvidence.ts", [
        ("market.news_evidence.select", "market:read:74beab345729275f", "market", ("market",), "NEWS_EVIDENCE_PG_SQL", "read"),
    ])

    # 3. worker/src/lib/usLeading.ts (1)
    add_static_ts("worker/src/lib/usLeading.ts", [
        ("market.us_leading.upsert", "market:write:94626c0e4c2ea9d4", "market", ("market",), "UPSERT_US_MARKET_SIGNALS_PG_SQL", "write"),
    ])

    # 4. worker/src/lib/paperTwiiMark.ts (2)
    add_static_ts("worker/src/lib/paperTwiiMark.ts", [
        ("core.paper_twii_mark.market_risk", "core:read:909c985a634fd41e", "core", ("core",), "RESOLVE_SESSION_TWII_MARKET_RISK_PG_SQL", "read"),
        ("market.paper_twii_mark.canonical_index", "market:read:ed688a1860d0b431", "market", ("market",), "CANONICAL_TWII_SESSION_PG_SQL", "read"),
    ])

    # 5. worker/src/lib/ohlcvTradePlanLevels.ts (2)
    rel = "worker/src/lib/ohlcvTradePlanLevels.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    add(
        "market.ohlcv_trade_plan.prices_2",
        "market:read:a2f8add68e2e99cc",
        "market",
        ("market",),
        rel,
        "buildBatchLoadOhlcvTradePlanLevelsPgSql(2)",
        "read",
        d1["market:read:a2f8add68e2e99cc"].replace("${placeholders}", "?,?"),
        _run_ts_builder(rel, "buildBatchLoadOhlcvTradePlanLevelsPgSql", {"stockIdCount": 2}, repo_root),
    )
    add(
        "core.ohlcv_trade_plan.stocks_2",
        "core:read:b63171ae2a5c64de",
        "core",
        ("core",),
        rel,
        "buildBatchLoadOhlcvTradePlanStocksPgSql(2)",
        "read",
        d1["core:read:b63171ae2a5c64de"].replace("${placeholders}", "?,?"),
        _run_ts_builder(rel, "buildBatchLoadOhlcvTradePlanStocksPgSql", {"symbolCount": 2}, repo_root),
    )

    # 6. worker/src/lib/positionRiskDistribution.ts (2 inventory keys -> 4 pairs across 3 bounds + multi-domain)
    rel = "worker/src/lib/positionRiskDistribution.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    for bound in ("before", "on_or_before", "none"):
        d1_env = eval_ts_function_locals(rel, "canonicalCorrelationPriceSql", {"bound": bound}, ("dateClause",), repo_root)
        add(
            f"market.position_risk.canonical_corr_{bound}",
            "market:read:49e1985cdcd24a73",
            "market",
            ("market",),
            rel,
            f"buildCanonicalCorrelationPricePgSql('{bound}')",
            "read",
            d1["market:read:49e1985cdcd24a73"]
            .replace("${CANONICAL_CORRELATION_PRICE_SOURCE}", d1_env["CANONICAL_CORRELATION_PRICE_SOURCE"])
            .replace("${dateClause}", d1_env["dateClause"]),
            _run_ts_builder(rel, "buildCanonicalCorrelationPricePgSql", {"bound": bound}, repo_root),
        )
    add(
        "multi_domain.position_risk.load_prices_2",
        "multi_domain:read:98d14e04ab3b08c0",
        "multi_domain",
        ("core", "market"),
        rel,
        "buildLoadPositionPriceRowsPgSql(2)",
        "read",
        d1["multi_domain:read:98d14e04ab3b08c0"].replace("${placeholders}", "?,?"),
        _run_ts_builder(rel, "buildLoadPositionPriceRowsPgSql", {"symbolCount": 2}, repo_root),
    )

    # 7. worker/src/lib/momentumZone.ts (3)
    rel = "worker/src/lib/momentumZone.ts"
    d1, pgc = add_static_ts(rel, [
        ("market.momentum_zone.read_current", "market:read:97c25fc9a7e71a0d", "market", ("market",), "READ_CURRENT_ZONE_PG_SQL", "read"),
        ("market.momentum_zone.write_snapshot", "market:write:3014dece37513d58", "market", ("market",), "WRITE_MOMENTUM_SNAPSHOT_PG_SQL", "write"),
    ])
    add(
        "market.momentum_zone.load_oversold_history",
        "market:read:57f487cd1ad811ca",
        "market",
        ("market",),
        rel,
        "LOAD_OVERSOLD_HISTORY_PG_SQL",
        "read",
        d1["market:read:57f487cd1ad811ca"].replace("${HISTORY_MONTHS}", _ts_file_env(rel, repo_root)["HISTORY_MONTHS"]),
        pgc["LOAD_OVERSOLD_HISTORY_PG_SQL"],
    )

    # 8. worker/src/lib/paperPortfolioRisk.ts (3)
    rel = "worker/src/lib/paperPortfolioRisk.ts"
    d1, pgc = add_static_ts(rel, [
        ("core.paper_portfolio_risk.sectors", "core:read:e71b6deb2db4bb92", "core", ("core",), "PORTFOLIO_SECTOR_PG_SQL", "read"),
        ("paper.paper_portfolio_risk.latest_nav", "paper:read:3e1cdc6193963325", "paper", ("paper",), "LATEST_NAV_SNAPSHOT_PG_SQL", "read"),
    ])
    add(
        "market.paper_portfolio_risk.prices",
        "market:read:20cb45001cb5f739",
        "market",
        ("market",),
        rel,
        "PORTFOLIO_PRICE_PG_SQL",
        "read",
        d1["market:read:20cb45001cb5f739"].replace("${PRICE_SOURCE}", _ts_file_env(rel, repo_root)["PRICE_SOURCE"]),
        pgc["PORTFOLIO_PRICE_PG_SQL"],
    )

    # 9. worker/src/lib/newsAnalyst.ts (3)
    add_static_ts("worker/src/lib/newsAnalyst.ts", [
        ("core.news_analyst.market_risk", "core:read:4c098e19c5bc70b7", "core", ("core",), "GATHER_CONTEXT_MARKET_RISK_PG_SQL", "read"),
        ("market.news_analyst.market_breadth", "market:read:a13d3ecd43c32df5", "market", ("market",), "GATHER_CONTEXT_MARKET_BREADTH_PG_SQL", "read"),
        ("market.news_analyst.concept_buzz", "market:read:2acba90784907575", "market", ("market",), "GATHER_CONTEXT_CONCEPT_BUZZ_PG_SQL", "read"),
    ])

    # 10. worker/src/lib/marketRiskRuntime.ts (3)
    add_static_ts("worker/src/lib/marketRiskRuntime.ts", [
        ("core.market_risk_runtime.latest_two", "core:read:e2bdf87cf300aa06", "core", ("core",), "RESOLVE_MARKET_RISK_LATEST_TWO_PG_SQL", "read"),
        ("market.market_risk_runtime.latest_breadth", "market:read:052dd62cc085f369", "market", ("market",), "RESOLVE_MARKET_BREADTH_LATEST_PG_SQL", "read"),
        ("core.market_risk_runtime.quality_by_date", "core:read:2567b195c711bf6e", "core", ("core",), "RESOLVE_MARKET_RISK_QUALITY_PG_SQL", "read"),
    ])

    # 11. worker/src/lib/stockIdentityMarketBridge.ts (4 inventory keys -> 6 pairs across 3 bounds)
    rel = "worker/src/lib/stockIdentityMarketBridge.ts"
    d1, _ = add_static_ts(rel, [
        ("core.stock_bridge.active_identities", "core:read:e6799cd12f08e7ec", "core", ("core",), "LOAD_ACTIVE_CORE_STOCK_IDENTITIES_PG_SQL", "read"),
    ])
    add(
        "core.stock_bridge.by_symbols_2",
        "core:read:c97433c670e9cea7",
        "core",
        ("core",),
        rel,
        "buildLoadCoreStockIdentitiesBySymbolsPgSql(2)",
        "read",
        d1["core:read:c97433c670e9cea7"].replace("${marks}", "?,?"),
        _run_ts_builder(rel, "buildLoadCoreStockIdentitiesBySymbolsPgSql", {"symbolCount": 2}, repo_root),
    )
    add(
        "core.stock_bridge.by_ids_2",
        "core:read:99476952a69adc1e",
        "core",
        ("core",),
        rel,
        "buildLoadCoreStockIdentitiesByIdsPgSql(2)",
        "read",
        d1["core:read:99476952a69adc1e"].replace("${marks}", "?,?"),
        _run_ts_builder(rel, "buildLoadCoreStockIdentitiesByIdsPgSql", {"idCount": 2}, repo_root),
    )
    for bound in ("before", "on_or_before", "none"):
        d1_env = eval_ts_function_locals(rel, "marketPriceHistorySql", {"bound": bound}, ("dateClause",), repo_root)
        add(
            f"market.stock_bridge.price_history_{bound}",
            "market:read:5f410395a5e4be21",
            "market",
            ("market",),
            rel,
            f"buildMarketPriceHistoryPgSql('{bound}')",
            "read",
            d1["market:read:5f410395a5e4be21"].replace("${dateClause}", d1_env["dateClause"]),
            _run_ts_builder(rel, "buildMarketPriceHistoryPgSql", {"bound": bound}, repo_root),
        )

    # 12. worker/src/lib/paperMarketDomainData.ts (4)
    rel = "worker/src/lib/paperMarketDomainData.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    add(
        "core.paper_domain_data.identities_2",
        "core:read:ed9a066b117ce71b",
        "core",
        ("core",),
        rel,
        "buildPaperMarketDomainIdentitiesPgSql(2)",
        "read",
        d1["core:read:ed9a066b117ce71b"].replace("${marks}", "?,?"),
        _run_ts_builder(rel, "buildPaperMarketDomainIdentitiesPgSql", {"symbolCount": 2}, repo_root),
    )
    add(
        "market.paper_domain_data.latest_prices_2",
        "market:read:dd2fba2e71e88bc4",
        "market",
        ("market",),
        rel,
        "buildBatchGetLatestPricesFromDomainsPgSql(2)",
        "read",
        d1["market:read:dd2fba2e71e88bc4"].replace("${marks}", "?,?"),
        _run_ts_builder(rel, "buildBatchGetLatestPricesFromDomainsPgSql", {"stockIdCount": 2}, repo_root),
    )
    add(
        "market.paper_domain_data.atr_2",
        "market:read:a04f93b35d959f02",
        "market",
        ("market",),
        rel,
        "buildBatchGetAtrFromDomainsPgSql(2)",
        "read",
        d1["market:read:a04f93b35d959f02"].replace("${marks}", "?,?"),
        _run_ts_builder(rel, "buildBatchGetAtrFromDomainsPgSql", {"stockIdCount": 2}, repo_root),
    )
    add(
        "market.paper_domain_data.closing_marks_2",
        "market:read:18fb3e30de507d67",
        "market",
        ("market",),
        rel,
        "buildBatchGetClosingMarksByDomainPgSql(2)",
        "read",
        d1["market:read:18fb3e30de507d67"].replace("${ids.map(() => '?').join(',')}", "?,?"),
        _run_ts_builder(rel, "buildBatchGetClosingMarksByDomainPgSql", {"stockIdCount": 2}, repo_root),
    )

    # 13. worker/src/lib/marketRegimeFactorPacket.ts (5)
    add_static_ts("worker/src/lib/marketRegimeFactorPacket.ts", [
        ("market.regime_factor_packet.inst_net_5d", "market:read:cbbe87392b806b73", "market", ("market",), "CANONICAL_INSTITUTIONAL_NET_5D_PG_SQL", "read"),
        ("market.regime_factor_packet.leverage_stress", "market:read:08977eef3e4d098b", "market", ("market",), "CANONICAL_LEVERAGE_STRESS_PG_SQL", "read"),
        ("market.regime_factor_packet.load_by_date", "market:read:55ae211fd5171ee3", "market", ("market",), "LOAD_MARKET_REGIME_FACTOR_PACKET_BY_DATE_PG_SQL", "read"),
        ("market.regime_factor_packet.load_latest", "market:read:f67e722a64f472f8", "market", ("market",), "LOAD_MARKET_REGIME_FACTOR_PACKET_LATEST_PG_SQL", "read"),
        ("market.regime_factor_packet.upsert", "market:write:4e70b4faf16b1ac6", "market", ("market",), "UPSERT_MARKET_REGIME_FACTOR_PACKET_PG_SQL", "write"),
    ])

    # 14. worker/src/lib/s12RuntimeBars.ts (6)
    add_static_ts("worker/src/lib/s12RuntimeBars.ts", [
        ("market.s12_bars.load_canonical_minute", "market:read:600ffa1b985e9414", "market", ("market",), "LOAD_CANONICAL_INTRADAY_MINUTE_BARS_PG_SQL", "read"),
        ("market.s12_bars.append_canonical_minute", "market:write:efccd96a521c0e9a", "market", ("market",), "APPEND_CANONICAL_INTRADAY_MINUTE_BAR_PG_SQL", "write"),
        ("ops.s12_bars.load_cached_research", "ops:read:c8b5a211aac4d7cd", "ops", ("ops",), "LOAD_CACHED_S12_RESEARCH_BARS_PG_SQL", "read"),
        ("market.s12_bars.prev_trading_day_canonical", "market:read:7239cb93b1d7cedb", "market", ("market",), "LOAD_PREVIOUS_TRADING_DAY_CANONICAL_PG_SQL", "read"),
        ("market.s12_bars.prev_trading_day_raw_ref", "market:read:310a2646e3feaf5c", "market", ("market",), "LOAD_PREVIOUS_TRADING_DAY_RAW_REFERENCE_PG_SQL", "read"),
        ("paper.s12_bars.intraday_rolling", "paper:read:c9e77bc697849a1b", "paper", ("paper",), "LOAD_INTRADAY_TECHNICAL_ROLLING_BARS_PG_SQL", "read"),
    ])

    # 15. worker/src/lib/marketRegimeState.ts (6 inventory keys -> 7 pairs across exact/on_or_before)
    rel = "worker/src/lib/marketRegimeState.ts"
    d1, _ = add_static_ts(rel, [
        ("market.regime_state.trading_sessions_before", "market:read:7eee33d8191dbd12", "market", ("market",), "READ_HMM_TRADING_SESSIONS_BEFORE_PG_SQL", "read"),
        ("market.regime_state.insert_history", "market:write:4b113140b6fea57f", "market", ("market",), "INSERT_MARKET_REGIME_STATE_HISTORY_PG_SQL", "write"),
        ("market.regime_state.insert_revision", "market:write:386230d724ed14d5", "market", ("market",), "INSERT_MARKET_REGIME_STATE_REVISION_PG_SQL", "write"),
        ("market.regime_state.readback_revision", "market:read:a98c1d354dfc7726", "market", ("market",), "READBACK_MARKET_REGIME_STATE_REVISION_PG_SQL", "read"),
    ])
    for suffix in ("exact", "on_or_before"):
        d1_env = eval_ts_function_locals(
            rel, "readRegimeObservation", {"latestBefore": suffix == "on_or_before"}, ("comparison",), repo_root
        )
        add(
            f"market.regime_state.read_observation_{suffix}",
            "market:read:baa601fe032e5541",
            "market",
            ("market",),
            rel,
            f"buildReadRegimeObservationPgSql({suffix == 'on_or_before'})",
            "read",
            d1["market:read:baa601fe032e5541"].replace("${comparison}", d1_env["comparison"]),
            _run_ts_builder(rel, "buildReadRegimeObservationPgSql", {"latestBefore": suffix == "on_or_before"}, repo_root),
        )
    add(
        "market.regime_state.read_families_window_2",
        "market:read:2d4a9d249a21ad2f",
        "market",
        ("market",),
        rel,
        "buildReadHmmRegimeFamiliesWindowPgSql(2)",
        "read",
        d1["market:read:2d4a9d249a21ad2f"].replace("${placeholders}", "?,?"),
        _run_ts_builder(rel, "buildReadHmmRegimeFamiliesWindowPgSql", {"windowSize": 2}, repo_root),
    )

    # 16. worker/src/lib/twseApi.ts (6)
    add_static_ts("worker/src/lib/twseApi.ts", [
        ("market.twse_api.upsert_chip_data", "market:write:8cb319d5fc9ae870", "market", ("market",), "UPSERT_BULK_CHIP_DATA_PG_SQL", "write"),
        ("market.twse_api.upsert_canonical_chip", "market:write:6ae0f871ee2203b3", "market", ("market",), "UPSERT_CANONICAL_CHIP_MARGIN_FALLBACK_PG_SQL", "write"),
        ("core.twse_api.load_stocks_margin", "core:read:8e03a9bf2df957ae", "core", ("core",), "LOAD_ALL_STOCKS_ID_SYMBOL_MARGIN_PG_SQL", "read"),
        ("market.twse_api.upsert_margin_data", "market:write:c675efadef862609", "market", ("market",), "UPSERT_BULK_MARGIN_DATA_PG_SQL", "write"),
        ("core.twse_api.load_stocks_price", "core:read:edfc97f19a0de915", "core", ("core",), "LOAD_ALL_STOCKS_ID_SYMBOL_PRICE_PG_SQL", "read"),
        ("market.twse_api.upsert_stock_prices", "market:write:013e050255d6a7d3", "market", ("market",), "UPSERT_BULK_STOCK_PRICES_PG_SQL", "write"),
    ])

    # 17. worker/src/lib/paperMarketData.ts (8)
    rel = "worker/src/lib/paperMarketData.ts"
    d1, _ = add_static_ts(rel, [
        ("core.paper_market_data.prev_trading_day", "core:read:31691c07e3ce3d42", "core", ("core",), "GET_PREV_TRADING_DAY_PG_SQL", "read"),
        ("paper.paper_market_data.log_regime_event", "paper:write:aec20c73506bd5ce", "paper", ("paper",), "LOG_REGIME_SHADOW_INSERT_PG_SQL", "write"),
        ("paper.paper_market_data.last_sell_order", "paper:read:a41d29c01d13cf62", "paper", ("paper",), "RECORD_SELL_SETTLEMENT_LAST_ORDER_FOR_SHARE_PG_SQL", "read"),
        ("paper.paper_market_data.insert_sell_settlement", "paper:write:4fbcb3c61bc51463", "paper", ("paper",), "RECORD_SELL_SETTLEMENT_INSERT_PG_SQL", "write"),
        ("multi_domain.paper_market_data.latest_price", "multi_domain:read:3dc055993116a71e", "multi_domain", ("core", "market"), "GET_LATEST_PRICE_PG_SQL", "read"),
        ("core.paper_market_data.stock_name", "core:read:0a9c189978687e12", "core", ("core",), "GET_STOCK_NAME_PG_SQL", "read"),
    ])
    add(
        "multi_domain.paper_market_data.batch_latest_prices_2",
        "multi_domain:read:78b254d845332d36",
        "multi_domain",
        ("core", "market"),
        rel,
        "buildBatchGetLatestPricesPgSql(2)",
        "read",
        d1["multi_domain:read:78b254d845332d36"].replace("${placeholders}", "?,?"),
        _run_ts_builder(rel, "buildBatchGetLatestPricesPgSql", {"symbolCount": 2}, repo_root),
    )
    add(
        "multi_domain.paper_market_data.batch_atr_2",
        "multi_domain:read:d954c3460326628b",
        "multi_domain",
        ("core", "market"),
        rel,
        "buildBatchGetAtrPgSql(2)",
        "read",
        d1["multi_domain:read:d954c3460326628b"].replace("${placeholders}", "?,?"),
        _run_ts_builder(rel, "buildBatchGetAtrPgSql", {"symbolCount": 2}, repo_root),
    )

    # 18. worker/src/lib/tradingRestrictions.ts (17 inventory keys -> 22 pairs across modes/markets)
    rel = "worker/src/lib/tradingRestrictions.ts"
    d1, pgc = add_static_ts(rel, [
        ("market.trading_restrictions.historical_canonical_set", "market:read:2e0ebd504428c330", "market", ("market",), "HISTORICAL_CANONICAL_RESTRICTION_SET_PG_SQL", "read"),
        ("market.trading_restrictions.historical_canonical_detail", "market:read:d8c6190366f0bfc9", "market", ("market",), "HISTORICAL_CANONICAL_RESTRICTION_DETAIL_PG_SQL", "read"),
        ("market.trading_restrictions.existing_attention_snapshot", "market:read:4cb4805fe3879a4c", "market", ("market",), "EXISTING_ATTENTION_SNAPSHOT_PG_SQL", "read"),
        ("market.trading_restrictions.reconcile_close_attention", "market:write:e24fe5aec3dd4713", "market", ("market",), "RECONCILE_CLOSE_ATTENTION_PG_SQL", "write"),
        ("market.trading_restrictions.reconcile_close_period", "market:write:1e80b1548af9ddd5", "market", ("market",), "RECONCILE_CLOSE_PERIOD_PG_SQL", "write"),
        ("market.trading_restrictions.reconcile_upsert", "market:write:93f8cf86f3d33736", "market", ("market",), "RECONCILE_UPSERT_CANONICAL_RESTRICTION_PG_SQL", "write"),
        ("market.trading_restrictions.reconcile_closure_halt", "market:write:4eed731e0c78d330", "market", ("market",), "RECONCILE_CLOSURE_OPEN_HALT_PG_SQL", "write"),
        ("market.trading_restrictions.reconcile_close_untracked", "market:write:cb6f9d2ee3b449fd", "market", ("market",), "RECONCILE_CLOSE_UNTRACKED_HALT_PG_SQL", "write"),
        ("market.trading_restrictions.open_official_halts", "market:read:f1ecc2d3d0a13625", "market", ("market",), "OPEN_OFFICIAL_HALTS_PG_SQL", "read"),
        ("market.trading_restrictions.consecutive_attention_by_source", "market:read:bb39b3d414c494f2", "market", ("market",), "CONSECUTIVE_ATTENTION_BY_SOURCE_PG_SQL", "read"),
        ("paper.trading_restrictions.held_paper_positions", "paper:read:c51ebe8363dbddee", "paper", ("paper",), "HELD_PAPER_POSITIONS_PG_SQL", "read"),
    ])
    # Live canonical CTE -> both SET and DETAIL queries (same inventory key b3ad5e0c157f0afb)
    tr_env = _ts_file_env(rel, repo_root)
    if inv._normalize_sql_whitespace(tr_env["LIVE_CANONICAL_RESTRICTION_ROWS_CTE"]) != d1["market:read:b3ad5e0c157f0afb"]:
        raise ValueError("LIVE_CANONICAL_RESTRICTION_ROWS_CTE differs from inventory key market:read:b3ad5e0c157f0afb")
    add(
        "market.trading_restrictions.live_canonical_set",
        "market:read:b3ad5e0c157f0afb",
        "market",
        ("market",),
        rel,
        "LIVE_CANONICAL_RESTRICTION_SET_PG_SQL",
        "read",
        tr_env["LIVE_CANONICAL_RESTRICTION_SET_SQL"],
        pgc["LIVE_CANONICAL_RESTRICTION_SET_PG_SQL"],
    )
    add(
        "market.trading_restrictions.live_canonical_detail",
        "market:read:b3ad5e0c157f0afb",
        "market",
        ("market",),
        rel,
        "LIVE_CANONICAL_RESTRICTION_DETAIL_PG_SQL",
        "read",
        tr_env["LIVE_CANONICAL_RESTRICTION_DETAIL_SQL"],
        pgc["LIVE_CANONICAL_RESTRICTION_DETAIL_PG_SQL"],
    )
    for mode in ("live_current", "historical_replay"):
        act_set, act_buckets = (
            eval_ts_function_locals(rel, fn, {"evidenceMode": mode}, ("activeClause",), repo_root)["activeClause"]
            for fn in ("loadGovernanceRestrictions", "loadTradingRestrictionBuckets")
        )
        add(
            f"market.trading_restrictions.governance_set_{mode}",
            "market:read:04e358a57769894a",
            "market",
            ("market",),
            rel,
            f"buildLoadGovernanceRestrictionsPgSql('{mode}')",
            "read",
            d1["market:read:04e358a57769894a"].replace("${activeClause}", act_set),
            _run_ts_builder(rel, "buildLoadGovernanceRestrictionsPgSql", {"evidenceMode": mode}, repo_root),
        )
        add(
            f"market.trading_restrictions.governance_buckets_{mode}",
            "market:read:7b3fcaa075060c07",
            "market",
            ("market",),
            rel,
            f"buildLoadGovernanceRestrictionBucketsPgSql('{mode}')",
            "read",
            d1["market:read:7b3fcaa075060c07"].replace("${activeClause}", act_buckets),
            _run_ts_builder(rel, "buildLoadGovernanceRestrictionBucketsPgSql", {"evidenceMode": mode}, repo_root),
        )
    traded_sources_sql = tr_env["TRADED_UNIVERSE_SOURCES_SQL"]
    add(
        "market.trading_restrictions.traded_universe_latest",
        "market:read:1e197b4bca000d1e",
        "market",
        ("market",),
        rel,
        "TRADED_UNIVERSE_LATEST_DATE_PG_SQL",
        "read",
        d1["market:read:1e197b4bca000d1e"].replace("${TRADED_UNIVERSE_SOURCES_SQL}", traded_sources_sql),
        pgc["TRADED_UNIVERSE_LATEST_DATE_PG_SQL"],
    )
    add(
        "market.trading_restrictions.traded_universe_symbols_2",
        "market:read:40cc850563ed2a82",
        "market",
        ("market",),
        rel,
        "buildTradedUniverseSymbolsPgSql(2)",
        "read",
        d1["market:read:40cc850563ed2a82"]
        .replace("${chunk.map(() => '?').join(', ')}", "?, ?")
        .replace("${TRADED_UNIVERSE_SOURCES_SQL}", traded_sources_sql),
        _run_ts_builder(rel, "buildTradedUniverseSymbolsPgSql", {"symbolCount": 2}, repo_root),
    )
    for mkt in ("OTC", "LISTED", "ALL"):
        add(
            f"market.trading_restrictions.consecutive_attention_symbols_{mkt.lower()}",
            "market:read:4cf56d23020a9037",
            "market",
            ("market",),
            rel,
            f"buildConsecutiveAttentionBySymbolsPgSql(2, '{mkt}')",
            "read",
_run_ts_builder(rel, "buildConsecutiveAttentionBySymbolsSql", {"symbolCount": 2, "market": mkt}, repo_root),
            _run_ts_builder(rel, "buildConsecutiveAttentionBySymbolsPgSql", {"symbolCount": 2, "market": mkt}, repo_root),
        )

    # 19. worker/src/lib/dataQualityMonitor.ts (37 inventory keys -> 42 pairs incl. latestTableStats x4 tables)
    rel = "worker/src/lib/dataQualityMonitor.ts"
    d1, pgc = add_static_ts(rel, [
        ("core.dq.classification_recs", "core:read:c166d16f6cb381af", "core", ("core",), "DQ_CLASSIFICATION_RECOMMENDATIONS_PG_SQL", "read"),
        ("market.dq.classification_industry_tags", "market:read:c858bf718226a0d9", "market", ("market",), "DQ_CLASSIFICATION_INDUSTRY_TAGS_PG_SQL", "read"),
        ("paper.dq.pending_buy_latest_run", "paper:read:cc4e91b7da29a3da", "paper", ("paper",), "DQ_PENDING_BUY_LATEST_RUN_PG_SQL", "read"),
        ("paper.dq.pending_buy_active_items", "paper:read:8632382813845547", "paper", ("paper",), "DQ_PENDING_BUY_ACTIVE_ITEMS_PG_SQL", "read"),
        ("core.dq.pending_buy_recs", "core:read:c48717968ae6fc79", "core", ("core",), "DQ_PENDING_BUY_RECOMMENDATIONS_PG_SQL", "read"),
        ("market.dq.latest_price_shapes", "market:read:0236f64c33d7d5fc", "market", ("market",), "LATEST_PRICE_SHAPES_PG_SQL", "read"),
        ("core.dq.board_lane_recs", "core:read:094996fc70a15f96", "core", ("core",), "DQ_BOARD_LANE_RECOMMENDATIONS_PG_SQL", "read"),
        ("core.dq.board_lane_stocks", "core:read:c4e616740371cf75", "core", ("core",), "DQ_BOARD_LANE_STOCKS_PG_SQL", "read"),
        ("paper.dq.board_lane_pending_buys", "paper:read:9220e03352f55fce", "paper", ("paper",), "DQ_BOARD_LANE_PENDING_BUYS_PG_SQL", "read"),
        ("core.dq.recommendation_stats", "core:read:ead153f85c149ec0", "core", ("core",), "DQ_RECOMMENDATION_STATS_PG_SQL", "read"),
        ("core.dq.screener_seed_stats", "core:read:c9e41dd4e5a82ec6", "core", ("core",), "DQ_SCREENER_SEED_STATS_PG_SQL", "read"),
        ("market.dq.rrg_taxonomy_stats", "market:read:c1e7f2cd18bbe7dc", "market", ("market",), "DQ_RRG_TAXONOMY_STATS_PG_SQL", "read"),
        ("ops.dq.screener_funnel_stats", "ops:read:f7aa4742efa242e6", "ops", ("ops",), "DQ_SCREENER_FUNNEL_STATS_PG_SQL", "read"),
        ("learning.dq.prediction_groups", "learning:read:3faf6eb225a81890", "learning", ("learning",), "DQ_PREDICTION_GROUPS_PG_SQL", "read"),
        ("learning.dq.feature_version_stats", "learning:read:ab1ee40a403b94b6", "learning", ("learning",), "DQ_FEATURE_VERSION_STATS_PG_SQL", "read"),
        ("system_meta.dq.daily_recs_columns", "system_meta:read:cca14cb601e97d66", "system_meta", ("core",), "DQ_DAILY_RECOMMENDATIONS_COLUMNS_PG_SQL", "read"),
        ("learning.dq.dataset_manifest_stats", "learning:read:c2756cac31697427", "learning", ("learning",), "DQ_DATASET_MANIFEST_STATS_PG_SQL", "read"),
        ("market.dq.theme_signal_stats", "market:read:1b906571d50a1fb9", "market", ("market",), "DQ_THEME_SIGNAL_STATS_PG_SQL", "read"),
        ("market.dq.stock_theme_feature_stats", "market:read:c8053538b3115e59", "market", ("market",), "DQ_STOCK_THEME_FEATURE_STATS_PG_SQL", "read"),
        ("ops.dq.retrain_followup_stats", "ops:read:82d972444ae6afad", "ops", ("ops",), "DQ_RETRAIN_FOLLOWUP_STATS_PG_SQL", "read"),
        ("market.dq.market_index_twii_stats", "market:read:5fd3894feac6e1a1", "market", ("market",), "DQ_MARKET_INDEX_TWII_STATS_PG_SQL", "read"),
        ("market.dq.market_index_twoii_stats", "market:read:cf813264e1c11cb7", "market", ("market",), "DQ_MARKET_INDEX_TWOII_STATS_PG_SQL", "read"),
        ("market.dq.futures_day_stats", "market:read:e5e18de43958fc2c", "market", ("market",), "DQ_FUTURES_DAY_STATS_PG_SQL", "read"),
        ("market.dq.canonical_market_daily_overview", "market:read:3f3b19e59cafc9ea", "market", ("market",), "DQ_CANONICAL_MARKET_DAILY_OVERVIEW_STATS_PG_SQL", "read"),
        ("market.dq.market_summary_stats", "market:read:961520c4e08270f7", "market", ("market",), "DQ_MARKET_SUMMARY_STATS_PG_SQL", "read"),
        ("market.dq.institutional_amount_stats", "market:read:300e4a1ac515e425", "market", ("market",), "DQ_INSTITUTIONAL_AMOUNT_STATS_PG_SQL", "read"),
        ("market.dq.pcr_stats", "market:read:880d20f77085eaa0", "market", ("market",), "DQ_PCR_STATS_PG_SQL", "read"),
        ("market.dq.large_trader_stats", "market:read:a3edbac9d5b82c0b", "market", ("market",), "DQ_LARGE_TRADER_STATS_PG_SQL", "read"),
        ("market.dq.business_signal_stats", "market:read:4ebb564586d5578c", "market", ("market",), "DQ_BUSINESS_SIGNAL_STATS_PG_SQL", "read"),
        ("market.dq.gdelt_stats", "market:read:44f26297e9674c94", "market", ("market",), "DQ_GDELT_STATS_PG_SQL", "read"),
        ("market.dq.gdelt_quality_stats", "market:read:2861c923667678c0", "market", ("market",), "DQ_GDELT_QUALITY_STATS_PG_SQL", "read"),
        ("core.dq.recommendation_decision_availability", "core:read:188b691c4685d2f7", "core", ("core",), "DQ_RECOMMENDATION_DECISION_AVAILABILITY_STATS_PG_SQL", "read"),
        ("paper.dq.held_paper_positions", "paper:read:b6ea257147b10a2d", "paper", ("paper",), "DQ_HELD_PAPER_POSITIONS_PG_SQL", "read"),
    ])
    # modelIcEvidenceSql: covers BOTH branch key (d55eac08280765a5) and outer key (dad81f9d3bfc2284)
    d1_ic_branch = d1["learning:read:d55eac08280765a5"].replace("${modelPlaceholders}", "?,?")
    d1_ic_outer = (
        d1["learning:read:dad81f9d3bfc2284"]
        .replace("${branch(`prediction_date >= date('now', '-11 days')`)}", d1_ic_branch.replace("${range}", "prediction_date >= date('now', '-11 days')"))
        .replace("${branch(`prediction_date < '20'`)}", d1_ic_branch.replace("${range}", "prediction_date < '20'"))
    )
    pg_ic_sql = _run_ts_builder(rel, "buildModelIcEvidencePgSql", {"modelCount": 2}, repo_root)
    add(
        "learning.dq.model_ic_evidence_branch",
        "learning:read:d55eac08280765a5",
        "learning",
        ("learning",),
        rel,
        "buildModelIcEvidencePgSql(2)",
        "read",
        d1_ic_outer,
        pg_ic_sql,
    )
    add(
        "learning.dq.model_ic_evidence_outer",
        "learning:read:dad81f9d3bfc2284",
        "learning",
        ("learning",),
        rel,
        "buildModelIcEvidencePgSql(2)",
        "read",
        d1_ic_outer,
        pg_ic_sql,
    )
    # latestTableStats maps across all 4 tables
    max_map = extract_ts_string_map(rel, "LATEST_TABLE_MAX_DATE_PG_SQL_BY_TABLE", repo_root)
    cnt_map = extract_ts_string_map(rel, "LATEST_TABLE_COUNT_ON_DATE_PG_SQL_BY_TABLE", repo_root)
    dq_text = (repo_root / rel).read_text(encoding="utf-8-sig")
    default_col = re.search(r"function latestTableStats\([^)]*dateColumn = '(\w+)'", dq_text).group(1)
    stat_calls = re.findall(r"latestTableStats\((\w+)Db, '(\w+)'(?:, '(\w+)')?\)", dq_text)
    # The PG maps also carry `predictions`, which production does not call today.
    stat_calls.append(("learning", "predictions", "prediction_date"))
    if {c[1] for c in stat_calls} != set(max_map) or set(max_map) != set(cnt_map):
        raise ValueError(f"latestTableStats callers {stat_calls} differ from the PG table maps {sorted(max_map)}")
    for dom, tbl, dcol in stat_calls:
        dcol = dcol or default_col
        add(
            f"{dom}.dq.latest_table_max_{tbl}",
            "multi_domain:read:c88aaca440402576",
            dom,
            (dom,),
            rel,
            f"LATEST_TABLE_MAX_DATE_PG_SQL_BY_TABLE['{tbl}']",
            "read",
            d1["multi_domain:read:c88aaca440402576"].replace("${dateColumn}", dcol).replace("${table}", tbl),
            max_map[tbl],
        )
        add(
            f"{dom}.dq.latest_table_count_{tbl}",
            "multi_domain:read:cf7b9945b5720dbe",
            dom,
            (dom,),
            rel,
            f"LATEST_TABLE_COUNT_ON_DATE_PG_SQL_BY_TABLE['{tbl}']",
            "read",
            d1["multi_domain:read:cf7b9945b5720dbe"].replace("${dateColumn}", dcol).replace("${table}", tbl),
            cnt_map[tbl],
        )

    # 20. ml-controller/services/forward_net_return.py (2)
    rel = "ml-controller/services/forward_net_return.py"
    d1, _, fns = add_static_py(rel, [
        ("market.forward_net_return.sessions", "market:read:a1fa83696ab8de3a", "market", ("market",), "FORWARD_SESSIONS_PG_SQL", "read"),
    ])
    add(
        "market.forward_net_return.load_prices_2",
        "market:read:a450279aa720213b",
        "market",
        ("market",),
        rel,
        "build_load_forward_net_return_prices_pg_sql(2)",
        "read",
        d1["market:read:a450279aa720213b"].replace("{marks}", "?,?"),
        fns["build_load_forward_net_return_prices_pg_sql"](2),
    )

    # 21. ml-controller/services/l4_risk_history.py (1)
    rel = "ml-controller/services/l4_risk_history.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    _, fns = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.l4_risk_history.canonical_payloads_2",
        "market:read:b4016846c68581b5",
        "market",
        ("market",),
        rel,
        "build_load_canonical_risk_payloads_pg_sql(2)",
        "read",
        d1["market:read:b4016846c68581b5"].replace("{marks}", "?,?"),
        fns["build_load_canonical_risk_payloads_pg_sql"](2),
    )

    # 22. ml-controller/services/screener_seed_domain_shadow.py (3)
    rel = "ml-controller/services/screener_seed_domain_shadow.py"
    d1, _, fns = add_static_py(rel, [
        ("ops.screener_seed_shadow.ops_seed_rows", "ops:read:0ee7195337de1d3f", "ops", ("ops",), "OPS_SCREENER_SEED_ROWS_PG_SQL", "read"),
    ])
    add(
        "core.screener_seed_shadow.daily_recs_2",
        "core:read:93bfeca97989f077",
        "core",
        ("core",),
        rel,
        "build_core_daily_recommendations_rows_pg_sql(2)",
        "read",
        d1["core:read:93bfeca97989f077"].replace("{placeholders}", "?,?"),
        fns["build_core_daily_recommendations_rows_pg_sql"](2),
    )
    add(
        "core.screener_seed_shadow.stocks_2",
        "core:read:26c846fc872b9e31",
        "core",
        ("core",),
        rel,
        "build_core_stocks_rows_pg_sql(2)",
        "read",
        d1["core:read:26c846fc872b9e31"].replace("{placeholders}", "?,?"),
        fns["build_core_stocks_rows_pg_sql"](2),
    )

    # 23. ml-controller/services/sector_flow_pit_history.py (6)
    add_static_py("ml-controller/services/sector_flow_pit_history.py", [
        ("market.sector_flow_pit.publish_read_flow", "market:read:4269b3714cbf0f64", "market", ("market",), "PUBLISH_SECTOR_GENERATION_READ_FLOW_PG_SQL", "read"),
        ("market.sector_flow_pit.publish_insert", "market:write:1e848f45e3d649e5", "market", ("market",), "PUBLISH_SECTOR_GENERATION_INSERT_PG_SQL", "write"),
        ("market.sector_flow_pit.publish_readback", "market:read:87086f1ad67c5c1f", "market", ("market",), "PUBLISH_SECTOR_GENERATION_READBACK_PG_SQL", "read"),
        ("market.sector_flow_pit.load_generation", "market:read:e702726e9547097c", "market", ("market",), "LOAD_SECTOR_GENERATION_PG_SQL", "read"),
        ("market.sector_flow_pit.load_manifest", "market:read:5d3afd705f46795b", "market", ("market",), "LOAD_FROZEN_MANIFEST_PG_SQL", "read"),
        ("market.sector_flow_pit.load_memberships", "market:read:b93b344a0144a2a7", "market", ("market",), "LOAD_FROZEN_MEMBERSHIPS_PG_SQL", "read"),
    ])

    # 24. ml-controller/services/pipeline_persona_context.py (2)
    rel = "ml-controller/services/pipeline_persona_context.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    _, fns = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.persona_context.taxonomy_tags_2",
        "market:read:165296fa041251af",
        "market",
        ("market",),
        rel,
        "build_persona_finlab_taxonomy_tags_pg_sql(2)",
        "read",
        d1["market:read:165296fa041251af"].replace("{placeholders}", "?,?"),
        fns["build_persona_finlab_taxonomy_tags_pg_sql"](2),
    )
    add(
        "market.persona_context.concept_buzz_2",
        "market:read:b790214044d03fa0",
        "market",
        ("market",),
        rel,
        "build_persona_concept_buzz_pg_sql(2)",
        "read",
        d1["market:read:b790214044d03fa0"].replace("{EXPR}", "?,?"),
        fns["build_persona_concept_buzz_pg_sql"](2),
    )

    # 25. ml-controller/services/r33_serving_inputs.py (2)
    rel = "ml-controller/services/r33_serving_inputs.py"
    d1, _, fns = add_static_py(rel, [
        ("ops.r33_serving_inputs.write_coverage_log", "ops:write:c754744b4f87ec85", "ops", ("ops",), "INSERT_R33_COVERAGE_LOG_PG_SQL", "write"),
    ])
    add(
        "core.r33_serving_inputs.holding_stocks_2",
        "core:read:d572a4a4968d76c2",
        "core",
        ("core",),
        rel,
        "build_r33_holding_stocks_pg_sql(2)",
        "read",
        d1["core:read:d572a4a4968d76c2"].replace("{EXPR}", "?,?"),
        fns["build_r33_holding_stocks_pg_sql"](2),
    )

    # 26. ml-controller/services/pit_sector_alpha.py (3)
    add_static_py("ml-controller/services/pit_sector_alpha.py", [
        ("market.pit_sector_alpha.latest_meta", "market:read:db3756c61e616283", "market", ("market",), "PIT_SECTOR_FLOW_LATEST_META_PG_SQL", "read"),
        ("core.pit_sector_alpha.market_risk_lag", "core:read:0e179745c4b1e955", "core", ("core",), "PIT_SECTOR_MARKET_RISK_LAG_PG_SQL", "read"),
        ("market.pit_sector_alpha.flow_rows", "market:read:6f6dfef6eb07e8c3", "market", ("market",), "PIT_SECTOR_FLOW_ROWS_PG_SQL", "read"),
    ])

    # 27. ml-controller/services/native_paper_bootstrap.py (5 D1/PG reads; 1 local write exempt)
    # Card #1008: register 0-param/1-param per-domain PG catalog queries matching caller arity
    # AND every paper/core table read by `capture_native_bootstrap` (36 paper + 2 core = 38 tables).
    rel = "ml-controller/services/native_paper_bootstrap.py"
    d1, pgc, fns = add_static_py(rel, [
        ("system_meta.native_bootstrap.list_tables", "system_meta:read:52bd2fc728745994", "system_meta", ("paper",), "NATIVE_BOOTSTRAP_LIST_TABLES_PG_SQL", "read"),
        ("system_meta.native_bootstrap.list_auxiliary", "system_meta:read:79ae1a5e32e7e088", "system_meta", ("paper",), "NATIVE_BOOTSTRAP_LIST_AUXILIARY_PG_SQL", "read"),
        ("system_meta.native_bootstrap.table_info", "system_meta:read:aaafc434cbc98ce6", "system_meta", ("core",), "NATIVE_BOOTSTRAP_TABLE_INFO_PG_SQL", "read"),
    ])
    for sys_dom in ("core", "execution", "learning", "market", "ops", "research"):
        add(
            f"system_meta.native_bootstrap.list_tables.{sys_dom}",
            "system_meta:read:52bd2fc728745994",
            "system_meta",
            (sys_dom,),
            rel,
            f"build_native_bootstrap_list_tables_pg_sql('{sys_dom}')",
            "read",
            d1["system_meta:read:52bd2fc728745994"],
            fns["build_native_bootstrap_list_tables_pg_sql"](sys_dom),
        )
        add(
            f"system_meta.native_bootstrap.list_auxiliary.{sys_dom}",
            "system_meta:read:79ae1a5e32e7e088",
            "system_meta",
            (sys_dom,),
            rel,
            f"build_native_bootstrap_list_auxiliary_pg_sql('{sys_dom}')",
            "read",
            d1["system_meta:read:79ae1a5e32e7e088"],
            fns["build_native_bootstrap_list_auxiliary_pg_sql"](sys_dom),
        )
    add(
        "system_meta.native_bootstrap.table_info.paper",
        "system_meta:read:aaafc434cbc98ce6",
        "system_meta",
        ("paper",),
        rel,
        "build_native_bootstrap_table_info_pg_sql('paper')",
        "read",
        d1["system_meta:read:aaafc434cbc98ce6"],
        fns["build_native_bootstrap_table_info_pg_sql"]("paper"),
    )
    for dom, tbl, where_col, pk_cols, is_int_key, explicit_cols in fns["build_native_bootstrap_table_specs_pg_sql"]():
        where_sql = f" WHERE {where_col}=?" if where_col else ""
        if is_int_key:
            key = pk_cols[0]
            after_sql = f"{' AND ' if where_sql else ' WHERE '}{key}>?"
            init_sid = (
                "paper.native_bootstrap.integer_page_initial"
                if (dom, tbl) == ("paper", "paper_orders")
                else f"{dom}.native_bootstrap.integer_page_initial.{tbl}"
            )
            cur_sid = (
                "paper.native_bootstrap.integer_page_cursor"
                if (dom, tbl) == ("paper", "paper_orders")
                else f"{dom}.native_bootstrap.integer_page_cursor.{tbl}"
            )
            add(
                init_sid,
                "multi_domain:read:c8a8d3a603f9827d",
                dom,
                (dom,),
                rel,
                f"build_native_bootstrap_integer_page_pg_sql('{dom}', '{tbl}', '{key}', where_column={where_col!r}, has_cursor=False)",
                "read",
                f"SELECT * FROM {tbl} NOT INDEXED{where_sql} ORDER BY {key} LIMIT ?",
                fns["build_native_bootstrap_integer_page_pg_sql"](
                    dom, tbl, key, where_column=where_col, has_cursor=False, columns=explicit_cols
                ),
            )
            add(
                cur_sid,
                "multi_domain:read:c8a8d3a603f9827d",
                dom,
                (dom,),
                rel,
                f"build_native_bootstrap_integer_page_pg_sql('{dom}', '{tbl}', '{key}', where_column={where_col!r}, has_cursor=True)",
                "read",
                f"SELECT * FROM {tbl} NOT INDEXED{where_sql}{after_sql} ORDER BY {key} LIMIT ?",
                fns["build_native_bootstrap_integer_page_pg_sql"](
                    dom, tbl, key, where_column=where_col, has_cursor=True, columns=explicit_cols
                ),
            )
        else:
            off_sid = (
                "paper.native_bootstrap.offset_page"
                if (dom, tbl) == ("paper", "premarket_serving_predictions_v1")
                else f"{dom}.native_bootstrap.offset_page.{tbl}"
            )
            add(
                off_sid,
                "multi_domain:read:f060525fadf47b8c",
                dom,
                (dom,),
                rel,
                f"build_native_bootstrap_offset_page_pg_sql('{dom}', '{tbl}', {list(pk_cols)!r}, where_column={where_col!r}, columns=[...])",
                "read",
                f"SELECT * FROM {tbl}{where_sql} ORDER BY {','.join(pk_cols)} LIMIT ? OFFSET ?",
                fns["build_native_bootstrap_offset_page_pg_sql"](
                    dom, tbl, list(pk_cols), where_column=where_col, columns=explicit_cols
                ),
            )

    # 28. ml-controller/services/recommendation_service.py (29 inventory keys -> 31 pairs across run_date/today_tw)
    rel = "ml-controller/services/recommendation_service.py"

    # `_prediction_delete_date_expr` decides which day is deleted: run the production function itself.
    fn_node = next(
        node for node in ast.parse((repo_root / rel).read_text(encoding="utf-8-sig")).body
        if isinstance(node, ast.FunctionDef) and node.name == "_prediction_delete_date_expr"
    )
    date_ns: dict[str, Any] = {**pred_cols, "Any": Any}
    exec(compile(ast.Module(body=[fn_node], type_ignores=[]), rel, "exec"), date_ns)  # noqa: S102

    def _prod_delete_date_expr(run_date: str | None) -> str:
        return date_ns["_prediction_delete_date_expr"](run_date)[0]

    def _subst_pred_cols(sql: str) -> str:
        out_sql = sql
        for k, v in pred_cols.items():
            out_sql = out_sql.replace("{" + k + "}", v)
        return out_sql

    d1, pgc, fns = add_static_py(rel, [
        ("core.reco.opb_recommendations", "core:read:2b2c66aa31367e3a", "core", ("core",), "LOAD_CANONICAL_OPB_RECOMMENDATIONS_PG_SQL", "read"),
        ("paper.reco.prune_serving_predictions", "paper:write:374c3d296689900c", "paper", ("paper",), "PRUNE_PREMARKET_SERVING_PREDICTIONS_PG_SQL", "write"),
        ("paper.reco.existing_serving_stock_ids", "paper:read:fe97df9b8c6f9344", "paper", ("paper",), "SELECT_EXISTING_SERVING_PREDICTION_STOCK_IDS_PG_SQL", "read"),
        ("paper.reco.upsert_serving_prediction", "paper:write:b5501ae57422b841", "paper", ("paper",), "UPSERT_PREMARKET_SERVING_PREDICTION_PG_SQL", "write"),
        ("paper.reco.delete_expired_serving_predictions", "paper:write:3b6bafd893282e92", "paper", ("paper",), "DELETE_EXPIRED_PREMARKET_SERVING_PREDICTIONS_PG_SQL", "write"),
        ("paper.reco.readback_serving_predictions", "paper:read:32d5c94223c36586", "paper", ("paper",), "READBACK_PREMARKET_SERVING_PREDICTIONS_PG_SQL", "read"),
        ("ops.reco.delete_l2_timesfm_funnel", "ops:write:2b57e9ab1766d56a", "ops", ("ops",), "DELETE_L2_TIMESFM_FUNNEL_ITEMS_PG_SQL", "write"),
        ("ops.reco.insert_l2_timesfm_funnel", "ops:write:73879687b6c971c1", "ops", ("ops",), "INSERT_L2_TIMESFM_FUNNEL_ITEM_PG_SQL", "write"),
        ("ops.reco.delete_l3_gate_funnel", "ops:write:89dc74b2f9e868a3", "ops", ("ops",), "DELETE_L3_GATE_FUNNEL_ITEMS_PG_SQL", "write"),
        ("ops.reco.insert_l3_gate_funnel", "ops:write:fb7aebb69ee6faea", "ops", ("ops",), "INSERT_L3_GATE_FUNNEL_ITEM_PG_SQL", "write"),
        ("ops.reco.latest_screener_seed_symbols", "ops:read:caa233fe1f4d04a1", "ops", ("ops",), "LATEST_SCREENER_SEED_SYMBOLS_PG_SQL", "read"),
        ("core.reco.select_tradable_ml_recs", "core:read:8fd7de1fa9e3b3d4", "core", ("core",), "SELECT_TRADABLE_ML_RECOMMENDATIONS_PG_SQL", "read"),
        ("core.reco.update_daily_recommendation", "core:write:4bdca88d7ee718af", "core", ("core",), "UPDATE_DAILY_RECOMMENDATION_PG_SQL", "write"),
        ("core.reco.update_filtered_recommendation", "core:write:d39e1c0a856da12a", "core", ("core",), "UPDATE_FILTERED_DAILY_RECOMMENDATION_PG_SQL", "write"),
        ("core.reco.select_re_rank_recs", "core:read:7418c4e900e3ceb7", "core", ("core",), "SELECT_RE_RANK_RECOMMENDATIONS_PG_SQL", "read"),
        ("core.reco.update_re_rank_rec", "core:write:e60d53308e280974", "core", ("core",), "UPDATE_RECOMMENDATION_RANK_PG_SQL", "write"),
    ])
    add(
        "learning.reco.prune_predictions_by_date",
        "learning:write:6a700d0872d0f88d",
        "learning",
        ("learning",),
        rel,
        "PRUNE_PREDICTIONS_BY_DATE_PG_SQL",
        "write",
        _subst_pred_cols(d1["learning:write:6a700d0872d0f88d"]),
        pgc["PRUNE_PREDICTIONS_BY_DATE_PG_SQL"],
    )
    add(
        "learning.reco.prune_predictions_existing_ids",
        "learning:read:70df5e538ce91648",
        "learning",
        ("learning",),
        rel,
        "PRUNE_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL",
        "read",
        _subst_pred_cols(d1["learning:read:70df5e538ce91648"]),
        pgc["PRUNE_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL"],
    )
    add(
        "learning.reco.prune_predictions_by_ids_2",
        "learning:write:59ff889899c26ef3",
        "learning",
        ("learning",),
        rel,
        "build_prune_predictions_by_stock_ids_pg_sql(2)",
        "write",
        _subst_pred_cols(d1["learning:write:59ff889899c26ef3"]).replace("{placeholders}", "?,?"),
        fns["build_prune_predictions_by_stock_ids_pg_sql"](2),
    )
    add(
        "market.reco.canonical_revenue_monthly_2",
        "market:read:06c35ae82ece9639",
        "market",
        ("market",),
        rel,
        "build_load_canonical_revenue_monthly_pg_sql(2)",
        "read",
        d1["market:read:06c35ae82ece9639"].replace("{placeholders}", "?,?"),
        fns["build_load_canonical_revenue_monthly_pg_sql"](2),
    )
    add(
        "market.reco.canonical_fundamental_features_2",
        "market:read:b46bea9120dfd11e",
        "market",
        ("market",),
        rel,
        "build_load_canonical_fundamental_features_pg_sql(2)",
        "read",
        d1["market:read:b46bea9120dfd11e"].replace("{placeholders}", "?,?"),
        fns["build_load_canonical_fundamental_features_pg_sql"](2),
    )
    add(
        "learning.reco.opb_horizons_2",
        "learning:read:f7e40bb53da40ecf",
        "learning",
        ("learning",),
        rel,
        "build_load_canonical_opb_horizons_pg_sql(2)",
        "read",
        d1["learning:read:f7e40bb53da40ecf"].replace("{values_sql}", "(?, ?),(?, ?)"),
        fns["build_load_canonical_opb_horizons_pg_sql"](2),
    )
    add(
        "learning.reco.opb_predictions_2",
        "learning:read:7d0fac7a300d465a",
        "learning",
        ("learning",),
        rel,
        "build_load_canonical_opb_predictions_pg_sql(2)",
        "read",
        d1["learning:read:7d0fac7a300d465a"].replace("{values_sql}", "(?, ?, ?),(?, ?, ?)"),
        fns["build_load_canonical_opb_predictions_pg_sql"](2),
    )
    add(
        "paper.reco.delete_stale_serving_predictions_2",
        "paper:write:e50652982c06f079",
        "paper",
        ("paper",),
        rel,
        "build_delete_stale_serving_predictions_pg_sql(2)",
        "write",
        d1["paper:write:e50652982c06f079"].replace("{placeholders}", "?,?"),
        fns["build_delete_stale_serving_predictions_pg_sql"](2),
    )
    for has_rd, suffix, d1_date_expr in (
        (True, "by_date", _prod_delete_date_expr("2026-06-01")),
        (False, "today_tw", _prod_delete_date_expr(None)),
    ):
        add(
            f"learning.reco.delete_ensemble_predictions_{suffix}",
            "learning:write:f10b96471d23b434",
            "learning",
            ("learning",),
            rel,
            f"build_delete_ensemble_predictions_pg_sql({has_rd})",
            "write",
            _subst_pred_cols(d1["learning:write:f10b96471d23b434"]).replace("{delete_date_sql}", d1_date_expr),
            fns["build_delete_ensemble_predictions_pg_sql"](has_rd),
        )
        add(
            f"learning.reco.delete_non_ensemble_predictions_{suffix}",
            "learning:write:582c54fc65289592",
            "learning",
            ("learning",),
            rel,
            f"build_delete_non_ensemble_predictions_pg_sql({has_rd})",
            "write",
            _subst_pred_cols(d1["learning:write:582c54fc65289592"]).replace("{delete_date_sql}", d1_date_expr),
            fns["build_delete_non_ensemble_predictions_pg_sql"](has_rd),
        )
    add(
        "learning.reco.insert_per_model_prediction",
        "learning:write:60842b5157e0f946",
        "learning",
        ("learning",),
        rel,
        "INSERT_PER_MODEL_PREDICTION_PG_SQL",
        "write",
        _subst_pred_cols(d1["learning:write:60842b5157e0f946"]),
        pgc["INSERT_PER_MODEL_PREDICTION_PG_SQL"],
    )
    add(
        "core.reco.existing_seed_stock_ids_2",
        "core:read:fca7575690254431",
        "core",
        ("core",),
        rel,
        "build_existing_recommendation_seed_stock_ids_pg_sql(2)",
        "read",
        d1["core:read:fca7575690254431"].replace("{placeholders}", "?,?"),
        fns["build_existing_recommendation_seed_stock_ids_pg_sql"](2),
    )
    add(
        "core.reco.delete_stale_recs_2",
        "core:write:d1a1c3e5f411f388",
        "core",
        ("core",),
        rel,
        "build_delete_stale_recommendation_rows_pg_sql(2)",
        "write",
        d1["core:write:d1a1c3e5f411f388"].replace("{placeholders}", "?,?"),
        fns["build_delete_stale_recommendation_rows_pg_sql"](2),
    )

    # 29. ml-controller/services/hmm_v4_inputs.py (3)
    add_static_py("ml-controller/services/hmm_v4_inputs.py", [
        ("market.hmm_v4_inputs.prices", "market:read:0450a4a4fe254690", "market", ("market",), "HMM_V4_PRICES_PG_SQL", "read"),
        ("market.hmm_v4_inputs.sessions", "market:read:7dba9dd2bda75443", "market", ("market",), "HMM_V4_SESSIONS_PG_SQL", "read"),
        ("market.hmm_v4_inputs.trading_day", "market:read:c0c6a72206547ba5", "market", ("market",), "HMM_V4_TRADING_DAY_PG_SQL", "read"),
    ])

    return pairs


if __name__ == "__main__":
    loaded = load_all_batch_ng_sql_pairs()
    inv_keys = {p.inventory_key for p in loaded.values()}
    print(f"Loaded {len(loaded)} parity pairs covering {len(inv_keys)} unique inventory keys + {len(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS)} exempt = {len(inv_keys) + len(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS)}")
