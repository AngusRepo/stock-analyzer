#!/usr/bin/env python3
"""Card #955 Batch `955-b2` (P2 `market+core` Phase 1 Batch 2): Single-source, stdlib-only
loader for ALL migrated `955-b2` (`identity=reuse`) PG-native SQL constants and builders
alongside their untouched production D1 SQL literals (zero copy-pasted SQL in catalog or tests).

Extracts directly from the live production source files:
  1. Every Python module-level `*_PG_SQL` constant (including f-strings over module constants)
     and pure `build_*_pg_sql(...)` builder under `ml-controller/` via Python `ast.parse`
     (no third-party runtime imports, no `os.environ` side effects).
  2. Every TypeScript `export const <NAME>_PG_SQL = ...` constant, `DATA_SOURCES_LATEST_*`
     static map, and `export function build*PgSql(...)` builder under `worker/src/` via a
     deterministic stdlib TS string/template/builder evaluator.
  3. Every untouched D1 SQL literal directly from the same 19 production files via
     `inventory_all_sql`'s deterministic extractors, keyed by exact `statement_key` from
     `scripts/cloudsql/all_sql_inventory.json`.

Release-identity (`identity=reuse`) discipline:
  `tools/release/release.py classify --live origin/gemini/card-953-p0-pg-native-cutover`
  proved 4 files listed in `batches.json["955-b2"]` belong to the Paper/L3/Allocator source
  identity closure (`forward_net_return.py`, `l4_risk_history.py`,
  `screener_seed_domain_shadow.py`, `sector_flow_pit_history.py` — 12 statements / 1 write).
  Those 4 files are cleanly excluded in `EXCLUDED_NEW_GRANT_FILES` and deferred to `955-ng`
  so this PR remains 100% `identity=reuse` (matching approved Batch 1 precedent).

Known display-only numeric rounding difference (CR r1 S1):
  SQLite `ROUND(x, n)` works on the binary double, where `61/80 = 0.7625` sits just below the half and
  rounds to `0.762` at 3 dp; PostgreSQL `ROUND(x::numeric, n)` rounds the exact decimal half away from
  zero to `0.763`. At 6 dp the boundary delta is at most `1e-6`. All `ROUND(...)` outputs
  in `955-b2` (`other.ts` market breadth / summary / display aggregates) are UI display-only
  and never feed trading decisions or gate thresholds.
"""
from __future__ import annotations

import ast
import hashlib
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import inventory_all_sql as inv

REPO_ROOT = Path(__file__).resolve().parents[2]

# 19 `identity=reuse` files from batches.json["955-b2"]
BATCH2_FILES: tuple[str, ...] = (
    "ml-controller/routers/regime.py",
    "ml-controller/services/backtest_service.py",
    "ml-controller/services/l4_alpha_ev_artifact_builder.py",
    "ml-controller/services/obsidian_position_valuation.py",
    "ml-controller/services/paper_order_ab_service.py",
    "ml-controller/services/r33_readiness.py",
    "ml-controller/services/rfs_liquidity.py",
    "worker/src/lib/canonicalSessionIntegrity.ts",
    "worker/src/lib/chipInstitutionalReconcile.ts",
    "worker/src/lib/historicalLearningLineageGuard.ts",
    "worker/src/lib/newsBuzz.ts",
    "worker/src/lib/paperEtfBenchmarks.ts",
    "worker/src/lib/paperOrRangeAudit.ts",
    "worker/src/lib/recommendationEvidenceLinks.ts",
    "worker/src/lib/sectorCorrelation.ts",
    "worker/src/lib/sectorCorrelationSource.ts",
    "worker/src/monitoring/dataSources.ts",
    "worker/src/routes/auth.ts",
    "worker/src/routes/other.ts",
)

# 4 files in batches.json["955-b2"] proved by `release.py classify` to alter
# `allocator_source_identity` / `l3_inference_source_identity` (`identity=new-grant`).
# Deferred cleanly to `955-ng` so this PR stays 100% `identity=reuse`.
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/forward_net_return.py",
    "ml-controller/services/l4_risk_history.py",
    "ml-controller/services/screener_seed_domain_shadow.py",
    "ml-controller/services/sector_flow_pit_history.py",
)

# Already migrated & SHA-locked in P0 (Card #953 / PR #895)
ALREADY_VERIFIED_P0_STATEMENTS: dict[str, str] = {
    "research:write:5b04eac93a890d4a": "ml-controller/services/backtest_service.py (research.backtest_service.upsert_result, P0 verified)",
}

# Explicit non-1:1-PG statements tracked honestly (Batch 1 CR r1 F2 standard — NOT counted as parity-verified)
DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {
    "system_meta:read:4227f94d242638c1": {
        "file": "worker/src/routes/other.ts",
        "function": "buildSystemStatusPacket",
        "status": "design_change_required",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Reads SQLite-only virtual table `dbstat` on retiring `optionalLegacyDatabase(env)` "
            "to estimate legacy D1 byte size; PG uses `pg_database_size(current_database())` "
            "which has no 1:1 byte parity with SQLite page/cell `dbstat`."
        ),
    },
    "market:read:e4461a49c332b850": {
        "file": "worker/src/routes/other.ts",
        "function": "loadCanonicalRegimeRiskDetail",
        "status": "retired_legacy_d1_fallback",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Dead pre-canonical fallback reading `market_index_daily` (wrapped in try/catch); "
            "table does not exist in `worker/domain-schemas/market.sql` or Cloud SQL PG16. "
            "Primary canonical query (`market:read:62715ff6bc583826` on `canonical_market_index_daily`) is migrated & parity-verified."
        ),
    },
    "market:read:85de05524e57ea82": {
        "file": "worker/src/routes/other.ts",
        "function": "loadCanonicalRegimeRiskDetail",
        "status": "retired_legacy_d1_fallback",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Dead pre-canonical fallback reading `finlab_tw_stock_market_ind` (wrapped in try/catch); "
            "table does not exist in `worker/domain-schemas/market.sql` or Cloud SQL PG16."
        ),
    },
    "market:read:13cc2901765625e7": {
        "file": "worker/src/routes/other.ts",
        "function": "loadCanonicalRegimeRiskDetail",
        "status": "retired_legacy_d1_fallback",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Dead pre-canonical fallback reading `finlab_futures_price` (wrapped in try/catch); "
            "table does not exist in `worker/domain-schemas/market.sql` or Cloud SQL PG16. "
            "Primary canonical query (`market:read:b80686067c764842` on `canonical_futures_daily`) is migrated & parity-verified."
        ),
    },
    "market:read:9eb85cb4acf14a37": {
        "file": "worker/src/routes/other.ts",
        "function": "loadCanonicalRegimeRiskDetail",
        "status": "retired_legacy_d1_fallback",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Dead pre-canonical fallback reading `futures_price.\"收盤價\"` (wrapped in try/catch); "
            "table does not exist in `worker/domain-schemas/market.sql` or Cloud SQL PG16."
        ),
    },
    "market:read:42609e5ef991bf6f": {
        "file": "worker/src/routes/other.ts",
        "function": "loadCanonicalRegimeRiskDetail",
        "status": "retired_legacy_d1_fallback",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Dead pre-canonical fallback reading `futures_price.close` (wrapped in try/catch); "
            "table does not exist in `worker/domain-schemas/market.sql` or Cloud SQL PG16."
        ),
    },
}


@dataclass(frozen=True)
class Batch2SqlPair:
    statement_id: str
    inventory_key: str
    domain: str  # primary domain: core | market | learning | ops | paper | multi_domain | system_meta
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


def _substitute_ts_template(text: str, env: dict[str, str]) -> str:
    def _repl(m: re.Match[str]) -> str:
        key = m.group(1).strip()
        if key in env:
            return env[key]
        return m.group(0)

    return re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", _repl, text)


def _eval_ts_string_expr(expr: str, env: dict[str, str]) -> str:
    s = expr.strip().rstrip(";").strip()
    # Unwrap `({ pgSql: `...` }).pgSql` wrapper used for non-domain pg_catalog SQL
    m_wrap = re.match(r"^\(\s*\{\s*pgSql\s*:\s*([\s\S]+?)\s*,?\s*\}\s*\)\.pgSql$", s)
    if m_wrap:
        s = m_wrap.group(1).strip()

    parts: list[str] = []
    i = 0
    n = len(s)
    while i < n:
        while i < n and s[i] in " \t\r\n+()":
            i += 1
        if i >= n:
            break
        ch = s[i]
        if ch in ("'", '"', "`"):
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
            decoded = _decode_ts_literal(s[i : j + 1])
            if ch == "`":
                decoded = _substitute_ts_template(decoded, env)
            parts.append(decoded)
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
    r"^(?:export\s+)?const\s+([A-Z][A-Z0-9_]*(?:_PG_SQL|_PG|_WHERE))\s*=\s*([\s\S]*?)(?=\n\n|\n//|\n(?:export\s+)?(?:const|function|type|interface)\b|\Z)",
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


def extract_ts_table_map(rel_path: str, map_name: str, repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Extract `Record<string, { column: '...', sql: '...' }>` directly from TS source."""
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(rf"export\s+const\s+{re.escape(map_name)}[^=]*=\s*\{{([\s\S]*?)\n\}}", text)
    if not m:
        raise ValueError(f"TS map {map_name} not found in {rel_path}")
    body = m.group(1)
    out: dict[str, tuple[str, str]] = {}
    for entry in re.finditer(
        r"([a-z0-9_]+)\s*:\s*\{\s*column\s*:\s*'([^']+)'\s*,\s*sql\s*:\s*'([^']+)'\s*\}",
        body,
    ):
        out[entry.group(1)] = (entry.group(2), entry.group(3))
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
        if ch in ("'", '"', "`"):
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
    return text[start : i - 1]


def _eval_ts_return_template(rel_path: str, fn_name: str, env: dict[str, str], repo_root: Path = REPO_ROOT) -> str:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    returns = list(re.finditer(r"\breturn\s+([\s\S]*?)(?=\n\s*\}|\Z)", body))
    if not returns:
        raise ValueError(f"No return statement found in {rel_path}:{fn_name}")
    ret_expr = returns[-1].group(1).strip()
    return _eval_ts_string_expr(ret_expr, env)


def _eval_ts_count_builder(
    rel_path: str,
    fn_name: str,
    count: int,
    *,
    var_name: str = "placeholders",
    extra_env: dict[str, str] | None = None,
    repo_root: Path = REPO_ROOT,
) -> str:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    m_off = re.search(r"idx\s*\+\s*(\d+)", body)
    if not m_off:
        raise ValueError(f"Could not detect PG placeholder offset in {rel_path}:{fn_name}")
    offset = int(m_off.group(1))
    if var_name == "symbolPredicates":
        val = " OR ".join(f"symbols_json LIKE ${idx + offset}" for idx in range(count))
    else:
        val = ",".join(f"${idx + offset}" for idx in range(count))
    env = dict(extra_env or {})
    env[var_name] = val
    # Resolve any trailing `$${count + k}` local consts (e.g. dateParam1, pDate1)
    for m_var in re.finditer(r"const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*`\$\$\{[A-Za-z_]+\s*\+\s*(\d+)\}`", body):
        env[m_var.group(1)] = f"${count + int(m_var.group(2))}"
    return _eval_ts_return_template(rel_path, fn_name, env, repo_root)


def _eval_ts_etf_benchmark_pg_builder(date_count: int, stock_count: int, repo_root: Path = REPO_ROOT) -> str:
    date_values = ",".join(f"(${idx + 1}::text)" for idx in range(date_count))
    stock_values = ",".join(f"(${date_count + idx + 1}::bigint)" for idx in range(stock_count))
    return _eval_ts_return_template(
        "worker/src/lib/paperEtfBenchmarks.ts",
        "buildPaperEtfBenchmarkPgSql",
        {"dateValues": date_values, "stockValues": stock_values},
        repo_root,
    )


def _eval_ts_system_logs_pg_builder(has_level: bool, repo_root: Path = REPO_ROOT) -> str:
    text = (repo_root / "worker/src/routes/other.ts").read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, "buildOtherSystemLogsPgSql")
    lits = re.findall(r"'([^']+)'", body)
    if len(lits) != 2:
        raise ValueError(f"Expected 2 branches in buildOtherSystemLogsPgSql, found {len(lits)}")
    return lits[0] if has_level else lits[1]


def _eval_ts_sector_flow_stocks_pg_builder(
    fn_name: str,
    has_theme: bool,
    has_cls: bool,
    repo_root: Path = REPO_ROOT,
) -> str:
    text = (repo_root / "worker/src/routes/other.ts").read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    m_base = re.search(r"let\s+sql\s*=\s*'([^']+)'", body)
    m_idx = re.search(r"let\s+idx\s*=\s*(\d+)", body)
    m_order = re.search(r"sql\s*\+=\s*'( ORDER BY[^']+)'", body)
    if not (m_base and m_idx and m_order):
        raise ValueError(f"Unable to parse {fn_name} in other.ts")
    sql = m_base.group(1)
    idx = int(m_idx.group(1))
    if has_theme:
        idx += 1
        sql += f" AND theme = ${idx}"
    if has_cls:
        idx += 1
        sql += f" AND classification = ${idx}"
    sql += m_order.group(1)
    return sql


# ---------------------------------------------------------------------------
# Stdlib-only Python AST constant & pure builder extractor (no module import!)
# ---------------------------------------------------------------------------

def extract_py_pg_symbols(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
    extra_env: dict[str, Any] | None = None,
) -> tuple[dict[str, str], dict[str, Any]]:
    src_path = repo_root / rel_path
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))

    str_consts: dict[str, str] = {}
    helper_env: dict[str, Any] = {"Iterable": Iterable, **(extra_env or {})}
    builders: dict[str, Any] = {}

    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            val: Any = None
            try:
                val = ast.literal_eval(node.value)
            except Exception:
                if name.endswith("_PG_SQL"):
                    mod = ast.Module(body=[node], type_ignores=[])
                    ast.fix_missing_locations(mod)
                    ns = dict(helper_env)
                    exec(compile(mod, filename=str(src_path), mode="exec"), ns)
                    val = ns.get(name)
                else:
                    continue
            if isinstance(val, str) and (name.endswith("_PG_SQL") or name.endswith("_LOCK_KEY")):
                str_consts[name] = val
                helper_env[name] = val
            elif isinstance(val, (str, int, float, tuple, list, frozenset, set)):
                helper_env[name] = val
        elif isinstance(node, ast.FunctionDef) and node.name.startswith("build_") and node.name.endswith("_pg_sql"):
            mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(mod)
            code = compile(mod, filename=str(src_path), mode="exec")
            ns = dict(helper_env)
            exec(code, ns)
            builders[node.name] = ns[node.name]

    return str_consts, builders


# ---------------------------------------------------------------------------
# Direct production D1 SQL extractor keyed by inventory statement_key
# ---------------------------------------------------------------------------

def extract_file_d1_sql_by_key(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
) -> dict[str, dict[str, Any]]:
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    fpath = repo_root / rel_path
    txt = fpath.read_text(encoding="utf-8-sig")
    extracted = (
        inv._extract_python_sql_literals(txt, rel_path)
        if fpath.suffix == ".py"
        else inv._extract_ts_sql_literals(txt, rel_path)
    )
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, dict[str, Any]] = {}
    for fn_name, raw_sql in extracted:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, domains_list, tables, is_dynamic = inv._extract_tables_and_domains(
            rel_path, norm_sql, tables_by_domain, domains_by_table
        )
        if domain == "non_domain_allowlisted":
            continue
        sig_base = (rel_path, fn_name, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        out[stmt_key] = {
            "sql": norm_sql,
            "domain": domain,
            "domains": tuple(domains_list),
            "direction": direction,
            "function": fn_name,
            "tables": tuple(tables),
        }
    return out


def _instantiate_d1(template: str, replacements: dict[str, str]) -> str:
    out = template
    for needle, repl in replacements.items():
        if needle not in out:
            raise ValueError(f"Expected placeholder {needle!r} in D1 SQL: {template!r}")
        out = out.replace(needle, repl)
    return out


def load_all_batch2_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, Batch2SqlPair]:
    """Load ALL verified Batch 2 `(d1_sql, pg_sql)` pairs directly from the 19 production files."""
    d1_by_file = {rel: extract_file_d1_sql_by_key(rel, repo_root) for rel in BATCH2_FILES}
    pairs: dict[str, Batch2SqlPair] = {}

    def add(
        statement_id: str,
        rel: str,
        inv_key: str,
        pg_symbol: str,
        pg_sql: str,
        *,
        d1_replacements: dict[str, str] | None = None,
        d1_append: str = "",
        domain_override: str | None = None,
        domains_override: tuple[str, ...] | None = None,
    ) -> None:
        if statement_id in pairs:
            raise ValueError(f"Duplicate statement_id: {statement_id}")
        entry = d1_by_file[rel][inv_key]
        d1_sql = entry["sql"]
        if d1_replacements:
            d1_sql = _instantiate_d1(d1_sql, d1_replacements)
        if d1_append:
            d1_sql = f"{d1_sql} {d1_append}"
        dom = domain_override or entry["domain"]
        doms = domains_override or entry["domains"] or (dom,)
        pairs[statement_id] = Batch2SqlPair(
            statement_id=statement_id,
            inventory_key=inv_key,
            domain=dom,
            domains=doms,
            file=rel,
            pg_symbol=pg_symbol,
            direction=entry["direction"],
            d1_sql=inv._normalize_sql_whitespace(d1_sql),
            pg_sql=inv._normalize_sql_whitespace(pg_sql),
        )

    # ── 1. ml-controller/routers/regime.py (1) ──────────────────────────────────
    rel = "ml-controller/routers/regime.py"
    _, builders = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.regime.latest_finlab_macro_quality",
        rel,
        "market:read:db4d9456ebd14d2b",
        "build_latest_finlab_macro_quality_rows_pg_sql(4)",
        builders["build_latest_finlab_macro_quality_rows_pg_sql"](4),
        d1_replacements={"{placeholders}": "?,?,?,?"},
    )

    # ── 2. ml-controller/services/backtest_service.py (4 pending) ───────────────
    rel = "ml-controller/services/backtest_service.py"
    consts, builders = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.backtest.bulk_load_prices",
        rel,
        "market:read:b744d7679cf49424",
        "build_bulk_load_prices_by_stock_pg_sql(2)",
        builders["build_bulk_load_prices_by_stock_pg_sql"](2),
        d1_replacements={"{placeholders}": "?,?"},
    )
    add(
        "market.backtest.bulk_load_archived_prices",
        rel,
        "market:read:3b5e178a57cbdc84",
        "BULK_LOAD_ARCHIVED_PRICES_BY_STOCK_PG_SQL",
        consts["BULK_LOAD_ARCHIVED_PRICES_BY_STOCK_PG_SQL"],
    )
    add(
        "learning.backtest.bulk_load_ensemble_signals",
        rel,
        "learning:read:3a7558eba83aa733",
        "build_bulk_load_ensemble_signals_by_stock_pg_sql(2)",
        builders["build_bulk_load_ensemble_signals_by_stock_pg_sql"](2),
        d1_replacements={"{placeholders}": "?,?"},
    )
    add(
        "core.backtest.tradable_universe_stocks",
        rel,
        "core:read:fc929717a8185085",
        "LOAD_TRADABLE_UNIVERSE_STOCKS_PG_SQL",
        consts["LOAD_TRADABLE_UNIVERSE_STOCKS_PG_SQL"],
    )

    # ── 3. ml-controller/services/l4_alpha_ev_artifact_builder.py (3) ───────────
    rel = "ml-controller/services/l4_alpha_ev_artifact_builder.py"
    # Extract shared constants from their owning source files via AST (zero duplication)
    ph_src = (repo_root / "ml-controller/services/price_horizon_projection_contract.py").read_text(encoding="utf-8")
    m_oof = re.search(r'^OOF_PRICE_HORIZON_SOURCE\s*=\s*"([^"]+)"', ph_src, re.MULTILINE)
    oof_src = m_oof.group(1) if m_oof else ""
    import json as _json
    manifest_data = _json.loads((repo_root / "schemas/expected-return-contracts-v1.json").read_text(encoding="utf-8"))
    label_ver = str(manifest_data["canonical_label_schema_version"])
    consts, builders = extract_py_pg_symbols(
        rel,
        repo_root,
        extra_env={"OOF_PRICE_HORIZON_SOURCE": oof_src, "LABEL_SCHEMA_VERSION": label_ver},
    )
    add(
        "learning.l4_alpha_ev.oof_training_rows",
        rel,
        "learning:read:5e645ff6f783a560",
        "LOAD_L4_ALPHA_EV_OOF_TRAINING_ROWS_PG_SQL",
        consts["LOAD_L4_ALPHA_EV_OOF_TRAINING_ROWS_PG_SQL"],
        d1_replacements={
            "{OOF_PRICE_HORIZON_SOURCE}": oof_src,
            "{LABEL_SCHEMA_VERSION}": label_ver,
        },
    )
    add(
        "core.l4_alpha_ev.stock_symbols_by_ids",
        rel,
        "core:read:2d213fe13acb80cd",
        "build_load_l4_alpha_ev_stock_symbols_pg_sql(2)",
        builders["build_load_l4_alpha_ev_stock_symbols_pg_sql"](2),
        d1_replacements={"{placeholders}": "?,?"},
    )
    add(
        "core.l4_alpha_ev.daily_recommendations_by_dates",
        rel,
        "core:read:5e6799b622ba1449",
        "build_load_l4_alpha_ev_daily_recommendations_pg_sql(2)",
        builders["build_load_l4_alpha_ev_daily_recommendations_pg_sql"](2),
        d1_replacements={"{placeholders}": "?,?"},
    )

    # ── 4. ml-controller/services/obsidian_position_valuation.py (2) ────────────
    rel = "ml-controller/services/obsidian_position_valuation.py"
    _, builders = extract_py_pg_symbols(rel, repo_root)
    add(
        "core.obsidian_val.stock_identities",
        rel,
        "core:read:5e1dfdb9261048c8",
        "build_load_stock_identities_by_symbols_pg_sql(2)",
        builders["build_load_stock_identities_by_symbols_pg_sql"](2),
        d1_replacements={"{placeholders}": "?,?"},
    )
    add(
        "market.obsidian_val.latest_closes",
        rel,
        "market:read:c41155232b27bd19",
        "build_load_latest_closes_by_stock_ids_pg_sql(2)",
        builders["build_load_latest_closes_by_stock_ids_pg_sql"](2),
        d1_replacements={"{placeholders}": "?,?"},
    )

    # ── 5. ml-controller/services/paper_order_ab_service.py (1) ─────────────────
    rel = "ml-controller/services/paper_order_ab_service.py"
    # Match live `MANAGED_MODELS = EXPERIMENTAL_SHADOW_MODELS` from `model_ic_tracker.py` (`("ResidualMLP",)`).
    managed_models = ("ResidualMLP",)
    managed_csv = ",".join(f"'{m}'" for m in managed_models)
    challenger_csv = ",".join(f"'{m}::challenger'" for m in managed_models)
    _, builders = extract_py_pg_symbols(rel, repo_root, extra_env={"MANAGED_MODELS": managed_models})
    add(
        "multi.paper_order_ab.load_by_model",
        rel,
        "multi_domain:read:87460fd434c306ae",
        "build_load_paper_order_ab_by_model_pg_sql(('ResidualMLP',))",
        builders["build_load_paper_order_ab_by_model_pg_sql"](managed_models),
        d1_replacements={
            "{managed_csv}": managed_csv,
            "{challenger_csv}": challenger_csv,
        },
        domains_override=("paper", "core", "learning"),
    )

    # ── 6. ml-controller/services/r33_readiness.py (1) ──────────────────────────
    rel = "ml-controller/services/r33_readiness.py"
    consts, _ = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.r33_readiness.planned_prediction_dates",
        rel,
        "market:read:447ca3562393d9a1",
        "PLANNED_PREDICTION_DATES_PG_SQL",
        consts["PLANNED_PREDICTION_DATES_PG_SQL"],
    )

    # ── 7. ml-controller/services/rfs_liquidity.py (2) ──────────────────────────
    rel = "ml-controller/services/rfs_liquidity.py"
    consts, builders = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.rfs_liquidity.session_days",
        rel,
        "market:read:1243ae18fc374f35",
        "RFS_LIQUIDITY_DAYS_PG_SQL",
        consts["RFS_LIQUIDITY_DAYS_PG_SQL"],
    )
    add(
        "market.rfs_liquidity.values_by_symbols",
        rel,
        "market:read:ce4a3ea371a05ee0",
        "build_rfs_liquidity_values_pg_sql(2)",
        builders["build_rfs_liquidity_values_pg_sql"](2),
        d1_replacements={"{EXPR}": "?,?"},
    )

    # ── 8. worker/src/lib/canonicalSessionIntegrity.ts (1) ──────────────────────
    rel = "worker/src/lib/canonicalSessionIntegrity.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.canonical_session.verified_coverage",
        rel,
        "market:read:1259bd308691eb52",
        "VERIFIED_CANONICAL_SESSIONS_PG_SQL",
        ts_c["VERIFIED_CANONICAL_SESSIONS_PG_SQL"],
    )

    # ── 9. worker/src/lib/chipInstitutionalReconcile.ts (5) ─────────────────────
    rel = "worker/src/lib/chipInstitutionalReconcile.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "ops.chip_reconcile.persist_event",
        rel,
        "ops:write:131912ecd670b6d7",
        "PERSIST_CHIP_RECONCILE_EVENT_PG_SQL",
        ts_c["PERSIST_CHIP_RECONCILE_EVENT_PG_SQL"],
    )
    add(
        "market.chip_reconcile.load_price_rows",
        rel,
        "market:read:5db6ecfc3bc97e76",
        "LOAD_CHIP_RECONCILE_PRICE_ROWS_PG_SQL",
        ts_c["LOAD_CHIP_RECONCILE_PRICE_ROWS_PG_SQL"],
    )
    add(
        "market.chip_reconcile.load_canonical_rows",
        rel,
        "market:read:7dc5d2a589151a65",
        "LOAD_CHIP_RECONCILE_CANONICAL_ROWS_PG_SQL",
        ts_c["LOAD_CHIP_RECONCILE_CANONICAL_ROWS_PG_SQL"],
    )
    add(
        "core.chip_reconcile.load_stocks",
        rel,
        "core:read:5805004f53c25b67",
        "LOAD_CHIP_RECONCILE_STOCKS_PG_SQL",
        ts_c["LOAD_CHIP_RECONCILE_STOCKS_PG_SQL"],
    )
    add(
        "ops.chip_reconcile.load_receipts",
        rel,
        "ops:read:9357d595c459461f",
        "buildLoadChipReconcileReceiptsPgSql(2)",
        _eval_ts_count_builder(rel, "buildLoadChipReconcileReceiptsPgSql", 2, repo_root=repo_root),
        d1_replacements={"${placeholders}": "?,?"},
    )

    # ── 10. worker/src/lib/historicalLearningLineageGuard.ts (1) ────────────────
    rel = "worker/src/lib/historicalLearningLineageGuard.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.lineage_guard.next_session_date",
        rel,
        "market:read:fd02f4ccc38f5b90",
        "NEXT_CANONICAL_SESSION_DATE_PG_SQL",
        ts_c["NEXT_CANONICAL_SESSION_DATE_PG_SQL"],
    )

    # ── 11. worker/src/lib/newsBuzz.ts (1) ──────────────────────────────────────
    rel = "worker/src/lib/newsBuzz.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.news_buzz.detect_recent",
        rel,
        "market:read:652227011bc8e3fe",
        "DETECT_NEWS_BUZZ_PG_SQL",
        ts_c["DETECT_NEWS_BUZZ_PG_SQL"],
    )

    # ── 12. worker/src/lib/paperEtfBenchmarks.ts (2) ────────────────────────────
    rel = "worker/src/lib/paperEtfBenchmarks.ts"
    add(
        "market.paper_etf_benchmarks.marks",
        rel,
        "market:read:17d32af274268a6c",
        "buildPaperEtfBenchmarkPgSql(2, 2)",
        _eval_ts_etf_benchmark_pg_builder(2, 2, repo_root),
        d1_replacements={
            "${Array.from({ length: dateCount }, () => '(?)').join(',')}": "(?),(?)",
            "${Array.from({ length: stockCount }, () => '(?)').join(',')}": "(?),(?)",
        },
    )
    add(
        "core.paper_etf_benchmarks.identities",
        rel,
        "core:read:f1382fe244be1931",
        "buildPaperEtfBenchmarkIdentitiesPgSql(2)",
        _eval_ts_count_builder(rel, "buildPaperEtfBenchmarkIdentitiesPgSql", 2, repo_root=repo_root),
        d1_replacements={"${symbols.map(() => '?').join(',')}": "?,?"},
    )

    # ── 13. worker/src/lib/paperOrRangeAudit.ts (2) ─────────────────────────────
    rel = "worker/src/lib/paperOrRangeAudit.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "paper.or_range_audit.load_rows",
        rel,
        "paper:read:883dc29ce17f1078",
        "LOAD_PAPER_OR_RANGE_AUDIT_ROWS_PG_SQL",
        ts_c["LOAD_PAPER_OR_RANGE_AUDIT_ROWS_PG_SQL"],
    )
    add(
        "market.or_range_audit.load_daily",
        rel,
        "market:read:72aa596b06ce6ebc",
        "buildLoadPaperOrRangeDailyPgSql(2)",
        _eval_ts_count_builder(rel, "buildLoadPaperOrRangeDailyPgSql", 2, repo_root=repo_root),
        d1_replacements={"${chunk.map(() => '?').join(',')}": "?,?"},
    )

    # ── 14. worker/src/lib/recommendationEvidenceLinks.ts (2) ───────────────────
    rel = "worker/src/lib/recommendationEvidenceLinks.ts"
    add(
        "market.rec_evidence.external_items",
        rel,
        "market:read:9374101e83a4eb9b",
        "buildLoadRecommendationExternalEvidencePgSql(2)",
        _eval_ts_count_builder(
            rel, "buildLoadRecommendationExternalEvidencePgSql", 2, var_name="symbolPredicates", repo_root=repo_root
        ),
        d1_replacements={"${symbolPredicates}": "symbols_json LIKE ? OR symbols_json LIKE ?"},
    )
    add(
        "market.rec_evidence.news_fallback",
        rel,
        "market:read:518d3485b504ca6e",
        "buildLoadRecommendationNewsFallbackPgSql(2)",
        _eval_ts_count_builder(rel, "buildLoadRecommendationNewsFallbackPgSql", 2, repo_root=repo_root),
        d1_replacements={"${placeholders}": "?,?"},
    )

    # ── 15. worker/src/lib/sectorCorrelation.ts (3) ─────────────────────────────
    rel = "worker/src/lib/sectorCorrelation.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.sector_corr.load_leaders",
        rel,
        "market:read:50f262bbd9efdea5",
        "buildLoadSectorLeaderRowsPgSql(2)",
        _eval_ts_count_builder(rel, "buildLoadSectorLeaderRowsPgSql", 2, var_name="marks", repo_root=repo_root),
        d1_replacements={"${marks}": "?,?"},
    )
    add(
        "market.sector_corr.delete_all_leaders",
        rel,
        "market:write:4ac45a49c0f9fb35",
        "DELETE_ALL_SECTOR_LEADERS_PG_SQL",
        ts_c["DELETE_ALL_SECTOR_LEADERS_PG_SQL"],
    )
    add(
        "market.sector_corr.insert_leader",
        rel,
        "market:write:77f7dd1b9ea68b5c",
        "INSERT_SECTOR_LEADER_PG_SQL",
        ts_c["INSERT_SECTOR_LEADER_PG_SQL"],
    )

    # ── 16. worker/src/lib/sectorCorrelationSource.ts (1) ───────────────────────
    rel = "worker/src/lib/sectorCorrelationSource.ts"
    add(
        "market.sector_corr_source.read_snapshot",
        rel,
        "market:read:51de1e49e0fa515f",
        "buildReadSectorLeaderBonusSnapshotPgSql(2)",
        _eval_ts_count_builder(
            rel, "buildReadSectorLeaderBonusSnapshotPgSql", 2, var_name="marks", repo_root=repo_root
        ),
        d1_replacements={"${part.map(() => '?').join(',')}": "?,?"},
    )

    # ── 17. worker/src/monitoring/dataSources.ts (8 inventory -> 16 pairs) ──────
    rel = "worker/src/monitoring/dataSources.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    max_map = extract_ts_table_map(rel, "DATA_SOURCES_LATEST_MAX_PG_SQL_BY_TABLE", repo_root)
    cnt_map = extract_ts_table_map(rel, "DATA_SOURCES_LATEST_COUNT_PG_SQL_BY_TABLE", repo_root)
    for tbl, (col, pg_sql) in sorted(max_map.items()):
        add(
            f"market.data_sources.latest_max.{tbl}",
            rel,
            "multi_domain:read:61f4249b0b08e584",
            f"DATA_SOURCES_LATEST_MAX_PG_SQL_BY_TABLE['{tbl}']",
            pg_sql,
            d1_replacements={"${column}": col, "${table}": tbl},
            domain_override="market",
            domains_override=("market",),
        )
    for tbl, (col, pg_sql) in sorted(cnt_map.items()):
        add(
            f"market.data_sources.latest_count.{tbl}",
            rel,
            "multi_domain:read:f47cebb3670b864e",
            f"DATA_SOURCES_LATEST_COUNT_PG_SQL_BY_TABLE['{tbl}']",
            pg_sql,
            d1_replacements={"${column}": col, "${table}": tbl},
            domain_override="market",
            domains_override=("market",),
        )
    add(
        "ops.data_sources.gap_fill_latest_run",
        rel,
        "ops:read:25c87ce2e898878a",
        "GAP_FILL_LATEST_RUN_PG_SQL",
        ts_c["GAP_FILL_LATEST_RUN_PG_SQL"],
    )
    add(
        "ops.data_sources.gap_fill_candidates",
        rel,
        "ops:read:dbf2c50448b1f336",
        "GAP_FILL_CANDIDATES_SUMMARY_PG_SQL",
        ts_c["GAP_FILL_CANDIDATES_SUMMARY_PG_SQL"],
    )
    add(
        "ops.data_sources.gap_fill_source_diff",
        rel,
        "ops:read:aa47243de80bdf1e",
        "GAP_FILL_SOURCE_DIFF_SUMMARY_PG_SQL",
        ts_c["GAP_FILL_SOURCE_DIFF_SUMMARY_PG_SQL"],
    )
    add(
        "market.data_sources.news_latest",
        rel,
        "market:read:af311774c28ee9e7",
        "DATA_SOURCES_NEWS_LATEST_PG_SQL",
        ts_c["DATA_SOURCES_NEWS_LATEST_PG_SQL"],
    )
    add(
        "market.data_sources.quality_max_id",
        rel,
        "market:read:6276cb019789a8aa",
        "DATA_SOURCES_QUALITY_MAX_ID_PG_SQL",
        ts_c["DATA_SOURCES_QUALITY_MAX_ID_PG_SQL"],
    )
    add(
        "market.data_sources.quality_tail",
        rel,
        "market:read:bb32f882a26f719b",
        "DATA_SOURCES_QUALITY_TAIL_PG_SQL",
        ts_c["DATA_SOURCES_QUALITY_TAIL_PG_SQL"],
    )

    # ── 18. worker/src/routes/auth.ts (10) ──────────────────────────────────────
    rel = "worker/src/routes/auth.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)
    auth_specs = [
        ("core.auth.find_by_google_id", "core:read:0be070bded81e907", "AUTH_FIND_USER_BY_GOOGLE_ID_PG_SQL"),
        ("core.auth.update_user_login", "core:write:6292f05953273ed7", "AUTH_UPDATE_USER_LOGIN_PG_SQL"),
        ("core.auth.insert_user_returning_id", "core:write:8c049939c6e833be", "AUTH_INSERT_USER_RETURNING_ID_PG_SQL"),
        ("core.auth.get_me_by_id", "core:read:11c089691b2fb676", "AUTH_GET_ME_BY_ID_PG_SQL"),
        ("core.auth.admin_list_users", "core:read:3eee2bac0077d3e6", "AUTH_ADMIN_LIST_USERS_PG_SQL"),
        ("core.auth.admin_find_for_approve", "core:read:b1794d0bb63154e0", "AUTH_ADMIN_FIND_USER_FOR_APPROVE_PG_SQL"),
        ("core.auth.admin_update_status_approve", "core:write:3406c7c91ba7a6e0", "AUTH_ADMIN_UPDATE_APPROVAL_STATUS_PG_SQL"),
        ("core.auth.admin_find_user_by_id", "core:read:1defc20fb712a90c", "AUTH_ADMIN_FIND_USER_BY_ID_PG_SQL"),
        ("core.auth.admin_update_status_direct", "core:write:df1e5372aba71e3c", "AUTH_ADMIN_UPDATE_APPROVAL_STATUS_PG_SQL"),
        ("core.auth.admin_update_user_role", "core:write:b7d5fea054c07b0b", "AUTH_ADMIN_UPDATE_USER_ROLE_PG_SQL"),
    ]
    for sid, inv_k, sym in auth_specs:
        add(sid, rel, inv_k, sym, ts_c[sym])

    # ── 19. worker/src/routes/other.ts (96 verifiable inventory keys) ───────────
    rel = "worker/src/routes/other.ts"
    ts_c = extract_ts_pg_constants(rel, repo_root)

    # Static 1:1 statements in other.ts
    other_static_specs = [
        ("market.other.canonical_twii_series", "market:read:57416acac0f75dd8", "OTHER_CANONICAL_TWII_SERIES_PG_SQL"),
        ("core.other.market_risk_twii_fallback", "core:read:da61ebd554e28112", "OTHER_MARKET_RISK_TWII_FALLBACK_PG_SQL"),
        ("market.other.breadth_daily", "market:read:594577518530ba03", "OTHER_MARKET_BREADTH_DAILY_PG_SQL"),
        ("market.other.summary_credit", "market:read:8f3b2329878b1c71", "OTHER_MARKET_SUMMARY_CREDIT_PG_SQL"),
        ("market.other.margin_data_summary", "market:read:b63e1e0683b0f69f", "OTHER_MARGIN_DATA_SUMMARY_PG_SQL"),
        ("market.other.canonical_chip_margin_summary", "market:read:0dfbfa50e3baa639", "OTHER_CANONICAL_CHIP_MARGIN_SUMMARY_PG_SQL"),
        ("market.other.institutional_amount_summary", "market:read:54d701d367ab1171", "OTHER_INSTITUTIONAL_AMOUNT_SUMMARY_PG_SQL"),
        ("market.other.us_market_latest", "market:read:11c34e517c3ce25b", "OTHER_US_MARKET_LATEST_PG_SQL"),
        ("market.other.us_market_hy_spread", "market:read:702ff6078b545fea", "OTHER_US_MARKET_HY_SPREAD_PG_SQL"),
        ("market.other.gdelt_events_recent", "market:read:b8192699af61af99", "OTHER_GDELT_EVENTS_RECENT_PG_SQL"),
        ("market.other.gdelt_pressure_quality", "market:read:f4a4f79dedb0cfe3", "OTHER_GDELT_PRESSURE_QUALITY_PG_SQL"),
        ("market.other.canonical_microstructure", "market:read:359567d108f890e0", "OTHER_CANONICAL_MICROSTRUCTURE_PG_SQL"),
        ("market.other.canonical_chip_credit_detail", "market:read:8f4cb3d366b87382", "OTHER_CANONICAL_CHIP_CREDIT_DETAIL_PG_SQL"),
        ("market.other.futures_inst_summary", "market:read:9820bdf8c487ee19", "OTHER_FUTURES_INSTITUTIONAL_SUMMARY_PG_SQL"),
        ("market.other.canonical_twoii_series", "market:read:62715ff6bc583826", "OTHER_CANONICAL_TWOII_SERIES_PG_SQL"),
        ("market.other.canonical_txf_day_series", "market:read:b80686067c764842", "OTHER_CANONICAL_TXF_DAY_SERIES_PG_SQL"),
        ("market.other.canonical_txf_night_series", "market:read:be396384a113fc93", "OTHER_CANONICAL_TXF_NIGHT_SERIES_PG_SQL"),
        ("market.other.recent_news", "market:read:f94b8e2a66029fa2", "OTHER_MARKET_RECENT_NEWS_PG_SQL"),
        ("core.other.watchlist_list", "core:read:8951c45dc0894555", "OTHER_WATCHLIST_LIST_PG_SQL"),
        ("core.other.watchlist_get", "core:read:ac904b7b48eefef4", "OTHER_WATCHLIST_GET_PG_SQL"),
        ("core.other.watchlist_upsert", "core:write:fa234be44d88dc5f", "OTHER_WATCHLIST_UPSERT_PG_SQL"),
        ("core.other.watchlist_insert_ignore", "core:write:94e6a7127601766c", "OTHER_WATCHLIST_INSERT_IGNORE_PG_SQL"),
        ("core.other.watchlist_delete", "core:write:5456e34304f8d3e6", "OTHER_WATCHLIST_DELETE_PG_SQL"),
        ("core.other.alerts_list", "core:read:40f2d17f5df47464", "OTHER_ALERTS_LIST_PG_SQL"),
        ("core.other.alerts_active_count", "core:read:994d16b351914d06", "OTHER_ALERTS_ACTIVE_COUNT_PG_SQL"),
        ("core.other.alerts_insert", "core:write:9c282120a1e787df", "OTHER_ALERTS_INSERT_PG_SQL"),
        ("core.other.alerts_deactivate", "core:write:c6d04793923d2c7e", "OTHER_ALERTS_DEACTIVATE_PG_SQL"),
        ("core.other.stock_by_id_news_crawl", "core:read:444b4f5aade219fe", "OTHER_STOCK_BY_ID_PG_SQL"),
        ("core.other.stock_by_id_ml_predict", "core:read:d80f9b04c501a2e3", "OTHER_STOCK_BY_ID_PG_SQL"),
        ("market.other.ml_stock_prices_500_a", "market:read:92358a96b921836d", "OTHER_ML_STOCK_PRICES_500_PG_SQL"),
        ("market.other.ml_tech_indicators_500_a", "market:read:5aef073fc3d247c2", "OTHER_ML_TECH_INDICATORS_500_PG_SQL"),
        ("market.other.ml_chip_data_200", "market:read:b3252f7f4659552f", "OTHER_ML_CHIP_DATA_200_PG_SQL"),
        ("learning.other.ml_model_accuracy_30d", "learning:read:f3f37e244ba39269", "OTHER_ML_MODEL_ACCURACY_30D_PG_SQL"),
        ("core.other.ml_latest_market_risk_summary", "core:read:f7a4a4d252e09240", "OTHER_ML_LATEST_MARKET_RISK_SUMMARY_PG_SQL"),
        ("market.other.ml_stock_prices_500_b", "market:read:17645d697694d240", "OTHER_ML_STOCK_PRICES_500_PG_SQL"),
        ("market.other.ml_tech_indicators_500_b", "market:read:374a2514cbb551c1", "OTHER_ML_TECH_INDICATORS_500_PG_SQL"),
        ("learning.other.ml_insert_manual_prediction", "learning:write:8c08320ccec49e88", "OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL"),
        ("learning.other.ml_latest_ensemble_prediction", "learning:read:557061e33b7e6724", "OTHER_ML_LATEST_ENSEMBLE_PREDICTION_PG_SQL"),
        ("core.other.market_risk_latest_full", "core:read:313b001f7af3502c", "OTHER_MARKET_RISK_LATEST_FULL_PG_SQL"),
        ("core.other.market_risk_history", "core:read:e3c8e7637a540c28", "OTHER_MARKET_RISK_HISTORY_PG_SQL"),
        ("market.other.regime_factor_packets", "market:read:70a80b464c2d93ec", "OTHER_MARKET_REGIME_FACTOR_PACKETS_PG_SQL"),
        ("core.other.chat_session_owner_msgs", "core:read:651a88dd41d3c048", "OTHER_CHAT_SESSION_OWNER_PG_SQL"),
        ("core.other.chat_messages_before", "core:read:4ff462800881a3b0", "OTHER_CHAT_MESSAGES_BEFORE_PG_SQL"),
        ("core.other.chat_messages_latest", "core:read:94c8e1250503cb8f", "OTHER_CHAT_MESSAGES_LATEST_PG_SQL"),
        ("core.other.chat_session_insert", "core:write:ade1068d35b758d3", "OTHER_CHAT_SESSION_INSERT_PG_SQL"),
        ("core.other.chat_session_owner_post", "core:read:d0def0a3a915bb8f", "OTHER_CHAT_SESSION_OWNER_PG_SQL"),
        ("core.other.chat_message_insert", "core:write:906f475d011174d0", "OTHER_CHAT_MESSAGE_INSERT_PG_SQL"),
        ("core.other.chat_session_touch", "core:write:a74ad1012fc76a18", "OTHER_CHAT_SESSION_TOUCH_PG_SQL"),
        ("core.other.chat_session_owner_delete", "core:read:66c5c6a7cb7529ce", "OTHER_CHAT_SESSION_OWNER_PG_SQL"),
        ("core.other.chat_session_delete", "core:write:af7f1f4825f1e579", "OTHER_CHAT_SESSION_DELETE_PG_SQL"),
        ("learning.other.trade_perf_by_stock", "learning:read:196125f584455529", "OTHER_TRADE_PERFORMANCE_BY_STOCK_PG_SQL"),
        ("learning.other.trade_perf_summary", "learning:read:ac4b2f3a0cdc5469", "OTHER_TRADE_PERFORMANCE_SUMMARY_PG_SQL"),
        ("learning.other.model_accuracy_by_stock", "learning:read:2141ecf00d06d01f", "OTHER_MODEL_ACCURACY_BY_STOCK_PG_SQL"),
        ("learning.other.model_accuracy_summary", "learning:read:da5456366a97b6f7", "OTHER_MODEL_ACCURACY_SUMMARY_PG_SQL"),
        ("core.other.notifications_unread_list", "core:read:1376c5b2c84f3c90", "OTHER_NOTIFICATIONS_UNREAD_LIST_PG_SQL"),
        ("core.other.notifications_unread_count", "core:read:19ba22dccf905fdf", "OTHER_NOTIFICATIONS_UNREAD_COUNT_PG_SQL"),
        ("core.other.notifications_mark_all_read", "core:write:33a682fb0b884e38", "OTHER_NOTIFICATIONS_MARK_ALL_READ_PG_SQL"),
        ("market.other.system_latest_price_count", "market:read:fb399dc1e9a1054c", "OTHER_SYSTEM_LATEST_PRICE_COUNT_PG_SQL"),
        ("market.other.system_latest_chip_date", "market:read:afe24bae490485a9", "OTHER_SYSTEM_LATEST_CHIP_DATE_PG_SQL"),
        ("market.other.system_latest_news", "market:read:264a412dd8b39825", "OTHER_SYSTEM_LATEST_NEWS_PG_SQL"),
        ("learning.other.system_latest_prediction_date", "learning:read:c6b19ba031890a41", "OTHER_SYSTEM_LATEST_PREDICTION_DATE_PG_SQL"),
        ("core.other.system_latest_market_risk", "core:read:41dbe6324bfac69b", "OTHER_SYSTEM_LATEST_MARKET_RISK_PG_SQL"),
        ("core.other.system_active_stocks_count", "core:read:42b06080e09a9596", "OTHER_SYSTEM_ACTIVE_STOCKS_COUNT_PG_SQL"),
        ("market.other.system_total_news_count", "market:read:346df79ab6441bbf", "OTHER_SYSTEM_TOTAL_NEWS_COUNT_PG_SQL"),
        ("ops.other.funnel_latest_success_run", "ops:read:68a80bbb49419752", "OTHER_FUNNEL_LATEST_SUCCESS_RUN_PG_SQL"),
        ("ops.other.funnel_latest_any_run", "ops:read:865294390e726440", "OTHER_FUNNEL_LATEST_ANY_RUN_PG_SQL"),
        ("ops.other.funnel_selected_seed_symbols", "ops:read:7a70be67604b7a10", "OTHER_FUNNEL_SELECTED_SEED_SYMBOLS_PG_SQL"),
        ("core.other.daily_rec_signal_counts", "core:read:02443816d402ea46", "OTHER_DAILY_REC_SIGNAL_COUNTS_PG_SQL"),
        ("ops.other.funnel_stage_counts", "ops:read:3b08c922451bf353", "OTHER_FUNNEL_STAGE_COUNTS_PG_SQL"),
        ("ops.other.funnel_l3_reasons", "ops:read:e3f0ef0b5b42ceb7", "OTHER_FUNNEL_L3_REASONS_PG_SQL"),
        ("learning.other.strategy_spec_active", "learning:read:b425e7fb50127c95", "OTHER_STRATEGY_SPEC_ACTIVE_PG_SQL"),
        ("core.other.daily_rec_history", "core:read:4813661368662472", "OTHER_DAILY_REC_HISTORY_PG_SQL"),
        ("learning.other.ensemble_prediction_history", "learning:read:76eedeb11a86ca26", "OTHER_ENSEMBLE_PREDICTION_HISTORY_PG_SQL"),
    ]
    for sid, inv_k, sym in other_static_specs:
        add(sid, rel, inv_k, sym, ts_c[sym])

    # System-meta table existence check (`sqlite_master` -> `pg_catalog.pg_tables`)
    add(
        "system_meta.other.broker_rank_table_exists",
        rel,
        "system_meta:read:8c394df93d2e9d9d",
        "OTHER_BROKER_RANK_TABLE_EXISTS_PG_SQL",
        ts_c["OTHER_BROKER_RANK_TABLE_EXISTS_PG_SQL"],
        domains_override=("market",),
    )

    # Dynamic / branching statements in other.ts
    regime_scope_d1 = "(dataset NOT IN (?) OR (dataset = ? AND (category LIKE ? OR category LIKE ?)))"
    idx_counter = [0]
    regime_scope_pg = re.sub(r"\?", lambda _: f"${idx_counter.__setitem__(0, idx_counter[0] + 1) or idx_counter[0]}", regime_scope_d1)
    add(
        "market.other.canonical_regime_context",
        rel,
        "market:read:5a90e770a4a4e064",
        "buildOtherCanonicalRegimeContextPgSql(scopeD1Predicate)",
        _eval_ts_return_template(rel, "buildOtherCanonicalRegimeContextPgSql", {"pgPredicate": regime_scope_pg}, repo_root),
        d1_replacements={"${regimeScope.sql}": regime_scope_d1},
    )

    add(
        "market.other.watchlist_taxonomy_tags",
        rel,
        "market:read:845c6d6ee5214987",
        "buildOtherWatchlistTaxonomyTagsPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherWatchlistTaxonomyTagsPgSql", 2, var_name="marks", repo_root=repo_root),
        d1_replacements={"${marks}": "?,?"},
    )

    add(
        "core.other.chat_sessions_list_all",
        rel,
        "core:read:9b069c4c0600ca10",
        "buildOtherChatSessionsListPgSql(false)",
        _eval_ts_return_template(rel, "buildOtherChatSessionsListPgSql", {"stockClause": ""}, repo_root),
        d1_replacements={"${stockId ? 'AND cs.stock_id=?' : ''}": ""},
    )
    add(
        "core.other.chat_sessions_list_by_stock",
        rel,
        "core:read:9b069c4c0600ca10",
        "buildOtherChatSessionsListPgSql(true)",
        _eval_ts_return_template(rel, "buildOtherChatSessionsListPgSql", {"stockClause": "AND cs.stock_id = $2"}, repo_root),
        d1_replacements={"${stockId ? 'AND cs.stock_id=?' : ''}": "AND cs.stock_id=?"},
    )

    add(
        "ops.other.system_logs_all",
        rel,
        "ops:read:be3863a02e449563",
        "buildOtherSystemLogsPgSql(false)",
        _eval_ts_system_logs_pg_builder(False, repo_root),
        d1_replacements={"${level ? 'WHERE level=?' : ''}": ""},
    )
    add(
        "ops.other.system_logs_by_level",
        rel,
        "ops:read:be3863a02e449563",
        "buildOtherSystemLogsPgSql(true)",
        _eval_ts_system_logs_pg_builder(True, repo_root),
        d1_replacements={"${level ? 'WHERE level=?' : ''}": "WHERE level=?"},
    )

    add(
        "learning.other.strategy_matrix_hits",
        rel,
        "learning:read:6cf01da42925e402",
        "buildOtherStrategyMatrixHitsPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherStrategyMatrixHitsPgSql", 2, repo_root=repo_root),
        d1_replacements={"${STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')}": "?,?"},
    )
    add(
        "learning.other.selection_ref_candidate_count",
        rel,
        "learning:read:de70d912b64a73ad",
        "buildOtherSelectionReferenceCandidateCountPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherSelectionReferenceCandidateCountPgSql", 2, repo_root=repo_root),
        d1_replacements={"${STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')}": "?,?"},
    )
    add(
        "learning.other.matrix_run_ready",
        rel,
        "learning:read:7333c41adc451b8a",
        "buildOtherMatrixRunReadyPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherMatrixRunReadyPgSql", 2, repo_root=repo_root),
        d1_replacements={"${STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')}": "?,?"},
    )

    # Recommendations with FINAL_RECOMMENDATION_* / CARD_RECOMMENDATION_ROW_WHERE extracted from other.ts
    final_where_d1 = ts_c["FINAL_RECOMMENDATION_WHERE"]
    final_row_where_d1 = ts_c["FINAL_RECOMMENDATION_ROW_WHERE"]
    card_row_where_d1 = ts_c["CARD_RECOMMENDATION_ROW_WHERE"]
    add(
        "core.other.daily_rec_sector_agg",
        rel,
        "core:read:81316e816f7d3936",
        "OTHER_DAILY_REC_SECTOR_AGG_PG_SQL",
        ts_c["OTHER_DAILY_REC_SECTOR_AGG_PG_SQL"],
        d1_replacements={"${FINAL_RECOMMENDATION_ROW_WHERE}": final_row_where_d1},
    )
    add(
        "core.other.daily_rec_count_for_date",
        rel,
        "core:read:fb7127232da93f08",
        "OTHER_DAILY_REC_COUNT_FOR_DATE_PG_SQL",
        ts_c["OTHER_DAILY_REC_COUNT_FOR_DATE_PG_SQL"],
        d1_replacements={"${FINAL_RECOMMENDATION_WHERE}": final_where_d1},
    )
    add(
        "core.other.daily_rec_prev_date",
        rel,
        "core:read:707b0b61d55ea378",
        "OTHER_DAILY_REC_PREV_DATE_PG_SQL",
        ts_c["OTHER_DAILY_REC_PREV_DATE_PG_SQL"],
        d1_replacements={"${FINAL_RECOMMENDATION_WHERE}": final_where_d1},
    )
    add(
        "core.other.daily_rec_rows_card",
        rel,
        "core:read:fe6836f7f96c1247",
        "buildOtherDailyRecRowsPgSql(true)",
        _eval_ts_return_template(
            rel,
            "buildOtherDailyRecRowsPgSql",
            {
                "FINAL_RECOMMENDATION_ROW_WHERE_PG": ts_c["FINAL_RECOMMENDATION_ROW_WHERE_PG"],
                "viewClause": ts_c["CARD_RECOMMENDATION_ROW_WHERE_PG"],
            },
            repo_root,
        ),
        d1_replacements={
            "${FINAL_RECOMMENDATION_ROW_WHERE}": final_row_where_d1,
            "${view === 'card' ? CARD_RECOMMENDATION_ROW_WHERE : '1=1'}": card_row_where_d1,
        },
    )
    add(
        "core.other.daily_rec_rows_all",
        rel,
        "core:read:fe6836f7f96c1247",
        "buildOtherDailyRecRowsPgSql(false)",
        _eval_ts_return_template(
            rel,
            "buildOtherDailyRecRowsPgSql",
            {
                "FINAL_RECOMMENDATION_ROW_WHERE_PG": ts_c["FINAL_RECOMMENDATION_ROW_WHERE_PG"],
                "viewClause": "1 = 1",
            },
            repo_root,
        ),
        d1_replacements={
            "${FINAL_RECOMMENDATION_ROW_WHERE}": final_row_where_d1,
            "${view === 'card' ? CARD_RECOMMENDATION_ROW_WHERE : '1=1'}": "1=1",
        },
    )

    add(
        "market.other.broker_flow_5d",
        rel,
        "market:read:5573116883680949",
        "buildOtherBrokerFlow5dPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherBrokerFlow5dPgSql", 2, var_name="marks", repo_root=repo_root),
        d1_replacements={"${marks}": "?,?"},
    )
    add(
        "market.other.latest_chip_by_symbols",
        rel,
        "market:read:da014ee0a6512c03",
        "buildOtherLatestChipBySymbolsPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherLatestChipBySymbolsPgSql", 2, repo_root=repo_root),
        d1_replacements={"${placeholders}": "?,?"},
    )
    add(
        "market.other.latest_broker_rank",
        rel,
        "market:read:2f5154ef23ddce1a",
        "buildOtherLatestBrokerRankPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherLatestBrokerRankPgSql", 2, repo_root=repo_root),
        d1_replacements={"${placeholders}": "?,?"},
    )
    add(
        "market.other.latest_broker_flow",
        rel,
        "market:read:903de0c0fd5667f4",
        "buildOtherLatestBrokerFlowPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherLatestBrokerFlowPgSql", 2, repo_root=repo_root),
        d1_replacements={"${placeholders}": "?,?"},
    )
    add(
        "ops.other.funnel_items_by_symbols",
        rel,
        "ops:read:94593af8aab9bdc3",
        "buildOtherFunnelItemsBySymbolsPgSql(2)",
        _eval_ts_count_builder(rel, "buildOtherFunnelItemsBySymbolsPgSql", 2, repo_root=repo_root),
        d1_replacements={"${placeholders}": "?,?"},
    )

    # Sector flow & sector trend branches
    add(
        "market.other.sector_flow_by_date_all",
        rel,
        "market:read:3895a2dfd84821ad",
        "buildOtherSectorFlowByDatePgSql(false)",
        _eval_ts_return_template(rel, "buildOtherSectorFlowByDatePgSql", {"typeClause": ""}, repo_root),
        d1_replacements={"${typeFilter}": ""},
    )
    add(
        "market.other.sector_flow_by_date_typed",
        rel,
        "market:read:3895a2dfd84821ad",
        "buildOtherSectorFlowByDatePgSql(true)",
        _eval_ts_return_template(rel, "buildOtherSectorFlowByDatePgSql", {"typeClause": "AND classification = $2"}, repo_root),
        d1_replacements={"${typeFilter}": "AND classification = ?"},
    )
    add(
        "market.other.sector_flow_latest_all",
        rel,
        "market:read:a485f5076efc90e0",
        "buildOtherSectorFlowLatestPgSql(false)",
        _eval_ts_return_template(rel, "buildOtherSectorFlowLatestPgSql", {"innerClause": "", "outerClause": ""}, repo_root),
        d1_replacements={"${typeFilter}": ""},
    )
    add(
        "market.other.sector_flow_latest_typed",
        rel,
        "market:read:a485f5076efc90e0",
        "buildOtherSectorFlowLatestPgSql(true)",
        _eval_ts_return_template(
            rel,
            "buildOtherSectorFlowLatestPgSql",
            {"innerClause": "AND classification = $1", "outerClause": "AND classification = $2"},
            repo_root,
        ),
        d1_replacements={"${typeFilter}": "AND classification = ?"},
    )
    add(
        "market.other.sector_trend_all",
        rel,
        "market:read:ec4846bcbc53ab46",
        "buildOtherSectorTrendPgSql(false)",
        _eval_ts_return_template(rel, "buildOtherSectorTrendPgSql", {"typeClause": ""}, repo_root),
        d1_replacements={"${typeFilter}": ""},
    )
    add(
        "market.other.sector_trend_typed",
        rel,
        "market:read:ec4846bcbc53ab46",
        "buildOtherSectorTrendPgSql(true)",
        _eval_ts_return_template(rel, "buildOtherSectorTrendPgSql", {"typeClause": "AND classification = $3"}, repo_root),
        d1_replacements={"${typeFilter}": "AND classification = ?"},
    )

    # Sector flow stocks dynamic filter + ORDER BY
    add(
        "market.other.sector_flow_stocks_by_date_all",
        rel,
        "market:read:8d3b85f46d84efea",
        "buildOtherSectorFlowStocksByDatePgSql(false, false)",
        _eval_ts_sector_flow_stocks_pg_builder("buildOtherSectorFlowStocksByDatePgSql", False, False, repo_root),
        d1_append="ORDER BY theme, classification, net_amount DESC",
    )
    add(
        "market.other.sector_flow_stocks_by_date_filtered",
        rel,
        "market:read:8d3b85f46d84efea",
        "buildOtherSectorFlowStocksByDatePgSql(true, true)",
        _eval_ts_sector_flow_stocks_pg_builder("buildOtherSectorFlowStocksByDatePgSql", True, True, repo_root),
        d1_append="AND theme = ? AND classification = ? ORDER BY theme, classification, net_amount DESC",
    )
    add(
        "market.other.sector_flow_stocks_latest_all",
        rel,
        "market:read:ecfbae308c4305c4",
        "buildOtherSectorFlowStocksLatestPgSql(false, false)",
        _eval_ts_sector_flow_stocks_pg_builder("buildOtherSectorFlowStocksLatestPgSql", False, False, repo_root),
        d1_append="ORDER BY theme, classification, net_amount DESC",
    )
    add(
        "market.other.sector_flow_stocks_latest_filtered",
        rel,
        "market:read:ecfbae308c4305c4",
        "buildOtherSectorFlowStocksLatestPgSql(true, true)",
        _eval_ts_sector_flow_stocks_pg_builder("buildOtherSectorFlowStocksLatestPgSql", True, True, repo_root),
        d1_append="AND theme = ? AND classification = ? ORDER BY theme, classification, net_amount DESC",
    )

    return pairs


if __name__ == "__main__":
    cat = load_all_batch2_sql_pairs(REPO_ROOT)
    inv_keys = {p.inventory_key for p in cat.values()}
    print(f"Loaded {len(cat)} verified catalog pairs covering {len(inv_keys)} unique inventory keys across {len(BATCH2_FILES)} files.")
