#!/usr/bin/env python3
"""Card #955 Item B (`955-wait` + `955-tool` + `955-D1only`):
Single-source, stdlib-only loader for ALL Item B PG-native SQL constants & builders
alongside their untouched production D1 SQL literals (ZERO copy-pasted SQL in catalog or tests).

Scope (100% accounting of all 27 files / 198 inventory statements):
  - 10 active production / CI-CD / release-gate files migrated with additive PG-native SQL + live PG16 parity:
      1. `worker/src/lib/schedulerPolicy.ts` (1 stmt -> 1 live parity pair)
      2. `ml-controller/services/payload_builder.py` (14 stmts -> 14 live parity pairs)
      3. `worker/src/lib/updateOrchestrator.ts` (48 stmts -> 54 live parity pairs)
      4. `tools/finlab_macro_context_snapshot.py` (2 stmts -> 2 live parity pairs)
      5. `tools/finlab_revenue_monthly_release.py` (1 stmt -> 1 live parity pair)
      6. `scripts/deploy_worker_with_provenance.mjs` (8 stmts -> 10 live parity pairs)
      7. `tools/finlab_v4_remote_backfill.py` (42 real SQL stmts -> 42 live parity pairs
         + 2 non-SQL regex pattern strings `r'INSERT INTO stocks\\b'` in `EXEMPT_ITEM_B_NON_PG_STATEMENTS`)
      8. `tools/d12_allocator_replay.py` (2 stmts -> 2 live parity pairs; SA Decision #4)
      9. `tools/r13_allocator_archive_replay.py` (2 stmts -> 2 live parity pairs; SA Decision #4)
     10. `tools/finlab_rights_adjustment.py` (2 production SQL-emitter stmts -> 10 live parity pairs
         across `canonical_market_daily` + `stock_prices` for `first_stored`/`preview`/`apply`/`rollback`/`explain`;
         remaining 6 `replay()` `:memory:` SQLite verification stmts stay `local_sqlite_exempt`; SA Decision #3)
    => 122 migrated SQL inventory keys (138 live parity pairs) + 8 non-PG keys in migrated files = 130 keys.
  - 17 non-PG files (68 inventory keys) + 8 non-PG keys in migrated files = 76 non-PG keys recorded
    explicitly in `p2_market_core_item_b_dispositions.json` and `EXEMPT_ITEM_B_NON_PG_STATEMENTS`:
      * `955-wait` (2 files, 5 stmts): deleted on `origin/main` in PR #888 (`38102f093`, Card #830)
      * `955-tool` (11 non-PG files + 2 partial migrated files, 47 non-PG stmts):
          - 2 `non_sql_regex_pattern` stmts in `tools/finlab_v4_remote_backfill.py`
          - 6 `local_sqlite_exempt` `replay()` stmts in `tools/finlab_rights_adjustment.py`
          - 1 `retired_deleted_on_main` file (1 stmt: `ml-service/scripts/adaptive_meta_policy_replay.py`, PR #888)
          - 10 `tool_retire_candidate` files (38 stmts: 0 live prod/cron/Cloud Run/CI/runbook callers)
      * `955-D1only` (4 files, 24 stmts): `d1_only_retire_candidate` (per SPEC: DO NOT translate;
        `dataDomainShadowManifest.ts` marked "after cutover, admin endpoint must return disabled", Card #1010)
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

CLOUDSQL_DIR = Path(__file__).resolve().parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import inventory_all_sql as inv  # noqa: E402

ITEM_B_MIGRATED_FILES: tuple[str, ...] = (
    "worker/src/lib/schedulerPolicy.ts",
    "ml-controller/services/payload_builder.py",
    "worker/src/lib/updateOrchestrator.ts",
    "tools/finlab_macro_context_snapshot.py",
    "tools/finlab_revenue_monthly_release.py",
    "scripts/deploy_worker_with_provenance.mjs",
    "tools/finlab_v4_remote_backfill.py",
    "tools/d12_allocator_replay.py",
    "tools/r13_allocator_archive_replay.py",
    "tools/finlab_rights_adjustment.py",
)

ITEM_B_LOCAL_SQLITE_EXEMPT_FILES: tuple[str, ...] = (
    "tools/finlab_rights_adjustment.py",
)

ITEM_B_DELETED_ON_MAIN_FILES: tuple[str, ...] = (
    "worker/src/lib/adaptiveMetaPolicyReplayRunner.ts",
    "ml-controller/services/ipo_shadow_collection.py",
    "ml-service/scripts/adaptive_meta_policy_replay.py",
)

ITEM_B_D1ONLY_FILES: tuple[str, ...] = (
    "tools/d1/mk4_large_trader_prune.py",
    "tools/d1/backfill_us_session_date.py",
    "tools/d1/backfill_momentum_pool_definition.py",
    "worker/src/lib/dataDomainShadowManifest.ts",
)

DISPOSITIONS_PATH = CLOUDSQL_DIR / "p2_market_core_item_b_dispositions.json"


def _load_non_pg_exempt_statements() -> dict[str, dict[str, str]]:
    if not DISPOSITIONS_PATH.is_file():
        return {}
    doc = json.loads(DISPOSITIONS_PATH.read_text(encoding="utf-8-sig"))
    out: dict[str, dict[str, str]] = {}
    for sk, meta in (doc.get("non_pg_statements") or {}).items():
        out[str(sk)] = {
            "file": str(meta["file"]),
            "batch": str(meta["batch"]),
            "disposition": str(meta["disposition"]),
            "reason": str(meta["reason"]),
        }
    return out


# Auto-discovered by `check_batch_inventory_coverage.py` (`_EXEMPT_ATTR_RE`)
EXEMPT_ITEM_B_NON_PG_STATEMENTS: dict[str, dict[str, str]] = _load_non_pg_exempt_statements()


@dataclass(frozen=True)
class ItemBSqlPair:
    statement_id: str
    inventory_key: str
    batch: str
    domain: str
    domains: tuple[str, ...]
    file: str
    pg_symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str
    # True: not one executed D1 statement (production sends it inside a longer string); kept out of the runtime registry.
    is_fragment: bool = False


# ---------------------------------------------------------------------------
# Deterministic TS / MJS constant & template extractors (stdlib-only)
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
    if s.endswith(".trim()"):
        return _eval_ts_string_expr(s[:-7], env).strip()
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
    r"^(?:export\s+)?const\s+([A-Z][A-Z0-9_]*(?:_PG_SQL|_SQL|_WHERE))\s*=\s*([\s\S]*?)(?=\n\n|\n//|\n/\*\*|\n(?:export\s+)?(?:const|function|type|interface|import)\b|\Z)",
    re.MULTILINE,
)


def extract_ts_constants(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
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


def _extract_ts_function_body(text: str, fn_name: str) -> str:
    m = re.search(rf"export\s+function\s+{re.escape(fn_name)}\s*\(", text)
    if not m:
        raise ValueError(f"TS function {fn_name} not found")
    i = m.end()
    n = len(text)
    pdepth = 1
    while i < n and pdepth > 0:
        if text[i] == "(":
            pdepth += 1
        elif text[i] == ")":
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
    r"Array\.from\(\{ length: (\w+) \}, \(\_, idx\) => `\$\$\{idx \+ (\d+)\}`\)\.join\('([^']*)'\)"
)
_TS_PARAM_NUMBER_RE = re.compile(r"`\$\$\{(\w+) \+ (\d+)\}`")


def _extract_ts_builder_template(
    rel_path: str,
    fn_name: str,
    *,
    count: int | None = None,
    table: str | None = None,
    placeholders: str | None = None,
    repo_root: Path = REPO_ROOT,
) -> str:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    subs: dict[str, str] = {}
    if table is not None:
        subs["table"] = table
    if placeholders is not None:
        subs["placeholders"] = placeholders
    for name, rhs in _TS_CONST_LINE_RE.findall(body):
        if m := _TS_PLACEHOLDER_LIST_RE.fullmatch(rhs):
            assert count is not None
            first = int(m.group(2))
            subs[name] = m.group(3).join(f"${i + first}" for i in range(count))
        elif m := _TS_PARAM_NUMBER_RE.fullmatch(rhs):
            assert count is not None
            subs[name] = f"${count + int(m.group(2))}"
        else:
            raise ValueError(f"Unsupported TS builder const in {fn_name}: {name} = {rhs}")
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


def _extract_d1_by_inventory_key(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract live verbatim D1 SQL literals from `rel_path` keyed by exact `inventory_all_sql` key."""
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    extracted = (
        inv._extract_python_sql_literals(text, rel_path)
        if rel_path.endswith(".py")
        else inv._extract_ts_sql_literals(text, rel_path)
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


def _load_python_pg_namespace(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Stdlib-only AST loader for PG-native SQL constants, dicts, and builder functions in `rel_path`.

    Avoids importing third-party packages (`pandas`, `polars`, `httpx`) so offline CI runs purely on stdlib
    while still reading and executing the EXACT live production definitions (zero copy-pasted SQL).
    """
    import ast
    from typing import Iterable

    full = repo_root / rel_path
    src = full.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(full))
    selected_nodes: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if any(
                n.endswith("_PG_SQL")
                or n.endswith("_LOCK_KEY")
                or n == "LINEAGE_REF_TABLES"
                or n.startswith("_CANONICAL_LINEAGE_PROBE_PG")
                for n in names
            ):
                selected_nodes.append(node)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            n = node.target.id
            if (
                n.endswith("_PG_SQL")
                or n.endswith("_LOCK_KEY")
                or n == "LINEAGE_REF_TABLES"
                or n.startswith("_CANONICAL_LINEAGE_PROBE_PG")
            ):
                selected_nodes.append(node)
        elif isinstance(node, ast.FunctionDef):
            if (
                node.name.endswith("_pg_sql")
                or node.name.endswith("_pg_placeholders")
                or node.name.endswith("_pg_trigger")
            ):
                selected_nodes.append(node)
    mod_ast = ast.Module(body=selected_nodes, type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    ns: dict[str, Any] = {"Iterable": Iterable}
    exec(compile(mod_ast, str(full), "exec"), ns)
    return ns


def _extract_py_fstring_d1(raw_sql: str, *, placeholders: str | None = None, years: int | None = None) -> str:
    s = raw_sql
    if placeholders is not None:
        s = s.replace("{placeholders}", placeholders).replace("{EXPR}", placeholders)
    if years is not None:
        s = s.replace("{years}", str(years))
    return s


def load_all_item_b_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, ItemBSqlPair]:
    """Load all 124 Item B live parity pairs directly from the 7 active production/CI files."""
    pairs: dict[str, ItemBSqlPair] = {}

    def _add(pair: ItemBSqlPair) -> None:
        if pair.statement_id in pairs:
            raise ValueError(f"Duplicate statement_id: {pair.statement_id}")
        pairs[pair.statement_id] = pair

    # ── 1. worker/src/lib/schedulerPolicy.ts (955-wait, 1 stmt -> 1 pair) ──
    sp_file = "worker/src/lib/schedulerPolicy.ts"
    sp_d1 = _extract_d1_by_inventory_key(sp_file, repo_root)
    sp_pg = extract_ts_constants(sp_file, repo_root)
    _add(
        ItemBSqlPair(
            statement_id="scheduler_policy.next_tw_trading_date_session",
            inventory_key="market:read:daac8b051f3ba6b7",
            batch="955-wait",
            domain="market",
            domains=("market",),
            file=sp_file,
            pg_symbol="SCHEDULER_POLICY_NEXT_TW_TRADING_DATE_SESSION_PG_SQL",
            direction="read",
            d1_sql=sp_d1["market:read:daac8b051f3ba6b7"],
            pg_sql=sp_pg["SCHEDULER_POLICY_NEXT_TW_TRADING_DATE_SESSION_PG_SQL"],
        )
    )

    # ── 2. ml-controller/services/payload_builder.py (955-wait, 14 stmts -> 14 pairs) ──
    pb_file = "ml-controller/services/payload_builder.py"
    pb_d1 = _extract_d1_by_inventory_key(pb_file, repo_root)
    pb_ns = _load_python_pg_namespace(pb_file, repo_root)

    _add(ItemBSqlPair(
        statement_id="payload.market_risk",
        inventory_key="core:read:fa8f36886679b09d",
        batch="955-wait", domain="core", domains=("core",), file=pb_file,
        pg_symbol="PAYLOAD_MARKET_RISK_PG_SQL", direction="read",
        d1_sql=pb_d1["core:read:fa8f36886679b09d"],
        pg_sql=pb_ns["PAYLOAD_MARKET_RISK_PG_SQL"],
    ))
    _add(ItemBSqlPair(
        statement_id="payload.market_breadth",
        inventory_key="market:read:659fb62f14d67710",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="PAYLOAD_MARKET_BREADTH_PG_SQL", direction="read",
        d1_sql=pb_d1["market:read:659fb62f14d67710"],
        pg_sql=pb_ns["PAYLOAD_MARKET_BREADTH_PG_SQL"],
    ))
    _add(ItemBSqlPair(
        statement_id="payload.stock_prices_2id_5y",
        inventory_key="market:read:40faa16618255258",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_stock_prices_pg_sql(2, 5)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:40faa16618255258"], placeholders="?,?", years=5),
        pg_sql=pb_ns["build_payload_stock_prices_pg_sql"](2, 5),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.canonical_prices_2sym_5y",
        inventory_key="market:read:5757e8ca7df4fe19",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_canonical_prices_pg_sql(2, 5)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:5757e8ca7df4fe19"], placeholders="?,?", years=5),
        pg_sql=pb_ns["build_payload_canonical_prices_pg_sql"](2, 5),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.indicators_2id_5y",
        inventory_key="market:read:d885cad3cfb6fad0",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_indicators_pg_sql(2, 5)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:d885cad3cfb6fad0"], placeholders="?,?", years=5),
        pg_sql=pb_ns["build_payload_indicators_pg_sql"](2, 5),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.chip_data_2sym",
        inventory_key="market:read:5cb070d37b7b87d7",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_chip_data_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:5cb070d37b7b87d7"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_chip_data_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.canonical_chip_2sym",
        inventory_key="market:read:4faecf0597dad880",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_canonical_chip_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:4faecf0597dad880"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_canonical_chip_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.canonical_broker_flow_2sym",
        inventory_key="market:read:b80e96da864fc29b",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_canonical_broker_flow_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:b80e96da864fc29b"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_canonical_broker_flow_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.model_accuracy_2id",
        inventory_key="learning:read:4841b848015701b6",
        batch="955-wait", domain="learning", domains=("learning",), file=pb_file,
        pg_symbol="build_payload_model_accuracy_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["learning:read:4841b848015701b6"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_model_accuracy_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.margin_latest_2id",
        inventory_key="market:read:0d3b25dfaa74300e",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_margin_latest_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:0d3b25dfaa74300e"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_margin_latest_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.shareholding_latest_2id",
        inventory_key="market:read:622936b0480c3daa",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_shareholding_latest_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:622936b0480c3daa"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_shareholding_latest_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.canonical_revenue_latest_2sym",
        inventory_key="market:read:936d1c09d20a64bf",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_canonical_revenue_latest_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:936d1c09d20a64bf"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_canonical_revenue_latest_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.canonical_fundamentals_2sym",
        inventory_key="market:read:224e312a12da8b71",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="build_payload_canonical_fundamentals_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(pb_d1["market:read:224e312a12da8b71"], placeholders="?,?"),
        pg_sql=pb_ns["build_payload_canonical_fundamentals_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="payload.finlab_taxonomy_industry_tags",
        inventory_key="market:read:654639ee2e940013",
        batch="955-wait", domain="market", domains=("market",), file=pb_file,
        pg_symbol="PAYLOAD_FINLAB_TAXONOMY_INDUSTRY_TAGS_PG_SQL", direction="read",
        d1_sql=pb_d1["market:read:654639ee2e940013"],
        pg_sql=pb_ns["PAYLOAD_FINLAB_TAXONOMY_INDUSTRY_TAGS_PG_SQL"],
    ))

    # ── 3. worker/src/lib/updateOrchestrator.ts (955-wait, 48 stmts -> 54 pairs) ──
    uo_file = "worker/src/lib/updateOrchestrator.ts"
    uo_d1 = _extract_d1_by_inventory_key(uo_file, repo_root)
    uo_pg = extract_ts_constants(uo_file, repo_root)

    # Dynamic ${table} over all 3 real FINLAB_CANONICAL_DAILY_CHECKS tables
    uo_src_text = (repo_root / uo_file).read_text(encoding="utf-8-sig")

    def _extract_uo_table_map(const_name: str) -> dict[str, str]:
        m = re.search(rf"const\s+{re.escape(const_name)}\s*:[^=]+=\s*\{{([\s\S]*?)\}}", uo_src_text)
        if not m:
            raise ValueError(f"{const_name} not found in {uo_file}")
        out: dict[str, str] = {}
        for km in re.finditer(r"([a-z0-9_]+)\s*:\s*'([^']+)'", m.group(1)):
            out[km.group(1)] = km.group(2)
        return out

    latest_date_pg_map = _extract_uo_table_map("FINLAB_CANONICAL_LATEST_DATE_PG_SQL_BY_TABLE")
    count_pg_map = _extract_uo_table_map("FINLAB_CANONICAL_COUNT_PG_SQL_BY_TABLE")
    finlab_stats_tables = (
        "canonical_market_daily",
        "canonical_chip_daily",
        "canonical_institutional_amount_daily",
    )
    for tbl in finlab_stats_tables:
        _add(ItemBSqlPair(
            statement_id=f"uo.finlab_stats_latest_date.{tbl}",
            inventory_key="market:read:9686e86aa974a7ae",
            batch="955-wait", domain="market", domains=("market",), file=uo_file,
            pg_symbol=f"buildFinLabCanonicalTableLatestDatePgSql('{tbl}')", direction="read",
            d1_sql=uo_d1["market:read:9686e86aa974a7ae"].replace("${table}", tbl),
            pg_sql=latest_date_pg_map[tbl],
        ))
        _add(ItemBSqlPair(
            statement_id=f"uo.finlab_stats_count_latest.{tbl}",
            inventory_key="market:read:1cc60b9832024fac",
            batch="955-wait", domain="market", domains=("market",), file=uo_file,
            pg_symbol=f"buildFinLabCanonicalTableCountPgSql('{tbl}')", direction="read",
            d1_sql=uo_d1["market:read:1cc60b9832024fac"].replace("${table}", tbl),
            pg_sql=count_pg_map[tbl],
        ))
        _add(ItemBSqlPair(
            statement_id=f"uo.finlab_stats_count_target.{tbl}",
            inventory_key="market:read:735edc1d7511aafb",
            batch="955-wait", domain="market", domains=("market",), file=uo_file,
            pg_symbol=f"buildFinLabCanonicalTableCountPgSql('{tbl}')", direction="read",
            d1_sql=uo_d1["market:read:735edc1d7511aafb"].replace("${table}", tbl),
            pg_sql=count_pg_map[tbl],
        ))

    uo_static_specs: tuple[tuple[str, str, str, str, str], ...] = (
        ("uo.regime_context_daily_counts", "market:read:442e8cdf663067f6", "market", "read", "REGIME_CONTEXT_DAILY_COUNTS_PG_SQL"),
        ("uo.regime_context_receipt_row_count", "ops:read:67a34703982e0788", "ops", "read", "REGIME_CONTEXT_RECEIPT_ROW_COUNT_PG_SQL"),
        ("uo.source_key_canonical_parity_readiness", "ops:read:68e42baa828c4ff4", "ops", "read", "SOURCE_KEY_CANONICAL_PARITY_READINESS_PG_SQL"),
        ("uo.trading_restrictions_quality_readiness", "market:read:4413256512e3bbfc", "market", "read", "TRADING_RESTRICTIONS_QUALITY_METRICS_READINESS_PG_SQL"),
        ("uo.trading_restrictions_canonical_readiness", "market:read:705f95e929f116d0", "market", "read", "TRADING_RESTRICTIONS_CANONICAL_READINESS_PG_SQL"),
        ("uo.evening_twii_index_count", "market:read:5f059251700494c6", "market", "read", "EVENING_CHAIN_TWII_INDEX_COUNT_PG_SQL"),
        ("uo.evening_twoii_index_count", "market:read:446bec81346a3b14", "market", "read", "EVENING_CHAIN_TWOII_INDEX_COUNT_PG_SQL"),
        ("uo.evening_futures_count", "market:read:39981ce6298b01a9", "market", "read", "EVENING_CHAIN_FUTURES_COUNT_PG_SQL"),
        ("uo.evening_market_summary_count", "market:read:faed9896ef2cf3d9", "market", "read", "EVENING_CHAIN_MARKET_SUMMARY_COUNT_PG_SQL"),
        ("uo.evening_fundamental_pe_count", "market:read:a7694ac2b8050cd7", "market", "read", "EVENING_CHAIN_FUNDAMENTAL_PE_COUNT_PG_SQL"),
        ("uo.evening_fundamental_pb_count", "market:read:545a887b7b43a9bb", "market", "read", "EVENING_CHAIN_FUNDAMENTAL_PB_COUNT_PG_SQL"),
        ("uo.fetched_finlab_source_lanes", "ops:read:92bc4cb651c9dc22", "ops", "read", "FETCHED_FINLAB_SOURCE_LANES_PG_SQL"),
        ("uo.sync_legacy_canonical_prices", "market:read:f5b629e41d5cceac", "market", "read", "SYNC_LEGACY_MARKET_CANONICAL_PRICES_PG_SQL"),
        ("uo.sync_legacy_canonical_chips", "market:read:d6f3ba62689878be", "market", "read", "SYNC_LEGACY_MARKET_CANONICAL_CHIPS_PG_SQL"),
        ("uo.sync_legacy_stock_prices_upsert", "market:write:e72cb68908a790a5", "market", "write", "SYNC_LEGACY_STOCK_PRICES_UPSERT_PG_SQL"),
        ("uo.sync_legacy_chip_data_upsert", "market:write:7994171355a49974", "market", "write", "SYNC_LEGACY_CHIP_DATA_UPSERT_PG_SQL"),
        ("uo.sync_legacy_margin_data_upsert", "market:write:85059af122d43c04", "market", "write", "SYNC_LEGACY_MARGIN_DATA_UPSERT_PG_SQL"),
        ("uo.sync_market_breadth_current_vs_prev", "market:read:4363cf294ac03b16", "market", "read", "SYNC_MARKET_BREADTH_CURRENT_VS_PREV_PG_SQL"),
        ("uo.sync_market_breadth_upsert", "market:write:8bb5b6786b0bb04d", "market", "write", "SYNC_MARKET_BREADTH_UPSERT_PG_SQL"),
        ("uo.ensure_daily_market_breadth_read", "market:read:10384dd8b1690871", "market", "read", "ENSURE_DAILY_MARKET_BREADTH_READ_PG_SQL"),
        ("uo.sync_legacy_monthly_revenue_upsert", "market:write:2c9c9107f8c15253", "market", "write", "SYNC_LEGACY_MONTHLY_REVENUE_UPSERT_PG_SQL"),
        ("uo.sync_legacy_financials_valuation_upsert", "market:write:2a91a68ecf2f9cba", "market", "write", "SYNC_LEGACY_FINANCIALS_VALUATION_UPSERT_PG_SQL"),
        ("uo.watchlist_price_depth_probe", "market:read:392ed0364147a160", "market", "read", "WATCHLIST_PRICE_DEPTH_PROBE_PG_SQL"),
        ("uo.acquire_finalize_lock", "ops:write:4e8a50cad6557609", "ops", "write", "ACQUIRE_FINALIZE_LOCK_PG_SQL"),
        ("uo.renew_finalize_lock", "ops:write:3e61605c63496be1", "ops", "write", "RENEW_FINALIZE_LOCK_PG_SQL"),
        ("uo.take_over_finalize_lock", "ops:write:bf3ac191ba739601", "ops", "write", "TAKE_OVER_FINALIZE_LOCK_PG_SQL"),
        ("uo.load_finalize_lock", "ops:read:4411ee718676f5e4", "ops", "read", "LOAD_FINALIZE_LOCK_PG_SQL"),
        ("uo.has_successful_screener_run", "ops:read:cc27ba8b270f34f6", "ops", "read", "HAS_SUCCESSFUL_SCREENER_RUN_PG_SQL"),
        ("uo.has_pipeline_evidence_predictions", "learning:read:fdac61d88221d1da", "learning", "read", "HAS_PIPELINE_EVIDENCE_PREDICTIONS_PG_SQL"),
        ("uo.has_pipeline_evidence_recommendations", "core:read:dd1a3bc1b7836902", "core", "read", "HAS_PIPELINE_EVIDENCE_RECOMMENDATIONS_PG_SQL"),
        ("uo.official_market_breadth_upsert", "market:write:dbcc21179574ffee", "market", "write", "OFFICIAL_MARKET_BREADTH_UPSERT_PG_SQL"),
        ("uo.official_financials_valuation_update", "market:write:aa02bdd4cc7d7785", "market", "write", "OFFICIAL_FINANCIALS_VALUATION_UPDATE_PG_SQL"),
        ("uo.official_financials_valuation_insert_if_missing", "market:write:adb211c1d18ccad0", "market", "write", "OFFICIAL_FINANCIALS_VALUATION_INSERT_IF_MISSING_PG_SQL"),
        ("uo.official_monthly_revenue_upsert", "market:write:a4452d1bc0102bac", "market", "write", "OFFICIAL_MONTHLY_REVENUE_UPSERT_PG_SQL"),
        ("uo.official_financials_quarterly_upsert", "market:write:7483f73d74c9f406", "market", "write", "OFFICIAL_FINANCIALS_QUARTERLY_UPSERT_PG_SQL"),
        ("uo.execution_ticket_read", "ops:read:8b8b739f5ec48f4a", "ops", "read", "EXECUTION_TICKET_READ_PG_SQL"),
        ("uo.execution_ticket_update_auth_reminder", "ops:write:9e331a3b652fae1a", "ops", "write", "EXECUTION_TICKET_UPDATE_AUTH_REMINDER_PG_SQL"),
        ("uo.screener_stage_status_read", "ops:read:7b1dd1db0946723a", "ops", "read", "SCREENER_STAGE_STATUS_READ_PG_SQL"),
        ("uo.strategy_label_matrix_run_read", "learning:read:5daaadbe7f5b68d6", "learning", "read", "STRATEGY_LABEL_MATRIX_RUN_READ_PG_SQL"),
        ("uo.strategy_decision_prefill_count", "learning:read:dd8d1bc71c6501d4", "learning", "read", "STRATEGY_DECISION_PREFILL_COUNT_PG_SQL"),
        ("uo.post_screener_guard_cursor_update", "ops:write:cd924ba6e0dae9f6", "ops", "write", "POST_SCREENER_GUARD_CURSOR_UPDATE_PG_SQL"),
    )
    for sid, ikey, dom, direction, pg_sym in uo_static_specs:
        _add(ItemBSqlPair(
            statement_id=sid,
            inventory_key=ikey,
            batch="955-wait", domain=dom, domains=(dom,), file=uo_file,
            pg_symbol=pg_sym, direction=direction,
            d1_sql=uo_d1[ikey],
            pg_sql=uo_pg[pg_sym],
        ))

    # Dynamic IN / WHERE statements in updateOrchestrator.ts (4 stmts)
    _add(ItemBSqlPair(
        statement_id="uo.source_key_report_for_target_2lanes",
        inventory_key="ops:read:63c6fb3e29a54adf",
        batch="955-wait", domain="ops", domains=("ops",), file=uo_file,
        pg_symbol="buildFinLabSourceKeyReportForTargetPgSql(2)", direction="read",
        d1_sql=uo_d1["ops:read:63c6fb3e29a54adf"].replace("${placeholders}", "?,?"),
        pg_sql=_extract_ts_builder_template(uo_file, "buildFinLabSourceKeyReportForTargetPgSql", count=2, repo_root=repo_root),
    ))
    _add(ItemBSqlPair(
        statement_id="uo.sync_legacy_revenue_read_2sym",
        inventory_key="market:read:afd0aa36eef44645",
        batch="955-wait", domain="market", domains=("market",), file=uo_file,
        pg_symbol="buildSyncLegacyRevenueReadPgSql(2)", direction="read",
        d1_sql=uo_d1["market:read:afd0aa36eef44645"].replace("${marks}", "?,?"),
        pg_sql=_extract_ts_builder_template(uo_file, "buildSyncLegacyRevenueReadPgSql", count=2, repo_root=repo_root),
    ))
    _add(ItemBSqlPair(
        statement_id="uo.finlab_legacy_valuation_mirror_2sym",
        inventory_key="market:read:9bbd3961f7af0228",
        batch="955-wait", domain="market", domains=("market",), file=uo_file,
        pg_symbol="buildFinLabLegacyValuationMirrorPgSql(2)", direction="read",
        d1_sql=_extract_ts_builder_template(uo_file, "FINLAB_LEGACY_VALUATION_MIRROR_SQL", placeholders="?,?", repo_root=repo_root),
        pg_sql=_extract_ts_builder_template(uo_file, "buildFinLabLegacyValuationMirrorPgSql", count=2, repo_root=repo_root),
    ))
    _add(ItemBSqlPair(
        statement_id="uo.shard_stocks_scan",
        inventory_key="core:read:1e36ac77c5b60a15",
        batch="955-wait", domain="core", domains=("core",), file=uo_file,
        pg_symbol="UPDATE_ORCHESTRATOR_SHARD_STOCKS_PG_SQL", direction="read",
        d1_sql=uo_d1["core:read:1e36ac77c5b60a15"].replace("${UPDATE_UNIVERSE_WHERE}", uo_pg["UPDATE_UNIVERSE_WHERE"]),
        pg_sql=uo_pg["UPDATE_ORCHESTRATOR_SHARD_STOCKS_PG_SQL"],
    ))

    # ── 4. tools/finlab_macro_context_snapshot.py (955-tool active prod, 2 stmts -> 2 pairs) ──
    fm_file = "tools/finlab_macro_context_snapshot.py"
    fm_d1 = _extract_d1_by_inventory_key(fm_file, repo_root)
    fm_ns = _load_python_pg_namespace(fm_file, repo_root)
    _add(ItemBSqlPair(
        statement_id="finlab_macro.source_quality_upsert",
        inventory_key="market:write:c5726932440fa8fd",
        batch="955-tool", domain="market", domains=("market",), file=fm_file,
        pg_symbol="FINLAB_MACRO_SOURCE_QUALITY_UPSERT_PG_SQL", direction="write",
        d1_sql=fm_d1["market:write:c5726932440fa8fd"],
        pg_sql=fm_ns["FINLAB_MACRO_SOURCE_QUALITY_UPSERT_PG_SQL"],
    ))
    _add(ItemBSqlPair(
        statement_id="finlab_macro.canonical_regime_context_upsert",
        inventory_key="market:write:49ede2b9c1936b91",
        batch="955-tool", domain="market", domains=("market",), file=fm_file,
        pg_symbol="FINLAB_MACRO_CANONICAL_REGIME_CONTEXT_UPSERT_PG_SQL", direction="write",
        d1_sql=fm_d1["market:write:49ede2b9c1936b91"],
        pg_sql=fm_ns["FINLAB_MACRO_CANONICAL_REGIME_CONTEXT_UPSERT_PG_SQL"],
    ))

    # ── 5. tools/finlab_revenue_monthly_release.py (955-tool active prod, 1 stmt -> 1 pair) ──
    fr_file = "tools/finlab_revenue_monthly_release.py"
    fr_d1 = _extract_d1_by_inventory_key(fr_file, repo_root)
    fr_ns = _load_python_pg_namespace(fr_file, repo_root)
    _add(ItemBSqlPair(
        statement_id="finlab_rev_release.d1_gate",
        inventory_key="market:read:57fab93c55adfdef",
        batch="955-tool", domain="market", domains=("market",), file=fr_file,
        pg_symbol="D1_GATE_PG_SQL", direction="read",
        d1_sql=fr_d1["market:read:57fab93c55adfdef"],
        pg_sql=fr_ns["D1_GATE_PG_SQL"],
    ))

    # ── 6. scripts/deploy_worker_with_provenance.mjs (955-tool active CI/CD, 8 stmts -> 10 pairs) ──
    dw_file = "scripts/deploy_worker_with_provenance.mjs"
    dw_d1 = _extract_d1_by_inventory_key(dw_file, repo_root)
    dw_pg = extract_ts_constants(dw_file, repo_root)
    dw_specs: tuple[tuple[str, str, str, str], ...] = (
        ("deploy_preflight.ops_tickets", "ops:read:77d86d8519175484", "ops", "DEPLOY_PREFLIGHT_OPS_TICKETS_PG_SQL"),
        ("deploy_preflight.core_market_risk_quality", "core:read:55e120e3ecb8e01a", "core", "DEPLOY_PREFLIGHT_CORE_MARKET_RISK_QUALITY_PG_SQL"),
        ("deploy_preflight.market_regime_revisions", "market:read:9ec0c516a43e6424", "market", "DEPLOY_PREFLIGHT_MARKET_REGIME_REVISIONS_PG_SQL"),
        ("deploy_preflight.market_momentum_pool_def", "market:read:02895cf95db6e2c8", "market", "DEPLOY_PREFLIGHT_MARKET_MOMENTUM_POOL_DEF_PG_SQL"),
        ("deploy_preflight.paper_intraday_nav_risk", "paper:read:f5cd2c6fd871221c", "paper", "DEPLOY_PREFLIGHT_PAPER_INTRADAY_NAV_RISK_PG_SQL"),
        ("deploy_preflight.ops_artifact_deletion_claims", "ops:read:f6e4393d0431dcfc", "ops", "DEPLOY_PREFLIGHT_OPS_ARTIFACT_DELETION_CLAIMS_PG_SQL"),
        ("deploy_preflight.ops_allocator_index", "system_meta:read:42ff56b35896386b", "ops", "DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL"),
    )
    for sid, ikey, dom, pg_sym in dw_specs:
        _add(ItemBSqlPair(
            statement_id=sid,
            inventory_key=ikey,
            batch="955-tool", domain=dom, domains=(dom,), file=dw_file,
            pg_symbol=pg_sym, direction="read",
            d1_sql=dw_d1[ikey],
            pg_sql=dw_pg[pg_sym],
        ))
    # Split the 3-statement learning S12 cold-table probe verbatim from production string
    s12_parts = [p.strip() + ";" for p in dw_d1["learning:read:5ab898da593283c9"].split(";") if p.strip()]
    if len(s12_parts) != 3:
        raise ValueError(f"Expected 3 semicolon-separated S12 cold probe queries, got {len(s12_parts)}")
    for idx, (sid_sfx, pg_sym) in enumerate((
        ("batches", "DEPLOY_PREFLIGHT_LEARNING_S12_COLD_BATCHES_PG_SQL"),
        ("identities", "DEPLOY_PREFLIGHT_LEARNING_S12_COLD_IDENTITIES_PG_SQL"),
        ("rewards", "DEPLOY_PREFLIGHT_LEARNING_S12_COLD_REWARDS_PG_SQL"),
    )):
        _add(ItemBSqlPair(
            statement_id=f"deploy_preflight.learning_s12_cold_{sid_sfx}",
            inventory_key="learning:read:5ab898da593283c9",
            batch="955-tool", domain="learning", domains=("learning",), file=dw_file,
            pg_symbol=pg_sym, direction="read",
            d1_sql=s12_parts[idx],
            pg_sql=dw_pg[pg_sym],
            is_fragment=True,
        ))

    # ── 7. tools/finlab_v4_remote_backfill.py (955-tool active prod, 42 SQL stmts -> 42 pairs) ──
    fb_file = "tools/finlab_v4_remote_backfill.py"
    fb_d1 = _extract_d1_by_inventory_key(fb_file, repo_root)
    fb_ns = _load_python_pg_namespace(fb_file, repo_root)

    _add(ItemBSqlPair(
        statement_id="finlab_bf.read_ready_source_key_artifacts_2fields",
        inventory_key="ops:read:f205a3184f0cb21f",
        batch="955-tool", domain="ops", domains=("ops",), file=fb_file,
        pg_symbol="build_read_ready_source_key_artifacts_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(fb_d1["ops:read:f205a3184f0cb21f"], placeholders="?,?"),
        pg_sql=fb_ns["build_read_ready_source_key_artifacts_pg_sql"](2),
    ))

    fb_static_specs: tuple[tuple[str, str, str, str, str], ...] = (
        ("finlab_bf.count_stock_prices", "market:read:57469b85f0cc6ca3", "market", "read", "D1_COUNT_STOCK_PRICES_PG_SQL"),
        ("finlab_bf.count_chip_data", "market:read:39234af0f7da4c10", "market", "read", "D1_COUNT_CHIP_DATA_PG_SQL"),
        ("finlab_bf.count_monthly_revenue", "market:read:51188c1a29d0ed85", "market", "read", "D1_COUNT_MONTHLY_REVENUE_PG_SQL"),
        ("finlab_bf.count_canonical_market_daily", "market:read:ecec8960c65e7b57", "market", "read", "D1_COUNT_CANONICAL_MARKET_DAILY_PG_SQL"),
        ("finlab_bf.count_canonical_chip_daily", "market:read:992b2c5611402d7b", "market", "read", "D1_COUNT_CANONICAL_CHIP_DAILY_PG_SQL"),
        ("finlab_bf.count_canonical_institutional_amount", "market:read:41d22f9af07b15b6", "market", "read", "D1_COUNT_CANONICAL_INSTITUTIONAL_AMOUNT_PG_SQL"),
        ("finlab_bf.count_canonical_market_index", "market:read:cf83a950cba72388", "market", "read", "D1_COUNT_CANONICAL_MARKET_INDEX_PG_SQL"),
        ("finlab_bf.count_canonical_futures", "market:read:5c111d8e479da2bb", "market", "read", "D1_COUNT_CANONICAL_FUTURES_PG_SQL"),
        ("finlab_bf.count_canonical_market_summary", "market:read:ea1ade6a0651fee5", "market", "read", "D1_COUNT_CANONICAL_MARKET_SUMMARY_PG_SQL"),
        ("finlab_bf.count_canonical_regime_context", "market:read:820a4debda070f4a", "market", "read", "D1_COUNT_CANONICAL_REGIME_CONTEXT_PG_SQL"),
        ("finlab_bf.count_canonical_revenue_monthly", "market:read:c3becc4796a5d606", "market", "read", "D1_COUNT_CANONICAL_REVENUE_MONTHLY_PG_SQL"),
        ("finlab_bf.count_canonical_broker_flow", "market:read:9492eefdf0db0372", "market", "read", "D1_COUNT_CANONICAL_BROKER_FLOW_PG_SQL"),
        ("finlab_bf.count_canonical_broker_rank", "market:read:31806e5cbc4c381e", "market", "read", "D1_COUNT_CANONICAL_BROKER_RANK_PG_SQL"),
        ("finlab_bf.backfill_runs_upsert", "ops:write:155efd628646c39b", "ops", "write", "FINLAB_BACKFILL_RUNS_UPSERT_PG_SQL"),
        ("finlab_bf.source_diff_report_insert", "ops:write:19d6c209187b87d9", "ops", "write", "FINLAB_SOURCE_DIFF_REPORT_INSERT_PG_SQL"),
        ("finlab_bf.gap_fill_candidates_insert", "ops:write:2014f5403f0fede3", "ops", "write", "FINLAB_GAP_FILL_CANDIDATES_INSERT_PG_SQL"),
        ("finlab_bf.summary_source_quality_upsert", "market:write:7db65b06a7f0e370", "market", "write", "FINLAB_SOURCE_QUALITY_METRICS_UPSERT_PG_SQL"),
        ("finlab_bf.source_key_attempts_insert", "ops:write:f0e945e48190983f", "ops", "write", "FINLAB_SOURCE_KEY_ATTEMPTS_INSERT_PG_SQL"),
        ("finlab_bf.source_key_report_upsert", "ops:write:00accba149b00e8c", "ops", "write", "FINLAB_SOURCE_KEY_REPORT_UPSERT_PG_SQL"),
        ("finlab_bf.trading_restrictions_upsert", "market:write:5e0c47a2db578c89", "market", "write", "FINLAB_TRADING_RESTRICTIONS_UPSERT_PG_SQL"),
        ("finlab_bf.restrictions_source_quality_upsert", "market:write:2e9d870456e59908", "market", "write", "FINLAB_SOURCE_QUALITY_METRICS_UPSERT_PG_SQL"),
        ("finlab_bf.trading_restrictions_cleanup_delete", "market:write:48fae48f8323115f", "market", "write", "FINLAB_TRADING_RESTRICTIONS_CLEANUP_DELETE_PG_SQL"),
        ("finlab_bf.cnyes_evidence_insert_primary", "market:write:b8ab5413c0bab446", "market", "write", "FINLAB_CNYES_EXTERNAL_EVIDENCE_INSERT_PG_SQL"),
        ("finlab_bf.cnyes_evidence_insert_fallback", "market:write:b4b61d51ab427520", "market", "write", "FINLAB_CNYES_EXTERNAL_EVIDENCE_INSERT_PG_SQL"),
        ("finlab_bf.load_open_rebase_events", "ops:read:b813383afbbdbeb3", "ops", "read", "LOAD_OPEN_REBASE_EVENTS_PG_SQL"),
        ("finlab_bf.rebase_max_date", "market:read:fd3355743fb2b003", "market", "read", "REBASE_MAX_DATE_PG_SQL"),
        ("finlab_bf.rebase_stock_prices_mirror_update", "market:write:a13cfe9e7447eaf7", "market", "write", "REBASE_STOCK_PRICES_MIRROR_UPDATE_PG_SQL"),
        ("finlab_bf.report_partial_rebase_log", "ops:write:19c59184aaf6159f", "ops", "write", "REPORT_ADJUSTED_REBASE_SYSTEM_LOG_INSERT_PG_SQL"),
        ("finlab_bf.report_unverified_rebase_log", "ops:write:9de291e8b9c5aa9f", "ops", "write", "REPORT_ADJUSTED_REBASE_SYSTEM_LOG_INSERT_PG_SQL"),
        ("finlab_bf.load_regime_context_released_floors", "market:read:7c2a1c8898e51230", "market", "read", "LOAD_REGIME_CONTEXT_RELEASED_FLOORS_PG_SQL"),
        ("finlab_bf.core_stocks_listing_columns_probe", "core:read:142ae2d3e0d74073", "core", "read", "CORE_STOCKS_LISTING_COLUMNS_PROBE_PG_SQL"),
        ("finlab_bf.core_stocks_listing_trigger_probe", "system_meta:read:d5f61d9bae1d490d", "core", "read", "CORE_STOCKS_LISTING_CONFLICT_TRIGGER_PROBE_PG_SQL"),
        ("finlab_bf.rebase_close_event", "ops:write:b93e41dc9b8a1506", "ops", "write", "REBASE_CLOSE_EVENT_PG_SQL"),
        ("finlab_bf.rebase_plan_upsert", "ops:write:34bc89b94860fa03", "ops", "write", "REBASE_PLAN_UPSERT_PG_SQL"),
        ("finlab_bf.rebase_mark_applied_close", "ops:write:edbcbda04a7cdee8", "ops", "write", "REBASE_MARK_APPLIED_CLOSE_PG_SQL"),
        ("finlab_bf.rebase_mark_applied_open", "ops:write:7fe85baa970e9552", "ops", "write", "REBASE_MARK_APPLIED_OPEN_PG_SQL"),
        ("finlab_bf.rebase_mark_write_failed", "ops:write:da0ebcb692dcbab4", "ops", "write", "REBASE_MARK_WRITE_FAILED_PG_SQL"),
    )
    for sid, ikey, dom, direction, pg_sym in fb_static_specs:
        _add(ItemBSqlPair(
            statement_id=sid,
            inventory_key=ikey,
            batch="955-tool", domain=dom, domains=(dom,), file=fb_file,
            pg_symbol=pg_sym, direction=direction,
            d1_sql=fb_d1[ikey],
            pg_sql=fb_ns[pg_sym],
        ))

    # Dynamic lineage storage probe & rebase IN-clause queries (4 stmts)
    fcm_ns = _load_python_pg_namespace("ml-controller/services/finlab_canonical_materializer.py", repo_root)
    lineage_tables = ("canonical_lineage_runs", *sorted(fcm_ns["LINEAGE_REF_TABLES"]))
    d1_lineage_probe = "SELECT " + ", ".join(
        f"(SELECT lineage_id FROM {table} LIMIT 0)" for table in lineage_tables
    )
    _add(ItemBSqlPair(
        statement_id="finlab_bf.canonical_lineage_storage_probe",
        inventory_key="market:read:8cf7e8d63e980d16",
        batch="955-tool", domain="market", domains=("market",), file=fb_file,
        pg_symbol="build_canonical_lineage_storage_probe_pg_sql(LINEAGE_REF_TABLES)", direction="read",
        d1_sql=d1_lineage_probe,
        pg_sql=fb_ns["build_canonical_lineage_storage_probe_pg_sql"](lineage_tables),
    ))
    _add(ItemBSqlPair(
        statement_id="finlab_bf.rebase_anchor_rows_2dates",
        inventory_key="market:read:ea70f78374f5ee13",
        batch="955-tool", domain="market", domains=("market",), file=fb_file,
        pg_symbol="build_rebase_anchor_rows_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(fb_d1["market:read:ea70f78374f5ee13"], placeholders="?,?"),
        pg_sql=fb_ns["build_rebase_anchor_rows_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="finlab_bf.rebase_kbreak_rows_2sym",
        inventory_key="market:read:ab1a420d4cc2ff3c",
        batch="955-tool", domain="market", domains=("market",), file=fb_file,
        pg_symbol="build_rebase_kbreak_rows_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(fb_d1["market:read:ab1a420d4cc2ff3c"], placeholders="?,?"),
        pg_sql=fb_ns["build_rebase_kbreak_rows_pg_sql"](2),
    ))
    _add(ItemBSqlPair(
        statement_id="finlab_bf.rebase_core_identities_2sym",
        inventory_key="core:read:9b178df6514f06a9",
        batch="955-tool", domain="core", domains=("core",), file=fb_file,
        pg_symbol="build_rebase_core_identities_pg_sql(2)", direction="read",
        d1_sql=_extract_py_fstring_d1(fb_d1["core:read:9b178df6514f06a9"], placeholders="?,?"),
        pg_sql=fb_ns["build_rebase_core_identities_pg_sql"](2),
    ))

    # ── 8. tools/d12_allocator_replay.py (955-tool active R4 gate D-12 receipt, 2 stmts -> 2 pairs; SA #4) ──
    d12_file = "tools/d12_allocator_replay.py"
    d12_d1 = _extract_d1_by_inventory_key(d12_file, repo_root)
    d12_ns = _load_python_pg_namespace(d12_file, repo_root)
    _add(ItemBSqlPair(
        statement_id="d12_replay.signal_dates",
        inventory_key="paper:read:223949ea85f55f15",
        batch="955-tool", domain="paper", domains=("paper",), file=d12_file,
        pg_symbol="SIGNAL_DATES_PG_SQL", direction="read",
        d1_sql=d12_d1["paper:read:223949ea85f55f15"],
        pg_sql=d12_ns["SIGNAL_DATES_PG_SQL"],
    ))
    _add(ItemBSqlPair(
        statement_id="d12_replay.market_next_session",
        inventory_key="market:read:7c3bff45033d178f",
        batch="955-tool", domain="market", domains=("market",), file=d12_file,
        pg_symbol="MARKET_NEXT_SESSION_PG_SQL", direction="read",
        d1_sql=d12_d1["market:read:7c3bff45033d178f"],
        pg_sql=d12_ns["MARKET_NEXT_SESSION_PG_SQL"],
    ))

    # ── 9. tools/r13_allocator_archive_replay.py (955-tool active, imported by d12, 2 stmts -> 2 pairs; SA #4) ──
    r13_file = "tools/r13_allocator_archive_replay.py"
    r13_d1 = _extract_d1_by_inventory_key(r13_file, repo_root)
    r13_ns = _load_python_pg_namespace(r13_file, repo_root)
    _add(ItemBSqlPair(
        statement_id="r13_replay.market_next_session",
        inventory_key="market:read:f14d6e51c9a94d6e",
        batch="955-tool", domain="market", domains=("market",), file=r13_file,
        pg_symbol="R13_MARKET_NEXT_SESSION_PG_SQL", direction="read",
        d1_sql=r13_d1["market:read:f14d6e51c9a94d6e"],
        pg_sql=r13_ns["R13_MARKET_NEXT_SESSION_PG_SQL"],
    ))
    _add(ItemBSqlPair(
        statement_id="r13_replay.signal_dates",
        inventory_key="paper:read:b5d7a3859dbf201b",
        batch="955-tool", domain="paper", domains=("paper",), file=r13_file,
        pg_symbol="R13_SIGNAL_DATES_PG_SQL", direction="read",
        d1_sql=r13_d1["paper:read:b5d7a3859dbf201b"],
        pg_sql=r13_ns["R13_SIGNAL_DATES_PG_SQL"],
    ))

    # ── 10. tools/finlab_rights_adjustment.py (955-tool active SQL emitter, 2 emitter stmts -> 10 pairs; SA #3) ──
    ra_file = "tools/finlab_rights_adjustment.py"
    ra_d1_ns, ra_pg_ns = _load_rights_adjustment_stdlib_namespaces(ra_file, repo_root)
    ra_plan = _MiniPlanFrame([
        {
            "symbol": "3149",
            "ex_date": "2026-07-17",
            "prev_date": "2026-07-16",
            "status": "applied",
            "adj_prev": 121.55,
            "adj_ex": 103.48,
            "m": 0.9304812834224598,
        },
    ])
    ra_stock_ids = {"3149": 42}
    ra_anchors = {
        "canonical_market_daily": {"3149": ("2026-07-13", 119.6)},
        "stock_prices": {"3149": ("2026-07-13", 119.6)},
    }
    ra_d1_first = ra_d1_ns["first_stored_statements"](ra_plan, ra_stock_ids)
    ra_pg_first = ra_pg_ns["first_stored_pg_sql"](ra_plan, ra_stock_ids)
    for idx, tbl_sfx in enumerate(("canonical", "stock_prices")):
        _add(ItemBSqlPair(
            statement_id=f"rights_adj.first_stored_{tbl_sfx}",
            inventory_key="market:read:ea91379c22e00380",
            batch="955-tool", domain="market", domains=("market",), file=ra_file,
            pg_symbol="first_stored_pg_sql", direction="read",
            d1_sql=ra_d1_first[idx],
            pg_sql=ra_pg_first[idx],
            is_fragment=True,
        ))
    ra_d1_stmts = ra_d1_ns["d1_statements"](ra_plan, ra_stock_ids, (), ra_anchors)
    ra_pg_stmts = ra_pg_ns["build_rights_adjustment_pg_sql"](ra_plan, ra_stock_ids, (), ra_anchors)
    for kind, direction in (("preview", "read"), ("apply", "write"), ("rollback", "write"), ("explain", "read")):
        for idx, tbl_sfx in enumerate(("canonical", "stock_prices")):
            d1_txt = ra_d1_stmts[kind][idx]
            pg_txt = ra_pg_stmts[kind][idx]
            if "\n" in d1_txt and d1_txt.startswith("-- "):
                d1_txt = d1_txt.split("\n", 1)[1]
            if "\n" in pg_txt and pg_txt.startswith("-- "):
                pg_txt = pg_txt.split("\n", 1)[1]
            _add(ItemBSqlPair(
                statement_id=f"rights_adj.{kind}_{tbl_sfx}",
                inventory_key="market:read:a2ca347fa75d5781",
                batch="955-tool", domain="market", domains=("market",), file=ra_file,
                pg_symbol="build_rights_adjustment_pg_sql", direction=direction,
                d1_sql=d1_txt,
                pg_sql=pg_txt,
                is_fragment=True,
            ))

    return pairs


class _MiniSeries(list):
    def __eq__(self, other: Any) -> list[bool]:  # type: ignore[override]
        return [x == other for x in self]

    def __ge__(self, other: Any) -> list[bool]:
        return [x >= other for x in self]


class _MiniLoc:
    def __init__(self, frame: "_MiniPlanFrame") -> None:
        self._frame = frame

    def __getitem__(self, key: tuple[list[bool], str]) -> list[Any]:
        mask, col = key
        return [row[col] for row, keep in zip(self._frame._rows, mask) if keep]


class _MiniIloc:
    def __init__(self, frame: "_MiniPlanFrame") -> None:
        self._frame = frame

    def __getitem__(self, sl: slice) -> "_MiniPlanFrame":
        return _MiniPlanFrame(self._frame._rows[sl])


class _MiniPlanFrame:
    """Stdlib-only minimal DataFrame shim for executing live rights_adjustment SQL emitters in offline CI."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = list(rows)
        self.loc = _MiniLoc(self)
        self.iloc = _MiniIloc(self)

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, str):
            return _MiniSeries(r[key] for r in self._rows)
        if isinstance(key, list):
            return _MiniPlanFrame([r for r, keep in zip(self._rows, key) if keep])
        raise TypeError(f"Unsupported _MiniPlanFrame key: {type(key)}")

    def sort_values(self, cols: list[str]) -> "_MiniPlanFrame":
        return _MiniPlanFrame(sorted(self._rows, key=lambda r: tuple(r[c] for c in cols)))

    def groupby(self, col: str, sort: bool = True) -> list[tuple[Any, "_MiniPlanFrame"]]:
        buckets: dict[Any, list[dict[str, Any]]] = {}
        for r in self._rows:
            buckets.setdefault(r[col], []).append(r)
        keys = sorted(buckets) if sort else list(buckets)
        return [(k, _MiniPlanFrame(buckets[k])) for k in keys]

    def itertuples(self, index: bool = False) -> list[Any]:
        from types import SimpleNamespace
        return [SimpleNamespace(**r) for r in self._rows]


def _load_rights_adjustment_stdlib_namespaces(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Stdlib-only AST loader for both live D1 and live PG SQL emitters in `tools/finlab_rights_adjustment.py`."""
    import ast

    full = repo_root / rel_path
    src = full.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(full))
    d1_names = {
        "ADJUSTED_FIELDS", "D1_RATIO_TOL", "REBASE_LINEAGE", "TABLES",
        "_lit", "_adj", "_adj_ratio", "_near", "_rebased", "_consistent",
        "first_stored_statements", "d1_statements",
    }
    d1_nodes: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if any(n in d1_names for n in names):
                d1_nodes.append(node)
        elif isinstance(node, ast.FunctionDef) and node.name in d1_names:
            d1_nodes.append(node)
    # `from __future__ import annotations` keeps type annotations strings (no pandas import at runtime)
    future_import = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations", asname=None)], level=0)
    mod_ast = ast.Module(body=[future_import, *d1_nodes], type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    d1_ns: dict[str, Any] = {}
    exec(compile(mod_ast, str(full), "exec"), d1_ns)
    pg_ns = _load_python_pg_namespace(rel_path, repo_root)
    return d1_ns, pg_ns


def compute_pair_sha256(pair: ItemBSqlPair) -> dict[str, str]:
    return {
        "d1_sha256": hashlib.sha256(pair.d1_sql.strip().encode("utf-8")).hexdigest(),
        "pg_sha256": hashlib.sha256(pair.pg_sql.strip().encode("utf-8")).hexdigest(),
    }


if __name__ == "__main__":
    loaded = load_all_item_b_sql_pairs()
    inv_keys = {p.inventory_key for p in loaded.values()}
    print(
        f"Card #955 Item B catalog: {len(loaded)} parity pairs covering "
        f"{len(inv_keys)} migrated D1 keys + {len(EXEMPT_ITEM_B_NON_PG_STATEMENTS)} non-PG disposition keys "
        f"= {len(inv_keys) + len(EXEMPT_ITEM_B_NON_PG_STATEMENTS)} total"
    )
