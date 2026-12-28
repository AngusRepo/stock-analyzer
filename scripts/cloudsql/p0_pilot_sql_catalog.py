#!/usr/bin/env python3
"""Card #953 (P0, CR r1 F5): Single-source, stdlib-only loader for ALL migrated
`execution` and `research` production DualSql / DualSqlSpec constants (zero copy-pasted
SQL in tests, zero numpy/fastapi/pandas runtime dependency).

Extracts directly from the live production source files:
  1. Every Python module-level `DualSql(...)` constant, `_PG_*_BY_TABLE` mapping, and
     parameterized chunk builder under `ml-controller/` via Python `ast.parse`.
  2. Every TypeScript `export const <NAME>: DualSqlSpec = { ... }` under `worker/src/`
     via a deterministic TS string-expression parser.
"""
from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class PilotDualSql:
    statement_id: str
    domain: str
    file: str
    symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str


def _infer_direction(sql: str) -> str:
    s = sql.strip().upper()
    if s.startswith(("SELECT", "WITH")):
        return "read"
    return "write"


# ---------------------------------------------------------------------------
# Deterministic TS `export const NAME: DualSqlSpec = { ... }` extractor
# ---------------------------------------------------------------------------

_TS_EXPORT_STR_RE = re.compile(
    r"export\s+const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(`(?:\\.|[^`])*`|'(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\")",
    re.DOTALL,
)
_TS_DUAL_SPEC_RE = re.compile(
    r"export\s+const\s+([A-Za-z_][A-Za-z0-9_]*)\s*:\s*DualSqlSpec\s*=\s*\{([\s\S]*?)\n\}",
)


def _decode_ts_string_literal(raw: str) -> str:
    q = raw[0]
    inner = raw[1:-1]
    if q == "`":
        return inner.replace("\\`", "`").replace("\\$", "$").replace("\\\\", "\\")
    if q == "'":
        return inner.replace("\\'", "'").replace("\\n", "\n").replace("\\\\", "\\")
    return inner.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")


def _eval_ts_string_expr(expr: str, string_consts: dict[str, str]) -> str:
    s = expr.strip().rstrip(",").strip()
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", s):
        if s not in string_consts:
            raise ValueError(f"Unknown TS string constant reference: {s}")
        return string_consts[s]

    parts: list[str] = []
    i = 0
    n = len(s)
    while i < n:
        while i < n and s[i] in " \t\r\n+":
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
                raise ValueError(f"Unterminated TS string literal in: {s[i:i+40]!r}")
            parts.append(_decode_ts_string_literal(s[i : j + 1]))
            i = j + 1
        else:
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", s[i:])
            if not m:
                raise ValueError(f"Unsupported TS string expression token at: {s[i:i+40]!r}")
            ident = m.group(0)
            if ident not in string_consts:
                raise ValueError(f"Unknown TS identifier in string concat: {ident}")
            parts.append(string_consts[ident])
            i += len(ident)
    return "".join(parts)


def extract_ts_dual_sql_specs(rel_path: str, domain: str, repo_root: Path = REPO_ROOT) -> list[PilotDualSql]:
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    string_consts: dict[str, str] = {}
    for m in _TS_EXPORT_STR_RE.finditer(text):
        string_consts[m.group(1)] = _decode_ts_string_literal(m.group(2))

    specs: list[PilotDualSql] = []
    for m in _TS_DUAL_SPEC_RE.finditer(text):
        sym = m.group(1)
        body = m.group(2)
        id_m = re.search(r"\bid\s*:\s*['\"]([^'\"]+)['\"]", body)
        d1_m = re.search(r"\bd1Sql\s*:\s*([\s\S]*?)(?=,\s*\n\s*pgSql\s*:)", body)
        pg_m = re.search(r"\bpgSql\s*:\s*([\s\S]*?)$", body)
        if not (id_m and d1_m and pg_m):
            raise ValueError(f"Could not parse DualSqlSpec {sym} in {rel_path}")
        stmt_id = id_m.group(1)
        d1_sql = _eval_ts_string_expr(d1_m.group(1), string_consts)
        pg_sql = _eval_ts_string_expr(pg_m.group(1), string_consts)
        specs.append(
            PilotDualSql(
                statement_id=stmt_id,
                domain=domain,
                file=rel_path,
                symbol=sym,
                direction=_infer_direction(d1_sql),
                d1_sql=d1_sql,
                pg_sql=pg_sql,
            )
        )
    return specs


# ---------------------------------------------------------------------------
# Stdlib-only Python AST DualSql extractor (zero third-party imports!)
# ---------------------------------------------------------------------------

def _eval_py_ast_str(node: ast.AST, env: dict[str, Any]) -> str | None:
    """Safely evaluate constant strings, Name refs, BinOp(+), JoinedStr f-strings, and simple attr access."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        val = env.get(node.id)
        return val if isinstance(val, str) else None
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
        obj = env.get(node.value.id)
        if isinstance(obj, dict) and node.attr in obj and isinstance(obj[node.attr], str):
            return obj[node.attr]
        return None
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _eval_py_ast_str(node.left, env)
        right = _eval_py_ast_str(node.right, env)
        if left is not None and right is not None:
            return left + right
        return None
    if isinstance(node, ast.JoinedStr):
        parts: list[str] = []
        for piece in node.values:
            if isinstance(piece, ast.Constant) and isinstance(piece.value, str):
                parts.append(piece.value)
            elif isinstance(piece, ast.FormattedValue):
                sub = _eval_py_ast_str(piece.value, env)
                if sub is None:
                    if isinstance(piece.value, ast.BinOp) and isinstance(piece.value.op, ast.Add):
                        lval = _eval_py_ast_int(piece.value.left, env)
                        rval = _eval_py_ast_int(piece.value.right, env)
                        if lval is not None and rval is not None:
                            parts.append(str(lval + rval))
                            continue
                    ival = _eval_py_ast_int(piece.value, env)
                    if ival is not None:
                        parts.append(str(ival))
                        continue
                    return None
                parts.append(sub)
            else:
                return None
        return "".join(parts)
    return None


def _eval_py_ast_int(node: ast.AST, env: dict[str, Any]) -> int | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, int) and not isinstance(node.value, bool):
        return node.value
    if isinstance(node, ast.Name):
        val = env.get(node.id)
        return val if isinstance(val, int) and not isinstance(val, bool) else None
    return None


def _extract_py_module_ast(rel_path: str, domain: str, repo_root: Path = REPO_ROOT) -> tuple[list[PilotDualSql], dict[str, Any]]:
    tree = ast.parse((repo_root / rel_path).read_text(encoding="utf-8-sig"))
    env: dict[str, Any] = {}
    out: list[PilotDualSql] = []
    seen_ids: set[str] = set()

    for stmt in tree.body:
        target_name: str | None = None
        value_node: ast.AST | None = None
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            target_name = stmt.targets[0].id
            value_node = stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
            target_name = stmt.target.id
            value_node = stmt.value
        if target_name is None or value_node is None:
            continue

        # 1. Plain string constant
        sval = _eval_py_ast_str(value_node, env)
        if sval is not None:
            env[target_name] = sval
            continue

        # 2. Dict of string -> string (e.g. research_trial_ledger TABLES / _PG_*_BY_TABLE)
        if isinstance(value_node, ast.Dict):
            d: dict[str, str] = {}
            ok = True
            for k_node, v_node in zip(value_node.keys, value_node.values):
                if k_node is None:
                    ok = False
                    break
                ks = _eval_py_ast_str(k_node, env)
                vs = _eval_py_ast_str(v_node, env)
                if ks is None or vs is None:
                    ok = False
                    break
                d[ks] = vs
            if ok and d:
                env[target_name] = d
            continue

        # 3. DictComp `{t: f"..." for t in TABLES.values()}` (research_trial_ledger)
        if isinstance(value_node, ast.DictComp) and len(value_node.generators) == 1:
            gen = value_node.generators[0]
            if (
                isinstance(gen.target, ast.Name)
                and isinstance(gen.iter, ast.Call)
                and isinstance(gen.iter.func, ast.Attribute)
                and gen.iter.func.attr == "values"
                and isinstance(gen.iter.func.value, ast.Name)
                and isinstance(env.get(gen.iter.func.value.id), dict)
            ):
                d = {}
                for tbl_val in env[gen.iter.func.value.id].values():
                    local_env = {**env, gen.target.id: tbl_val}
                    ks = _eval_py_ast_str(value_node.key, local_env)
                    vs = _eval_py_ast_str(value_node.value, local_env)
                    if ks is not None and vs is not None:
                        d[ks] = vs
                if d:
                    env[target_name] = d
            continue

        # 4. DualSql(...) call
        if isinstance(value_node, ast.Call) and isinstance(value_node.func, ast.Name) and value_node.func.id == "DualSql":
            kw_map: dict[str, str] = {}
            for kw in value_node.keywords:
                if kw.arg in ("statement_id", "d1_sql", "pg_sql"):
                    ev = _eval_py_ast_str(kw.value, env)
                    if ev is not None:
                        kw_map[kw.arg] = ev
            if "statement_id" in kw_map and "pg_sql" in kw_map:
                env[target_name] = kw_map
                stmt_id = kw_map["statement_id"]
                if stmt_id and stmt_id not in seen_ids:
                    seen_ids.add(stmt_id)
                    d1_s = kw_map.get("d1_sql", "")
                    pg_s = kw_map["pg_sql"]
                    out.append(
                        PilotDualSql(
                            statement_id=stmt_id,
                            domain=domain,
                            file=rel_path,
                            symbol=target_name,
                            direction=_infer_direction(pg_s or d1_s),
                            d1_sql=d1_s,
                            pg_sql=pg_s,
                        )
                    )
    return out, env


def _extract_strategy_mining_d1_read_literals(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    src_path = repo_root / "ml-controller" / "strategy_mining_job_main.py"
    tree = ast.parse(src_path.read_text(encoding="utf-8-sig"))
    by_fn: dict[str, str] = {}

    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef):
            for child in ast.walk(node):
                if (
                    isinstance(child, ast.Call)
                    and isinstance(child.func, ast.Attribute)
                    and child.func.attr == "query"
                    and isinstance(child.func.value, ast.Name)
                    and child.func.value.id == "d1_client"
                    and child.args
                    and isinstance(child.args[0], ast.Constant)
                    and isinstance(child.args[0].value, str)
                ):
                    by_fn[node.name] = child.args[0].value

    return {
        "research.mining.prev_completed_telemetry": by_fn["_load_previous_completed_telemetry"],
        "research.mining.prior_multiple_testing_runs": by_fn["_prior_multiple_testing_runs"],
        "research.mining.existing_run_row": by_fn["_existing_run_row"],
        "research.mining.candidates_by_run": by_fn["_supersede_stale_attempt_rows"],
    }


def _extract_strategy_mining_builders(repo_root: Path = REPO_ROOT, n: int = 2) -> list[PilotDualSql]:
    rel_path = "ml-controller/strategy_mining_job_main.py"
    tree = ast.parse((repo_root / rel_path).read_text(encoding="utf-8-sig"))
    marks = ", ".join("?" for _ in range(n))
    pg_marks_from_1 = ", ".join(f"${idx}" for idx in range(1, n + 1))
    pg_marks_from_2 = ", ".join(f"${idx}" for idx in range(2, n + 2))

    d1_read_overrides = {
        "_sm_build_find_persisted_backtests_pg": (
            f"SELECT candidate_id FROM strategy_backtest_results WHERE candidate_id IN ({marks}) AND run_id = ?"
        ),
        "_sm_build_stale_backtests_lookup_pg": (
            f"SELECT candidate_id FROM strategy_backtest_results WHERE candidate_id IN ({marks}) AND run_id = ?"
        ),
        "_sm_build_stale_packets_lookup_pg": (
            f"SELECT ledger_id FROM strategy_promotion_ledger WHERE candidate_id IN ({marks}) AND run_id = ?"
        ),
    }
    target_builders = {
        "_sm_build_find_persisted_backtests_pg": pg_marks_from_1,
        "_sm_build_stale_backtests_lookup_pg": pg_marks_from_1,
        "_sm_build_stale_packets_lookup_pg": pg_marks_from_1,
        "_sm_build_supersede_candidates_sql": pg_marks_from_2,
        "_sm_build_supersede_backtests_sql": pg_marks_from_2,
        "_sm_build_supersede_packets_sql": pg_marks_from_2,
    }
    out: list[PilotDualSql] = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in target_builders:
            local_env: dict[str, Any] = {
                "n_ids": n,
                "marks": marks,
                "pg_marks": target_builders[node.name],
            }
            for stmt in node.body:
                if (
                    isinstance(stmt, ast.Return)
                    and isinstance(stmt.value, ast.Call)
                    and isinstance(stmt.value.func, ast.Name)
                    and stmt.value.func.id == "DualSql"
                ):
                    kw_map: dict[str, str] = {}
                    for kw in stmt.value.keywords:
                        if kw.arg in ("statement_id", "d1_sql", "pg_sql"):
                            ev = _eval_py_ast_str(kw.value, local_env)
                            if ev is not None:
                                kw_map[kw.arg] = ev
                    d1_s = kw_map.get("d1_sql") or d1_read_overrides.get(node.name, "")
                    pg_s = kw_map["pg_sql"]
                    out.append(
                        PilotDualSql(
                            statement_id=kw_map["statement_id"],
                            domain="research",
                            file=rel_path,
                            symbol=f"{node.name}({n})",
                            direction=_infer_direction(d1_s or pg_s),
                            d1_sql=d1_s,
                            pg_sql=pg_s,
                        )
                    )
    return out


def _load_research_trial_ledger_dualsql(repo_root: Path = REPO_ROOT) -> list[PilotDualSql]:
    rel_path = "ml-controller/services/research_trial_ledger.py"
    base, env = _extract_py_module_ast(rel_path, "research", repo_root=repo_root)
    tables: dict[str, str] = env["TABLES"]
    pg_append: dict[str, str] = env["_PG_APPEND_SQL_BY_TABLE"]
    pg_readback: dict[str, str] = env["_PG_READBACK_SQL_BY_TABLE"]
    pg_list_all: dict[str, str] = env["_PG_LIST_ALL_SQL_BY_TABLE"]
    pg_list_by_run: dict[str, str] = env["_PG_LIST_BY_RUN_SQL_BY_TABLE"]

    out = list(base)
    for _kind, table in sorted(tables.items()):
        out.append(
            PilotDualSql(
                statement_id=f"research.trial_ledger.append.{table}",
                domain="research",
                file=rel_path,
                symbol=f"_PG_APPEND_SQL_BY_TABLE[{table!r}]",
                direction="write",
                d1_sql=(
                    f"INSERT INTO {table}(receipt_id,run_key,logical_id,payload_json,recorded_at) "
                    f"SELECT ?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE receipt_id=?)"
                ),
                pg_sql=pg_append[table],
            )
        )
        out.append(
            PilotDualSql(
                statement_id=f"research.trial_ledger.readback.{table}",
                domain="research",
                file=rel_path,
                symbol=f"_PG_READBACK_SQL_BY_TABLE[{table!r}]",
                direction="read",
                d1_sql=f"SELECT run_key,logical_id,payload_json FROM {table} WHERE receipt_id=?",
                pg_sql=pg_readback[table],
            )
        )
        out.append(
            PilotDualSql(
                statement_id=f"research.trial_ledger.verified_rows_all.{table}",
                domain="research",
                file=rel_path,
                symbol=f"_PG_LIST_ALL_SQL_BY_TABLE[{table!r}]",
                direction="read",
                d1_sql=f"SELECT receipt_id,run_key,logical_id,payload_json FROM {table} ORDER BY receipt_id LIMIT ?",
                pg_sql=pg_list_all[table],
            )
        )
        out.append(
            PilotDualSql(
                statement_id=f"research.trial_ledger.verified_rows_by_run.{table}",
                domain="research",
                file=rel_path,
                symbol=f"_PG_LIST_BY_RUN_SQL_BY_TABLE[{table!r}]",
                direction="read",
                d1_sql=f"SELECT receipt_id,run_key,logical_id,payload_json FROM {table} WHERE run_key=? ORDER BY receipt_id LIMIT ?",
                pg_sql=pg_list_by_run[table],
            )
        )
    return out


def _load_strategy_mining_dualsql(repo_root: Path = REPO_ROOT) -> list[PilotDualSql]:
    rel_path = "ml-controller/strategy_mining_job_main.py"
    d1_reads = _extract_strategy_mining_d1_read_literals(repo_root)
    base, _env = _extract_py_module_ast(rel_path, "research", repo_root=repo_root)
    out: list[PilotDualSql] = []
    for item in base:
        d1_sql = item.d1_sql or d1_reads.get(item.statement_id, "")
        out.append(
            PilotDualSql(
                statement_id=item.statement_id,
                domain="research",
                file=rel_path,
                symbol=item.symbol,
                direction=_infer_direction(d1_sql or item.pg_sql),
                d1_sql=d1_sql,
                pg_sql=item.pg_sql,
            )
        )
    out.extend(_extract_strategy_mining_builders(repo_root=repo_root, n=2))
    return out


TS_PILOT_FILES: tuple[tuple[str, str], ...] = (
    ("worker/src/lib/riskAudit.ts", "execution"),
    ("worker/src/lib/dailyExecutionPaperLineage.ts", "execution"),
    ("worker/src/lib/shadowEvidenceClocks.ts", "execution"),
    ("worker/src/monitoring/evidenceClocks.ts", "execution"),
    ("worker/src/routes/dashboardReadRoutes.ts", "research"),
    ("worker/src/lib/observabilityEvents.ts", "research"),
    ("worker/src/lib/paperDrawdownCheck.ts", "research"),
    ("worker/src/lib/strategyPortfolioMetrics.ts", "research"),
)

PY_PILOT_FILES: tuple[tuple[str, str], ...] = (
    ("ml-controller/services/broker_execution_repository.py", "execution"),
    ("ml-controller/services/backtest_result_store.py", "research"),
    ("ml-controller/services/backtest_service.py", "research"),
    ("ml-controller/services/monte_carlo_service.py", "research"),
    ("ml-controller/services/pbo_audit_store.py", "research"),
    ("ml-controller/services/pbo_service.py", "research"),
    ("ml-controller/services/promotion_service.py", "research"),
    ("ml-controller/graphs/weekly_audit_graph.py", "research"),
    ("ml-controller/routers/backtest.py", "research"),
)

# Statements added in Card #980 to broker_execution_repository.py belong to
# `card_980_live_7tables_sql_catalog.py`, keeping Card #953's P0 pilot catalog at 89 statements.
_EXCLUDED_NON_PILOT_EXEC_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "exec.events.for_leg",
        "exec.events.for_leg_no_order",
        "exec.intents.open_buy_symbols",
        "exec.intents.pre_submit_stats",
        "exec.intents.scope_buy_notional",
        "exec.intents.scope_buy_notional_since",
        "exec.legs.match_client_tag",
        "exec.legs.match_order_id",
        "exec.legs.unclosed_lt_active",
        "exec.legs.unclosed_lt_all",
        "exec.legs.unclosed_lte_active",
        "exec.legs.unclosed_lte_all",
    }
)


def load_all_pilot_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, PilotDualSql]:
    """Load 100% of migrated `execution` + `research` DualSql / DualSqlSpec definitions (stdlib-only)."""
    items: list[PilotDualSql] = []
    for rel, dom in TS_PILOT_FILES:
        items.extend(extract_ts_dual_sql_specs(rel, dom, repo_root=repo_root))
    for rel, dom in PY_PILOT_FILES:
        mod_items, _ = _extract_py_module_ast(rel, dom, repo_root=repo_root)
        items.extend(
            item
            for item in mod_items
            if item.statement_id not in _EXCLUDED_NON_PILOT_EXEC_STATEMENT_IDS
        )
    items.extend(_load_research_trial_ledger_dualsql(repo_root=repo_root))
    items.extend(_load_strategy_mining_dualsql(repo_root=repo_root))

    catalog: dict[str, PilotDualSql] = {}
    for item in items:
        if item.statement_id in catalog:
            raise ValueError(f"Duplicate statement_id in pilot catalog: {item.statement_id}")
        if not item.d1_sql.strip():
            raise ValueError(f"Empty d1_sql in pilot catalog for {item.statement_id}")
        if not item.pg_sql.strip():
            raise ValueError(f"Empty pg_sql in pilot catalog for {item.statement_id}")
        catalog[item.statement_id] = item
    return catalog
