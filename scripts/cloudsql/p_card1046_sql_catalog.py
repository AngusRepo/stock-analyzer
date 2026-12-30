#!/usr/bin/env python3
"""Card #1046 (cloudsql-migration): Single-source, stdlib-only catalog for all 25
non-learning production SQL statements across 9 files:
  Item 1 (Monthly dispatch & EV parity, 3 stmts):
    - ml-controller/routers/walk_forward.py (1824 ops read, 2037 ops write, 3034 core read)
  Item 2 (OPB nightly replay, 5 stmts):
    - ml-controller/services/l4_opb_arm_replay.py (52 paper read, 213 market read dyn, 434 market read, 689 paper read)
    - ml-controller/services/l4_distribution_context.py (89 paper read)
  Item 3 (Cutover warm start, 7 stmts):
    - ml-controller/services/l4_opb_cutover_warm_start.py (406 market dyn, 500 market, 514 market dyn, 672 market, 905 paper, 945 paper, 998 paper)
  Item 4 (Other 10 stmts):
    - worker/src/lib/metaLearningRewardLedger.ts (442 core read dyn OR-pairs; static arities 1..40)
    - ml-controller/services/paired_nav_collection.py (258 paper read; matches existing paper PG SQL)
    - worker/src/lib/pipelineDecisionMaturity.ts (545 core dyn, 590 ops read, 874 market read)
    - worker/src/monitoring/opb.ts (14 paper read, 24 paper read)
    - worker/src/monitoring/modelOps.ts (31 paper read, 33 paper read, 86 paper read)

Zero hand-copied SQL: every D1 literal and PG-native equivalent is extracted directly
from its production source file at load time.
"""
from __future__ import annotations

import ast
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

CLOUDSQL_DIR = Path(__file__).resolve().parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

from p2_market_core_item_b_sql_catalog import extract_ts_constants  # noqa: E402

CARD1046_TARGET_FILES: tuple[str, ...] = (
    "ml-controller/routers/walk_forward.py",
    "ml-controller/services/l4_opb_arm_replay.py",
    "ml-controller/services/l4_distribution_context.py",
    "ml-controller/services/l4_opb_cutover_warm_start.py",
    "ml-controller/services/paired_nav_collection.py",
    "worker/src/lib/metaLearningRewardLedger.ts",
    "worker/src/lib/pipelineDecisionMaturity.ts",
    "worker/src/monitoring/opb.ts",
    "worker/src/monitoring/modelOps.ts",
)

CARD1046_INVENTORY_KEYS: tuple[str, ...] = (
    # Item 1
    "ops:read:efbe6932075b8a2e",
    "ops:write:d6e636d4aa506496",
    "core:read:5c3dfbec7188cda3",
    # Item 2
    "paper:read:55c19d03aaf814e1",
    "market:read:54cae89e1087f654",
    "market:read:92e8f24104dd016e",
    "paper:read:d75d0f967f28b71a",
    "paper:read:6c4dff06460eab74",
    # Item 3
    "market:read:9c25f5bb737fee37",
    "market:read:8a25ce82dfaf75f0",
    "market:read:f15a738fe8da893b",
    "market:read:6a3c625991b7f3bb",
    "paper:read:01b1ddd6cf0a424a",
    "paper:read:45065fd5d42e5d4b",
    "paper:read:62d749c366e2ccbd",
    # Item 4
    "core:read:9abb4695ac17da4c",
    "paper:read:7720c0a48199fb6a",
    "core:read:214747e667ad7401",
    "ops:read:096266f9f625f68c",
    "market:read:1b8a5e8239fe0fa4",
    "paper:read:fabe0792459b3cd0",
    "paper:read:2bde90e052d6b8fd",
    "paper:read:edfb9d19e6830024",
    "paper:read:471e3829e0611999",
    "paper:read:3c54cccf2910af6e",
)

LINUCB_PAIR_MAX_ARITY = 40


@dataclass(frozen=True)
class Card1046SqlPair:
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


def _load_py_pg_symbols(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Execute ONLY `PG_*_SQL` assignments and `build_*_pg_sql` functions from a Python source file."""
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    ns: dict[str, Any] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name.startswith("PG_") and name.endswith("_SQL"):
                mod = ast.Module(body=[node], type_ignores=[])
                exec(compile(mod, rel_path, "exec"), ns)  # noqa: S102
        elif isinstance(node, ast.FunctionDef) and node.name.endswith("_pg_sql"):
            mod = ast.Module(body=[node], type_ignores=[])
            exec(compile(mod, rel_path, "exec"), ns)  # noqa: S102
    return ns


def _find_py_literal_containing(rel_path: str, needle: str, *, repo_root: Path = REPO_ROOT,
                                fn_name: str | None = None) -> str:
    """Extract an exact Python string literal (or JoinedStr/BinOp template) containing `needle`."""
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)

    matches: list[str] = []

    def _visit(node: ast.AST, cur_fn: str | None) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            cur_fn = node.name
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id.startswith("PG_"):
                return
        if isinstance(node, ast.FunctionDef) and node.name.endswith("_pg_sql"):
            return
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if needle in node.value and (fn_name is None or cur_fn == fn_name):
                matches.append(node.value)
        for child in ast.iter_child_nodes(node):
            _visit(child, cur_fn)

    _visit(tree, None)
    uniq = list(dict.fromkeys(matches))
    if len(uniq) != 1:
        raise ValueError(f"{rel_path} (fn={fn_name}): expected 1 literal matching {needle!r}, got {len(uniq)}")
    return uniq[0]


def _extract_py_in_list_template(rel_path: str, fn_name: str, placeholder_token: str, arity: int,
                                 *, repo_root: Path = REPO_ROOT) -> str:
    """Evaluate a Python f-string / `+` concatenation containing a dynamic IN-list marks placeholder."""
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    target_fn: ast.FunctionDef | None = None
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == fn_name:
            target_fn = node
            break
    if target_fn is None:
        raise ValueError(f"{rel_path}: function {fn_name} not found")

    marks = ",".join("?" for _ in range(arity))

    def _eval_expr(expr: ast.AST) -> str | None:
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            return expr.value
        if isinstance(expr, ast.JoinedStr):
            parts: list[str] = []
            for v in expr.values:
                if isinstance(v, ast.Constant) and isinstance(v.value, str):
                    parts.append(v.value)
                elif isinstance(v, ast.FormattedValue) and isinstance(v.value, ast.Name) and v.value.id == placeholder_token:
                    parts.append(marks)
                else:
                    return None
            return "".join(parts)
        if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
            left = _eval_expr(expr.left)
            right = _eval_expr(expr.right)
            if left is not None and right is not None:
                return left + right
            # Handle `",".join("?" * len(chunk))` inside BinOp
            if isinstance(expr.right, ast.Call) and isinstance(expr.right.func, ast.Attribute) and expr.right.func.attr == "join":
                if left is not None:
                    return left + marks
            if isinstance(expr.left, ast.Call) and isinstance(expr.left.func, ast.Attribute) and expr.left.func.attr == "join":
                if right is not None:
                    return marks + right
            return None
        return None

    hits: list[str] = []
    for node in ast.walk(target_fn):
        if isinstance(node, ast.Call) and node.args:
            val = _eval_expr(node.args[0])
            if val and f"IN ({marks})" in val:
                hits.append(val)
    uniq = list(dict.fromkeys(hits))
    if len(uniq) != 1:
        raise ValueError(f"{rel_path}::{fn_name}: expected 1 dynamic IN SQL, got {len(uniq)}")
    return uniq[0]


def _extract_ts_prepare_template(rel_path: str, needle: str, *, repo_root: Path = REPO_ROOT) -> str:
    """Extract a static TS template literal passed to `.prepare(` containing `needle`."""
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(r"\.prepare\(\s*`([\s\S]*?)`\s*\)", txt)
    hits = [mm.group(1) for mm in re.finditer(r"\.prepare\(\s*`([\s\S]*?)`\s*\)", txt) if needle in mm.group(1)]
    if len(hits) != 1:
        raise ValueError(f"{rel_path}: expected 1 .prepare(`...`) matching {needle!r}, got {len(hits)}")
    return hits[0]


def _extract_ts_single_return_template(rel_path: str, fn_name: str, *, repo_root: Path = REPO_ROOT) -> str:
    """Extract the return template literal inside an exported TS function."""
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(
        rf"export\s+function\s+{re.escape(fn_name)}\s*\([^)]*\)[^{{]*\{{([\s\S]*?)\n\}}",
        txt,
    )
    if not m:
        raise ValueError(f"{rel_path}: export function {fn_name} not found")
    return m.group(1)


def _eval_l4_target_symbol_names_ts(rel_path: str, count: int, *, pg: bool, repo_root: Path = REPO_ROOT) -> str:
    fn = "l4TargetSymbolNamesPgSql" if pg else "l4TargetSymbolNamesSql"
    body = _extract_ts_single_return_template(rel_path, fn, repo_root=repo_root)
    m = re.search(r"return\s+`([^\n]+)`", body)
    if not m:
        raise ValueError(f"{rel_path}::{fn}: return template not found")
    tpl = m.group(1)
    if pg:
        marks = ", ".join(f"${i}" for i in range(1, count + 1))
    else:
        marks = ", ".join("?" for _ in range(count))
    return re.sub(r"IN\s*\(\$\{.*\}\)", f"IN ({marks})", tpl)


def _eval_linucb_pair_ts(rel_path: str, pair_count: int, *, pg: bool, repo_root: Path = REPO_ROOT) -> str:
    if not pg:
        tpl = _extract_ts_prepare_template(rel_path, "WHERE ${pairClause}", repo_root=repo_root)
        pair_clause = " OR ".join("(date=? AND stock_id=?)" for _ in range(pair_count))
        return tpl.replace("${pairClause}", pair_clause)
    body = _extract_ts_single_return_template(
        rel_path, "buildLinUcbRecommendationContextByPairsPgSql", repo_root=repo_root
    )
    m = re.search(r"return\s+`([\s\S]*?)`", body)
    if not m:
        raise ValueError(f"{rel_path}::buildLinUcbRecommendationContextByPairsPgSql: return template not found")
    pair_clause = " OR ".join(
        f"(date = ${idx * 2 + 1} AND stock_id = ${idx * 2 + 2}::bigint)" for idx in range(pair_count)
    )
    return m.group(1).replace("${pairClause}", pair_clause)


def load_card1046_sql_pairs(repo_root: Path = REPO_ROOT) -> list[Card1046SqlPair]:
    """Load all 25 Card #1046 SQL inventory entries (64 concrete D1/PG pairs including
    all 40 static OR-pair arities for `metaLearningRewardLedger.ts:442`)."""
    pairs: list[Card1046SqlPair] = []

    def add(
        statement_id: str,
        inventory_key: str,
        domain: str,
        rel_file: str,
        pg_symbol: str,
        direction: str,
        d1_sql: str,
        pg_sql: str,
    ) -> None:
        pairs.append(
            Card1046SqlPair(
                statement_id=statement_id,
                inventory_key=inventory_key,
                batch="card_1046",
                domain=domain,
                domains=(domain,),
                file=rel_file,
                pg_symbol=pg_symbol,
                direction=direction,
                d1_sql=d1_sql,
                pg_sql=pg_sql,
            )
        )

    # -----------------------------------------------------------------------
    # Item 1: ml-controller/routers/walk_forward.py (3 stmts)
    # -----------------------------------------------------------------------
    wf_rel = "ml-controller/routers/walk_forward.py"
    wf_pg = _load_py_pg_symbols(wf_rel, repo_root)
    add(
        "card1046.walk_forward.load_webhook",
        "ops:read:efbe6932075b8a2e",
        "ops",
        wf_rel,
        "PG_WF_LOAD_WEBHOOK_BY_IDEMPOTENCY_KEY_SQL",
        "read",
        _find_py_literal_containing(wf_rel, "SELECT status, payload_summary FROM webhook_log", repo_root=repo_root, fn_name="_load_webhook_sync"),
        wf_pg["PG_WF_LOAD_WEBHOOK_BY_IDEMPOTENCY_KEY_SQL"],
    )
    add(
        "card1046.walk_forward.record_terminal_poll",
        "ops:write:d6e636d4aa506496",
        "ops",
        wf_rel,
        "PG_WF_RECORD_TERMINAL_POLL_SQL",
        "write",
        _find_py_literal_containing(wf_rel, "UPDATE webhook_log", repo_root=repo_root, fn_name="_record_terminal_poll_sync"),
        wf_pg["PG_WF_RECORD_TERMINAL_POLL_SQL"],
    )
    add(
        "card1046.walk_forward.ev_parity_latest_date",
        "core:read:5c3dfbec7188cda3",
        "core",
        wf_rel,
        "PG_WF_LATEST_EV_PARITY_PREDICTION_DATE_SQL",
        "read",
        _find_py_literal_containing(wf_rel, "SELECT MAX(date) prediction_date", repo_root=repo_root, fn_name="_assess_ev_parity_sync"),
        wf_pg["PG_WF_LATEST_EV_PARITY_PREDICTION_DATE_SQL"],
    )

    # -----------------------------------------------------------------------
    # Item 2: l4_opb_arm_replay.py (4 stmts) + l4_distribution_context.py (1 stmt)
    # -----------------------------------------------------------------------
    rep_rel = "ml-controller/services/l4_opb_arm_replay.py"
    rep_pg = _load_py_pg_symbols(rep_rel, repo_root)
    add(
        "card1046.l4_opb_arm_replay.first_formal_plan",
        "paper:read:55c19d03aaf814e1",
        "paper",
        rep_rel,
        "PG_FIRST_FORMAL_PLAN_SQL",
        "read",
        _find_py_literal_containing(rep_rel, "SELECT plan_id,allocation_snapshot_id,created_at,payload_json FROM l4_portfolio_plans_v1", repo_root=repo_root, fn_name="first_formal_plan"),
        rep_pg["PG_FIRST_FORMAL_PLAN_SQL"],
    )
    add(
        "card1046.l4_opb_arm_replay.load_session_prices_in2",
        "market:read:54cae89e1087f654",
        "market",
        rep_rel,
        "build_load_session_prices_pg_sql(2)",
        "read",
        _extract_py_in_list_template(rep_rel, "load_session_prices", "marks", 2, repo_root=repo_root),
        rep_pg["build_load_session_prices_pg_sql"](2),
    )
    add(
        "card1046.l4_opb_arm_replay.next_sessions",
        "market:read:92e8f24104dd016e",
        "market",
        rep_rel,
        "PG_REPLAY_NEXT_SESSIONS_SQL",
        "read",
        _find_py_literal_containing(rep_rel, "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' AND date>? ORDER BY date LIMIT ?", repo_root=repo_root, fn_name="replay_day_v3"),
        rep_pg["PG_REPLAY_NEXT_SESSIONS_SQL"],
    )
    add(
        "card1046.l4_opb_arm_replay.attach_daily_replay_dates",
        "paper:read:d75d0f967f28b71a",
        "paper",
        rep_rel,
        "PG_ATTACH_DAILY_REPLAY_DATES_SQL",
        "read",
        _find_py_literal_containing(rep_rel, "SELECT DISTINCT signal_date FROM l4_portfolio_plans_v1 WHERE account_id=1 AND activated=1 AND signal_date<?", repo_root=repo_root, fn_name="attach_daily_replay"),
        rep_pg["PG_ATTACH_DAILY_REPLAY_DATES_SQL"],
    )

    dist_rel = "ml-controller/services/l4_distribution_context.py"
    dist_pg = _load_py_pg_symbols(dist_rel, repo_root)
    add(
        "card1046.l4_distribution_context.policy_account_rewards",
        "paper:read:6c4dff06460eab74",
        "paper",
        dist_rel,
        "PG_L4_POLICY_ACCOUNT_REWARDS_BEFORE_SQL",
        "read",
        _find_py_literal_containing(dist_rel, "SELECT payload_json FROM l4_policy_account_rewards_v1 WHERE known_date<?", repo_root=repo_root, fn_name="reward_reader"),
        dist_pg["PG_L4_POLICY_ACCOUNT_REWARDS_BEFORE_SQL"],
    )

    # -----------------------------------------------------------------------
    # Item 3: l4_opb_cutover_warm_start.py (7 stmts)
    # -----------------------------------------------------------------------
    warm_rel = "ml-controller/services/l4_opb_cutover_warm_start.py"
    warm_pg = _load_py_pg_symbols(warm_rel, repo_root)
    add(
        "card1046.l4_opb_cutover_warm_start.load_pool_volumes_in2",
        "market:read:9c25f5bb737fee37",
        "market",
        warm_rel,
        "build_load_pool_volumes_pg_sql(2)",
        "read",
        _extract_py_in_list_template(warm_rel, "load_pool_volumes", "marks", 2, repo_root=repo_root),
        warm_pg["build_load_pool_volumes_pg_sql"](2),
    )
    add(
        "card1046.l4_opb_cutover_warm_start.risk_calendar_dates",
        "market:read:8a25ce82dfaf75f0",
        "market",
        warm_rel,
        "PG_WARM_RISK_CALENDAR_DATES_SQL",
        "read",
        _find_py_literal_containing(warm_rel, "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' AND date<=? ORDER BY date DESC LIMIT ?", repo_root=repo_root, fn_name="load_canonical_risk_payloads"),
        warm_pg["PG_WARM_RISK_CALENDAR_DATES_SQL"],
    )
    add(
        "card1046.l4_opb_cutover_warm_start.risk_prices_in2",
        "market:read:f15a738fe8da893b",
        "market",
        warm_rel,
        "build_load_canonical_risk_prices_pg_sql(2)",
        "read",
        _extract_py_in_list_template(warm_rel, "load_canonical_risk_payloads", "marks", 2, repo_root=repo_root),
        warm_pg["build_load_canonical_risk_prices_pg_sql"](2),
    )
    add(
        "card1046.l4_opb_cutover_warm_start.hold_status_sessions",
        "market:read:6a3c625991b7f3bb",
        "market",
        warm_rel,
        "PG_WARM_HOLD_STATUS_SESSIONS_SQL",
        "read",
        _find_py_literal_containing(warm_rel, "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' AND date>? ORDER BY date LIMIT ?", repo_root=repo_root, fn_name="hold_status"),
        warm_pg["PG_WARM_HOLD_STATUS_SESSIONS_SQL"],
    )
    add(
        "card1046.l4_opb_cutover_warm_start.cutover_plan_with_digests",
        "paper:read:01b1ddd6cf0a424a",
        "paper",
        warm_rel,
        "PG_WARM_CUTOVER_PLAN_WITH_DIGESTS_SQL",
        "read",
        _find_py_literal_containing(warm_rel, "SELECT signal_date,plan_id,allocation_snapshot_id,json_extract(payload_json,'$.l3_identity') AS l3", repo_root=repo_root, fn_name="_cutover_plan_with_digests"),
        warm_pg["PG_WARM_CUTOVER_PLAN_WITH_DIGESTS_SQL"],
    )
    add(
        "card1046.l4_opb_cutover_warm_start.load_plan_target_symbols",
        "paper:read:45065fd5d42e5d4b",
        "paper",
        warm_rel,
        "PG_WARM_LOAD_PLAN_TARGET_SYMBOLS_SQL",
        "read",
        _find_py_literal_containing(warm_rel, "json_each(p.payload_json, '$.targets')", repo_root=repo_root, fn_name="_load_plan_target_symbols"),
        warm_pg["PG_WARM_LOAD_PLAN_TARGET_SYMBOLS_SQL"],
    )
    add(
        "card1046.l4_opb_cutover_warm_start.cutover_plan",
        "paper:read:62d749c366e2ccbd",
        "paper",
        warm_rel,
        "PG_WARM_CUTOVER_PLAN_SQL",
        "read",
        _find_py_literal_containing(warm_rel, "SELECT signal_date,json_extract(payload_json,'$.l3_identity') AS l3 FROM l4_portfolio_plans_v1", repo_root=repo_root, fn_name="cutover_plan"),
        warm_pg["PG_WARM_CUTOVER_PLAN_SQL"],
    )

    # -----------------------------------------------------------------------
    # Item 4: Other 10 statements across 5 files
    # -----------------------------------------------------------------------
    # 4a. metaLearningRewardLedger.ts:442 — static OR-pair arities 1..40
    linucb_rel = "worker/src/lib/metaLearningRewardLedger.ts"
    for arity in range(1, LINUCB_PAIR_MAX_ARITY + 1):
        add(
            f"card1046.meta_learning_reward_ledger.daily_recommendations_pairs_{arity}",
            "core:read:9abb4695ac17da4c",
            "core",
            linucb_rel,
            f"buildLinUcbRecommendationContextByPairsPgSql({arity})",
            "read",
            _eval_linucb_pair_ts(linucb_rel, arity, pg=False, repo_root=repo_root),
            _eval_linucb_pair_ts(linucb_rel, arity, pg=True, repo_root=repo_root),
        )

    # 4b. paired_nav_collection.py:258
    nav_rel = "ml-controller/services/paired_nav_collection.py"
    nav_pg = _load_py_pg_symbols(nav_rel, repo_root)
    add(
        "card1046.paired_nav_collection.lookup_existing_allocation_context",
        "paper:read:7720c0a48199fb6a",
        "paper",
        nav_rel,
        "PG_LOOKUP_EXISTING_ALLOCATION_CONTEXT_SQL",
        "read",
        _find_py_literal_containing(nav_rel, "SELECT snapshot_id FROM allocation_context_manifests_v1 WHERE snapshot_id=?", repo_root=repo_root, fn_name="_lookup_existing_allocation_context"),
        nav_pg["PG_LOOKUP_EXISTING_ALLOCATION_CONTEXT_SQL"],
    )

    # 4c. pipelineDecisionMaturity.ts:545, 590, 874
    pdm_rel = "worker/src/lib/pipelineDecisionMaturity.ts"
    pdm_consts = extract_ts_constants(pdm_rel, repo_root=repo_root)
    add(
        "card1046.pipeline_decision_maturity.l4_target_symbol_names_in2",
        "core:read:214747e667ad7401",
        "core",
        pdm_rel,
        "l4TargetSymbolNamesPgSql(2)",
        "read",
        _eval_l4_target_symbol_names_ts(pdm_rel, 2, pg=False, repo_root=repo_root),
        _eval_l4_target_symbol_names_ts(pdm_rel, 2, pg=True, repo_root=repo_root),
    )
    add(
        "card1046.pipeline_decision_maturity.canonical_head",
        "ops:read:096266f9f625f68c",
        "ops",
        pdm_rel,
        "PIPELINE_MATURITY_CANONICAL_HEAD_PG_SQL",
        "read",
        _extract_ts_prepare_template(pdm_rel, "FROM canonical_run_heads", repo_root=repo_root),
        pdm_consts["PIPELINE_MATURITY_CANONICAL_HEAD_PG_SQL"],
    )
    add(
        "card1046.pipeline_decision_maturity.sector_pit_readiness",
        "market:read:1b8a5e8239fe0fa4",
        "market",
        pdm_rel,
        "PIPELINE_MATURITY_SECTOR_PIT_READINESS_PG_SQL",
        "read",
        _extract_ts_prepare_template(pdm_rel, "FROM sector_flow_pit_generations_v1 g", repo_root=repo_root),
        pdm_consts["PIPELINE_MATURITY_SECTOR_PIT_READINESS_PG_SQL"],
    )

    # 4d. monitoring/opb.ts:14, 24
    opb_rel = "worker/src/monitoring/opb.ts"
    opb_consts = extract_ts_constants(opb_rel, repo_root=repo_root)
    add(
        "card1046.monitoring_opb.plans",
        "paper:read:fabe0792459b3cd0",
        "paper",
        opb_rel,
        "OPB_PLANS_PG_SQL",
        "read",
        opb_consts["PLANS_SQL"],
        opb_consts["OPB_PLANS_PG_SQL"],
    )
    add(
        "card1046.monitoring_opb.receipts",
        "paper:read:2bde90e052d6b8fd",
        "paper",
        opb_rel,
        "OPB_RECEIPTS_PG_SQL",
        "read",
        opb_consts["RECEIPTS_SQL"],
        opb_consts["OPB_RECEIPTS_PG_SQL"],
    )

    # 4e. monitoring/modelOps.ts:31, 33, 86
    mops_rel = "worker/src/monitoring/modelOps.ts"
    mops_consts = extract_ts_constants(mops_rel, repo_root=repo_root)
    add(
        "card1046.monitoring_model_ops.policy_seal_heads",
        "paper:read:edfb9d19e6830024",
        "paper",
        mops_rel,
        "MODEL_OPS_POLICY_SEAL_HEADS_PG_SQL",
        "read",
        mops_consts["HEADS_SQL"],
        mops_consts["MODEL_OPS_POLICY_SEAL_HEADS_PG_SQL"],
    )
    add(
        "card1046.monitoring_model_ops.policy_seal_reviews",
        "paper:read:471e3829e0611999",
        "paper",
        mops_rel,
        "MODEL_OPS_POLICY_SEAL_REVIEWS_PG_SQL",
        "read",
        mops_consts["REVIEWS_SQL"],
        mops_consts["MODEL_OPS_POLICY_SEAL_REVIEWS_PG_SQL"],
    )
    add(
        "card1046.monitoring_model_ops.opb_ledger_plans",
        "paper:read:3c54cccf2910af6e",
        "paper",
        mops_rel,
        "MODEL_OPS_OPB_LEDGER_PLANS_PG_SQL",
        "read",
        mops_consts["LEDGER_PLANS_SQL"],
        mops_consts["MODEL_OPS_OPB_LEDGER_PLANS_PG_SQL"],
    )

    return pairs
