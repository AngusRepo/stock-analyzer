#!/usr/bin/env python3
"""Card #1045 (cloudsql-migration): Single-source, stdlib-only catalog for all 27
ops/market production SQL statements across 8 files:
  Item 1 (Post-market chain callbacks, 5 ops reads):
    - worker/src/routes/adminControlRoutes.ts (1506, 1549, 1953)
    - worker/src/lib/postMarketChain.ts (673)
    - worker/src/lib/controllerDailyWorkflows.ts (559)
  Item 2 (Monthly training, 7 ops stmts: 4 reads + 3 writes):
    - worker/src/routes/adminControlRoutes.ts (1055 read, 1135 dyn write [all 15 subsets], 1235 write)
    - worker/src/routes/adminWriteRoutes.ts (1533/1443 read, 1599/1509 write, 1617/1527 read)
    - ml-controller/services/r33_calibration_job.py (26 read)
  Item 3 (Archive & research reads, 2 ops reads):
    - worker/src/routes/adminControlRoutes.ts (451, 495)
  Item 4 (Status & capacity, 12 ops reads + 1 market read):
    - worker/src/lib/schedulerStatus.ts (563, 1135, 1140, 1145 — dynamic IN)
    - worker/src/lib/adminTriggerWorkerDomainTasks.ts (127/202, 1539/1614, 1547/1622, 1562/1637 market)
    - worker/src/routes/adminReadRoutes.ts (292/296, 304/308, 973/977, 988/992, 996/1000)

Zero hand-copied SQL: every D1 literal and PG-native equivalent is extracted directly
from its production source file at load time.
"""
from __future__ import annotations

import ast
import itertools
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

CARD1045_INVENTORY_KEYS: tuple[str, ...] = (
    # Item 1
    "ops:read:4b4d625edf53c3a1",
    "ops:read:acb6cf1907ff6abb",
    "ops:read:32f9a4b511771af6",
    "ops:read:47db2220617bb04d",
    "ops:read:aa5f9c334b848f99",
    # Item 2
    "ops:read:d6d1366ac8ed588f",
    "ops:write:45a2959ff2f6fb8c",
    "ops:write:353ce5edbc572c75",
    "ops:read:6dee3cccde6a6005",
    "ops:write:a85ad950a3ff05cc",
    "ops:read:9fb1c6fc3d3d7e0c",
    "ops:read:b3647052fd9d7d37",
    # Item 3
    "ops:read:c4af0e1e647d1237",
    "ops:read:165194c55fc1e2bc",
    # Item 4
    "ops:read:6e26a682a7670ffc",
    "ops:read:02d4cdb15ddd321e",
    "ops:read:3c62c175250a6f5b",
    "ops:read:63555b427923bb3d",
    "ops:read:1d34b7cde58a1c6b",
    "ops:read:83216c83b93b4ba3",
    "ops:read:95b245e5769fb5c9",
    "market:read:8634bdad7d4ced48",
    "ops:read:16a0ea7034a84ffb",
    "ops:read:c548a15c9f485bd9",
    "ops:read:48b12d258c75ae32",
    "ops:read:16b91af701f52c02",
    "ops:read:7e0989cf56f5818b",
    "ops:read:d7332ed84ec8e841",
)

TICKET_META_FIELDS: tuple[tuple[str, str, str], ...] = (
    ("oofProducer", "oof_producer", "text"),
    ("fullFitProducer", "full_fit_producer", "text"),
    ("authorizedAt", "authorized_at", "text"),
    ("reauthorizedCount", "reauthorized_count", "bigint"),
)


@dataclass(frozen=True)
class Card1045SqlPair:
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
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    ns: dict[str, Any] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if name.startswith("PG_") and name.endswith("_SQL"):
                mod = ast.Module(body=[node], type_ignores=[])
                exec(compile(mod, rel_path, "exec"), ns)  # noqa: S102
    return ns


def _find_py_literal_containing(rel_path: str, needle: str, *, repo_root: Path = REPO_ROOT,
                                fn_name: str | None = None) -> str:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    matches: list[str] = []

    def _visit(node: ast.AST, cur_fn: str | None) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            cur_fn = node.name
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id.startswith("PG_"):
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


def _extract_ts_prepare_template(rel_path: str, needle: str, *, repo_root: Path = REPO_ROOT,
                                 occurrence: int | None = None) -> str:
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    hits = [mm.group(1) for mm in re.finditer(r"\.prepare\(\s*`([\s\S]*?)`\s*,?\s*\)", txt) if needle in mm.group(1)]
    if occurrence is not None:
        if occurrence >= len(hits):
            raise ValueError(f"{rel_path}: occurrence {occurrence} out of range for {needle!r} (got {len(hits)})")
        return hits[occurrence]
    if len(hits) != 1:
        raise ValueError(f"{rel_path}: expected 1 .prepare(`...`) matching {needle!r}, got {len(hits)}")
    return hits[0]


def _extract_ts_fn_return_template(rel_path: str, fn_name: str, *, repo_root: Path = REPO_ROOT) -> str:
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(
        rf"export\s+function\s+{re.escape(fn_name)}\s*\([^)]*\)[^{{]*\{{([\s\S]*?)\n\}}",
        txt,
    )
    if not m:
        raise ValueError(f"{rel_path}: export function {fn_name} not found")
    rm = re.search(r"return\s+`([\s\S]*?)`", m.group(1))
    if not rm:
        raise ValueError(f"{rel_path}::{fn_name}: return template not found")
    return rm.group(1)


def _eval_scheduler_in_d1(rel_path: str, needle: str, arity: int, *, spaced: bool, repo_root: Path = REPO_ROOT) -> str:
    tpl = _extract_ts_prepare_template(rel_path, needle, repo_root=repo_root)
    marks = (", " if spaced else ",").join("?" for _ in range(arity))
    return re.sub(r"IN\s*\(\$\{[^}]+\}\)", f"IN ({marks})", tpl)


def _eval_scheduler_in_pg(rel_path: str, fn_name: str, arity: int, *, repo_root: Path = REPO_ROOT) -> str:
    tpl = _extract_ts_fn_return_template(rel_path, fn_name, repo_root=repo_root)
    marks = ", ".join(f"${i}" for i in range(1, arity + 1))
    return tpl.replace("${marks}", marks)


def _eval_ticket_metadata_update(
    rel_path: str,
    mask: tuple[bool, bool, bool, bool],
    *,
    pg: bool,
    repo_root: Path = REPO_ROOT,
) -> str:
    selected = [f for f, on in zip(TICKET_META_FIELDS, mask) if on]
    if not selected:
        raise ValueError("Empty field mask")
    if not pg:
        tpl = _extract_ts_prepare_template(rel_path, "SET metadata_json=${setSql}", repo_root=repo_root)
        set_sql = "COALESCE(metadata_json,'{}')"
        for _, json_key, _ in selected:
            set_sql = f"json_set({set_sql},'$.{json_key}',?)"
        return tpl.replace("${setSql}", set_sql)

    tpl = _extract_ts_fn_return_template(rel_path, "buildAdminControlUpdateTicketMetadataPgSql", repo_root=repo_root)
    expr = "COALESCE(NULLIF(metadata_json, ''), '{}')::jsonb"
    for idx, (_, json_key, cast_type) in enumerate(selected, start=1):
        expr = f"jsonb_set({expr}, '{{{json_key}}}', to_jsonb(${idx}::{cast_type}), true)"
    ticket_idx = len(selected) + 1
    run_idx = len(selected) + 2
    return (
        tpl.replace("${expr}", expr)
        .replace("${ticketIdx}", str(ticket_idx))
        .replace("${runIdx}", str(run_idx))
    )


def load_card1045_sql_pairs(repo_root: Path = REPO_ROOT) -> list[Card1045SqlPair]:
    """Load all 27 Card #1045 ops/market SQL inventory entries (41 concrete D1/PG pairs
    including all 15 non-empty subsets for `adminControlRoutes.ts:1135`)."""
    pairs: list[Card1045SqlPair] = []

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
            Card1045SqlPair(
                statement_id=statement_id,
                inventory_key=inventory_key,
                batch="card_1045",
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
    # Item 1: Post-market chain callbacks (5 ops reads)
    # -----------------------------------------------------------------------
    ac_rel = "worker/src/routes/adminControlRoutes.ts"
    ac_consts = extract_ts_constants(ac_rel, repo_root=repo_root)

    add(
        "card1045.admin_control.pipeline_execution_canonical_run",
        "ops:read:4b4d625edf53c3a1",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_PIPELINE_EXECUTION_CANONICAL_RUN_PG_SQL",
        "read",
        _extract_ts_prepare_template(ac_rel, "stage='pipeline_execution'", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_PIPELINE_EXECUTION_CANONICAL_RUN_PG_SQL"],
    )
    add(
        "card1045.admin_control.stage_callback_identity",
        "ops:read:acb6cf1907ff6abb",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_STAGE_CALLBACK_IDENTITY_PG_SQL",
        "read",
        _extract_ts_prepare_template(ac_rel, "SELECT canonical_run_id, cursor_key, status", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_STAGE_CALLBACK_IDENTITY_PG_SQL"],
    )
    add(
        "card1045.admin_control.post_pipeline_attempt_count",
        "ops:read:32f9a4b511771af6",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_POST_PIPELINE_ATTEMPT_COUNT_PG_SQL",
        "read",
        _extract_ts_prepare_template(ac_rel, "SELECT attempt_count FROM pipeline_stage_runs", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_POST_PIPELINE_ATTEMPT_COUNT_PG_SQL"],
    )

    pmc_rel = "worker/src/lib/postMarketChain.ts"
    pmc_consts = extract_ts_constants(pmc_rel, repo_root=repo_root)
    add(
        "card1045.post_market_chain.verify_callback_won_race",
        "ops:read:47db2220617bb04d",
        "ops",
        pmc_rel,
        "POST_MARKET_VERIFY_CALLBACK_WON_RACE_PG_SQL",
        "read",
        _extract_ts_prepare_template(pmc_rel, "SELECT 1 AS ok FROM pipeline_stage_runs", repo_root=repo_root),
        pmc_consts["POST_MARKET_VERIFY_CALLBACK_WON_RACE_PG_SQL"],
    )

    cdw_rel = "worker/src/lib/controllerDailyWorkflows.ts"
    cdw_consts = extract_ts_constants(cdw_rel, repo_root=repo_root)
    add(
        "card1045.controller_daily_workflows.verify_repair_callback_won_race",
        "ops:read:aa5f9c334b848f99",
        "ops",
        cdw_rel,
        "VERIFY_REPAIR_CALLBACK_WON_RACE_PG_SQL",
        "read",
        _extract_ts_prepare_template(cdw_rel, "SELECT 1 AS ok FROM pipeline_stage_runs", repo_root=repo_root),
        cdw_consts["VERIFY_REPAIR_CALLBACK_WON_RACE_PG_SQL"],
    )

    # -----------------------------------------------------------------------
    # Item 2: Monthly training (7 ops stmts: 4 reads + 3 writes)
    # -----------------------------------------------------------------------
    add(
        "card1045.admin_control.load_scheduler_ticket_metadata",
        "ops:read:d6d1366ac8ed588f",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_LOAD_SCHEDULER_TICKET_METADATA_PG_SQL",
        "read",
        _extract_ts_prepare_template(ac_rel, "SELECT metadata_json, accepted_at FROM scheduler_execution_tickets_v1", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_LOAD_SCHEDULER_TICKET_METADATA_PG_SQL"],
    )
    # All 15 non-empty subsets of (oof_producer, full_fit_producer, authorized_at, reauthorized_count)
    for mask in itertools.product((False, True), repeat=4):
        if not any(mask):
            continue
        tag = "".join("1" if b else "0" for b in mask)
        add(
            f"card1045.admin_control.update_ticket_metadata_m{tag}",
            "ops:write:45a2959ff2f6fb8c",
            "ops",
            ac_rel,
            f"buildAdminControlUpdateTicketMetadataPgSql(m{tag})",
            "write",
            _eval_ticket_metadata_update(ac_rel, mask, pg=False, repo_root=repo_root),
            _eval_ticket_metadata_update(ac_rel, mask, pg=True, repo_root=repo_root),
        )
    add(
        "card1045.admin_control.update_ticket_auth_reminder",
        "ops:write:353ce5edbc572c75",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_UPDATE_TICKET_AUTH_REMINDER_PG_SQL",
        "write",
        _extract_ts_prepare_template(ac_rel, "$.last_auth_reminder_at", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_UPDATE_TICKET_AUTH_REMINDER_PG_SQL"],
    )

    aw_rel = "worker/src/routes/adminWriteRoutes.ts"
    aw_consts = extract_ts_constants(aw_rel, repo_root=repo_root)
    add(
        "card1045.admin_write.get_artifact_digest",
        "ops:read:6dee3cccde6a6005",
        "ops",
        aw_rel,
        "ADMIN_WRITE_GET_ARTIFACT_DIGEST_PG_SQL",
        "read",
        _extract_ts_prepare_template(aw_rel, "FROM artifact_expected_digests_v1", repo_root=repo_root, occurrence=0),
        aw_consts["ADMIN_WRITE_GET_ARTIFACT_DIGEST_PG_SQL"],
    )
    add(
        "card1045.admin_write.insert_artifact_digest",
        "ops:write:a85ad950a3ff05cc",
        "ops",
        aw_rel,
        "ADMIN_WRITE_INSERT_ARTIFACT_DIGEST_PG_SQL",
        "write",
        _extract_ts_prepare_template(aw_rel, "INSERT OR IGNORE INTO artifact_expected_digests_v1", repo_root=repo_root),
        aw_consts["ADMIN_WRITE_INSERT_ARTIFACT_DIGEST_PG_SQL"],
    )
    add(
        "card1045.admin_write.read_existing_artifact_digest",
        "ops:read:9fb1c6fc3d3d7e0c",
        "ops",
        aw_rel,
        "ADMIN_WRITE_GET_ARTIFACT_DIGEST_PG_SQL",
        "read",
        _extract_ts_prepare_template(aw_rel, "FROM artifact_expected_digests_v1", repo_root=repo_root, occurrence=1),
        aw_consts["ADMIN_WRITE_GET_ARTIFACT_DIGEST_PG_SQL"],
    )

    r33_rel = "ml-controller/services/r33_calibration_job.py"
    r33_pg = _load_py_pg_symbols(r33_rel, repo_root)
    add(
        "card1045.r33_calibration_job.load_l2_pool",
        "ops:read:b3647052fd9d7d37",
        "ops",
        r33_rel,
        "PG_R33_LOAD_L2_POOL_SQL",
        "read",
        _find_py_literal_containing(r33_rel, "FROM screener_funnel_items i", repo_root=repo_root, fn_name="load_l2_pool"),
        r33_pg["PG_R33_LOAD_L2_POOL_SQL"],
    )

    # -----------------------------------------------------------------------
    # Item 3: Archive & research reads (2 ops reads)
    # -----------------------------------------------------------------------
    add(
        "card1045.admin_control.retention_artifact_manifest",
        "ops:read:c4af0e1e647d1237",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_RETENTION_ARTIFACT_MANIFEST_PG_SQL",
        "read",
        _extract_ts_prepare_template(ac_rel, "schema_version='d1-retention-hot-window-drain-v1'", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_RETENTION_ARTIFACT_MANIFEST_PG_SQL"],
    )
    add(
        "card1045.admin_control.s12_research_artifact_manifest",
        "ops:read:165194c55fc1e2bc",
        "ops",
        ac_rel,
        "ADMIN_CONTROL_S12_RESEARCH_ARTIFACT_MANIFEST_PG_SQL",
        "read",
        _extract_ts_prepare_template(ac_rel, "domain='s12_research_minute_bars'", repo_root=repo_root),
        ac_consts["ADMIN_CONTROL_S12_RESEARCH_ARTIFACT_MANIFEST_PG_SQL"],
    )

    # -----------------------------------------------------------------------
    # Item 4: Status & capacity (12 ops reads + 1 market read)
    # -----------------------------------------------------------------------
    ss_rel = "worker/src/lib/schedulerStatus.ts"
    add(
        "card1045.scheduler_status.durable_pipeline_stage_states_in2",
        "ops:read:6e26a682a7670ffc",
        "ops",
        ss_rel,
        "buildLoadDurablePipelineStageStatesPgSql(2)",
        "read",
        _eval_scheduler_in_d1(ss_rel, "stage IN ('pipeline_execution', 'post_pipeline_chain', 'verify_v2', 'post_verify_chain')", 2, spaced=True, repo_root=repo_root),
        _eval_scheduler_in_pg(ss_rel, "buildLoadDurablePipelineStageStatesPgSql", 2, repo_root=repo_root),
    )
    add(
        "card1045.scheduler_status.finlab_progress_in2",
        "ops:read:02d4cdb15ddd321e",
        "ops",
        ss_rel,
        "buildSchedulerFinlabProgressPgSql(2)",
        "read",
        _eval_scheduler_in_d1(ss_rel, "stage='finlab_progress'", 2, spaced=False, repo_root=repo_root),
        _eval_scheduler_in_pg(ss_rel, "buildSchedulerFinlabProgressPgSql", 2, repo_root=repo_root),
    )
    add(
        "card1045.scheduler_status.batch_progress_in2",
        "ops:read:3c62c175250a6f5b",
        "ops",
        ss_rel,
        "buildSchedulerBatchProgressPgSql(2)",
        "read",
        _eval_scheduler_in_d1(ss_rel, "pipeline_batches:input_prep", 2, spaced=False, repo_root=repo_root),
        _eval_scheduler_in_pg(ss_rel, "buildSchedulerBatchProgressPgSql", 2, repo_root=repo_root),
    )
    add(
        "card1045.scheduler_status.pipeline_progress_in2",
        "ops:read:63555b427923bb3d",
        "ops",
        ss_rel,
        "buildSchedulerPipelineProgressPgSql(2)",
        "read",
        _eval_scheduler_in_d1(ss_rel, "stage='pipeline_progress'", 2, spaced=False, repo_root=repo_root),
        _eval_scheduler_in_pg(ss_rel, "buildSchedulerPipelineProgressPgSql", 2, repo_root=repo_root),
    )

    at_rel = "worker/src/lib/adminTriggerWorkerDomainTasks.ts"
    at_consts = extract_ts_constants(at_rel, repo_root=repo_root)
    add(
        "card1045.admin_trigger.post_screener_funnel_run",
        "ops:read:1d34b7cde58a1c6b",
        "ops",
        at_rel,
        "ADMIN_TRIGGER_POST_SCREENER_FUNNEL_RUN_PG_SQL",
        "read",
        _extract_ts_prepare_template(at_rel, "SELECT sfr.run_id, sfr.final_count, sfr.emerging_count", repo_root=repo_root),
        at_consts["ADMIN_TRIGGER_POST_SCREENER_FUNNEL_RUN_PG_SQL"],
    )
    add(
        "card1045.admin_trigger.storage_report_run_artifacts",
        "ops:read:83216c83b93b4ba3",
        "ops",
        at_rel,
        "ADMIN_TRIGGER_STORAGE_REPORT_RUN_ARTIFACTS_PG_SQL",
        "read",
        _extract_ts_prepare_template(at_rel, "GROUP BY retention_class, status", repo_root=repo_root),
        at_consts["ADMIN_TRIGGER_STORAGE_REPORT_RUN_ARTIFACTS_PG_SQL"],
    )
    add(
        "card1045.admin_trigger.storage_report_capacity_70d",
        "ops:read:95b245e5769fb5c9",
        "ops",
        at_rel,
        "ADMIN_TRIGGER_STORAGE_REPORT_CAPACITY_70D_PG_SQL",
        "read",
        _extract_ts_prepare_template(at_rel, "observed_date >= date(?, '-70 days')", repo_root=repo_root),
        at_consts["ADMIN_TRIGGER_STORAGE_REPORT_CAPACITY_70D_PG_SQL"],
    )
    add(
        "card1045.admin_trigger.storage_report_trading_sessions_70d",
        "market:read:8634bdad7d4ced48",
        "market",
        at_rel,
        "ADMIN_TRIGGER_STORAGE_REPORT_TRADING_SESSIONS_70D_PG_SQL",
        "read",
        _extract_ts_prepare_template(at_rel, "FROM market_trading_sessions", repo_root=repo_root),
        at_consts["ADMIN_TRIGGER_STORAGE_REPORT_TRADING_SESSIONS_70D_PG_SQL"],
    )

    ar_rel = "worker/src/routes/adminReadRoutes.ts"
    ar_consts = extract_ts_constants(ar_rel, repo_root=repo_root)
    add(
        "card1045.admin_read.storage_capacity_45d",
        "ops:read:16a0ea7034a84ffb",
        "ops",
        ar_rel,
        "ADMIN_READ_STORAGE_CAPACITY_45D_PG_SQL",
        "read",
        _extract_ts_prepare_template(ar_rel, "observed_date >= date(?, '-45 days')", repo_root=repo_root, occurrence=0),
        ar_consts["ADMIN_READ_STORAGE_CAPACITY_45D_PG_SQL"],
    )
    add(
        "card1045.admin_read.storage_capacity_45d_readiness",
        "ops:read:c548a15c9f485bd9",
        "ops",
        ar_rel,
        "ADMIN_READ_STORAGE_CAPACITY_45D_PG_SQL",
        "read",
        _extract_ts_prepare_template(ar_rel, "observed_date >= date(?, '-45 days')", repo_root=repo_root, occurrence=1),
        ar_consts["ADMIN_READ_STORAGE_CAPACITY_45D_PG_SQL"],
    )
    add(
        "card1045.admin_read.r2_manifest_summary",
        "ops:read:48b12d258c75ae32",
        "ops",
        ar_rel,
        "ADMIN_READ_R2_MANIFEST_SUMMARY_PG_SQL",
        "read",
        _extract_ts_prepare_template(ar_rel, "status NOT IN ('deleted', 'purged')", repo_root=repo_root),
        ar_consts["ADMIN_READ_R2_MANIFEST_SUMMARY_PG_SQL"],
    )
    add(
        "card1045.admin_read.costs_today",
        "ops:read:16b91af701f52c02",
        "ops",
        ar_rel,
        "ADMIN_READ_COSTS_TODAY_PG_SQL",
        "read",
        _extract_ts_prepare_template(ar_rel, "FROM cost_daily WHERE date = ?", repo_root=repo_root),
        ar_consts["ADMIN_READ_COSTS_TODAY_PG_SQL"],
    )
    add(
        "card1045.admin_read.costs_month_by_source",
        "ops:read:7e0989cf56f5818b",
        "ops",
        ar_rel,
        "ADMIN_READ_COSTS_MONTH_BY_SOURCE_PG_SQL",
        "read",
        _extract_ts_prepare_template(ar_rel, "GROUP BY source, provider, model ORDER BY total_usd DESC", repo_root=repo_root),
        ar_consts["ADMIN_READ_COSTS_MONTH_BY_SOURCE_PG_SQL"],
    )
    add(
        "card1045.admin_read.costs_month_by_day",
        "ops:read:d7332ed84ec8e841",
        "ops",
        ar_rel,
        "ADMIN_READ_COSTS_MONTH_BY_DAY_PG_SQL",
        "read",
        _extract_ts_prepare_template(ar_rel, "GROUP BY date ORDER BY date", repo_root=repo_root),
        ar_consts["ADMIN_READ_COSTS_MONTH_BY_DAY_PG_SQL"],
    )

    return pairs
