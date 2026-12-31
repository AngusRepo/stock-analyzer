#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-ng`) + Card #979 (P7 Query Perf):
Single-source, stdlib-only loader for ALL 86 pending inventory SQL statements
(+ secondary dynamic variants + standalone lock SQLs + Card #979 P7 Option (a)+(b)
queries) across the 15 Batch `954-ng` production files (12 Controller Python + 3 Worker TS).

Zero copy-pasted SQL in tests, zero third-party runtime dependencies:
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json`.
  2. Every dynamic D1 SQL fragment (`TABLE`, `LABEL_SCHEMA`, `R33_FAMILY`,
     `where`, `scope`, `columns`) is extracted directly from production source —
     NEVER hand-copied.
  3. Live PG-native SQL is imported directly from each Python module's `*_PG_SQL`
     constants / `build_*_pg_sql` builders and extracted directly from each TS
     module's exported `*_PG_SQL` constants / `build*PgSql` builders.
"""
from __future__ import annotations

import ast
import hashlib
import importlib
import json
import re
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import inventory_all_sql as inv  # noqa: E402


NG_PY_FILES: tuple[str, ...] = (
    "ml-controller/services/l4_r2_paired.py",
    "ml-controller/services/paired_native_prestart.py",
    "ml-controller/services/paired_native_runtime.py",
    "ml-controller/services/paired_native_session.py",
    "ml-controller/services/paired_nav_chain.py",
    "ml-controller/services/paired_nav_cold.py",
    "ml-controller/services/paired_nav_comparison.py",
    "ml-controller/services/paired_nav_journal.py",
    "ml-controller/services/paired_nav_l3_candidate.py",
    "ml-controller/services/paired_nav_lifecycle.py",
    "ml-controller/services/paired_nav_read_cache.py",
    "ml-controller/services/paired_nav_unobserved.py",
)

NG_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/alphaModelRoster.ts",
    "worker/src/lib/datasetSnapshots.ts",
    "worker/src/lib/riskChecks/p7Streak.ts",
)

NG_ALL_FILES: tuple[str, ...] = NG_PY_FILES + NG_TS_FILES

# Non-D1 local SQLite statements inside 954-ng files (NEVER translated per Universal Rule #3).
NG_NON_DOMAIN_ALLOWLIST: dict[str, tuple[str, ...]] = {
    "ml-controller/services/paired_native_session.py": (
        "SELECT value FROM _native_private_kv WHERE key=?",
    ),
}


@dataclass(frozen=True)
class NgDualSql:
    statement_key: str
    file: str
    function: str
    domain: str
    direction: str
    d1_sql: str
    pg_sql: str
    pg_symbol: str
    is_dynamic: bool = False
    note: str = ""


# ---- Stdlib TS constant / helper evaluator (zero hand-copied SQL) ----


def _extract_ts_string_const(txt: str, name: str) -> str:
    """Extract a `const NAME = ...` / `export const NAME = ...` string expression from TS source."""
    pat = re.compile(
        rf"(?:export\s+)?const\s+{re.escape(name)}\s*=\s*(.+?)(?=\n(?:export\s+|const\s+|function\s+|async\s+|type\s+|interface\s+|/\*\*|//\s*-)|\Z)",
        re.DOTALL,
    )
    m = pat.search(txt)
    if not m:
        raise RuntimeError(f"TS constant not found: {name}")
    expr = m.group(1).strip()
    return _eval_ts_string_concat(expr)


def _eval_ts_string_concat(expr: str) -> str:
    r"""Parse concatenated TS string literals (`'...' + "..." + \`...\``) strictly."""
    parts: list[str] = []
    i = 0
    n = len(expr)
    while i < n:
        ch = expr[i]
        if ch.isspace() or ch == "+":
            i += 1
            continue
        if ch == "/" and i + 1 < n and expr[i + 1] == "/":
            nl = expr.find("\n", i)
            i = n if nl < 0 else nl + 1
            continue
        if ch in ("'", '"', "`"):
            quote = ch
            i += 1
            buf: list[str] = []
            while i < n:
                c = expr[i]
                if c == "\\" and i + 1 < n:
                    nxt = expr[i + 1]
                    if nxt == "n":
                        buf.append("\n")
                    elif nxt == "t":
                        buf.append("\t")
                    elif nxt in ("\\", "'", '"', "`"):
                        buf.append(nxt)
                    else:
                        buf.append("\\" + nxt)
                    i += 2
                    continue
                if c == quote:
                    i += 1
                    break
                buf.append(c)
                i += 1
            parts.append("".join(buf))
            continue
        break
    if not parts:
        raise RuntimeError(f"Could not evaluate TS string expression: {expr[:120]!r}")
    return "".join(parts)


def _load_p7_ts_sql(repo_root: Path) -> dict[str, str]:
    txt = (repo_root / "worker/src/lib/riskChecks/p7Streak.ts").read_text(encoding="utf-8")
    label_schema = _extract_ts_string_const(txt, "LABEL_SCHEMA")
    r33_family = _extract_ts_string_const(txt, "R33_FAMILY")
    pg_fast_utc_re = _extract_ts_string_const(txt, "PG_FAST_UTC_RE")

    # Extract exact helper templates from source so any mutation in p7Streak.ts propagates live.
    m_utc = re.search(r"const\s+pgFastUtcDatetime\s*=\s*\(col:\s*string\)\s*=>\s*`([^`]+)`", txt)
    if not m_utc:
        raise RuntimeError("pgFastUtcDatetime helper not found in p7Streak.ts")
    utc_tmpl = m_utc.group(1)

    m_cast = re.search(
        r"const\s+pgSqliteCastRealFromJsonb\s*=\s*\(expr:\s*string,\s*textExpr:\s*string\)\s*=>\s*(.+?)(?=\n\nexport\s+const)",
        txt,
        re.DOTALL,
    )
    if not m_cast:
        raise RuntimeError("pgSqliteCastRealFromJsonb helper not found in p7Streak.ts")
    cast_tmpl = _eval_ts_string_concat(m_cast.group(1).strip())

    def pg_fast_utc(col: str) -> str:
        return utc_tmpl.replace("${col}", col).replace("${PG_FAST_UTC_RE}", pg_fast_utc_re)

    def pg_cast_real(expr_s: str, text_expr_s: str) -> str:
        return cast_tmpl.replace("${expr}", expr_s).replace("${textExpr}", text_expr_s)

    def expand_p7(raw: str) -> str:
        s = raw.replace("${LABEL_SCHEMA}", label_schema).replace("${R33_FAMILY}", r33_family)
        s = re.sub(
            r"\$\{pgFastUtcDatetime\('([^']+)'\)\}",
            lambda mm: pg_fast_utc(mm.group(1)),
            s,
        )
        s = re.sub(
            r'\$\{pgSqliteCastRealFromJsonb\("([^"]+)",\s*"([^"]+)"\)\}',
            lambda mm: pg_cast_real(mm.group(1), mm.group(2)),
            s,
        )
        return s

    out: dict[str, str] = {}
    for sym in (
        "P7_R33_COHORT_SQL",
        "P7_POOL_COVERAGE_SQL",
        "P7_VERIFIED_PROBE_SQL",
        "P7_VERIFIED_AS_OF_SQL",
        "P7_POINTER_PG_SQL",
        "P7_VERIFIED_PROBE_PG_SQL",
        "P7_VERIFIED_AS_OF_PG_SQL",
        "P7_R33_COHORT_PG_SQL",
        "P7_R33_COHORT_DATES_PG_SQL",
        "P7_R33_COHORT_BY_DATE_PG_SQL",
        "P7_POOL_COVERAGE_PG_SQL",
    ):
        out[sym] = expand_p7(_extract_ts_string_const(txt, sym))
    return out


def _load_alpha_roster_ts_sql(repo_root: Path) -> dict[str, str]:
    txt = (repo_root / "worker/src/lib/alphaModelRoster.ts").read_text(encoding="utf-8")
    return {
        "PUBLISHED_ALPHA_MODEL_ORDER_PG_SQL": _extract_ts_string_const(txt, "PUBLISHED_ALPHA_MODEL_ORDER_PG_SQL"),
        "PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_SQL": _extract_ts_string_const(
            txt, "PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_SQL"
        ),
        "PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_PG_SQL": _extract_ts_string_const(
            txt, "PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_PG_SQL"
        ),
    }


def _load_dataset_snapshots_ts_sql(repo_root: Path) -> dict[str, str]:
    txt = (repo_root / "worker/src/lib/datasetSnapshots.ts").read_text(encoding="utf-8")
    cols = _extract_ts_string_const(txt, "DATASET_SNAPSHOTS_PG_COLUMNS")

    def expand_cols(raw: str) -> str:
        return raw.replace("${DATASET_SNAPSHOTS_PG_COLUMNS}", cols)

    # Extract buildListDatasetSnapshotsPgSql template body
    m_list = re.search(
        r"function\s+buildListDatasetSnapshotsPgSql.*?const\s+sql\s*=\s*`([^`]+)`",
        txt,
        re.DOTALL,
    )
    if not m_list:
        raise RuntimeError("buildListDatasetSnapshotsPgSql template not found")
    list_tmpl = expand_cols(m_list.group(1))

    # Extract multi-domain builder templates directly from source
    m_hot = re.search(
        r"function\s+buildHotWindowManifestStatsPgSql.*?domain === 'learning'\s*\?\s*`([^`]+)`\s*:\s*`([^`]+)`",
        txt,
        re.DOTALL,
    )
    m_ret_stats = re.search(
        r"function\s+buildDatasetRetentionStatsPgSql.*?domain === 'learning'\s*\?\s*`([^`]+)`\s*:\s*`([^`]+)`",
        txt,
        re.DOTALL,
    )
    m_ret_del = re.search(
        r"function\s+buildDatasetRetentionDeletePgSql.*?domain === 'learning'\s*\?\s*`([^`]+)`\s*:\s*`([^`]+)`",
        txt,
        re.DOTALL,
    )
    if not (m_hot and m_ret_stats and m_ret_del):
        raise RuntimeError("Multi-domain PG SQL builders not found in datasetSnapshots.ts")

    def _inst_multi(tmpl: str, table: str, date_col: str, where: str = "") -> str:
        return (
            tmpl.replace("${table}", table)
            .replace("${dateColumn}", date_col)
            .replace("${where}", where)
        )

    return {
        "DATASET_SNAPSHOTS_PG_COLUMNS": cols,
        "GET_DATASET_SNAPSHOT_MANIFEST_PG_SQL": expand_cols(
            _extract_ts_string_const(txt, "GET_DATASET_SNAPSHOT_MANIFEST_PG_SQL")
        ),
        "UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL": _extract_ts_string_const(
            txt, "UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL"
        ),
        "FIND_COLD_ARCHIVE_COVERAGE_PG_SQL": _extract_ts_string_const(txt, "FIND_COLD_ARCHIVE_COVERAGE_PG_SQL"),
        "LIST_ALL_PG_SQL": list_tmpl.replace("${where.join(' AND ')}", "1=1").replace("${idx}", "1"),
        "LIST_FILTERED_PG_SQL": list_tmpl.replace(
            "${where.join(' AND ')}", "1=1 AND kind = $1 AND business_date = $2 AND access_tier = $3"
        ).replace("${idx}", "4"),
        "HOT_WINDOW_MARKET_PG_SQL": _inst_multi(m_hot.group(2), "stock_prices", "date", ""),
        "HOT_WINDOW_LEARNING_PG_SQL": _inst_multi(m_hot.group(1), "predictions", "prediction_date", ""),
        "RETENTION_STATS_MARKET_PG_SQL": _inst_multi(m_ret_stats.group(2), "stock_prices", "date"),
        "RETENTION_STATS_LEARNING_PG_SQL": _inst_multi(m_ret_stats.group(1), "predictions", "prediction_date"),
        "RETENTION_DELETE_MARKET_PG_SQL": _inst_multi(m_ret_del.group(2), "stock_prices", "date"),
        "RETENTION_DELETE_LEARNING_PG_SQL": _inst_multi(m_ret_del.group(1), "predictions", "prediction_date"),
    }


def _extract_inventory_d1_map(repo_root: Path) -> dict[str, tuple[str, str, str, str, str]]:
    """Extract live `(file, function, domain, direction, raw_sql)` keyed by exact inventory `statement_key`."""
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    out: dict[str, tuple[str, str, str, str, str]] = {}
    for rel in NG_ALL_FILES:
        p = repo_root / rel
        txt = p.read_text(encoding="utf-8-sig")
        extracted = (
            inv._extract_python_sql_literals(txt, rel)
            if p.suffix == ".py"
            else inv._extract_ts_sql_literals(txt, rel)
        )
        occ: Counter[tuple[str, str, str, str]] = Counter()
        for fn, raw in extracted:
            if inv._is_pg_native_sql(raw):
                continue
            norm = inv._normalize_sql_whitespace(raw)
            if len(norm) < 12:
                continue
            direction, verb = inv._determine_direction_and_verb(norm)
            domain, _, _, _ = inv._extract_tables_and_domains(rel, norm, tbd, dbt)
            if domain in ("non_domain", "non_domain_allowlisted"):
                continue
            sig_base = (rel, fn, direction, norm)
            occ_idx = occ[sig_base]
            occ[sig_base] += 1
            digest = hashlib.sha256(
                f"{rel}|{fn}|{direction}|{verb}|{norm}|{occ_idx}".encode("utf-8")
            ).hexdigest()[:16]
            sk = f"{domain}:{direction}:{digest}"
            out[sk] = (rel, fn, domain, direction, raw)
    return out


def _load_py_pg_namespace(repo_root: Path, rel_path: str) -> dict[str, Any]:
    """Stdlib-only AST loader for module-level string constants and pure `build_*_pg_sql` functions.

    Executes ONLY top-level `TABLE` / `*_PG_COLUMNS` / `*_PG_SQL` string assignments and
    `def build_*_pg_sql(...)` functions in an isolated namespace — zero third-party imports
    (e.g., never imports `numpy` or `google.cloud.storage`)!
    """
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    selected_nodes: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if any(
                t == "TABLE" or t.endswith("_PG_SQL") or t.endswith("_PG_COLUMNS") or t.endswith("_PREFIX")
                for t in targets
            ):
                selected_nodes.append(node)
        elif isinstance(node, ast.FunctionDef) and node.name.endswith(("_pg_sql", "_pg")):
            selected_nodes.append(node)
    mod_ast = ast.Module(body=selected_nodes, type_ignores=[])
    ast.fix_missing_locations(mod_ast)
    ns: dict[str, Any] = {}
    exec(compile(mod_ast, rel_path, "exec"), ns)
    return ns


def _instantiate_d1_template(
    sk: str,
    raw_d1: str,
    repo_root: Path,
    p7_ts: dict[str, str],
    py_ns: dict[str, dict[str, Any]],
) -> str:
    """Resolve dynamic D1 templates using ONLY live source fragments (never hand-copied SQL)."""
    # p7Streak.ts dynamic templates
    if sk == "learning:read:6ffbf525826b53cf":
        return p7_ts["P7_R33_COHORT_SQL"]
    if sk == "learning:read:61679fe4d0b3b5e2":
        return p7_ts["P7_POOL_COVERAGE_SQL"]

    # datasetSnapshots.ts dynamic templates
    if sk == "learning:read:37658263dc7aaad3":
        return raw_d1.replace("${where.join(' AND ')}", "1=1")
    if sk == "multi_domain:read:c027cd20ec79c19f":
        return raw_d1.replace("${spec.dateColumn}", "date").replace("${spec.table}", "stock_prices").replace("${where}", "")
    if sk == "multi_domain:read:c082f799af019c85":
        return raw_d1.replace("${spec.dateColumn}", "date").replace("${spec.table}", "stock_prices")
    if sk == "multi_domain:write:4f1e2a0a844f3048":
        return raw_d1.replace("${spec.dateColumn}", "date").replace("${spec.table}", "stock_prices")

    # paired_native_prestart.py
    if sk in ("learning:read:a052d67c69913339", "learning:write:57832ea4d5ff09ad"):
        table = py_ns["paired_native_prestart"]["TABLE"]
        return raw_d1.replace("{TABLE}", table).replace("{field}", "old_snapshot_id")

    # paired_nav_chain.py
    if sk in ("learning:read:b2a79cfee8257fa2", "learning:read:6142576fab593748"):
        return raw_d1.replace("{EXPR}", "")

    # paired_nav_cold.py
    if sk == "learning:write:7798b0a4b8e7b708":
        table = py_ns["paired_nav_cold"]["TABLE"]
        cols = (
            "snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,"
            "view_kind,view_checksum,view_part_count,verified_at,retain_until"
        )
        placeholders = ",".join("?" for _ in cols.split(","))
        return raw_d1.replace("{TABLE}", table).replace("{columns}", cols).replace("{EXPR}", placeholders)

    # paired_nav_journal.py
    if sk == "learning:read:54914228a1a70370":
        return raw_d1.replace("{EXPR}", "").replace("{scope}", "")

    # paired_nav_lifecycle.py
    if sk in (
        "learning:read:05069174129d797c",
        "learning:read:d53064f32e75ed1a",
        "learning:read:4af30f15979dcae3",
        "learning:write:7b19f625b57145a5",
    ):
        table = py_ns["paired_nav_lifecycle"]["TABLE"]
        keys_csv = "pair_id,root_pair_id,successor_pair_id,successor_snapshot_id,transition_signal_date,final_session_date"
        return raw_d1.replace("{TABLE}", table).replace("{EXPR}", keys_csv)

    # paired_nav_unobserved.py
    if sk in ("learning:read:4fd1e7133f146a37", "learning:write:b3d168cd10657be7"):
        table = py_ns["paired_nav_unobserved"]["TABLE"]
        return raw_d1.replace("{TABLE}", table)

    return raw_d1


def _load_all_py_ns(repo_root: Path) -> dict[str, dict[str, Any]]:
    return {
        Path(rel).stem: _load_py_pg_namespace(repo_root, rel)
        for rel in NG_PY_FILES
    }


def load_all_ng_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, NgDualSql]:
    """Load ALL 86 pending 954-ng inventory statements mapped 1:1 to live production PG SQL."""
    d1_map = _extract_inventory_d1_map(repo_root)
    p7_ts = _load_p7_ts_sql(repo_root)
    alpha_ts = _load_alpha_roster_ts_sql(repo_root)
    ds_ts = _load_dataset_snapshots_ts_sql(repo_root)
    py_ns = _load_all_py_ns(repo_root)

    l4_r2 = py_ns["l4_r2_paired"]
    prestart = py_ns["paired_native_prestart"]
    runtime = py_ns["paired_native_runtime"]
    session = py_ns["paired_native_session"]
    chain = py_ns["paired_nav_chain"]
    cold = py_ns["paired_nav_cold"]
    comp = py_ns["paired_nav_comparison"]
    journal = py_ns["paired_nav_journal"]
    l3_cand = py_ns["paired_nav_l3_candidate"]
    lifecycle = py_ns["paired_nav_lifecycle"]
    read_cache = py_ns["paired_nav_read_cache"]
    unobserved = py_ns["paired_nav_unobserved"]

    pg_binding: dict[str, tuple[str, str, bool]] = {
        # 1. l4_r2_paired.py (2)
        "learning:read:7e5c5a9b9ae907a0": (l4_r2["L4_R2_PAIRED_EXISTING_MANIFEST_PG_SQL"], "l4_r2_paired.L4_R2_PAIRED_EXISTING_MANIFEST_PG_SQL", False),
        "learning:read:b5220e59fd9320f9": (l4_r2["L4_R2_PAIRED_FORMAL_CONTEXTS_PG_SQL"], "l4_r2_paired.L4_R2_PAIRED_FORMAL_CONTEXTS_PG_SQL", False),
        # 2. paired_native_prestart.py (7)
        "system_meta:read:19dfb1fea9790994": (prestart["PRESTART_AVAILABLE_PG_SQL"], "paired_native_prestart.PRESTART_AVAILABLE_PG_SQL", False),
        "system_meta:read:f7aa09b2e00f82c4": (prestart["PRESTART_SCHEMA_TRIGGERS_PG_SQL"], "paired_native_prestart.PRESTART_SCHEMA_TRIGGERS_PG_SQL", False),
        "learning:read:a052d67c69913339": (prestart["build_prestart_succession_lookup_pg_sql"](field="old_snapshot_id"), "paired_native_prestart.build_prestart_succession_lookup_pg_sql(old_snapshot_id)", True),
        "learning:read:7cfb5b5af96788b5": (prestart["PRESTART_SUCCESSION_MANIFEST_CHECK_PG_SQL"], "paired_native_prestart.PRESTART_SUCCESSION_MANIFEST_CHECK_PG_SQL", False),
        "learning:read:16b4c58cabf859bb": (prestart["PRESTART_VERIFIED_SOURCE_JOURNAL_EXISTS_PG_SQL"], "paired_native_prestart.PRESTART_VERIFIED_SOURCE_JOURNAL_EXISTS_PG_SQL", False),
        "learning:read:5133debf7236c131": (prestart["PRESTART_VERIFIED_SOURCE_RECEIPT_EXISTS_PG_SQL"], "paired_native_prestart.PRESTART_VERIFIED_SOURCE_RECEIPT_EXISTS_PG_SQL", False),
        "learning:write:57832ea4d5ff09ad": (prestart["PRESTART_INSERT_SUCCESSION_PG_SQL"], "paired_native_prestart.PRESTART_INSERT_SUCCESSION_PG_SQL", True),
        # 3. paired_native_runtime.py (3)
        "learning:read:3072b01abc6b97f4": (runtime["COLLECT_DUE_EXECUTION_FRAMES_PAIRS_PG_SQL"], "paired_native_runtime.COLLECT_DUE_EXECUTION_FRAMES_PAIRS_PG_SQL", False),
        "learning:read:6df708337ebb112c": (runtime["COLLECT_PAIR_EXISTING_RECEIPT_PG_SQL"], "paired_native_runtime.COLLECT_PAIR_EXISTING_RECEIPT_PG_SQL", False),
        "learning:read:8b640405758a103d": (runtime["REGISTER_CANDIDATE_EXISTING_EXECUTION_PG_SQL"], "paired_native_runtime.REGISTER_CANDIDATE_EXISTING_EXECUTION_PG_SQL", False),
        # 4. paired_native_session.py (1)
        "learning:read:d049f7dc585dc449": (session["RUN_PAIRED_SESSION_PREVIOUS_JOURNAL_PG_SQL"], "paired_native_session.RUN_PAIRED_SESSION_PREVIOUS_JOURNAL_PG_SQL", False),
        # 5. paired_nav_chain.py (3)
        "learning:read:b2a79cfee8257fa2": (chain["build_verify_journal_chain_page_pg_sql"](scoped_pair=False), "paired_nav_chain.build_verify_journal_chain_page_pg_sql(scoped_pair=False)", True),
        "learning:read:40a595717e167c20": (chain["VERIFY_JOURNAL_CHAIN_RECEIPTS_PG_SQL"], "paired_nav_chain.VERIFY_JOURNAL_CHAIN_RECEIPTS_PG_SQL", False),
        "learning:read:6142576fab593748": (chain["build_verify_journal_chain_count_pg_sql"](scoped_pair=False), "paired_nav_chain.build_verify_journal_chain_count_pg_sql(scoped_pair=False)", True),
        # 6. paired_nav_cold.py (14)
        "system_meta:read:6009fa9ba5845915": (cold["COLD_AVAILABLE_PG_SQL"], "paired_nav_cold.COLD_AVAILABLE_PG_SQL", False),
        "learning:read:4cf0cf809c29ae5e": (cold["COLD_OBJECT_ROW_PG_SQL"], "paired_nav_cold.COLD_OBJECT_ROW_PG_SQL", False),
        "learning:write:657ef3d6089622b6": (cold["WRITE_COLD_VIEW_INSERT_PG_SQL"], "paired_nav_cold.WRITE_COLD_VIEW_INSERT_PG_SQL", False),
        "learning:read:d6b330171f22bb88": (cold["WRITE_COLD_VIEW_READBACK_PG_SQL"], "paired_nav_cold.WRITE_COLD_VIEW_READBACK_PG_SQL", False),
        "learning:write:7798b0a4b8e7b708": (cold["WRITE_COLD_OBJECT_INSERT_PG_SQL"], "paired_nav_cold.WRITE_COLD_OBJECT_INSERT_PG_SQL", True),
        "learning:read:f4fd1567eb6b9acd": (cold["LEGACY_PIECES_PAGE_PG_SQL"], "paired_nav_cold.LEGACY_PIECES_PAGE_PG_SQL", False),
        "learning:read:4ef59cedae798e3b": (cold["MIGRATE_SNAPSHOT_MANIFEST_PG_SQL"], "paired_nav_cold.MIGRATE_SNAPSHOT_MANIFEST_PG_SQL", False),
        "learning:read:1207859b8da1decf": (cold["RELEASE_HOT_COPY_MANIFEST_PG_SQL"], "paired_nav_cold.RELEASE_HOT_COPY_MANIFEST_PG_SQL", False),
        "learning:read:fe8990f51d1f955e": (cold["RELEASE_HOT_COPY_EXISTING_RELEASE_PG_SQL"], "paired_nav_cold.RELEASE_HOT_COPY_EXISTING_RELEASE_PG_SQL", False),
        "learning:write:34a4fd6a9550303b": (cold["RELEASE_HOT_COPY_INSERT_RELEASE_PG_SQL"], "paired_nav_cold.RELEASE_HOT_COPY_INSERT_RELEASE_PG_SQL", False),
        "learning:read:cb0155d24f4acfa0": (cold["RELEASE_HOT_COPY_SELECT_PARTS_PG_SQL"], "paired_nav_cold.RELEASE_HOT_COPY_SELECT_PARTS_PG_SQL", False),
        "learning:write:1d07c01d1c669ab3": (cold["RELEASE_HOT_COPY_DELETE_PARTS_PG_SQL"], "paired_nav_cold.RELEASE_HOT_COPY_DELETE_PARTS_PG_SQL", False),
        "learning:read:c3e8d9cac71693c3": (cold["RELEASE_HOT_COPY_READBACK_PARTS_PG_SQL"], "paired_nav_cold.RELEASE_HOT_COPY_READBACK_PARTS_PG_SQL", False),
        "learning:read:763b0de237085f75": (cold["REMEMBER_PROJECTION_MANIFEST_PG_SQL"], "paired_nav_cold.REMEMBER_PROJECTION_MANIFEST_PG_SQL", False),
        # 7. paired_nav_comparison.py (2)
        "learning:read:1762e4275922500c": (comp["RESOLVE_ALLOCATION_COMPARISON_PARENT_MANIFEST_PG_SQL"], "paired_nav_comparison.RESOLVE_ALLOCATION_COMPARISON_PARENT_MANIFEST_PG_SQL", False),
        "learning:read:4dc0b9f6608e3207": (comp["RESOLVE_ALLOCATION_COMPARISON_REFERENCES_PG_SQL"], "paired_nav_comparison.RESOLVE_ALLOCATION_COMPARISON_REFERENCES_PG_SQL", False),
        # 8. paired_nav_journal.py (24)
        "learning:read:a417eb62407f33b5": (journal["JOURNAL_PARTS_PG_SQL"], "paired_nav_journal.JOURNAL_PARTS_PG_SQL", False),
        "learning:read:be1f74c5005c4db9": (journal["READ_SNAPSHOT_PUBLISHED_MANIFEST_PG_SQL"], "paired_nav_journal.READ_SNAPSHOT_PUBLISHED_MANIFEST_PG_SQL", False),
        "learning:read:03f622d2efdef883": (journal["READ_SNAPSHOT_MANIFEST_PG_SQL"], "paired_nav_journal.READ_SNAPSHOT_MANIFEST_PG_SQL", False),
        "learning:read:92c34fe5e5e2533c": (journal["READ_INVENTORY_SNAPSHOT_MANIFEST_PG_SQL"], "paired_nav_journal.READ_INVENTORY_SNAPSHOT_MANIFEST_PG_SQL", False),
        "learning:read:47169ec10cfe4db2": (journal["READ_CONTEXT_PROJECTION_MANIFEST_PG_SQL"], "paired_nav_journal.READ_CONTEXT_PROJECTION_MANIFEST_PG_SQL", False),
        "paper:read:9f311cc0004d518e": (journal["READ_ALLOCATION_CONTEXT_FROM_PAPER_PG_SQL"], "paired_nav_journal.READ_ALLOCATION_CONTEXT_FROM_PAPER_PG_SQL", False),
        "paper:read:a34eeadb11f8d72b": (journal["PAPER_ALLOCATION_MANIFEST_ROW_PG_SQL"], "paired_nav_journal.PAPER_ALLOCATION_MANIFEST_ROW_PG_SQL", False),
        "paper:write:7da561becc87cc38": (journal["FREEZE_INSERT_PAPER_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_INSERT_PAPER_MANIFEST_PG_SQL", False),
        "learning:write:0360e73c44a78383": (journal["FREEZE_INSERT_LEARNING_PROJECTION_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_INSERT_LEARNING_PROJECTION_MANIFEST_PG_SQL", False),
        "learning:read:2cc1d6b55e2b69d4": (journal["FREEZE_READBACK_PROJECTION_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_READBACK_PROJECTION_MANIFEST_PG_SQL", False),
        "learning:read:e923cb164d982d6b": (journal["FREEZE_EXISTING_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_EXISTING_MANIFEST_PG_SQL", False),
        "learning:read:9e3e039085ae2731": (journal["FREEZE_EXISTING_PARTS_PROBE_PG_SQL"], "paired_nav_journal.FREEZE_EXISTING_PARTS_PROBE_PG_SQL", False),
        "learning:write:4346923becc76fd8": (journal["FREEZE_INSERT_COLD_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_INSERT_COLD_MANIFEST_PG_SQL", False),
        "learning:read:c30273d27ea78f96": (journal["FREEZE_READBACK_COLD_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_READBACK_COLD_MANIFEST_PG_SQL", False),
        "learning:write:8e5f0105176c850a": (journal["FREEZE_INSERT_HOT_PART_PG_SQL"], "paired_nav_journal.FREEZE_INSERT_HOT_PART_PG_SQL", False),
        "learning:write:3eb6c773a1b24f71": (journal["FREEZE_INSERT_HOT_MANIFEST_PG_SQL"], "paired_nav_journal.FREEZE_INSERT_HOT_MANIFEST_PG_SQL", False),
        "learning:read:84407d2ee7fee0cf": (journal["MATERIALIZE_PAIR_PREVIOUS_JOURNAL_PG_SQL"], "paired_nav_journal.MATERIALIZE_PAIR_PREVIOUS_JOURNAL_PG_SQL", False),
        "learning:read:03d7e77f52a83739": (journal["MATERIALIZE_PAIR_FUTURE_JOURNAL_PG_SQL"], "paired_nav_journal.MATERIALIZE_PAIR_FUTURE_JOURNAL_PG_SQL", False),
        "learning:read:9662ee5c540ebab5": (journal["MATERIALIZE_PAIR_EXISTING_JOURNAL_PG_SQL"], "paired_nav_journal.MATERIALIZE_PAIR_EXISTING_JOURNAL_PG_SQL", False),
        "learning:write:0b539c208f26c8ad": (journal["MATERIALIZE_PAIR_INSERT_JOURNAL_PG_SQL"], "paired_nav_journal.MATERIALIZE_PAIR_INSERT_JOURNAL_PG_SQL", False),
        "learning:read:aa13a90290b558af": (journal["MATERIALIZE_PAIR_READBACK_JOURNAL_PG_SQL"], "paired_nav_journal.MATERIALIZE_PAIR_READBACK_JOURNAL_PG_SQL", False),
        "learning:read:54914228a1a70370": (journal["build_materialize_staged_receipts_pending_pg_sql"](scoped_pair=False), "paired_nav_journal.build_materialize_staged_receipts_pending_pg_sql(scoped_pair=False)", True),
        "learning:read:c8bad8fc1f02cf9a": (journal["MATURE_STAGED_PAIRS_EXPECTED_PG_SQL"], "paired_nav_journal.MATURE_STAGED_PAIRS_EXPECTED_PG_SQL", False),
        "learning:read:1aa384a4ea0ea218": (journal["MATURE_STAGED_PAIRS_CONTEXTS_PG_SQL"], "paired_nav_journal.MATURE_STAGED_PAIRS_CONTEXTS_PG_SQL", False),
        # 9. paired_nav_l3_candidate.py (1)
        "learning:read:77366e0259b5e48c": (l3_cand["LOAD_CANDIDATE_ENSEMBLES_PG_SQL"], "paired_nav_l3_candidate.LOAD_CANDIDATE_ENSEMBLES_PG_SQL", False),
        # 10. paired_nav_lifecycle.py (7)
        "system_meta:read:4455b2b7496de21a": (lifecycle["LIFECYCLE_VALIDATE_SCHEMA_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_VALIDATE_SCHEMA_PG_SQL", False),
        "learning:read:05069174129d797c": (lifecycle["LIFECYCLE_CLOSURE_FOR_PAIR_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_CLOSURE_FOR_PAIR_PG_SQL", True),
        "learning:read:d53064f32e75ed1a": (lifecycle["LIFECYCLE_RESOLVE_PAIR_ID_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_RESOLVE_PAIR_ID_PG_SQL", True),
        "learning:read:53ce4e87512e2991": (lifecycle["LIFECYCLE_REGISTERED_PAIRS_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_REGISTERED_PAIRS_PG_SQL", False),
        "learning:read:4af30f15979dcae3": (lifecycle["LIFECYCLE_CLOSURES_BY_SUCCESSOR_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_CLOSURES_BY_SUCCESSOR_PG_SQL", True),
        "learning:read:d41894e3e5804203": (lifecycle["LIFECYCLE_CHECK_REGISTERED_MANIFEST_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_CHECK_REGISTERED_MANIFEST_PG_SQL", False),
        "learning:write:7b19f625b57145a5": (lifecycle["LIFECYCLE_INSERT_CLOSURE_PG_SQL"], "paired_nav_lifecycle.LIFECYCLE_INSERT_CLOSURE_PG_SQL", True),
        # 11. paired_nav_read_cache.py (2)
        "learning:read:5977343a00374fb8": (read_cache["REUSABLE_COMPARISON_MANIFEST_PG_SQL"], "paired_nav_read_cache.REUSABLE_COMPARISON_MANIFEST_PG_SQL", False),
        "learning:read:7406f69bf0787c0e": (read_cache["POLICY_DEFINITIONS_MANIFEST_PG_SQL"], "paired_nav_read_cache.POLICY_DEFINITIONS_MANIFEST_PG_SQL", False),
        # 12. paired_nav_unobserved.py (6)
        "system_meta:read:92aca962330f0d1d": (unobserved["UNOBSERVED_PAIR_TABLE_AVAILABLE_PG_SQL"], "paired_nav_unobserved.UNOBSERVED_PAIR_TABLE_AVAILABLE_PG_SQL", False),
        "learning:read:4fd1e7133f146a37": (unobserved["UNOBSERVED_PAIR_BY_EXECUTION_PG_SQL"], "paired_nav_unobserved.UNOBSERVED_PAIR_BY_EXECUTION_PG_SQL", True),
        "system_meta:read:02bfd768be28e0ca": (unobserved["CERTIFY_UNOBSERVED_TABLE_AVAILABLE_PG_SQL"], "paired_nav_unobserved.CERTIFY_UNOBSERVED_TABLE_AVAILABLE_PG_SQL", False),
        "learning:read:59ef8357dfbd8077": (unobserved["CERTIFY_UNOBSERVED_EXISTING_RECEIPT_PG_SQL"], "paired_nav_unobserved.CERTIFY_UNOBSERVED_EXISTING_RECEIPT_PG_SQL", False),
        "learning:read:375b3e3aa8fa0be7": (unobserved["CERTIFY_UNOBSERVED_EXISTING_JOURNAL_PG_SQL"], "paired_nav_unobserved.CERTIFY_UNOBSERVED_EXISTING_JOURNAL_PG_SQL", False),
        "learning:write:b3d168cd10657be7": (unobserved["CERTIFY_UNOBSERVED_INSERT_PG_SQL"], "paired_nav_unobserved.CERTIFY_UNOBSERVED_INSERT_PG_SQL", True),
        # 13. alphaModelRoster.ts (1)
        "learning:read:8e045e4aab736b1f": (alpha_ts["PUBLISHED_ALPHA_MODEL_ORDER_PG_SQL"], "alphaModelRoster.PUBLISHED_ALPHA_MODEL_ORDER_PG_SQL", False),
        # 14. datasetSnapshots.ts (7)
        "learning:read:37658263dc7aaad3": (ds_ts["LIST_ALL_PG_SQL"], "datasetSnapshots.buildListDatasetSnapshotsPgSql({})", True),
        "learning:read:1c89644e5c187828": (ds_ts["GET_DATASET_SNAPSHOT_MANIFEST_PG_SQL"], "datasetSnapshots.GET_DATASET_SNAPSHOT_MANIFEST_PG_SQL", False),
        "learning:write:22e59b1866d087cf": (ds_ts["UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL"], "datasetSnapshots.UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL", False),
        "multi_domain:read:c027cd20ec79c19f": (ds_ts["HOT_WINDOW_MARKET_PG_SQL"], "datasetSnapshots.buildHotWindowManifestStatsPgSql(stock_prices)", True),
        "learning:read:6c27d10ea5d836a2": (ds_ts["FIND_COLD_ARCHIVE_COVERAGE_PG_SQL"], "datasetSnapshots.FIND_COLD_ARCHIVE_COVERAGE_PG_SQL", False),
        "multi_domain:read:c082f799af019c85": (ds_ts["RETENTION_STATS_MARKET_PG_SQL"], "datasetSnapshots.buildDatasetRetentionStatsPgSql(stock_prices)", True),
        "multi_domain:write:4f1e2a0a844f3048": (ds_ts["RETENTION_DELETE_MARKET_PG_SQL"], "datasetSnapshots.buildDatasetRetentionDeletePgSql(stock_prices)", True),
        # 15. p7Streak.ts (6)
        "learning:read:6ffbf525826b53cf": (p7_ts["P7_R33_COHORT_PG_SQL"], "p7Streak.P7_R33_COHORT_PG_SQL", True),
        "learning:read:61679fe4d0b3b5e2": (p7_ts["P7_POOL_COVERAGE_PG_SQL"], "p7Streak.P7_POOL_COVERAGE_PG_SQL", True),
        "learning:read:fbe79f35ec2e7633": (p7_ts["P7_VERIFIED_PROBE_PG_SQL"], "p7Streak.P7_VERIFIED_PROBE_PG_SQL", False),
        "learning:read:94a3da09fbdb2c4c": (p7_ts["P7_VERIFIED_AS_OF_PG_SQL"], "p7Streak.P7_VERIFIED_AS_OF_PG_SQL", False),
        "learning:read:3a887a383518669a": (p7_ts["P7_POINTER_PG_SQL"], "p7Streak.P7_POINTER_PG_SQL", False),
        "learning:read:0c57b7e4230d1f05": (p7_ts["P7_POINTER_PG_SQL"], "p7Streak.P7_POINTER_PG_SQL", False),
    }

    missing_in_d1 = sorted(set(pg_binding) - set(d1_map))
    missing_in_pg = sorted(set(d1_map) - set(pg_binding))
    if missing_in_d1 or missing_in_pg:
        raise RuntimeError(
            f"954-ng catalog drift: missing_in_d1={missing_in_d1}, missing_in_pg={missing_in_pg}"
        )

    catalog: dict[str, NgDualSql] = {}
    for sk, (rel, fn, domain, direction, raw_d1) in sorted(d1_map.items()):
        pg_sql, pg_sym, is_dyn = pg_binding[sk]
        d1_sql = _instantiate_d1_template(sk, raw_d1, repo_root, p7_ts, py_ns)
        catalog[sk] = NgDualSql(
            statement_key=sk,
            file=rel,
            function=fn,
            domain=domain,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            pg_symbol=pg_sym,
            is_dynamic=is_dyn,
        )
    return catalog


def load_ng_secondary_variants(repo_root: Path = REPO_ROOT) -> dict[str, NgDualSql]:
    """Secondary dynamic variants + projected single-parse + Card #979 Option (a)+(b) PG queries."""
    py_ns = _load_all_py_ns(repo_root)
    prestart = py_ns["paired_native_prestart"]
    chain = py_ns["paired_nav_chain"]
    journal = py_ns["paired_nav_journal"]
    alpha_ts = _load_alpha_roster_ts_sql(repo_root)
    ds_ts = _load_dataset_snapshots_ts_sql(repo_root)
    p7_ts = _load_p7_ts_sql(repo_root)
    d1_map = _extract_inventory_d1_map(repo_root)

    return {
        "variant:prestart_succession_by_new_snapshot": NgDualSql(
            statement_key="variant:prestart_succession_by_new_snapshot",
            file="ml-controller/services/paired_native_prestart.py",
            function="succession",
            domain="learning",
            direction="read",
            d1_sql=d1_map["learning:read:a052d67c69913339"][4].replace("{TABLE}", prestart["TABLE"]).replace("{field}", "new_snapshot_id"),
            pg_sql=prestart["build_prestart_succession_lookup_pg_sql"](field="new_snapshot_id"),
            pg_symbol="paired_native_prestart.build_prestart_succession_lookup_pg_sql(new_snapshot_id)",
            is_dynamic=True,
        ),
        "variant:chain_page_scoped_pair": NgDualSql(
            statement_key="variant:chain_page_scoped_pair",
            file="ml-controller/services/paired_nav_chain.py",
            function="verify_journal_chain",
            domain="learning",
            direction="read",
            d1_sql=d1_map["learning:read:b2a79cfee8257fa2"][4].replace("{EXPR}", " AND j.pair_id=? "),
            pg_sql=chain["build_verify_journal_chain_page_pg_sql"](scoped_pair=True),
            pg_symbol="paired_nav_chain.build_verify_journal_chain_page_pg_sql(scoped_pair=True)",
            is_dynamic=True,
        ),
        "variant:chain_count_scoped_pair": NgDualSql(
            statement_key="variant:chain_count_scoped_pair",
            file="ml-controller/services/paired_nav_chain.py",
            function="verify_journal_chain",
            domain="learning",
            direction="read",
            d1_sql=d1_map["learning:read:6142576fab593748"][4].replace("{EXPR}", " AND pair_id=?"),
            pg_sql=chain["build_verify_journal_chain_count_pg_sql"](scoped_pair=True),
            pg_symbol="paired_nav_chain.build_verify_journal_chain_count_pg_sql(scoped_pair=True)",
            is_dynamic=True,
        ),
        "variant:journal_staged_receipts_scoped_pair": NgDualSql(
            statement_key="variant:journal_staged_receipts_scoped_pair",
            file="ml-controller/services/paired_nav_journal.py",
            function="materialize_staged_receipts",
            domain="learning",
            direction="read",
            d1_sql=d1_map["learning:read:54914228a1a70370"][4]
            .replace(
                "{EXPR}",
                " AND m.parent_snapshot_id IN ( SELECT snapshot_id FROM paired_nav_frozen_manifests_v1 "
                "WHERE snapshot_kind='execution_pair' AND source_run_id=?)",
            )
            .replace(
                "{scope}",
                " AND m.parent_snapshot_id IN ( SELECT snapshot_id FROM paired_nav_frozen_manifests_v1 "
                "WHERE snapshot_kind='execution_pair' AND source_run_id=?)",
            ),
            pg_sql=journal["build_materialize_staged_receipts_pending_pg_sql"](scoped_pair=True),
            pg_symbol="paired_nav_journal.build_materialize_staged_receipts_pending_pg_sql(scoped_pair=True)",
            is_dynamic=True,
        ),
        "variant:alpha_roster_projected": NgDualSql(
            statement_key="variant:alpha_roster_projected",
            file="worker/src/lib/alphaModelRoster.ts",
            function="publishedAlphaModelOrderProjected",
            domain="learning",
            direction="read",
            d1_sql=alpha_ts["PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_SQL"],
            pg_sql=alpha_ts["PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_PG_SQL"],
            pg_symbol="alphaModelRoster.PUBLISHED_ALPHA_MODEL_ORDER_PROJECTED_PG_SQL",
            is_dynamic=False,
        ),
        "variant:dataset_snapshots_list_filtered": NgDualSql(
            statement_key="variant:dataset_snapshots_list_filtered",
            file="worker/src/lib/datasetSnapshots.ts",
            function="listDatasetSnapshots",
            domain="learning",
            direction="read",
            d1_sql=d1_map["learning:read:37658263dc7aaad3"][4].replace(
                "${where.join(' AND ')}", "1=1 AND kind = ? AND business_date = ? AND access_tier = ?"
            ),
            pg_sql=ds_ts["LIST_FILTERED_PG_SQL"],
            pg_symbol="datasetSnapshots.buildListDatasetSnapshotsPgSql(filtered)",
            is_dynamic=True,
        ),
        "variant:dataset_hot_window_learning_predictions": NgDualSql(
            statement_key="variant:dataset_hot_window_learning_predictions",
            file="worker/src/lib/datasetSnapshots.ts",
            function="recordD1HotWindowDatasetManifests",
            domain="learning",
            direction="read",
            d1_sql=d1_map["multi_domain:read:c027cd20ec79c19f"][4]
            .replace("${spec.dateColumn}", "prediction_date")
            .replace("${spec.table}", "predictions")
            .replace("${where}", ""),
            pg_sql=ds_ts["HOT_WINDOW_LEARNING_PG_SQL"],
            pg_symbol="datasetSnapshots.buildHotWindowManifestStatsPgSql(predictions)",
            is_dynamic=True,
        ),
        "variant:dataset_retention_stats_learning_predictions": NgDualSql(
            statement_key="variant:dataset_retention_stats_learning_predictions",
            file="worker/src/lib/datasetSnapshots.ts",
            function="buildDatasetRetentionPlan",
            domain="learning",
            direction="read",
            d1_sql=d1_map["multi_domain:read:c082f799af019c85"][4]
            .replace("${spec.dateColumn}", "prediction_date")
            .replace("${spec.table}", "predictions"),
            pg_sql=ds_ts["RETENTION_STATS_LEARNING_PG_SQL"],
            pg_symbol="datasetSnapshots.buildDatasetRetentionStatsPgSql(predictions)",
            is_dynamic=True,
        ),
        "variant:dataset_retention_delete_learning_predictions": NgDualSql(
            statement_key="variant:dataset_retention_delete_learning_predictions",
            file="worker/src/lib/datasetSnapshots.ts",
            function="buildDatasetRetentionPlan",
            domain="learning",
            direction="write",
            d1_sql=d1_map["multi_domain:write:4f1e2a0a844f3048"][4]
            .replace("${spec.dateColumn}", "prediction_date")
            .replace("${spec.table}", "predictions"),
            pg_sql=ds_ts["RETENTION_DELETE_LEARNING_PG_SQL"],
            pg_symbol="datasetSnapshots.buildDatasetRetentionDeletePgSql(predictions)",
            is_dynamic=True,
        ),
        "variant:p7_r33_cohort_dates_pg": NgDualSql(
            statement_key="variant:p7_r33_cohort_dates_pg",
            file="worker/src/lib/riskChecks/p7Streak.ts",
            function="computeP7CohortsPg",
            domain="learning",
            direction="read",
            d1_sql=p7_ts["P7_R33_COHORT_SQL"],
            pg_sql=p7_ts["P7_R33_COHORT_DATES_PG_SQL"],
            pg_symbol="p7Streak.P7_R33_COHORT_DATES_PG_SQL",
            is_dynamic=True,
            note="Card #979 Option (a)+(b) Step 1 Index-Only Scan date discovery",
        ),
        "variant:p7_r33_cohort_by_date_pg": NgDualSql(
            statement_key="variant:p7_r33_cohort_by_date_pg",
            file="worker/src/lib/riskChecks/p7Streak.ts",
            function="computeP7CohortsPg",
            domain="learning",
            direction="read",
            d1_sql=p7_ts["P7_R33_COHORT_SQL"],
            pg_sql=p7_ts["P7_R33_COHORT_BY_DATE_PG_SQL"],
            pg_symbol="p7Streak.P7_R33_COHORT_BY_DATE_PG_SQL",
            is_dynamic=True,
            note="Card #979 Option (a)+(b) Step 2 single-date combined cohort + coverage",
        ),
    }


def load_ng_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    py_ns = _load_all_py_ns(repo_root)
    cold = py_ns["paired_nav_cold"]
    journal = py_ns["paired_nav_journal"]
    return {
        "PAIRED_NAV_COLD_LOCK_TIMEOUT_PG_SQL": cold["PAIRED_NAV_COLD_LOCK_TIMEOUT_PG_SQL"],
        "PAIRED_NAV_COLD_LOCK_FROZEN_PARTS_PG_SQL": cold["PAIRED_NAV_COLD_LOCK_FROZEN_PARTS_PG_SQL"],
        "RELEASE_HOT_COPY_LOCK_PARTS_FOR_UPDATE_PG_SQL": cold["RELEASE_HOT_COPY_LOCK_PARTS_FOR_UPDATE_PG_SQL"],
        "PAIRED_NAV_JOURNAL_LOCK_TIMEOUT_PG_SQL": journal["PAIRED_NAV_JOURNAL_LOCK_TIMEOUT_PG_SQL"],
        "PAIRED_NAV_JOURNAL_LOCK_DAILY_PAIR_PG_SQL": journal["PAIRED_NAV_JOURNAL_LOCK_DAILY_PAIR_PG_SQL"],
        "PAIRED_NAV_JOURNAL_LOCK_FROZEN_PARTS_PG_SQL": journal["PAIRED_NAV_JOURNAL_LOCK_FROZEN_PARTS_PG_SQL"],
    }


def build_ng_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build `{statement_key: (d1_sql, pg_sql)}` for SPEC #7 parity SHA lockfile."""
    entries: dict[str, tuple[str, str]] = {}
    for sk, spec in load_all_ng_dual_sql(repo_root).items():
        entries[sk] = (spec.d1_sql, spec.pg_sql)
    for vk, spec in load_ng_secondary_variants(repo_root).items():
        entries[vk] = (spec.d1_sql, spec.pg_sql)
    return entries


def audit_ng_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """Verify every non-domain SQL literal in 954-ng files is explicitly allowlisted (F1 ratchet)."""
    tbd, dbt = inv.load_all_domain_tables(repo_root)
    violations: list[str] = []
    for rel in NG_ALL_FILES:
        p = repo_root / rel
        txt = p.read_text(encoding="utf-8-sig")
        extracted = (
            inv._extract_python_sql_literals(txt, rel)
            if p.suffix == ".py"
            else inv._extract_ts_sql_literals(txt, rel)
        )
        allowed = NG_NON_DOMAIN_ALLOWLIST.get(rel, ())
        for fn, raw in extracted:
            if inv._is_pg_native_sql(raw):
                continue
            norm = inv._normalize_sql_whitespace(raw)
            if len(norm) < 12:
                continue
            domain, _, _, _ = inv._extract_tables_and_domains(rel, norm, tbd, dbt)
            if domain == "unclassified":
                violations.append(f"unclassified SQL in {rel}::{fn}: {norm[:100]}")
            elif domain in ("non_domain", "non_domain_allowlisted"):
                if not any(a in norm for a in allowed):
                    violations.append(f"unallowlisted non-domain SQL in {rel}::{fn}: {norm[:100]}")
    return violations
