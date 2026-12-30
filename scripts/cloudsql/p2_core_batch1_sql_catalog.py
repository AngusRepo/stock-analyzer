#!/usr/bin/env python3
"""Card #955 (P2 `market+core` Phase 1 Batch 1): Single-source, stdlib-only loader for ALL
migrated Batch 1 `core` & `core+market` PG-native SQL constants and builders alongside
their untouched production D1 SQL literals (zero copy-pasted SQL in catalog or tests).

Extracts directly from the live production source files:
  1. Every Python module-level `*_PG_SQL` constant and pure `build_*_pg_sql(...)` builder
     under `ml-controller/services/` and `tools/` via Python `ast.parse` (no runtime
     third-party imports, no `os.environ` side effects).
  2. Every TypeScript `export const <NAME>_PG_SQL = ...` constant and `build*PgSql(...)`
     builder under `worker/src/lib/` via a deterministic TS string/template parser.
  3. Every untouched D1 SQL literal directly from the same production files via
     `inventory_all_sql`'s deterministic extractors, keyed by `statement_key` from
     `scripts/cloudsql/all_sql_inventory.json`.

F2 (`design_change_required`):
  The 2 SQLite system-table reads in `worker/src/lib/screenerSeedPersistence.ts`
  (`sqlite_master` table DDL & `sqlite_sequence` autoincrement seq) are explicitly tracked
  in `DESIGN_CHANGE_REQUIRED_STATEMENTS` (owned by Card #955 Batch 2 /
  `screener_core_replay.py` redesign) and are NOT counted as parity-verified.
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

# 12 `identity=reuse` Batch 1 files (4 Paper native-identity candidates excluded cleanly:
# worker/src/lib/twseApi.ts, paperMarketDomainData.ts, stockIdentityMarketBridge.ts,
# marketRiskRuntime.ts — see scripts/cloudsql/p2_core_batch1_timing_log.md).
BATCH1_FILES: tuple[str, ...] = (
    "worker/src/lib/screenerSeedQuality.ts",
    "ml-controller/services/training_stock_roster.py",
    "tools/finlab_canonical_apply_d1.py",
    "tools/repair_finlab_taxonomy_owner.py",
    "tools/materialize_external_evidence_once.py",
    "worker/src/lib/marketRiskMaterialization.ts",
    "ml-controller/services/hmm_market_inputs.py",
    "worker/src/lib/finlabTaxonomy.ts",
    "worker/src/lib/fundamentalData.ts",
    "tools/canonical_adj_repair.py",
    "ml-controller/services/domain_stock_read_models.py",
    "worker/src/lib/screenerSeedPersistence.ts",
)

EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "worker/src/lib/twseApi.ts",
    "worker/src/lib/paperMarketDomainData.ts",
    "worker/src/lib/stockIdentityMarketBridge.ts",
    "worker/src/lib/marketRiskRuntime.ts",
)

# CR r1 F2: SQLite system-table queries that require replay redesign rather than 1:1 PG SQL
# translation. Explicitly excluded from parity-verified counts and live SHA lockfile.
DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {
    "system_meta:read:afeeaf876fb8b6f8": {
        "file": "worker/src/lib/screenerSeedPersistence.ts",
        "function": "readScreenerCoreBeforeWrite",
        "status": "design_change_required",
        "owner_card": "Card #955 Batch 2",
        "reason": (
            "Reads SQLite `sqlite_master` DDL for `ml-controller/services/screener_core_replay.py` "
            "in-memory SQLite table reconstruction; PG catalog DDL lacks SQLite PK/UNIQUE/DEFAULT "
            "clauses. Redesign in Card #955 Batch 2 to load fixed SQLite DDL from "
            "`worker/domain-schemas/core.sql`."
        ),
    },
    "system_meta:read:c09f27bbd268167c": {
        "file": "worker/src/lib/screenerSeedPersistence.ts",
        "function": "readScreenerCoreBeforeWrite",
        "status": "design_change_required",
        "owner_card": "Card #955 Batch 2",
        "reason": (
            "Reads SQLite `sqlite_sequence` autoincrement counter for `screener_core_replay.py`; "
            "PG identity sequences advance on ON CONFLICT updates unlike SQLite. Redesign in "
            "Card #955 Batch 2 so replay verification compares business columns without surrogate `id`."
        ),
    },
}


@dataclass(frozen=True)
class Batch1SqlPair:
    statement_id: str
    inventory_key: str  # exact `statement_key` in all_sql_inventory.json
    domain: str  # "core" | "market"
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
    r"^(?:export\s+)?const\s+([A-Z][A-Z0-9_]*_PG_SQL)\s*=\s*([\s\S]*?)(?=\n\n|\n(?:export\s+)?(?:const|function)\b|\Z)",
    re.MULTILINE,
)


def _extract_ts_pg_constants(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    consts: dict[str, str] = {}
    for m in _TS_CONST_DECL_RE.finditer(text):
        name = m.group(1)
        rhs = m.group(2).strip()
        consts[name] = _eval_ts_string_expr(rhs, consts)
    return consts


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


def _eval_ts_placeholders_builder(
    rel_path: str,
    fn_name: str,
    count: int,
    *,
    repo_root: Path = REPO_ROOT,
) -> str:
    """Evaluate a TS `build*PgSql(count)` function's return expression directly from source."""
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    body = _extract_ts_function_body(text, fn_name)
    m_off = re.search(r"idx\s*\+\s*(\d+)", body)
    if not m_off:
        raise ValueError(f"Could not detect PG placeholder offset in {rel_path}:{fn_name}")
    offset = int(m_off.group(1))
    pg_placeholders = ",".join(f"${idx + offset}" for idx in range(count))

    returns = list(re.finditer(r"\breturn\s+([\s\S]*?)(?=\n\s*\}|\Z)", body))
    if not returns:
        raise ValueError(f"No return statement found in {rel_path}:{fn_name}")
    ret_expr = returns[-1].group(1).strip()
    raw = _eval_ts_string_expr(ret_expr, {})
    if "${placeholders}" not in raw:
        raise ValueError(f"Expected '${{placeholders}}' in {rel_path}:{fn_name} return expr, got: {raw!r}")
    return raw.replace("${placeholders}", pg_placeholders)


_TS_DB_PREPARE_TEMPLATE_RE = re.compile(
    r"db\.prepare\((`[^`\\]*(?:\\.[^`\\]*)*`)\)",
    re.DOTALL,
)


def _extract_ts_fundamental_d1_branches(
    rel_path: str,
    fn_name: str,
    base_sql: str,
    *,
    repo_root: Path = REPO_ROOT,
) -> tuple[str, str]:
    """Extract `(as_of_sql, default_sql)` directly from `buildCanonical*Query` in fundamentalData.ts."""
    text = (repo_root / rel_path).read_text(encoding="utf-8")
    body = _extract_ts_function_body(text, fn_name)
    templates = _TS_DB_PREPARE_TEMPLATE_RE.findall(body)
    if len(templates) != 2:
        raise ValueError(f"Expected 2 db.prepare templates in {fn_name}, found {len(templates)}")
    rendered = [_decode_ts_literal(t).replace("${base}", base_sql) for t in templates]
    return rendered[0], rendered[1]


# ---------------------------------------------------------------------------
# Stdlib-only Python AST constant & pure builder extractor (no module import!)
# ---------------------------------------------------------------------------

def extract_py_pg_symbols(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, str], dict[str, Any]]:
    """Extract module-level `*_PG_SQL` / `*_LOCK_KEY` constants and pure `build_*_pg_sql` functions via AST."""
    src_path = repo_root / rel_path
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))

    str_consts: dict[str, str] = {}
    helper_env: dict[str, Any] = {"Iterable": Iterable}
    builders: dict[str, Any] = {}

    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            try:
                val = ast.literal_eval(node.value)
            except Exception:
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
# Untouched D1 SQL extractor keyed by `inventory_all_sql` statement_key
# ---------------------------------------------------------------------------

def _extract_inventory_d1_map(
    rel_path: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    repo_root: Path = REPO_ROOT,
) -> dict[str, tuple[str, str, str]]:
    """Return `{statement_key: (domain, direction, raw_d1_sql)}` directly from production source."""
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    extracted = (
        inv._extract_python_sql_literals(txt, rel_path=rel_path)
        if rel_path.endswith(".py")
        else inv._extract_ts_sql_literals(txt, rel_path=rel_path)
    )
    occ: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, tuple[str, str, str]] = {}
    for fn_name, raw_sql in extracted:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, _, _, _ = inv._extract_tables_and_domains(
            rel_path, norm_sql, tables_by_domain, domains_by_table
        )
        if domain in ("non_domain", "non_domain_allowlisted"):
            continue
        sig_base = (rel_path, fn_name, direction, norm_sql)
        idx = occ[sig_base]
        occ[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn_name}|{direction}|{verb}|{norm_sql}|{idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        out[stmt_key] = (domain, direction, raw_sql)
    return out


# ---------------------------------------------------------------------------
# Declarative 1-to-1 mapping from inventory `statement_key` -> production PG symbol
# ---------------------------------------------------------------------------

def load_all_batch1_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, Batch1SqlPair]:
    """Load ALL verified Batch 1 `(d1_sql, pg_sql)` pairs directly from production source files."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    d1_by_file: dict[str, dict[str, tuple[str, str, str]]] = {
        f: _extract_inventory_d1_map(f, tables_by_domain, domains_by_table, repo_root=repo_root)
        for f in BATCH1_FILES
    }

    entries: list[Batch1SqlPair] = []

    def add_static(
        stmt_id: str,
        inv_key: str,
        rel_path: str,
        pg_consts: dict[str, str],
        pg_symbol: str,
    ) -> None:
        if inv_key not in d1_by_file[rel_path]:
            raise KeyError(f"Inventory key {inv_key} not found in {rel_path}")
        if pg_symbol not in pg_consts:
            raise KeyError(f"PG constant {pg_symbol} not found in {rel_path}")
        dom, direction, d1_sql = d1_by_file[rel_path][inv_key]
        entries.append(
            Batch1SqlPair(
                statement_id=stmt_id,
                inventory_key=inv_key,
                domain=dom,
                file=rel_path,
                pg_symbol=pg_symbol,
                direction=direction,
                d1_sql=d1_sql,
                pg_sql=pg_consts[pg_symbol],
            )
        )

    # 1. worker/src/lib/screenerSeedQuality.ts (3 inventory stmts)
    f = "worker/src/lib/screenerSeedQuality.ts"
    ts_c = _extract_ts_pg_constants(f, repo_root=repo_root)
    add_static("core.screener_seed.upsert", "core:write:f74019810f8fd4f7", f, ts_c, "SCREENER_SEED_UPSERT_PG_SQL")
    add_static("core.screener_seed.prune_all", "core:write:930b9046e7a07090", f, ts_c, "SCREENER_SEED_PRUNE_ALL_PG_SQL")
    dom, direction, d1_prune_tmpl = d1_by_file[f]["core:write:3a11cf991e375c5d"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.screener_seed.prune_not_in",
            inventory_key="core:write:3a11cf991e375c5d",
            domain=dom,
            file=f,
            pg_symbol="buildScreenerSeedPrunePgSql(2)",
            direction=direction,
            d1_sql=d1_prune_tmpl.replace("${placeholders}", "?,?"),
            pg_sql=_eval_ts_placeholders_builder(f, "buildScreenerSeedPrunePgSql", 2, repo_root=repo_root),
        )
    )

    # 2. ml-controller/services/training_stock_roster.py (1 inventory stmt)
    f = "ml-controller/services/training_stock_roster.py"
    _, py_b = extract_py_pg_symbols(f, repo_root=repo_root)
    dom, direction, d1_tmpl = d1_by_file[f]["core:read:3649c40f656b4de5"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.training_roster.capture_sidecar_stocks",
            inventory_key="core:read:3649c40f656b4de5",
            domain=dom,
            file=f,
            pg_symbol="build_capture_sidecar_stocks_pg_sql(2)",
            direction=direction,
            d1_sql=d1_tmpl.replace("{EXPR}", "?,?"),
            pg_sql=py_b["build_capture_sidecar_stocks_pg_sql"](2),
        )
    )

    # 3. tools/finlab_canonical_apply_d1.py (1 inventory stmt)
    f = "tools/finlab_canonical_apply_d1.py"
    _, py_b = extract_py_pg_symbols(f, repo_root=repo_root)
    dom, direction, d1_tmpl = d1_by_file[f]["core:read:99ae6c45f9a47604"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.finlab_canonical_apply.current_listing",
            inventory_key="core:read:99ae6c45f9a47604",
            domain=dom,
            file=f,
            pg_symbol="build_current_listing_pg_sql(2)",
            direction=direction,
            d1_sql=d1_tmpl.replace("{placeholders}", "?,?"),
            pg_sql=py_b["build_current_listing_pg_sql"](2),
        )
    )

    # 4. tools/repair_finlab_taxonomy_owner.py (23 inventory stmts)
    f = "tools/repair_finlab_taxonomy_owner.py"
    py_c, _ = extract_py_pg_symbols(f, repo_root=repo_root)
    repair_map = [
        ("market.repair_taxonomy.owner_audit_canonical", "market:read:f2003cb97a32bcc2", "OWNER_AUDIT_CANONICAL_PG_SQL"),
        ("market.repair_taxonomy.owner_audit_legacy_tags", "market:read:69fab1b61024fb90", "OWNER_AUDIT_LEGACY_STOCK_TAGS_PG_SQL"),
        ("market.repair_taxonomy.owner_audit_unexpected", "market:read:44860ae34305f022", "OWNER_AUDIT_UNEXPECTED_FINLAB_PG_SQL"),
        ("market.repair_taxonomy.owner_audit_legacy_profiles", "market:read:27647ba456c426c7", "OWNER_AUDIT_LEGACY_PROFILES_PG_SQL"),
        ("market.repair_taxonomy.snapshot_runs", "market:read:7d81d809166b572f", "SNAPSHOT_REPAIRS_RUNS_PG_SQL"),
        ("market.repair_taxonomy.snapshot_membership_rows", "market:read:4b683474500b8561", "SNAPSHOT_REPAIRS_MEMBERSHIP_ROWS_PG_SQL"),
        ("market.repair_taxonomy.apply_delete_wrong_source", "market:write:1ce6315e54d71a16", "APPLY_SNAPSHOT_DELETE_WRONG_SOURCE_PG_SQL"),
        ("market.repair_taxonomy.apply_dedupe_industry", "market:write:ff8f9dd73bf5548b", "APPLY_SNAPSHOT_DEDUPE_INDUSTRY_PG_SQL"),
        ("market.repair_taxonomy.apply_update_membership", "market:write:fc0c4c22a76c76be", "APPLY_SNAPSHOT_UPDATE_MEMBERSHIP_PG_SQL"),
        ("market.repair_taxonomy.apply_update_run", "market:write:9a46225be641c468", "APPLY_SNAPSHOT_UPDATE_RUN_PG_SQL"),
        ("market.repair_taxonomy.sync_primary_industries", "market:read:687e6c9be2990a6e", "SYNC_CORE_PRIMARY_INDUSTRIES_PG_SQL"),
        ("core.repair_taxonomy.sync_stocks_list", "core:read:2cad0836cb4ab765", "SYNC_CORE_STOCKS_LIST_PG_SQL"),
        ("core.repair_taxonomy.sync_stocks_update_sector", "core:write:b2117234dd726c09", "SYNC_CORE_STOCKS_UPDATE_SECTOR_PG_SQL"),
        ("market.repair_taxonomy.rebuild_prune_unbacked_flow", "market:write:10b93e7fece459c7", "REBUILD_SECTOR_FLOW_PRUNE_UNBACKED_PG_SQL"),
        ("market.repair_taxonomy.cleanup_delete_stock_tags", "market:write:588535f67cbb0aa7", "CLEANUP_DELETE_STOCK_TAGS_PG_SQL"),
        ("market.repair_taxonomy.cleanup_delete_concept_snapshots", "market:write:b6145b230acb74e8", "CLEANUP_DELETE_CONCEPT_SNAPSHOTS_PG_SQL"),
        ("market.repair_taxonomy.cleanup_delete_concept_runs", "market:write:fbf8acffe89a4ecd", "CLEANUP_DELETE_CONCEPT_RUNS_PG_SQL"),
        ("market.repair_taxonomy.cleanup_delete_unexpected_finlab", "market:write:4b23f0893108eef7", "CLEANUP_DELETE_UNEXPECTED_FINLAB_PG_SQL"),
        ("market.repair_taxonomy.cleanup_clear_profile_sector", "market:write:a80eba3f24a26198", "CLEANUP_CLEAR_STOCK_PROFILE_SECTOR_PG_SQL"),
        ("market.repair_taxonomy.cleanup_delete_legacy_theme_flow", "market:write:d72395f429231b19", "CLEANUP_DELETE_LEGACY_THEME_SECTOR_FLOW_PG_SQL"),
        ("market.repair_taxonomy.cleanup_delete_orphan_flow_stocks", "market:write:96fd3d61bcd5499c", "CLEANUP_DELETE_ORPHAN_SECTOR_FLOW_STOCKS_PG_SQL"),
        ("market.repair_taxonomy.post_cutover_audit", "market:read:ed54815e99fcd075", "POST_CUTOVER_AUDIT_PG_SQL"),
        ("market.repair_taxonomy.main_dedupe_finlab_industry", "market:write:86bc6c987e38632a", "MAIN_DEDUPE_FINLAB_INDUSTRY_PG_SQL"),
    ]
    for stmt_id, inv_key, pg_sym in repair_map:
        add_static(stmt_id, inv_key, f, py_c, pg_sym)

    # 5. tools/materialize_external_evidence_once.py (12 inventory stmts -> 13 catalog pairs)
    f = "tools/materialize_external_evidence_once.py"
    py_c, py_b = extract_py_pg_symbols(f, repo_root=repo_root)
    add_static("core.ext_evidence.resolve_run_dates", "core:read:907727b01d698f03", f, py_c, "RESOLVE_RUN_DATES_LATEST_PG_SQL")
    add_static("core.ext_evidence.main_recommendations", "core:read:421d985c50f8fa3e", f, py_c, "MAIN_RECOMMENDATIONS_BY_DATE_PG_SQL")
    add_static("market.ext_evidence.upsert_quality", "market:write:558c81dd0201d5ac", f, py_c, "UPSERT_QUALITY_PG_SQL")
    add_static("market.ext_evidence.receipt_quality_count", "market:read:f80a12e1846b90d2", f, py_c, "RECEIPT_SOURCE_QUALITY_COUNT_PG_SQL")
    add_static("market.ext_evidence.post_evidence_summary", "market:read:a42e736c5ba5e1fe", f, py_c, "POST_EXTERNAL_EVIDENCE_SUMMARY_PG_SQL")
    add_static("market.ext_evidence.post_quality_metrics", "market:read:be5aba8239ea390f", f, py_c, "POST_SOURCE_QUALITY_METRICS_PG_SQL")

    for stmt_id, inv_key, builder_name in (
        ("market.ext_evidence.tags_query", "market:read:79ac2287311bb6ac", "build_tags_query_pg_sql"),
        ("market.ext_evidence.finlab_taxonomy_tags_query", "market:read:eb85ee91e4a032c4", "build_finlab_taxonomy_tags_query_pg_sql"),
    ):
        dom, direction, d1_tmpl = d1_by_file[f][inv_key]
        entries.append(
            Batch1SqlPair(
                statement_id=stmt_id,
                inventory_key=inv_key,
                domain=dom,
                file=f,
                pg_symbol=f"{builder_name}(2)",
                direction=direction,
                d1_sql=d1_tmpl.replace("{placeholders}", "?,?"),
                pg_sql=py_b[builder_name](2),
            )
        )

    ext_cols = (
        "source_id, source_kind, title, published_at, source_url, symbols_json, themes_json, "
        "allowed_use, decision_effect, source_quality_score, entity_linking_confidence, "
        "spam_filter_status, accepted, packet_checksum, raw_json"
    )
    dom, direction, d1_ext_tmpl = d1_by_file[f]["market:write:78bc931f769b7488"]
    ext_vals_2 = ", ".join(["(" + ", ".join(["?"] * 15) + ")"] * 2)
    entries.append(
        Batch1SqlPair(
            statement_id="market.ext_evidence.upsert_external",
            inventory_key="market:write:78bc931f769b7488",
            domain=dom,
            file=f,
            pg_symbol="build_upsert_external_pg_sql(2)",
            direction=direction,
            d1_sql=d1_ext_tmpl.replace("{EXPR}", ext_cols).replace("{values}", ext_vals_2),
            pg_sql=py_b["build_upsert_external_pg_sql"](2),
        )
    )

    dom, direction, d1_theme_tmpl = d1_by_file[f]["market:write:24363cc0238606d5"]
    theme_vals_2 = ", ".join(["(" + ", ".join(["?"] * 11) + ")"] * 2)
    entries.append(
        Batch1SqlPair(
            statement_id="market.ext_evidence.upsert_theme",
            inventory_key="market:write:24363cc0238606d5",
            domain=dom,
            file=f,
            pg_symbol="build_upsert_theme_pg_sql(2)",
            direction=direction,
            d1_sql=d1_theme_tmpl.replace("{values}", theme_vals_2),
            pg_sql=py_b["build_upsert_theme_pg_sql"](2),
        )
    )

    dom, direction, d1_feat_tmpl = d1_by_file[f]["market:write:eea361939bf41671"]
    feat_vals_2 = ", ".join(["(" + ", ".join(["?"] * 8) + ")"] * 2)
    entries.append(
        Batch1SqlPair(
            statement_id="market.ext_evidence.upsert_features",
            inventory_key="market:write:eea361939bf41671",
            domain=dom,
            file=f,
            pg_symbol="build_upsert_features_pg_sql(2)",
            direction=direction,
            d1_sql=d1_feat_tmpl.replace("{values}", feat_vals_2),
            pg_sql=py_b["build_upsert_features_pg_sql"](2),
        )
    )

    # Dynamic `{table}` helper in `count_generated_rows` (inventory key `market:read:146efa9e29a022bf`)
    dom, direction, count_gen_d1 = d1_by_file[f]["market:read:146efa9e29a022bf"]
    for tbl, stmt_id, bname in (
        ("theme_signals", "market.ext_evidence.count_generated_theme_signals", "build_count_generated_theme_signals_pg_sql"),
        ("stock_theme_features", "market.ext_evidence.count_generated_stock_theme_features", "build_count_generated_stock_theme_features_pg_sql"),
    ):
        entries.append(
            Batch1SqlPair(
                statement_id=stmt_id,
                inventory_key="market:read:146efa9e29a022bf",
                domain=dom,
                file=f,
                pg_symbol=f"{bname}(2)",
                direction=direction,
                d1_sql=count_gen_d1.replace("{table}", tbl).replace("{EXPR}", "?, ?"),
                pg_sql=py_b[bname](2),
            )
        )

    # 6. worker/src/lib/marketRiskMaterialization.ts (10 inventory stmts)
    f = "worker/src/lib/marketRiskMaterialization.ts"
    ts_c = _extract_ts_pg_constants(f, repo_root=repo_root)
    mrm_map = [
        ("core.market_risk_mat.stress_v2_upsert", "core:write:a78d06b708be90c1", "MARKET_RISK_STRESS_V2_UPSERT_PG_SQL"),
        ("core.market_risk_mat.risk_by_date", "core:read:7e13c5fd89b392d4", "MARKET_RISK_BY_DATE_PG_SQL"),
        ("core.market_risk_mat.quality_by_date", "core:read:d2b32f3e08db00d0", "MARKET_RISK_QUALITY_BY_DATE_PG_SQL"),
        ("core.market_risk_mat.risk_upsert", "core:write:7bf6c3a60eef1e1b", "MARKET_RISK_UPSERT_PG_SQL"),
        ("core.market_risk_mat.quality_upsert", "core:write:3f502e133069c823", "MARKET_RISK_QUALITY_UPSERT_PG_SQL"),
        ("market.market_risk_mat.update_breadth_bull_alignment", "market:write:1e3334dc8cb146fb", "MARKET_BREADTH_UPDATE_BULL_ALIGNMENT_PG_SQL"),
        ("core.market_risk_mat.quality_readback", "core:read:9fa3b895988d99db", "MARKET_RISK_QUALITY_READBACK_PG_SQL"),
        ("core.market_risk_mat.stress_v2_by_date", "core:read:6d9ae12fd3c1da19", "MARKET_RISK_STRESS_V2_BY_DATE_PG_SQL"),
        ("core.market_risk_mat.drift_check_rows", "core:read:55fd707b1e039bf0", "MARKET_RISK_DRIFT_CHECK_ROWS_PG_SQL"),
        ("core.market_risk_mat.qualified_rows", "core:read:b56b27f30797766e", "MARKET_RISK_QUALIFIED_ROWS_PG_SQL"),
        ("core.market_risk_mat.stress_v2_latest_date", "core:read:baf42e07f2aa0397", "MARKET_RISK_STRESS_V2_LATEST_DATE_PG_SQL"),
    ]
    for stmt_id, inv_key, pg_sym in mrm_map:
        add_static(stmt_id, inv_key, f, ts_c, pg_sym)

    # 7. ml-controller/services/hmm_market_inputs.py (6 inventory stmts)
    f = "ml-controller/services/hmm_market_inputs.py"
    py_c, _ = extract_py_pg_symbols(f, repo_root=repo_root)
    hmm_map = [
        ("core.hmm_inputs.latest_date", "core:read:960c86f09320c377", "LATEST_HMM_INPUT_DATE_PG_SQL"),
        ("market.hmm_inputs.index_prices", "market:read:27ff323c1b81d3e0", "LOAD_HMM_INDEX_PRICES_PG_SQL"),
        ("market.hmm_inputs.trading_sessions", "market:read:451e7b269f47b6fe", "LOAD_HMM_TRADING_SESSIONS_PG_SQL"),
        ("core.hmm_inputs.risk_history", "core:read:f11230dc0638011b", "LOAD_HMM_RISK_HISTORY_PG_SQL"),
        ("market.hmm_inputs.market_breadth", "market:read:4841b33566f9ae20", "LOAD_HMM_MARKET_BREADTH_PG_SQL"),
        ("market.hmm_inputs.us_market_signals", "market:read:4feaf2e0d70b0f9e", "LOAD_HMM_US_MARKET_SIGNALS_PG_SQL"),
    ]
    for stmt_id, inv_key, pg_sym in hmm_map:
        add_static(stmt_id, inv_key, f, py_c, pg_sym)

    # 8. worker/src/lib/finlabTaxonomy.ts (6 inventory stmts)
    f = "worker/src/lib/finlabTaxonomy.ts"
    ts_c = _extract_ts_pg_constants(f, repo_root=repo_root)
    ft_map = [
        ("market.finlab_taxonomy.audit_canonical", "market:read:fe9a175abfd7d828", "AUDIT_FINLAB_TAXONOMY_CANONICAL_PG_SQL"),
        ("market.finlab_taxonomy.audit_legacy_tags", "market:read:2e8a01ff9cde759b", "AUDIT_FINLAB_TAXONOMY_LEGACY_TAGS_PG_SQL"),
        ("market.finlab_taxonomy.audit_unexpected", "market:read:fb1612687802d865", "AUDIT_FINLAB_TAXONOMY_UNEXPECTED_PG_SQL"),
        ("market.finlab_taxonomy.load_primary_industries", "market:read:8a3c46ec1cddd3b5", "LOAD_PRIMARY_FINLAB_INDUSTRIES_PG_SQL"),
        ("core.finlab_taxonomy.sync_stocks_list", "core:read:ede99012ec553a6c", "SYNC_CORE_STOCKS_SECTORS_PG_SQL"),
        ("core.finlab_taxonomy.sync_stocks_update", "core:write:66c632a512b8484b", "SYNC_CORE_STOCKS_UPDATE_SECTOR_PG_SQL"),
    ]
    for stmt_id, inv_key, pg_sym in ft_map:
        add_static(stmt_id, inv_key, f, ts_c, pg_sym)

    # 9. worker/src/lib/fundamentalData.ts (6 inventory stmts -> 8 branches covering asOf and non-asOf)
    f = "worker/src/lib/fundamentalData.ts"
    ts_c = _extract_ts_pg_constants(f, repo_root=repo_root)
    dom, direction, base_canon = d1_by_file[f]["market:read:b5c9c6379279a4e8"]
    d1_canon_as_of, d1_canon_default = _extract_ts_fundamental_d1_branches(
        f, "buildCanonicalQuery", base_canon, repo_root=repo_root
    )
    entries.append(
        Batch1SqlPair(
            statement_id="market.fundamental.canonical_features_as_of",
            inventory_key="market:read:b5c9c6379279a4e8",
            domain=dom,
            file=f,
            pg_symbol="FUNDAMENTAL_CANONICAL_FEATURES_AS_OF_PG_SQL",
            direction=direction,
            d1_sql=d1_canon_as_of,
            pg_sql=ts_c["FUNDAMENTAL_CANONICAL_FEATURES_AS_OF_PG_SQL"],
        )
    )
    entries.append(
        Batch1SqlPair(
            statement_id="market.fundamental.canonical_features_latest",
            inventory_key="market:read:b5c9c6379279a4e8",
            domain=dom,
            file=f,
            pg_symbol="FUNDAMENTAL_CANONICAL_FEATURES_PG_SQL",
            direction=direction,
            d1_sql=d1_canon_default,
            pg_sql=ts_c["FUNDAMENTAL_CANONICAL_FEATURES_PG_SQL"],
        )
    )
    add_static("core.fundamental.load_stock_symbol", "core:read:04dd0cfb5792bd13", f, ts_c, "FUNDAMENTAL_LOAD_STOCK_SYMBOL_PG_SQL")

    dom, direction, base_rev = d1_by_file[f]["market:read:a17d51e5e080b691"]
    d1_rev_as_of, d1_rev_default = _extract_ts_fundamental_d1_branches(
        f, "buildCanonicalRevenueQuery", base_rev, repo_root=repo_root
    )
    entries.append(
        Batch1SqlPair(
            statement_id="market.fundamental.canonical_revenue_as_of",
            inventory_key="market:read:a17d51e5e080b691",
            domain=dom,
            file=f,
            pg_symbol="FUNDAMENTAL_CANONICAL_REVENUE_AS_OF_PG_SQL",
            direction=direction,
            d1_sql=d1_rev_as_of,
            pg_sql=ts_c["FUNDAMENTAL_CANONICAL_REVENUE_AS_OF_PG_SQL"],
        )
    )
    entries.append(
        Batch1SqlPair(
            statement_id="market.fundamental.canonical_revenue_latest",
            inventory_key="market:read:a17d51e5e080b691",
            domain=dom,
            file=f,
            pg_symbol="FUNDAMENTAL_CANONICAL_REVENUE_PG_SQL",
            direction=direction,
            d1_sql=d1_rev_default,
            pg_sql=ts_c["FUNDAMENTAL_CANONICAL_REVENUE_PG_SQL"],
        )
    )
    add_static("market.fundamental.financials_rows", "market:read:e15378e2122108ee", f, ts_c, "FUNDAMENTAL_FINANCIALS_ROWS_PG_SQL")
    add_static("market.fundamental.eps_trend", "market:read:7c64b464f595d19c", f, ts_c, "FUNDAMENTAL_EPS_TREND_PG_SQL")
    add_static("market.fundamental.stock_profile_summary", "market:read:f95456278f539249", f, ts_c, "FUNDAMENTAL_STOCK_PROFILE_SUMMARY_PG_SQL")

    # 10. tools/canonical_adj_repair.py (5 inventory stmts)
    f = "tools/canonical_adj_repair.py"
    py_c, py_b = extract_py_pg_symbols(f, repo_root=repo_root)
    add_static("market.adj_repair.update_canonical", "market:write:468a330857f60047", f, py_c, "REPAIR_UPDATE_CANONICAL_MARKET_DAILY_PG_SQL")
    add_static("market.adj_repair.update_legacy_prices", "market:write:0bf8f9e4fec2e289", f, py_c, "REPAIR_UPDATE_LEGACY_STOCK_PRICES_PG_SQL")
    add_static("market.adj_repair.load_canonical", "market:read:722bb29e3c9f36b2", f, py_c, "REPAIR_LOAD_CANONICAL_MARKET_DAILY_PG_SQL")
    add_static("market.adj_repair.load_legacy_prices", "market:read:01534ece79d10296", f, py_c, "REPAIR_LOAD_LEGACY_STOCK_PRICES_PG_SQL")
    dom, direction, d1_tmpl = d1_by_file[f]["core:read:f07768b8989f2e73"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.adj_repair.load_stocks",
            inventory_key="core:read:f07768b8989f2e73",
            domain=dom,
            file=f,
            pg_symbol="build_repair_load_stocks_pg_sql(2)",
            direction=direction,
            d1_sql=d1_tmpl.replace("{EXPR}", "?,?"),
            pg_sql=py_b["build_repair_load_stocks_pg_sql"](2),
        )
    )

    # 11. ml-controller/services/domain_stock_read_models.py (4 inventory stmts -> 6 branches)
    f = "ml-controller/services/domain_stock_read_models.py"
    py_c, py_b = extract_py_pg_symbols(f, repo_root=repo_root)
    dom, direction, d1_ident = d1_by_file[f]["core:read:ac49c679249b29f0"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.stock_read_models.identities_all",
            inventory_key="core:read:ac49c679249b29f0",
            domain=dom,
            file=f,
            pg_symbol="LOAD_CORE_STOCK_IDENTITIES_ALL_PG_SQL",
            direction=direction,
            d1_sql=d1_ident.replace("{where}", "").strip(),
            pg_sql=py_c["LOAD_CORE_STOCK_IDENTITIES_ALL_PG_SQL"],
        )
    )
    entries.append(
        Batch1SqlPair(
            statement_id="core.stock_read_models.identities_tradable",
            inventory_key="core:read:ac49c679249b29f0",
            domain=dom,
            file=f,
            pg_symbol="LOAD_CORE_STOCK_IDENTITIES_TRADABLE_PG_SQL",
            direction=direction,
            d1_sql=d1_ident.replace("{where}", "WHERE delisted_date IS NULL"),
            pg_sql=py_c["LOAD_CORE_STOCK_IDENTITIES_TRADABLE_PG_SQL"],
        )
    )
    dom, direction, d1_prices = d1_by_file[f]["market:read:f67cd1756fc3344e"]
    entries.append(
        Batch1SqlPair(
            statement_id="market.stock_read_models.price_rows_with_identity",
            inventory_key="market:read:f67cd1756fc3344e",
            domain=dom,
            file=f,
            pg_symbol="build_market_price_rows_pg_sql(('date', 'close', 'volume'))",
            direction=direction,
            d1_sql=d1_prices.replace("{EXPR}", "date, close, volume"),
            pg_sql=py_b["build_market_price_rows_pg_sql"](("date", "close", "volume")),
        )
    )
    add_static("market.stock_read_models.top_active_counts", "market:read:9db9f62ad0a14a2e", f, py_c, "LOAD_TOP_ACTIVE_STOCK_COUNTS_PG_SQL")
    dom, direction, d1_by_id = d1_by_file[f]["market:read:f9623fb7a61112bf"]
    entries.append(
        Batch1SqlPair(
            statement_id="market.stock_read_models.prices_by_stock_id",
            inventory_key="market:read:f9623fb7a61112bf",
            domain=dom,
            file=f,
            pg_symbol="LOAD_STOCK_PRICES_BY_STOCK_ID_PG_SQL",
            direction=direction,
            d1_sql=d1_by_id.replace("{EXPR}", ""),
            pg_sql=py_c["LOAD_STOCK_PRICES_BY_STOCK_ID_PG_SQL"],
        )
    )
    entries.append(
        Batch1SqlPair(
            statement_id="market.stock_read_models.prices_by_stock_id_limited",
            inventory_key="market:read:f9623fb7a61112bf",
            domain=dom,
            file=f,
            pg_symbol="LOAD_STOCK_PRICES_BY_STOCK_ID_LIMITED_PG_SQL",
            direction=direction,
            d1_sql=d1_by_id.replace("{EXPR}", " LIMIT ?"),
            pg_sql=py_c["LOAD_STOCK_PRICES_BY_STOCK_ID_LIMITED_PG_SQL"],
        )
    )

    # 12. worker/src/lib/screenerSeedPersistence.ts (2 verified core reads + 2 design_change_required system_meta reads)
    f = "worker/src/lib/screenerSeedPersistence.ts"
    dom, direction, d1_stocks = d1_by_file[f]["core:read:3e2a234690ce6939"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.screener_before.stocks",
            inventory_key="core:read:3e2a234690ce6939",
            domain=dom,
            file=f,
            pg_symbol="buildScreenerCoreBeforeStocksPgSql(2)",
            direction=direction,
            d1_sql=d1_stocks.replace("${placeholders}", "?,?"),
            pg_sql=_eval_ts_placeholders_builder(f, "buildScreenerCoreBeforeStocksPgSql", 2, repo_root=repo_root),
        )
    )
    dom, direction, d1_daily = d1_by_file[f]["core:read:2256b9b34fc11d5a"]
    entries.append(
        Batch1SqlPair(
            statement_id="core.screener_before.daily_recommendations",
            inventory_key="core:read:2256b9b34fc11d5a",
            domain=dom,
            file=f,
            pg_symbol="buildScreenerCoreBeforeDailyRecsPgSql(2)",
            direction=direction,
            d1_sql=d1_daily.replace("${placeholders}", "?,?"),
            pg_sql=_eval_ts_placeholders_builder(f, "buildScreenerCoreBeforeDailyRecsPgSql", 2, repo_root=repo_root),
        )
    )

    catalog: dict[str, Batch1SqlPair] = {}
    for item in entries:
        if item.statement_id in catalog:
            raise ValueError(f"Duplicate Batch 1 statement_id: {item.statement_id}")
        catalog[item.statement_id] = item
    return catalog


if __name__ == "__main__":
    cat = load_all_batch1_sql_pairs(REPO_ROOT)
    inv_keys = {v.inventory_key for v in cat.values()}
    print(
        f"Loaded {len(cat)} verified Batch 1 SQL pairs covering {len(inv_keys)} inventory statement_keys "
        f"(+{len(DESIGN_CHANGE_REQUIRED_STATEMENTS)} design_change_required = "
        f"{len(inv_keys) + len(DESIGN_CHANGE_REQUIRED_STATEMENTS)} total) across {len(BATCH1_FILES)} files."
    )
