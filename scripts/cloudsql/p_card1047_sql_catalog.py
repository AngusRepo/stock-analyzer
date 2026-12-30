#!/usr/bin/env python3
"""Card #1047 (cloudsql-migration): Single-source, stdlib-only catalog for the 4
SQLite system-table statements on the 6 cutover domains (zero hand-copied SQL):
  1. `worker/src/lib/pendingBuyStore.ts:250` (`paper`):
     `PRAGMA table_info(pending_buy_items)` -> `PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL`
  2. `worker/src/lib/screenerSeedPersistence.ts:26` (`core`):
     `SELECT sql FROM sqlite_master WHERE type='table' AND name='daily_recommendations'` -> `SCREENER_CORE_BEFORE_SCHEMA_PG_SQL`
  3. `worker/src/lib/screenerSeedPersistence.ts:28` (`core`):
     `SELECT seq FROM sqlite_sequence WHERE name='daily_recommendations'` -> `SCREENER_CORE_BEFORE_SEQUENCE_PG_SQL`
  4. `ml-controller/services/retention_archive.py:272` (`market`, `core`, `ops`, `paper`, `execution`, `research`):
     `SELECT sql FROM sqlite_master WHERE type='table' AND name=?` -> `build_retention_legacy_schema_pg_sql(domain)`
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

RETENTION_LEGACY_DOMAINS: tuple[str, ...] = (
    "market",
    "core",
    "ops",
    "paper",
    "execution",
    "research",
)


@dataclass(frozen=True)
class Card1047SqlPair:
    statement_id: str
    inventory_key: str
    batch: str
    domain: str
    domains: tuple[str, ...]
    file: str
    pg_symbol: str
    direction: str
    d1_sql: str
    pg_sql: str


def _extract_ts_string_arg(rel_path: str, needle: str, *, repo_root: Path = REPO_ROOT) -> str:
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    hits = [
        m.group(2)
        for m in re.finditer(r"""(['"`])([^\n]*?)\1""", txt)
        if needle in m.group(2)
    ]
    uniq = list(dict.fromkeys(hits))
    if len(uniq) != 1:
        raise ValueError(f"{rel_path}: expected 1 literal matching {needle!r}, got {len(uniq)}")
    return uniq[0]


def _extract_pending_buy_has_debate_pg_sql(rel_path: str, repo_root: Path = REPO_ROOT) -> str:
    txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(
        r"export\s+const\s+PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL\s*=\s*\(\{\s*pgSql:\s*\"([^\"]+)\"",
        txt,
        re.MULTILINE,
    )
    if not m:
        raise ValueError(f"{rel_path}: PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL not found")
    return m.group(1)


def _load_retention_archive_symbols(rel_path: str, repo_root: Path = REPO_ROOT) -> tuple[str, Any]:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    d1_hits: list[str] = []
    ns: dict[str, Any] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id == "_RETENTION_LEGACY_PG_DOMAINS":
                exec(compile(ast.Module(body=[node], type_ignores=[]), rel_path, "exec"), ns)  # noqa: S102
        elif isinstance(node, ast.FunctionDef) and node.name == "build_retention_legacy_schema_pg_sql":
            exec(compile(ast.Module(body=[node], type_ignores=[]), rel_path, "exec"), ns)  # noqa: S102
        elif isinstance(node, ast.FunctionDef) and node.name == "create_history_projection_table":
            for sub in ast.walk(node):
                if isinstance(sub, ast.Constant) and isinstance(sub.value, str) and "sqlite_master" in sub.value:
                    d1_hits.append(sub.value)
    uniq = list(dict.fromkeys(d1_hits))
    if len(uniq) != 1:
        raise ValueError(f"{rel_path}: expected 1 sqlite_master query in create_history_projection_table, got {len(uniq)}")
    return uniq[0], ns["build_retention_legacy_schema_pg_sql"]


def load_card1047_sql_pairs(repo_root: Path = REPO_ROOT) -> list[Card1047SqlPair]:
    pairs: list[Card1047SqlPair] = []

    # 1. pendingBuyStore.ts:250 (paper)
    pb_rel = "worker/src/lib/pendingBuyStore.ts"
    pairs.append(
        Card1047SqlPair(
            statement_id="card1047.pending_buy_store.has_debate_turns_column",
            inventory_key="system_meta:read:df86b57f416be9c1",
            batch="card_1047",
            domain="paper",
            domains=("paper",),
            file=pb_rel,
            pg_symbol="PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL",
            direction="read",
            d1_sql=_extract_ts_string_arg(pb_rel, "PRAGMA table_info(pending_buy_items)", repo_root=repo_root),
            pg_sql=_extract_pending_buy_has_debate_pg_sql(pb_rel, repo_root=repo_root),
        )
    )

    # 2 & 3. screenerSeedPersistence.ts:26, 28 (core)
    ssp_rel = "worker/src/lib/screenerSeedPersistence.ts"
    ssp_consts = extract_ts_constants(ssp_rel, repo_root=repo_root)
    pairs.append(
        Card1047SqlPair(
            statement_id="card1047.screener_seed_persistence.daily_recs_schema",
            inventory_key="system_meta:read:afeeaf876fb8b6f8",
            batch="card_1047",
            domain="core",
            domains=("core",),
            file=ssp_rel,
            pg_symbol="SCREENER_CORE_BEFORE_SCHEMA_PG_SQL",
            direction="read",
            d1_sql=_extract_ts_string_arg(ssp_rel, "SELECT sql FROM sqlite_master WHERE type='table' AND name='daily_recommendations'", repo_root=repo_root),
            pg_sql=ssp_consts["SCREENER_CORE_BEFORE_SCHEMA_PG_SQL"],
        )
    )
    pairs.append(
        Card1047SqlPair(
            statement_id="card1047.screener_seed_persistence.daily_recs_sequence",
            inventory_key="system_meta:read:c09f27bbd268167c",
            batch="card_1047",
            domain="core",
            domains=("core",),
            file=ssp_rel,
            pg_symbol="SCREENER_CORE_BEFORE_SEQUENCE_PG_SQL",
            direction="read",
            d1_sql=_extract_ts_string_arg(ssp_rel, "SELECT seq FROM sqlite_sequence WHERE name='daily_recommendations'", repo_root=repo_root),
            pg_sql=ssp_consts["SCREENER_CORE_BEFORE_SEQUENCE_PG_SQL"],
        )
    )

    # 4. retention_archive.py:272 (all 6 cutover domains)
    ra_rel = "ml-controller/services/retention_archive.py"
    ra_d1, ra_builder = _load_retention_archive_symbols(ra_rel, repo_root=repo_root)
    for dom in RETENTION_LEGACY_DOMAINS:
        pairs.append(
            Card1047SqlPair(
                statement_id=f"card1047.retention_archive.legacy_table_schema_{dom}",
                inventory_key="system_meta:read:ca5bbb8949e761b1",
                batch="card_1047",
                domain=dom,
                domains=(dom,),
                file=ra_rel,
                pg_symbol=f"build_retention_legacy_schema_pg_sql({dom!r})",
                direction="read",
                d1_sql=ra_d1,
                pg_sql=ra_builder(dom),
            )
        )

    return pairs
