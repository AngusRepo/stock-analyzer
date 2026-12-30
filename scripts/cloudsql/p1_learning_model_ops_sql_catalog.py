#!/usr/bin/env python3
"""PG twin of the one statement PR #967 (card #219) adds to `worker/src/monitoring/modelOps.ts`.

The other modelOps.ts statements are still in batch `954-wait` (known-incomplete allowlist), so this catalog covers
only `ROLLING_IC_SQL`. Both SQL texts are read from the production file; nothing is copied here.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv  # noqa: E402
from p1_learning_b3_sql_catalog import B3DualSql, _extract_file_d1_inventory_map  # noqa: E402

MODEL_OPS_FILE = "worker/src/monitoring/modelOps.ts"


def _ts_string(source: str, name: str) -> str:
    found = re.findall(rf"^export const {name} = '([^'\\]+)'$", source, re.M)
    if len(found) != 1:
        raise RuntimeError(f"model_ops_constant_not_found:{name}:{len(found)}")
    return found[0]


def load_model_ops_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, B3DualSql]:
    source = (repo_root / MODEL_OPS_FILE).read_text(encoding="utf-8-sig")
    d1_sql, pg_sql = _ts_string(source, "ROLLING_IC_SQL"), _ts_string(source, "ROLLING_IC_PG_SQL")
    rows, _, _ = _extract_file_d1_inventory_map(MODEL_OPS_FILE, *inv.load_all_domain_tables(repo_root), repo_root)
    keys = [k for k, row in rows.items() if inv._normalize_sql_whitespace(row["raw_sql"]) == d1_sql]
    if len(keys) != 1:
        raise RuntimeError(f"model_ops_statement_key_not_unique:{keys}")
    return {keys[0]: B3DualSql(
        statement_key=keys[0], domain="learning", file=MODEL_OPS_FILE, function=rows[keys[0]]["function"],
        symbol="ROLLING_IC_PG_SQL", direction="read", d1_sql=d1_sql, pg_sql=pg_sql)}
