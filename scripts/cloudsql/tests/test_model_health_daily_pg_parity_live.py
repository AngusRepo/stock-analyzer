#!/usr/bin/env python3
"""Card #219 (OBS-IC) T5: Live SQLite vs PostgreSQL 16 parity test for model_health_daily upsert.

Extracts the exact `_MODEL_HEALTH_DAILY_UPSERT_SQL` statement and `RowImageSpec` from
`ml-controller/routers/model_pool.py` via AST (zero drift, no FastAPI import required) and
executes it against BOTH SQLite and live PostgreSQL 16 via `pg_mirror.hook` + `pg_mirror.apply`
across:
  1. Initial multi-row insert (3 rows -> D1=3, PG=3)
  2. Exact idempotent rerun (0 rows changed on BOTH D1 & PG)
  3. Mixed batch: update existing row id=1 + unchanged row id=2 + insert new row id=4 (D1=2, PG=2)
Asserts exact row count, primary key `id`, `date`, `model_name`, `ic_mean`, `drift_detected`,
and `created_at` parity on every step.
"""
from __future__ import annotations

import ast
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
LEARNING_SCHEMA_PATH = REPO_ROOT / "worker" / "domain-schemas" / "learning.sql"
MODEL_POOL_PATH = ML_CONTROLLER_DIR / "routers" / "model_pool.py"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_ddl  # noqa: E402
import p1_learning_b3_sql_catalog  # noqa: E402
import p1_learning_model_ops_sql_catalog  # noqa: E402
import schema_logical  # noqa: E402
from pg_mirror import apply as pg_apply  # noqa: E402
from pg_mirror import hook as pg_hook  # noqa: E402
from services.row_image_sql import RowImageSql, mark_row_image_sql  # noqa: E402


def _load_model_health_daily_upsert_from_source() -> RowImageSql:
    """Parse `_MODEL_HEALTH_DAILY_UPSERT_SQL = mark_row_image_sql(...)` directly from model_pool.py."""
    tree = ast.parse(MODEL_POOL_PATH.read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if "_MODEL_HEALTH_DAILY_UPSERT_SQL" in targets:
                call = node.value
                assert isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                assert call.func.id == "mark_row_image_sql"
                sql_arg = ast.literal_eval(call.args[0])
                kwargs = {kw.arg: ast.literal_eval(kw.value) for kw in call.keywords if kw.arg}
                return mark_row_image_sql(sql_arg, **kwargs)
    raise AssertionError("_MODEL_HEALTH_DAILY_UPSERT_SQL not found in ml-controller/routers/model_pool.py")


_SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS model_health_daily (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  date            TEXT NOT NULL,
  model_name      TEXT NOT NULL,
  accuracy_30d    REAL,
  accuracy_90d    REAL,
  profit_factor   REAL,
  expectancy      REAL,
  lifecycle_status TEXT,
  lifecycle_weight REAL,
  ic_mean         REAL,
  drift_detected  INTEGER DEFAULT 0,
  created_at      TEXT DEFAULT (datetime('now')),
  UNIQUE(date, model_name)
);
CREATE INDEX IF NOT EXISTS idx_model_health_date ON model_health_daily(date DESC);
"""


@pytest.mark.live_pg
def test_model_health_daily_upsert_live_pg16_parity() -> None:
    import psycopg

    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    assert dsn, "CLOUDSQL_TEST_PG_DSN must be set for @pytest.mark.live_pg"
    assert "localhost" in dsn or "127.0.0.1" in dsn, "Refuse non-localhost test PG DSN"
    assert "test" in dsn.lower(), "Refuse non-test PG database name"

    marked_sql = _load_model_health_daily_upsert_from_source()
    spec = marked_sql.row_image_spec
    ret_sql = pg_hook.build_returning_sql(str(marked_sql), spec)

    d1_conn = sqlite3.connect(":memory:")
    d1_conn.row_factory = sqlite3.Row
    d1_conn.executescript(_SQLITE_DDL)

    pg_conn = psycopg.connect(dsn)
    pg_conn.autocommit = True
    try:
        logical = schema_logical.extract_logical_from_repo("learning", rev="HEAD", repo_root=REPO_ROOT)
        excl = build_pg_ddl.load_exclusions()
        bundle = build_pg_ddl.build_domain_ddl_bundle(logical, exclusions=excl)
        mirror_sql = (CLOUDSQL_DIR / "pg_mirror_schema.sql").read_text(encoding="utf-8")
        with pg_conn.cursor() as cur:
            cur.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
            cur.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
            for fname in (
                "00_schema_compat.sql",
                "10_tables.sql",
                "20_indexes.sql",
                "30_foreign_keys.sql",
            ):
                cur.execute(bundle[fname])
            cur.execute(mirror_sql)
        pg_conn.autocommit = False

        def run_batch(flush_id: str, items: list[tuple[str, str, float]]) -> tuple[int, int]:
            entries: list[dict[str, Any]] = []
            d1_total = 0
            seq = 1
            for iso_date, mname, ic_val in items:
                cur = d1_conn.execute(ret_sql, [iso_date, mname, ic_val])
                captured = [dict(r) for r in cur.fetchall()]
                d1_total += len(captured)
                chunk_entries, oversized = pg_hook._split_row_image_entries(
                    spec=spec, rows=captured, seq_start=seq, group=flush_id
                )
                assert not oversized
                entries.extend(chunk_entries)
                seq += len(chunk_entries)
            d1_conn.commit()
            res = pg_apply.apply_flush(
                {"flush_id": flush_id, "source": "test:card219", "entries": entries},
                conn_factory=lambda: psycopg.connect(dsn, autocommit=False),
                write_outbox_on_failure=False,
            )
            assert res.status == "applied", f"PG apply_flush failed: {res}"
            assert res.mismatch_count == 0 and res.unsupported_count == 0
            return d1_total, res.pg_changes

        def assert_exact_parity() -> list[tuple]:
            d1_rows = [
                (r["id"], r["date"], r["model_name"], r["ic_mean"], r["drift_detected"], r["created_at"])
                for r in d1_conn.execute(
                    "SELECT id, date, model_name, ic_mean, drift_detected, created_at "
                    "FROM model_health_daily ORDER BY id"
                ).fetchall()
            ]
            with psycopg.connect(dsn) as check_conn, check_conn.cursor() as cur:
                cur.execute(
                    "SELECT id, date, model_name, ic_mean, drift_detected, created_at "
                    "FROM learning.model_health_daily ORDER BY id"
                )
                pg_rows = list(cur.fetchall())
            assert pg_rows == d1_rows
            return d1_rows

        # 1. Initial insert: 3 rows -> both D1 & PG write 3 rows
        d1_c, pg_c = run_batch("f1-init", [
            ("2026-12-22", "ExtraTrees", 0.05),
            ("2026-12-23", "ExtraTrees", 0.04),
            ("2026-12-23", "ALSTM", -0.02),
        ])
        assert (d1_c, pg_c) == (3, 3)
        assert len(assert_exact_parity()) == 3

        # 2. Exact rerun: 0 rows changed on BOTH D1 & PG
        d1_c, pg_c = run_batch("f2-noop", [
            ("2026-12-22", "ExtraTrees", 0.05),
            ("2026-12-23", "ExtraTrees", 0.04),
            ("2026-12-23", "ALSTM", -0.02),
        ])
        assert (d1_c, pg_c) == (0, 0)
        assert len(assert_exact_parity()) == 3

        # 3. Single-row update on row id=1 + 1 unchanged + 1 brand-new row id=4
        d1_c, pg_c = run_batch("f3-mixed", [
            ("2026-12-22", "ExtraTrees", 0.09),  # updates existing id=1
            ("2026-12-23", "ExtraTrees", 0.04),  # unchanged -> 0
            ("2026-12-24", "ALSTM", 0.07),       # inserts new id=4
        ])
        assert (d1_c, pg_c) == (2, 2)
        rows = assert_exact_parity()
        assert len(rows) == 4
        assert rows[0][0] == 1 and rows[0][3] == 0.09
        assert rows[3][0] > rows[2][0] and rows[3][1] == "2026-12-24" and rows[3][2] == "ALSTM" and rows[3][3] == 0.07

        # 4. PG twins (p1_learning_b3 / model_ops catalogs) match D1: insert, no-op, update, then the monitoring read
        upsert = p1_learning_b3_sql_catalog.load_all_b3_dual_sql(REPO_ROOT)["learning:write:3f326aab6167689b"]
        assert upsert.d1_sql.split() == str(marked_sql).split()
        (read,) = p1_learning_model_ops_sql_catalog.load_model_ops_dual_sql(REPO_ROOT).values()
        with psycopg.connect(dsn) as twin_conn, psycopg.RawCursor(twin_conn) as cur:
            # The mirror writes explicit ids, so the id sequence is moved past them first, as at cut-over.
            cur.execute("SELECT setval(pg_get_serial_sequence('learning.model_health_daily', 'id'), "
                        "(SELECT max(id) FROM learning.model_health_daily))")
            for params, changed in (
                (("2026-12-25", "ALSTM", 0.01), 1),
                (("2026-12-25", "ALSTM", 0.01), 0),
                (("2026-12-25", "ALSTM", -0.03), 1),
            ):
                assert d1_conn.execute(upsert.d1_sql, params).rowcount == changed
                cur.execute(upsert.pg_sql, params)
                assert cur.rowcount == changed
            d1_read = sorted(tuple(r) for r in d1_conn.execute(read.d1_sql, ("2026-12-23",)))
            cur.execute(read.pg_sql, ("2026-12-23",))
            assert sorted(cur.fetchall()) == d1_read
            assert len(d1_read) == 4 and ("2026-12-25", "ALSTM", -0.03) in d1_read
    finally:
        pg_conn.close()
