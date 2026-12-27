#!/usr/bin/env python3
"""Card #1008 (SPEC §3.1): offline gates. CI runs every `test_*.py` here except `*_live.py`."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(CLOUDSQL_DIR), str(REPO_ROOT / "ml-controller")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_sql_registry as reg  # noqa: E402
from services import pg_d1_adapter as adapter  # noqa: E402
from services.native_paper_bootstrap import (  # noqa: E402
    NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE,
    _NATIVE_BOOTSTRAP_PG_TABLE_SPECS,
    capture_native_bootstrap,
)
from services.oof_storage_archive import (  # noqa: E402
    MAX_BYTES,
    TABLES as OOF_TABLES,
    _OOF_STORAGE_PG_TABLE_COLUMNS,
)

AUDIT_JSON_PATH = CLOUDSQL_DIR / "card_1008_dynamic_in_audit.json"


class TestCard1008RegistryHolesOffline(unittest.TestCase):
    """Offline structural & audit gates for Card #1008 (run in all environments)."""

    def test_01_zero_adapter_unservable_and_zero_registry_errors(self) -> None:
        self.assertEqual(reg.RUNTIME_SAMPLED_STATEMENTS, {})
        res = reg.build_registry(REPO_ROOT)
        self.assertEqual(res.errors, [], f"Registry build errors: {res.errors}")
        self.assertEqual(res.unservable, [], f"Residual adapter_unservable entries: {res.unservable}")

    def test_02_optuna_has_zero_inline_date_sql_interpolation(self) -> None:
        src = (REPO_ROOT / "ml-controller/routers/optuna.py").read_text(encoding="utf-8")
        self.assertNotIn("trade_date >= '{start_date}'", src)
        self.assertNotIn("trade_date <= '{end_date}'", src)
        self.assertIn('where.append("trade_date >= ?")', src)
        self.assertIn('where.append("trade_date <= ?")', src)
        adapter.register_pg_sql_registry(None)
        registry = adapter.get_active_pg_sql_registry()
        base = (
            "SELECT symbol, trade_date, market, entry_ms, entry_price, stop_price, "
            "trade_pnl_r, max_favorable_pct, max_adverse_pct, detail_json "
            "FROM s12_replay_trade_outcomes WHERE sample_eligible = 1 AND trade_pnl_r IS NOT NULL "
        )
        suffix = " ORDER BY trade_date ASC, symbol ASC LIMIT 100000"
        variants = [
            ("AND trade_date >= date('now', '-180 days')", []),
            ("AND trade_date >= ? AND trade_date <= ?", ["2027-01-01", "2027-03-31"]),
            ("AND trade_date >= ?", ["2027-01-01"]),
            ("AND trade_date >= date('now', '-180 days') AND trade_date <= ?", ["2027-03-31"]),
        ]
        for clause, params in variants:
            resolved = registry.resolve("learning", base + clause + suffix, params)
            self.assertIn("learning.s12_replay_trade_outcomes", resolved.pg_sql)

    def test_03_oof_storage_archive_all_3_tables_resolve_in_registry(self) -> None:
        adapter.register_pg_sql_registry(None)
        registry = adapter.get_active_pg_sql_registry()
        self.assertEqual(
            set(OOF_TABLES.keys()),
            {"active8_oof_predictions", "allocator_ev_oof_snapshots", "l4_oof_predictions"},
        )
        # System introspection queries under learning
        r_ddl = registry.resolve(
            "learning",
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
            ["l4_oof_predictions"],
        )
        self.assertIn("pg_catalog.pg_class", r_ddl.pg_sql)
        r_cols = registry.resolve(
            "learning",
            "SELECT name FROM pragma_table_info(?)",
            ["l4_oof_predictions"],
        )
        self.assertIn("pg_catalog.pg_attribute", r_cols.pg_sql)

        for tbl, day in OOF_TABLES.items():
            cols = _OOF_STORAGE_PG_TABLE_COLUMNS[tbl]
            names = [f'"{c}"' for c in cols]
            cost = "+".join(
                f"(length(CAST(json_quote({name}) AS BLOB))+{len(name.encode()) + 4})"
                for name in names
            )
            chunk_sql = f"""WITH candidates AS MATERIALIZED (
      SELECT rowid row_key,({cost})+256 row_bytes FROM {tbl}
      WHERE cohort_id=? AND {day}<? AND rowid>? ORDER BY rowid LIMIT ?
    ), budgeted AS MATERIALIZED (
      SELECT *,SUM(row_bytes) OVER (ORDER BY row_key) total_bytes FROM candidates
    ) SELECT p.rowid __archive_rowid,p.* FROM {tbl} p JOIN budgeted b ON b.row_key=p.rowid
      WHERE b.total_bytes<=? ORDER BY p.rowid"""
            pending_sql = f"SELECT 1 pending FROM {tbl} WHERE cohort_id=? AND {day}<? AND rowid>? LIMIT 1"
            fresh_sql = (
                f"SELECT rowid __archive_rowid,* FROM {tbl} "
                f"WHERE rowid IN (SELECT value FROM json_each(?)) ORDER BY rowid"
            )
            self.assertIn(
                f"learning.{tbl}",
                registry.resolve("learning", chunk_sql, ["c", "2026-12-01", 0, 250, MAX_BYTES]).pg_sql,
            )
            self.assertIn(
                f"learning.{tbl}",
                registry.resolve("learning", pending_sql, ["c", "2026-12-01", 0]).pg_sql,
            )
            self.assertIn(
                f"learning.{tbl}",
                registry.resolve("learning", fresh_sql, ["[1]"]).pg_sql,
            )

    def test_04_native_paper_bootstrap_covers_100pct_of_paper_schema_and_3_system_queries(self) -> None:
        # Derive expected paper tables directly from worker/domain-schemas/paper.sql
        con = sqlite3.connect(":memory:")
        try:
            con.executescript((REPO_ROOT / "worker/domain-schemas/paper.sql").read_text(encoding="utf-8"))
            schema_paper_tables = {
                row[0]
                for row in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
                if not row[0].startswith("l4_")
            }
        finally:
            con.close()

        spec_paper_tables = {tbl for dom, tbl, *_ in _NATIVE_BOOTSTRAP_PG_TABLE_SPECS if dom == "paper"}
        spec_core_tables = {tbl for dom, tbl, *_ in _NATIVE_BOOTSTRAP_PG_TABLE_SPECS if dom == "core"}
        self.assertEqual(spec_paper_tables, schema_paper_tables)
        self.assertEqual(spec_core_tables, {"stocks", "daily_recommendations"})

        # Each row of the table list must match what the caller derives from the schema (a wrong or stale value is
        # `pg_sql_missing` at run time, or a column that silently disappears from the copy).
        for dom, tbl, where_col, pk_cols, is_int_key, explicit_cols in _NATIVE_BOOTSTRAP_PG_TABLE_SPECS:
            con = sqlite3.connect(":memory:")
            try:
                con.executescript((REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_text(encoding="utf-8"))
                cols = con.execute("SELECT name, type, pk FROM pragma_table_info(?)", [tbl]).fetchall()
            finally:
                con.close()
            names = [c[0] for c in cols]
            pk = [c for c in sorted(cols, key=lambda c: c[2]) if c[2]]
            self.assertEqual(pk_cols, tuple(c[0] for c in pk), tbl)
            self.assertEqual(is_int_key, len(pk) == 1 and pk[0][1].upper() == "INTEGER", tbl)
            self.assertEqual(explicit_cols if explicit_cols is not None else tuple(names), tuple(names), tbl)
            want = (
                "id" if tbl == "paper_accounts" else "account_id" if "account_id" in names
                else "date" if tbl == "daily_recommendations" else None
            )
            self.assertEqual(where_col, want, tbl)

        adapter.register_pg_sql_registry(None)
        registry = adapter.get_active_pg_sql_registry()

        # All 7 domains for list_tables & list_auxiliary (0 params)
        for dom in ("core", "execution", "learning", "market", "ops", "paper", "research"):
            r_lt = registry.resolve(
                dom,
                "SELECT name,sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL ORDER BY name",
                [],
            )
            self.assertIn(f"n.nspname = '{dom}'", r_lt.pg_sql)
            r_la = registry.resolve(
                dom,
                "SELECT name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger') AND sql IS NOT NULL ORDER BY name",
                [],
            )
            self.assertIn(f"n.nspname = '{dom}'", r_la.pg_sql)

        # paper & core for pragma_table_info(?) (1 param)
        for dom in ("paper", "core"):
            r_ti = registry.resolve(
                dom,
                'SELECT cid, name, type, "notnull", dflt_value, pk FROM pragma_table_info(?)',
                ["paper_orders" if dom == "paper" else "stocks"],
            )
            self.assertIn(f"n.nspname = '{dom}'", r_ti.pg_sql)
            self.assertIn("a.attname <> 'legacy_rowid'", r_ti.pg_sql)

        # All 38 tables paging queries
        paging_count = 0
        for dom, tbl, where_col, pk_cols, is_int_key, _explicit_cols in _NATIVE_BOOTSTRAP_PG_TABLE_SPECS:
            where_sql = f" WHERE {where_col}=?" if where_col else ""
            w_args: list[Any] = ["2026-12-01"] if where_col == "date" else ([1] if where_col else [])
            if is_int_key:
                key = pk_cols[0]
                after_sql = f"{' AND ' if where_sql else ' WHERE '}{key}>?"
                r1 = registry.resolve(
                    dom, f"SELECT * FROM {tbl} NOT INDEXED{where_sql} ORDER BY {key} LIMIT ?", [*w_args, 1000]
                )
                r2 = registry.resolve(
                    dom,
                    f"SELECT * FROM {tbl} NOT INDEXED{where_sql}{after_sql} ORDER BY {key} LIMIT ?",
                    [*w_args, 0, 1000],
                )
                self.assertIn(f"{dom}.{tbl}", r1.pg_sql)
                self.assertIn(f"{dom}.{tbl}", r2.pg_sql)
                paging_count += 2
            else:
                r3 = registry.resolve(
                    dom,
                    f"SELECT * FROM {tbl}{where_sql} ORDER BY {','.join(pk_cols)} LIMIT ? OFFSET ?",
                    [*w_args, 1000, 0],
                )
                self.assertIn(f"{dom}.{tbl}", r3.pg_sql)
                paging_count += 1
        self.assertEqual(paging_count, 58)

    def test_05_dynamic_in_audit_report_complete_and_verified(self) -> None:
        audit = json.loads(AUDIT_JSON_PATH.read_text(encoding="utf-8"))
        summary = audit["summary"]
        self.assertEqual(summary["four_batch_templates_audited"], 61)
        self.assertEqual(summary["p0_pilot_templates_audited"], 6)
        self.assertEqual(summary["total_templates_audited"], 67)
        self.assertEqual(summary["unguarded_count"], 0)
        self.assertEqual(summary["guarded_count"], 67)

        # Every template in the current branch's generated registry must be accounted for in audit
        reg_doc = json.loads(adapter._DEFAULT_GENERATED_REGISTRY_PATH.read_text(encoding="utf-8"))
        audited_sids = {sid for t in audit["templates"] for sid in t["statement_ids"]}
        for tpl in reg_doc["templates"]:
            for sid in tpl["statement_ids"]:
                self.assertIn(sid, audited_sids, f"Template {sid} missing from Card #1008 audit JSON")

        # The audit is written by hand: the guard line it quotes must still be in the caller
        # (as often as before). If this fails, look at the
        # caller again (is an empty list still stopped before the SQL?) and update the entry.
        for entry in audit["templates"]:
            cpath = REPO_ROOT / entry["caller_file"]
            if cpath.is_file():
                lines = [line.strip() for line in cpath.read_text(encoding="utf-8-sig").splitlines()]
                self.assertGreaterEqual(
                    lines.count(entry["caller_anchor"]), entry["caller_anchor_count"],
                    f"#{entry['index']} {entry['caller_file']}",
                )

    def test_06_native_bootstrap_records_schema_sha256_and_rejects_pg_drift(self) -> None:
        """SA decision #1: record used domain-schema sha256 in receipt and reject table/column drift in both directions."""
        domains = ("core", "market", "paper")
        dbs: dict[str, sqlite3.Connection] = {}
        ownership: dict[str, str] = {}
        try:
            for dom in domains:
                con = sqlite3.connect(":memory:")
                con.row_factory = sqlite3.Row
                con.executescript((REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_text(encoding="utf-8"))
                dbs[dom] = con
                for (name,) in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall():
                    ownership.setdefault(name, dom)
            dbs["paper"].execute("INSERT INTO paper_accounts(id,cash,initial_cash) VALUES(1,100000,100000)")
            dbs["core"].execute("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','TSMC','TWSE')")
            dbs["core"].execute(
                "INSERT INTO daily_recommendations(date,stock_id,symbol,name,rank,score,reason) "
                "VALUES('2026-12-25',1,'2330','TSMC',1,50,'seed')"
            )

            def make_query(dom: str, *, as_pg: bool, extra_row_col: str | None = None, drop_row_col: str | None = None):
                def _q(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                    rows = [dict(r) for r in dbs[dom].execute(sql, params)]
                    if as_pg and "FROM sqlite_master WHERE type='table'" in sql:
                        return [{"name": r["name"], "sql": NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE} for r in rows]
                    if as_pg and "FROM sqlite_master WHERE type IN ('index','trigger')" in sql:
                        return []
                    if extra_row_col and sql.startswith("SELECT * FROM paper_accounts"):
                        return [{**r, extra_row_col: 1} for r in rows]
                    if drop_row_col and sql.startswith("SELECT * FROM paper_accounts"):
                        return [{k: v for k, v in r.items() if k != drop_row_col} for r in rows]
                    return rows
                return _q

            d1_state = capture_native_bootstrap(
                domain_queries={d: make_query(d, as_pg=False) for d in domains},
                ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
            )
            pg_state = capture_native_bootstrap(
                domain_queries={d: make_query(d, as_pg=True) for d in domains},
                ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
            )
            expected_shas = {
                d: hashlib.sha256((REPO_ROOT / f"worker/domain-schemas/{d}.sql").read_bytes()).hexdigest()
                for d in domains
            }
            self.assertEqual(d1_state["domain_schema_checksums"], {})
            self.assertEqual(pg_state["domain_schema_checksums"], expected_shas)
            self.assertEqual(pg_state["state_sql"], d1_state["state_sql"])

            # Paged row missing or extra column fails closed
            with self.assertRaisesRegex(ValueError, "native_bootstrap_columns_missing:paper_accounts"):
                capture_native_bootstrap(
                    domain_queries={d: make_query(d, as_pg=True, drop_row_col="cash" if d == "paper" else None) for d in domains},
                    ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
                )
            with self.assertRaisesRegex(ValueError, "native_bootstrap_columns_extra:paper_accounts"):
                capture_native_bootstrap(
                    domain_queries={d: make_query(d, as_pg=True, extra_row_col="legacy_rowid" if d == "paper" else None) for d in domains},
                    ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
                )

            # PG extra column on an EMPTY table (paper_exit_intents) fails closed
            dbs["paper"].execute("ALTER TABLE paper_exit_intents ADD COLUMN pg_only_extra TEXT")
            with self.assertRaisesRegex(
                ValueError, "native_bootstrap_domain_schema_columns_extra:paper_exit_intents:pg_only_extra"
            ):
                capture_native_bootstrap(
                    domain_queries={d: make_query(d, as_pg=True) for d in domains},
                    ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
                )
            # Re-open paper DB cleanly to test PG missing column + table mismatches
            dbs["paper"].close()
            dbs["paper"] = sqlite3.connect(":memory:")
            dbs["paper"].row_factory = sqlite3.Row
            dbs["paper"].executescript((REPO_ROOT / "worker/domain-schemas/paper.sql").read_text(encoding="utf-8"))
            dbs["paper"].execute("INSERT INTO paper_accounts(id,cash,initial_cash) VALUES(1,100000,100000)")

            # PG missing column (drop a column from PG table) fails closed
            dbs["paper"].execute("ALTER TABLE paper_exit_intents DROP COLUMN last_error")
            with self.assertRaisesRegex(
                ValueError, "native_bootstrap_domain_schema_columns_missing:paper_exit_intents:last_error"
            ):
                capture_native_bootstrap(
                    domain_queries={d: make_query(d, as_pg=True) for d in domains},
                    ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
                )

            # Reset paper DB and test table mismatches (extra in PG vs extra in schema file)
            dbs["paper"].close()
            dbs["paper"] = sqlite3.connect(":memory:")
            dbs["paper"].row_factory = sqlite3.Row
            dbs["paper"].executescript((REPO_ROOT / "worker/domain-schemas/paper.sql").read_text(encoding="utf-8"))
            dbs["paper"].execute("INSERT INTO paper_accounts(id,cash,initial_cash) VALUES(1,100000,100000)")
            dbs["paper"].execute("CREATE TABLE pg_only_table(id INTEGER PRIMARY KEY)")
            with self.assertRaisesRegex(ValueError, "native_bootstrap_domain_schema_table_missing:pg_only_table"):
                capture_native_bootstrap(
                    domain_queries={d: make_query(d, as_pg=True) for d in domains},
                    ownership={**ownership, "pg_only_table": "paper"},
                    account_id=1, signal_date="2026-12-25", frozen_kv={},
                )
            dbs["paper"].execute("DROP TABLE pg_only_table")
            dbs["paper"].execute("DROP TABLE paper_exit_intents")
            with self.assertRaisesRegex(ValueError, "native_bootstrap_domain_schema_table_extra:paper_exit_intents"):
                capture_native_bootstrap(
                    domain_queries={d: make_query(d, as_pg=True) for d in domains},
                    ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
                )
        finally:
            for con in dbs.values():
                con.close()


if __name__ == "__main__":
    unittest.main()
